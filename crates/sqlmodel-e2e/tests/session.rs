//! `Session` (unit of work) against real databases. Until this file existed the
//! session layer had only ever talked to an in-crate mock connection.
//!
//! Database-state assertions use raw queries. Transaction-finalization
//! witnesses also use an independent observer to distinguish uncommitted rows
//! from durable writes.

// The session's event callbacks are `FnMut() -> Result<(), Error>`; the size of
// `Error` is the library's contract, not something this test can change.
#![allow(clippy::result_large_err)]

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Budget, CancelKind, Cx, Outcome};
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel::{SchemaBuilder, Session};
use sqlmodel_core::test_support::CancelAt;
use sqlmodel_core::{Lazy, LinkTableInfo, RelatedMany, TransactionErrorKind};
use sqlmodel_e2e::{
    CapturingConnection, DriverUnderTest, OwnedScenario, POSTGRES_URL_ENV, expect_outcome,
    parse_postgres_url, run_owned_on_every_driver,
};
use sqlmodel_postgres::{PgConfig, SharedPgConnection};
use sqlmodel_session::{IdentityMap, ObjectKey, UnitOfWork};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

/// Author <-> Tag link table, seen from the author side.
const AUTHOR_TAGS: LinkTableInfo =
    LinkTableInfo::new("e2e_session_author_tags", "author_id", "tag_id");

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_authors")]
struct Author {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    #[sqlmodel(nullable)]
    email: Option<String>,
    #[sqlmodel(relationship(model = "Book", foreign_key = "author_id"))]
    books: RelatedMany<Book>,
    /// Many-to-many through a link table with plain foreign keys: the session
    /// itself must remove an author's link rows when the author is deleted.
    #[sqlmodel(relationship(
        model = "Tag",
        many_to_many,
        link_table(
            table = "e2e_session_author_tags",
            local_column = "author_id",
            remote_column = "tag_id"
        ),
        cascade_delete
    ))]
    tags: RelatedMany<Tag>,
}

impl Author {
    fn new(id: i64, name: &str, email: Option<&str>) -> Self {
        Self {
            id,
            name: name.into(),
            email: email.map(str::to_owned),
            books: RelatedMany::new("author_id"),
            tags: RelatedMany::with_link_table(AUTHOR_TAGS),
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_books")]
struct Book {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_session_authors.id", on_delete = "CASCADE")]
    author_id: i64,
    title: String,
    #[sqlmodel(unique)]
    isbn: String,
    /// Many-to-one, loaded on demand through `Session::load_many`.
    #[sqlmodel(relationship(model = "Author", foreign_key = "author_id"))]
    author: Lazy<Author>,
}

fn book(id: i64, author_id: i64, title: &str, isbn: &str) -> Book {
    Book {
        id,
        author_id,
        title: title.into(),
        isbn: isbn.into(),
        author: Lazy::from_fk(author_id),
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_tags")]
struct Tag {
    #[sqlmodel(primary_key)]
    id: i64,
    label: String,
    #[sqlmodel(relationship(
        model = "Author",
        many_to_many,
        link_table(
            table = "e2e_session_author_tags",
            local_column = "tag_id",
            remote_column = "author_id"
        )
    ))]
    authors: RelatedMany<Author>,
}

impl Tag {
    fn new(id: i64, label: &str) -> Self {
        Self {
            id,
            label: label.into(),
            authors: RelatedMany::with_link_table(LinkTableInfo::new(
                "e2e_session_author_tags",
                "tag_id",
                "author_id",
            )),
        }
    }
}

/// The link table itself, so the schema builder can create it. Its foreign
/// keys deliberately have no `ON DELETE CASCADE`.
#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_author_tags")]
struct AuthorTag {
    #[sqlmodel(primary_key, foreign_key = "e2e_session_authors.id")]
    author_id: i64,
    #[sqlmodel(primary_key, foreign_key = "e2e_session_tags.id")]
    tag_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_lazy_targets")]
struct CompositeLazyTarget {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key, column = "target_key")]
    id: i64,
    #[sqlmodel(sql_type = "VARCHAR(255)")]
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_lazy_owners")]
struct CompositeLazyOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    target_tenant: Option<i64>,
    #[sqlmodel(column = "target_ref")]
    target_id: Option<i64>,
    target_label: Option<String>,
    #[sqlmodel(relationship(
        model = "CompositeLazyTarget",
        local_keys = ["target_ref", "target_tenant"],
        remote_keys = ["target_key", "tenant"]
    ))]
    target: Lazy<CompositeLazyTarget>,
    #[sqlmodel(relationship(
        model = "CompositeLazyTarget",
        local_keys = ["target_label", "target_tenant"],
        remote_keys = ["label", "tenant"]
    ))]
    by_label: Lazy<CompositeLazyTarget>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_generated")]
struct GeneratedRecord {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(unique)]
    name: String,
    #[sqlmodel(skip)]
    local_notes: Vec<String>,
}

impl GeneratedRecord {
    fn new(name: &str) -> Self {
        Self {
            id: None,
            name: name.to_string(),
            local_notes: vec![format!("notes for {name}")],
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_bound_graph")]
struct GeneratedGraphNode {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(foreign_key = "e2e_session_bound_graph.id")]
    parent_id: Option<i64>,
    #[sqlmodel(unique, sql_type = "VARCHAR(255)")]
    label: String,
    payload: i64,
    #[sqlmodel(relationship(model = "GeneratedGraphNode", foreign_key = "parent_id"))]
    parent: Lazy<GeneratedGraphNode>,
    #[sqlmodel(skip)]
    #[serde(skip)]
    needs_parent: bool,
    #[sqlmodel(skip)]
    #[serde(skip)]
    hook_parent: Option<i64>,
    #[sqlmodel(skip)]
    #[serde(skip)]
    local_note: String,
}

impl GeneratedGraphNode {
    fn new(label: &str, needs_parent: bool) -> Self {
        Self {
            id: None,
            parent_id: None,
            label: label.into(),
            payload: 0,
            parent: Lazy::empty(),
            needs_parent,
            hook_parent: None,
            local_note: format!("local {label}"),
        }
    }
}

impl sqlmodel_core::ModelEvents for GeneratedGraphNode {
    fn before_insert(&mut self) -> sqlmodel_core::Result<()> {
        if self.needs_parent && self.parent_id.is_none() {
            return Err(Error::Custom(
                "dependent insert hook has no parent key".into(),
            ));
        }
        self.hook_parent = self.parent_id;
        self.payload += 1;
        Ok(())
    }
}

fn assign_graph_parent(
    child: &mut GeneratedGraphNode,
    parent: &GeneratedGraphNode,
) -> sqlmodel_core::Result<()> {
    let id = parent
        .id
        .ok_or_else(|| Error::Custom("unacknowledged graph parent".into()))?;
    child.parent_id = Some(id);
    child.parent = Lazy::from_fk(id);
    Ok(())
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_model_events")]
struct LifecycleRecord {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(column = "stored_label")]
    #[serde(rename = "wire_label")]
    label: String,
    revision: i64,
    behavior: i64,
    #[sqlmodel(skip)]
    #[serde(skip)]
    events: Vec<String>,
    #[sqlmodel(skip)]
    #[serde(skip)]
    changes: Vec<(String, serde_json::Value, serde_json::Value)>,
}

impl LifecycleRecord {
    fn new(label: &str, behavior: i64) -> Self {
        Self {
            id: None,
            label: label.into(),
            revision: 0,
            behavior,
            events: Vec::new(),
            changes: Vec::new(),
        }
    }

    fn veto(phase: &str) -> sqlmodel_core::Result<()> {
        Err(sqlmodel_core::Error::Custom(format!(
            "lifecycle veto: {phase}"
        )))
    }
}

impl sqlmodel::ModelEvents for LifecycleRecord {
    fn before_insert(&mut self) -> sqlmodel_core::Result<()> {
        self.events.push("before_insert".into());
        self.label = self.label.trim().to_ascii_uppercase();
        self.revision = 1;
        match self.behavior {
            1 => Self::veto("before_insert"),
            2 => {
                self.id = Some(987_654);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn after_insert(&mut self) -> sqlmodel_core::Result<()> {
        let id = self.id.ok_or_else(|| {
            sqlmodel_core::Error::Custom("after_insert ran without a generated key".into())
        })?;
        self.events.push(format!("after_insert:{id}"));
        match self.behavior {
            3 => Self::veto("after_insert"),
            4 => {
                self.label = "illegal post-insert edit".into();
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn on_attribute_change(
        &mut self,
        changes: &[sqlmodel::AttributeChange],
    ) -> sqlmodel_core::Result<()> {
        self.events.push("attributes".into());
        self.changes = changes
            .iter()
            .map(|change| {
                (
                    change.field_name.to_owned(),
                    change.old_value.clone(),
                    change.new_value.clone(),
                )
            })
            .collect();
        if self.behavior == 11 {
            return Self::veto("attributes");
        }
        Ok(())
    }

    fn before_update(&mut self) -> sqlmodel_core::Result<()> {
        self.events.push("before_update".into());
        self.label.push_str("|updated");
        self.revision += 1;
        if self.behavior == 7 {
            self.id = self.id.map(|id| id + 987_654);
        }
        Ok(())
    }

    fn after_update(&mut self) -> sqlmodel_core::Result<()> {
        self.events.push("after_update".into());
        match self.behavior {
            12 => Self::veto("after_update"),
            13 => {
                self.label = "illegal post-update edit".into();
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn before_delete(&mut self) -> sqlmodel_core::Result<()> {
        self.events.push("before_delete".into());
        if self.behavior == 5 {
            return Self::veto("before_delete");
        }
        Ok(())
    }

    fn after_delete(&mut self) -> sqlmodel_core::Result<()> {
        self.events.push("after_delete".into());
        if self.behavior == 6 {
            return Self::veto("after_delete");
        }
        Ok(())
    }

    fn on_load(&mut self) -> sqlmodel_core::Result<()> {
        self.events.push("load".into());
        if self.behavior == 8 {
            self.label = "illegal load edit".into();
        }
        Ok(())
    }

    fn on_refresh(&mut self) -> sqlmodel_core::Result<()> {
        self.events.push("refresh".into());
        match self.behavior {
            9 => Self::veto("refresh"),
            10 => {
                self.label = "illegal refresh edit".into();
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_event_parents")]
struct LifecycleParent {
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_event_children")]
struct LifecycleChild {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_session_event_parents.id")]
    parent_id: i64,
    #[sqlmodel(skip)]
    #[serde(skip)]
    target_parent: i64,
}

impl sqlmodel::ModelEvents for LifecycleChild {
    fn before_insert(&mut self) -> sqlmodel_core::Result<()> {
        self.parent_id = self.target_parent;
        Ok(())
    }
}

async fn lifecycle_rows<C: Connection>(cx: &Cx, conn: &C) -> Vec<(i64, String, i64, i64)> {
    let dialect = conn.dialect();
    let columns = ["id", "stored_label", "revision", "behavior"]
        .map(|name| dialect.quote_identifier(name))
        .join(", ");
    let rows = expect_outcome(
        conn.query(
            cx,
            &format!(
                "SELECT {columns} FROM {} ORDER BY {}",
                dialect.quote_table(LifecycleRecord::TABLE_NAME),
                dialect.quote_identifier("id")
            ),
            &[],
        )
        .await,
        "read lifecycle rows",
    );
    rows.iter()
        .map(|row| {
            (
                row.get_as::<i64>(0).unwrap(),
                row.get_as::<String>(1).unwrap(),
                row.get_as::<i64>(2).unwrap(),
                row.get_as::<i64>(3).unwrap(),
            )
        })
        .collect()
}

async fn lifecycle_stored_behavior<C: Connection>(cx: &Cx, conn: &C, id: i64, behavior: i64) {
    let dialect = conn.dialect();
    expect_outcome(
        conn.execute(
            cx,
            &format!(
                "UPDATE {} SET {} = {} WHERE {} = {}",
                dialect.quote_table(LifecycleRecord::TABLE_NAME),
                dialect.quote_identifier("behavior"),
                dialect.placeholder(1),
                dialect.quote_identifier("id"),
                dialect.placeholder(2)
            ),
            &[Value::BigInt(behavior), Value::BigInt(id)],
        )
        .await,
        "set lifecycle behavior",
    );
}

struct ModelLifecycle;

impl OwnedScenario for ModelLifecycle {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let tables = [
            LifecycleChild::TABLE_NAME,
            LifecycleParent::TABLE_NAME,
            LifecycleRecord::TABLE_NAME,
        ];
        for table in tables {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE IF EXISTS {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                d,
            );
        }
        if dialect == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await, d);
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<LifecycleRecord>()
            .create_table::<LifecycleParent>()
            .create_table::<LifecycleChild>()
            .build()
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let config = sqlmodel::SessionConfig {
            auto_flush: false,
            expire_on_commit: false,
            ..Default::default()
        };
        let mut s = Session::with_config(CapturingConnection::new(conn), config.clone());
        let disabled = s.add(&LifecycleRecord::new("  untouched  ", 0));
        expect_outcome(s.commit(cx).await, d);
        let disabled = s
            .tracked::<LifecycleRecord>(&disabled)
            .expect("disabled model stored");
        assert_eq!(
            disabled.label, "  untouched  ",
            "{d}: hooks require registration"
        );
        assert!(disabled.events.is_empty(), "{d}");
        assert_eq!(disabled.revision, 0, "{d}");
        let mut s = Session::with_config(s.into_connection(), config);
        s.enable_model_events::<LifecycleRecord>();
        s.enable_model_events::<LifecycleChild>();

        let token = s.add(&LifecycleRecord::new(" alpha ", 0));
        expect_outcome(s.flush(cx).await, d);
        let inserted = s
            .tracked::<LifecycleRecord>(&token)
            .expect("inserted event model");
        let id = inserted.id.expect("generated identity");
        assert_eq!(inserted.label, "ALPHA", "{d}: before_insert affects SQL");
        assert_eq!(inserted.revision, 1, "{d}");
        assert_eq!(
            inserted.events,
            ["before_insert".to_owned(), format!("after_insert:{id}")],
            "{d}"
        );
        assert!(
            lifecycle_rows(cx, s.connection())
                .await
                .contains(&(id, "ALPHA".into(), 1, 0)),
            "{d}"
        );
        expect_outcome(s.commit(cx).await, d);

        let mut edited = inserted.clone();
        edited.label = "beta".into();
        edited.events.clear();
        s.mark_dirty(&edited);
        expect_outcome(s.flush(cx).await, d);
        let updated = s.tracked::<LifecycleRecord>(&token).unwrap();
        assert_eq!(updated.label, "beta|updated", "{d}");
        assert_eq!(updated.revision, 2, "{d}");
        assert_eq!(
            updated.events,
            ["attributes", "before_update", "after_update"],
            "{d}: attribute callbacks precede update callbacks"
        );
        assert_eq!(
            updated.changes,
            vec![(
                "label".into(),
                serde_json::json!("ALPHA"),
                serde_json::json!("beta")
            )],
            "{d}: changes use Rust field names and primitive JSON values"
        );
        assert!(
            lifecycle_rows(cx, s.connection())
                .await
                .contains(&(id, "beta|updated".into(), 2, 0)),
            "{d}"
        );
        expect_outcome(s.commit(cx).await, d);

        let mut skipped_only = updated.clone();
        skipped_only.events.push("local note".into());
        s.mark_dirty(&skipped_only);
        s.connection().clear();
        expect_outcome(s.flush(cx).await, d);
        assert!(
            s.connection()
                .statements()
                .iter()
                .all(|(sql, _)| !sql.starts_with("UPDATE")),
            "{d}: skipped fields do not cause updates"
        );
        assert_eq!(
            s.tracked::<LifecycleRecord>(&token).unwrap().events,
            skipped_only.events,
            "{d}: no update callbacks for unchanged mapped fields"
        );
        expect_outcome(s.commit(cx).await, d);
        let baseline = lifecycle_rows(cx, s.connection()).await;

        // A late veto must not publish an earlier callback's mutations.
        let first = s.add(&LifecycleRecord::new(" first ", 0));
        let second = s.add(&LifecycleRecord::new(" second ", 1));
        s.connection().clear();
        assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
        assert!(s.connection().statements().is_empty(), "{d}");
        for (key, label) in [(first, " first "), (second, " second ")] {
            let pending = s.tracked::<LifecycleRecord>(&key).unwrap();
            assert_eq!(pending.id, None, "{d}");
            assert_eq!(pending.label, label, "{d}");
            assert_eq!(pending.revision, 0, "{d}");
            assert!(pending.events.is_empty(), "{d}");
        }
        assert_eq!(lifecycle_rows(cx, s.connection()).await, baseline, "{d}");
        expect_outcome(s.rollback(cx).await, d);

        let invalid_key = s.add(&LifecycleRecord::new(" forbidden key ", 2));
        s.connection().clear();
        assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
        assert!(s.connection().statements().is_empty(), "{d}");
        assert_eq!(
            s.tracked::<LifecycleRecord>(&invalid_key).unwrap().id,
            None,
            "{d}"
        );
        expect_outcome(s.rollback(cx).await, d);

        // SQL has already executed when an after callback fails. A rollback
        // must be required before any more work or a commit can proceed.
        for behavior in [3, 4] {
            let failed = s.add(&LifecycleRecord::new(" after failure ", behavior));
            assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
            let rows = lifecycle_rows(cx, s.connection()).await;
            assert_eq!(rows.len(), baseline.len() + 1, "{d}");
            assert!(
                rows.iter().any(|row| row.1 == "AFTER FAILURE"),
                "{d}: callback runs after the actual INSERT"
            );
            let before = s.connection().statements().len();
            assert!(matches!(s.commit(cx).await, Outcome::Err(_)), "{d}");
            assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
            assert_eq!(s.connection().statements().len(), before, "{d}");
            expect_outcome(s.rollback(cx).await, d);
            assert!(s.tracked::<LifecycleRecord>(&failed).is_none(), "{d}");
            assert_eq!(lifecycle_rows(cx, s.connection()).await, baseline, "{d}");
        }

        for behavior in [7, 11] {
            let mut pending = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d)
                .expect("stored update target");
            pending.label = "rejected update".into();
            pending.behavior = behavior;
            pending.events.clear();
            pending.changes.clear();
            s.mark_dirty(&pending);
            s.connection().clear();
            assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
            assert!(s.connection().statements().is_empty(), "{d}");
            let retained = s
                .tracked::<LifecycleRecord>(&ObjectKey::from_model(&pending))
                .unwrap();
            assert_eq!(retained.id, Some(id), "{d}");
            assert_eq!(retained.label, pending.label, "{d}");
            assert!(retained.events.is_empty(), "{d}");
            assert!(retained.changes.is_empty(), "{d}");
            assert_eq!(lifecycle_rows(cx, s.connection()).await, baseline, "{d}");
            expect_outcome(s.rollback(cx).await, d);
        }

        for behavior in [12, 13] {
            let mut pending = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d)
                .expect("stored update target");
            pending.label = "after update failure".into();
            pending.behavior = behavior;
            pending.events.clear();
            s.mark_dirty(&pending);
            assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
            assert!(
                lifecycle_rows(cx, s.connection()).await.contains(&(
                    id,
                    "after update failure|updated".into(),
                    3,
                    behavior,
                )),
                "{d}: after_update follows the acknowledged native write"
            );
            let before = s.connection().statements().len();
            assert!(matches!(s.commit(cx).await, Outcome::Err(_)), "{d}");
            assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
            assert_eq!(s.connection().statements().len(), before, "{d}");
            expect_outcome(s.rollback(cx).await, d);
            assert_eq!(lifecycle_rows(cx, s.connection()).await, baseline, "{d}");
            let restored = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d).unwrap();
            assert_eq!(restored.label, "beta|updated", "{d}");
            assert_eq!((restored.revision, restored.behavior), (2, 0), "{d}");
        }

        let detached = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d).unwrap();
        s.expunge(&detached);
        let loaded = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d).unwrap();
        assert_eq!(loaded.events, ["load"], "{d}");
        let before = s.connection().statements().len();
        let cached = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d).unwrap();
        assert_eq!(cached.events, ["load"], "{d}: cache hits do not fire hooks");
        assert_eq!(s.connection().statements().len(), before, "{d}");

        let mut pending = loaded.clone();
        pending.label = "pending local edit".into();
        pending.events.push("local".into());
        s.mark_dirty(&pending);
        let cached = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d).unwrap();
        assert_eq!(cached.label, pending.label, "{d}");
        assert_eq!(cached.events, pending.events, "{d}");
        let refreshed = expect_outcome(s.refresh(cx, &pending).await, d).unwrap();
        assert_eq!(refreshed.label, "beta|updated", "{d}");
        assert_eq!(refreshed.events, ["refresh"], "{d}");
        assert_eq!(s.pending_dirty_count(), 0, "{d}");

        for behavior in [9, 10] {
            let mut pending = refreshed.clone();
            pending.label = "keep pending refresh edit".into();
            pending.events = vec!["pending".into()];
            s.mark_dirty(&pending);
            lifecycle_stored_behavior(cx, s.connection(), id, behavior).await;
            assert!(
                matches!(s.refresh(cx, &pending).await, Outcome::Err(_)),
                "{d}"
            );
            let retained = s
                .tracked::<LifecycleRecord>(&ObjectKey::from_model(&pending))
                .unwrap();
            assert_eq!(retained.label, pending.label, "{d}");
            assert_eq!(retained.events, pending.events, "{d}");
            assert_eq!(s.pending_dirty_count(), 1, "{d}");
            lifecycle_stored_behavior(cx, s.connection(), id, 0).await;
            let retry = expect_outcome(s.refresh(cx, &pending).await, d).unwrap();
            assert_eq!(retry.label, "beta|updated", "{d}");
            assert_eq!(retry.events, ["refresh"], "{d}");
            assert_eq!(s.pending_dirty_count(), 0, "{d}");
        }
        s.expunge(&refreshed);
        lifecycle_stored_behavior(cx, s.connection(), id, 8).await;
        let count = s.tracked_count();
        assert!(
            matches!(s.get::<LifecycleRecord>(cx, id).await, Outcome::Err(_)),
            "{d}"
        );
        assert_eq!(s.tracked_count(), count, "{d}: failed load has no identity");
        assert!(!s.contains(&refreshed), "{d}");
        lifecycle_stored_behavior(cx, s.connection(), id, 0).await;
        assert_eq!(lifecycle_rows(cx, s.connection()).await, baseline, "{d}");

        for behavior in [5, 6] {
            let mut victim = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d).unwrap();
            victim.behavior = behavior;
            victim.events.clear();
            s.mark_dirty(&victim);
            s.delete(&victim);
            s.connection().clear();
            assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
            if behavior == 5 {
                assert!(s.connection().statements().is_empty(), "{d}");
                assert_eq!(lifecycle_rows(cx, s.connection()).await, baseline, "{d}");
            } else {
                assert_eq!(
                    lifecycle_rows(cx, s.connection()).await.len(),
                    baseline.len() - 1,
                    "{d}: after_delete follows the actual DELETE"
                );
                let before = s.connection().statements().len();
                assert!(matches!(s.commit(cx).await, Outcome::Err(_)), "{d}");
                assert!(matches!(s.flush(cx).await, Outcome::Err(_)), "{d}");
                assert_eq!(s.connection().statements().len(), before, "{d}");
            }
            expect_outcome(s.rollback(cx).await, d);
            assert_eq!(lifecycle_rows(cx, s.connection()).await, baseline, "{d}");
        }

        // The callback changes a foreign key to another queued INSERT, so
        // dependency planning must use the staged callback result.
        s.add(&LifecycleParent { id: 1 });
        expect_outcome(s.commit(cx).await, d);
        s.add(&LifecycleChild {
            id: 1,
            parent_id: 1,
            target_parent: 2,
        });
        s.add(&LifecycleParent { id: 2 });
        s.connection().clear();
        expect_outcome(s.flush(cx).await, d);
        let statements = s.connection().statements();
        let parent_write = statements
            .iter()
            .position(|(sql, _)| {
                sql.starts_with("INSERT ") && sql.contains(LifecycleParent::TABLE_NAME)
            })
            .expect("parent INSERT");
        let child_write = statements
            .iter()
            .position(|(sql, _)| {
                sql.starts_with("INSERT ") && sql.contains(LifecycleChild::TABLE_NAME)
            })
            .expect("child INSERT");
        assert!(
            parent_write < child_write,
            "{d}: staged callback values control foreign-key insert ordering"
        );
        expect_outcome(s.commit(cx).await, d);
        let child = expect_outcome(
            s.connection()
                .query(
                    cx,
                    &format!(
                        "SELECT {} FROM {}",
                        dialect.quote_identifier("parent_id"),
                        dialect.quote_table(LifecycleChild::TABLE_NAME)
                    ),
                    &[],
                )
                .await,
            d,
        );
        assert_eq!(child[0].get_as::<i64>(0).unwrap(), 2, "{d}");

        let victim = expect_outcome(s.get::<LifecycleRecord>(cx, id).await, d).unwrap();
        s.delete(&victim);
        expect_outcome(s.commit(cx).await, d);
        assert_eq!(
            lifecycle_rows(cx, s.connection()).await.len(),
            baseline.len() - 1,
            "{d}: successful deletion"
        );
        for table in tables {
            expect_outcome(
                s.connection()
                    .execute(
                        cx,
                        &format!("DROP TABLE {}", dialect.quote_table(table)),
                        &[],
                    )
                    .await,
                d,
            );
        }
    }
}

#[test]
fn model_events_control_native_session_writes_and_preserve_rollback_state() {
    let ran = run_owned_on_every_driver(&Cx::for_testing(), &ModelLifecycle);
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}

const LIFECYCLE_LOAD_LINKS: LinkTableInfo =
    LinkTableInfo::new("e2e_session_event_load_links", "owner_id", "item_id");

static LIFECYCLE_LOAD_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_event_load_owners")]
struct LifecycleLoadOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    favorite_id: i64,
    #[sqlmodel(relationship(model = "LifecycleLoadItem", foreign_key = "favorite_id"))]
    favorite: Lazy<LifecycleLoadItem>,
    #[sqlmodel(relationship(model = "LifecycleLoadItem", foreign_key = "owner_id"))]
    items: RelatedMany<LifecycleLoadItem>,
    #[sqlmodel(relationship(
        model = "LifecycleLoadItem",
        many_to_many,
        link_table(
            table = "e2e_session_event_load_links",
            local_column = "owner_id",
            remote_column = "item_id"
        )
    ))]
    shared: RelatedMany<LifecycleLoadItem>,
}

impl LifecycleLoadOwner {
    fn new(id: i64, favorite_id: i64) -> Self {
        Self {
            id,
            favorite_id,
            favorite: Lazy::from_fk(favorite_id),
            items: RelatedMany::new("owner_id"),
            shared: RelatedMany::with_link_table(LIFECYCLE_LOAD_LINKS),
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_event_load_items")]
struct LifecycleLoadItem {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_session_event_load_owners.id")]
    owner_id: i64,
    label: String,
    behavior: i64,
    #[sqlmodel(skip)]
    #[serde(skip)]
    events: Vec<String>,
    #[sqlmodel(skip)]
    #[serde(skip)]
    load_sequence: usize,
}

impl LifecycleLoadItem {
    fn new(id: i64, owner_id: i64, label: &str) -> Self {
        Self {
            id,
            owner_id,
            label: label.into(),
            behavior: 0,
            events: Vec::new(),
            load_sequence: 0,
        }
    }
}

impl sqlmodel::ModelEvents for LifecycleLoadItem {
    fn on_load(&mut self) -> sqlmodel_core::Result<()> {
        self.events.push("load".into());
        // A unique invocation marker distinguishes a shared staged result
        // from rerunning the callback for another relationship occurrence.
        self.load_sequence = LIFECYCLE_LOAD_SEQUENCE.fetch_add(1, Ordering::Relaxed) + 1;
        match self.behavior {
            1 => Err(sqlmodel_core::Error::Custom("batch load veto".into())),
            2 => {
                self.label = "illegal mapped load mutation".into();
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_event_load_links")]
struct LifecycleLoadLink {
    #[sqlmodel(primary_key, foreign_key = "e2e_session_event_load_owners.id")]
    owner_id: i64,
    #[sqlmodel(primary_key, foreign_key = "e2e_session_event_load_items.id")]
    item_id: i64,
}

async fn lifecycle_load_behavior<C: Connection>(cx: &Cx, conn: &C, id: i64, behavior: i64) {
    let dialect = conn.dialect();
    expect_outcome(
        conn.execute(
            cx,
            &format!(
                "UPDATE {} SET {} = {} WHERE {} = {}",
                dialect.quote_table(LifecycleLoadItem::TABLE_NAME),
                dialect.quote_identifier("behavior"),
                dialect.placeholder(1),
                dialect.quote_identifier("id"),
                dialect.placeholder(2)
            ),
            &[Value::BigInt(behavior), Value::BigInt(id)],
        )
        .await,
        "set batch load behavior",
    );
}

async fn lifecycle_load_rows<C: Connection>(cx: &Cx, conn: &C) -> Vec<(i64, i64, String, i64)> {
    let dialect = conn.dialect();
    let columns = ["id", "owner_id", "label", "behavior"]
        .map(|name| dialect.quote_identifier(name))
        .join(", ");
    let rows = expect_outcome(
        conn.query(
            cx,
            &format!(
                "SELECT {columns} FROM {} ORDER BY {}",
                dialect.quote_table(LifecycleLoadItem::TABLE_NAME),
                dialect.quote_identifier("id")
            ),
            &[],
        )
        .await,
        "read batch load rows",
    );
    rows.iter()
        .map(|row| {
            (
                row.get_as::<i64>(0).unwrap(),
                row.get_as::<i64>(1).unwrap(),
                row.get_as::<String>(2).unwrap(),
                row.get_as::<i64>(3).unwrap(),
            )
        })
        .collect()
}

struct ModelLifecycleLoads;

impl OwnedScenario for ModelLifecycleLoads {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let tables = [
            LifecycleLoadLink::TABLE_NAME,
            LifecycleLoadItem::TABLE_NAME,
            LifecycleLoadOwner::TABLE_NAME,
        ];
        for table in tables {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE IF EXISTS {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                d,
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<LifecycleLoadOwner>()
            .create_table::<LifecycleLoadItem>()
            .create_table::<LifecycleLoadLink>()
            .build()
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let config = sqlmodel::SessionConfig {
            auto_flush: false,
            expire_on_commit: false,
            ..Default::default()
        };
        let mut s = Session::with_config(CapturingConnection::new(conn), config.clone());
        s.add(&LifecycleLoadOwner::new(1, 1));
        s.add(&LifecycleLoadOwner::new(2, 2));
        for item in [
            LifecycleLoadItem::new(1, 1, "one"),
            LifecycleLoadItem::new(2, 2, "two"),
            LifecycleLoadItem::new(4, 1, "four"),
        ] {
            s.add(&item);
        }
        for (owner_id, item_id) in [(1, 1), (1, 2), (2, 1), (2, 2), (2, 4)] {
            s.add(&LifecycleLoadLink { owner_id, item_id });
        }
        expect_outcome(s.commit(cx).await, d);
        let baseline = lifecycle_load_rows(cx, s.connection()).await;
        let mut s = Session::with_config(s.into_connection(), config);
        s.enable_model_events::<LifecycleLoadItem>();

        let mut cached = LifecycleLoadItem::new(98, 99, "cached sentinel");
        cached.events = vec!["cached".into()];
        let lazy = vec![
            LifecycleLoadOwner::new(1, 1),
            LifecycleLoadOwner::new(2, 2),
            LifecycleLoadOwner::new(99, 98),
        ];
        lazy[2].favorite.set_loaded(Some(cached.clone())).unwrap();
        lifecycle_load_behavior(cx, s.connection(), 2, 1).await;
        assert!(
            matches!(
                s.load_many(cx, &lazy, |p| &p.favorite).await,
                Outcome::Err(_)
            ),
            "{d}"
        );
        assert_eq!(s.tracked_count(), 0, "{d}: no successful prefix is tracked");
        assert!(!lazy[0].favorite.is_loaded(), "{d}");
        assert!(!lazy[1].favorite.is_loaded(), "{d}");
        assert_eq!(lazy[2].favorite.get().unwrap().events, ["cached"], "{d}");
        lifecycle_load_behavior(cx, s.connection(), 2, 0).await;
        assert_eq!(
            expect_outcome(s.load_many(cx, &lazy, |p| &p.favorite).await, d),
            2,
            "{d}"
        );
        assert_eq!(s.tracked_count(), 2, "{d}");
        for parent in &lazy[..2] {
            let item = parent.favorite.get().unwrap();
            assert_eq!(item.events, ["load"], "{d}");
            assert_eq!(
                s.tracked::<LifecycleLoadItem>(&ObjectKey::from_model(item))
                    .unwrap()
                    .events,
                ["load"],
                "{d}: callback state reaches the identity map"
            );
        }
        let before = s.connection().statements().len();
        assert_eq!(
            expect_outcome(s.load_many(cx, &lazy, |p| &p.favorite).await, d),
            0,
            "{d}"
        );
        assert_eq!(s.connection().statements().len(), before, "{d}");

        // Alternate-key lookups dispatch through a separate batch resolver.
        // Repeated requests for one identity must share its callback result.
        for owner in &lazy[..2] {
            s.expunge(owner.favorite.get().unwrap());
        }
        let alternate = [
            LifecycleLoadOwner {
                favorite: Lazy::from_fk_columns("one", &["label"]),
                ..LifecycleLoadOwner::new(21, 1)
            },
            LifecycleLoadOwner {
                favorite: Lazy::from_fk_columns("two", &["label"]),
                ..LifecycleLoadOwner::new(22, 2)
            },
            LifecycleLoadOwner {
                favorite: Lazy::from_fk_columns("one", &["label"]),
                ..LifecycleLoadOwner::new(23, 1)
            },
        ];
        lifecycle_load_behavior(cx, s.connection(), 2, 1).await;
        assert!(
            matches!(
                s.load_many(cx, &alternate, |p| &p.favorite).await,
                Outcome::Err(_)
            ),
            "{d}"
        );
        assert_eq!(s.tracked_count(), 0, "{d}");
        assert!(
            alternate.iter().all(|owner| !owner.favorite.is_loaded()),
            "{d}: alternate-key failure publishes no caller cache"
        );
        lifecycle_load_behavior(cx, s.connection(), 2, 0).await;
        assert_eq!(
            expect_outcome(s.load_many(cx, &alternate, |p| &p.favorite).await, d),
            3,
            "{d}"
        );
        assert_eq!(s.tracked_count(), 2, "{d}");
        let first = alternate[0].favorite.get().unwrap();
        let repeated = alternate[2].favorite.get().unwrap();
        assert_eq!(first.events, ["load"], "{d}");
        assert_eq!(alternate[1].favorite.get().unwrap().events, ["load"], "{d}");
        assert_ne!(first.load_sequence, 0, "{d}");
        assert_eq!(
            first.load_sequence, repeated.load_sequence,
            "{d}: repeated alternate lookup fires on_load once per identity"
        );
        assert_eq!(
            s.tracked::<LifecycleLoadItem>(&ObjectKey::from_model(first))
                .unwrap()
                .load_sequence,
            first.load_sequence,
            "{d}"
        );

        let mut dirty = lazy[0].favorite.get().unwrap().clone();
        dirty.label = "local one".into();
        dirty.behavior = 1;
        dirty.events = vec!["pending".into()];
        s.mark_dirty(&dirty);
        let mut new_item = LifecycleLoadItem::new(3, 2, "new three");
        new_item.behavior = 1;
        new_item.events = vec!["new".into()];
        let new_key = s.add(&new_item);
        let local = [
            LifecycleLoadOwner::new(11, 1),
            LifecycleLoadOwner::new(12, 3),
        ];
        assert_eq!(
            expect_outcome(s.load_many(cx, &local, |p| &p.favorite).await, d),
            2,
            "{d}: pending known identities win even without a database row"
        );
        assert_eq!(local[0].favorite.get().unwrap().label, "local one", "{d}");
        assert_eq!(local[0].favorite.get().unwrap().events, ["pending"], "{d}");
        assert_eq!(local[1].favorite.get().unwrap().events, ["new"], "{d}");
        assert_eq!(s.pending_dirty_count(), 1, "{d}");
        assert_eq!(s.pending_new_count(), 1, "{d}");

        let mut owners = vec![
            LifecycleLoadOwner::new(1, 1),
            LifecycleLoadOwner::new(2, 2),
            LifecycleLoadOwner::new(99, 98),
        ];
        owners[0].items.set_parent_pk(777i64);
        owners[2].items.set_loaded(vec![cached.clone()]).unwrap();
        lifecycle_load_behavior(cx, s.connection(), 2, 2).await;
        assert!(
            matches!(
                s.load_one_to_many(cx, &mut owners, |p| &mut p.items, |p| Value::from(p.id))
                    .await,
                Outcome::Err(_)
            ),
            "{d}: mapped changes in a load callback are rejected"
        );
        assert_eq!(s.tracked_count(), 3, "{d}");
        assert!(!s.contains(&LifecycleLoadItem::new(4, 1, "four")), "{d}");
        assert_eq!(s.pending_dirty_count(), 1, "{d}");
        assert_eq!(s.pending_new_count(), 1, "{d}");
        assert_eq!(
            s.tracked::<LifecycleLoadItem>(&new_key).unwrap().events,
            ["new"],
            "{d}"
        );
        assert!(!owners[0].items.is_loaded(), "{d}");
        assert!(!owners[1].items.is_loaded(), "{d}");
        assert_eq!(
            owners[0].items.parent_pk(),
            Some(&Value::BigInt(777)),
            "{d}"
        );
        assert_eq!(owners[1].items.parent_pk(), None, "{d}");
        assert_eq!(owners[2].items.get().unwrap()[0].events, ["cached"], "{d}");
        let second_key = ObjectKey::from_pk::<LifecycleLoadItem>(&[Value::BigInt(2)]);
        let retained = s.tracked::<LifecycleLoadItem>(&second_key).unwrap();
        assert_eq!(retained.label, "two", "{d}");
        assert_eq!(retained.events, ["load"], "{d}");
        lifecycle_load_behavior(cx, s.connection(), 2, 0).await;
        assert_eq!(
            expect_outcome(
                s.load_one_to_many(cx, &mut owners, |p| &mut p.items, |p| Value::from(p.id))
                    .await,
                d
            ),
            4,
            "{d}: pending insert and dirty child participate without hooks"
        );
        let first_items = owners[0].items.get().unwrap();
        assert_eq!(first_items.len(), 2, "{d}");
        assert!(
            first_items.iter().any(|item| {
                item.id == 1 && item.label == "local one" && item.events == ["pending"]
            }),
            "{d}"
        );
        let fresh_four = first_items
            .iter()
            .find(|item| item.id == 4)
            .unwrap()
            .clone();
        assert_eq!(fresh_four.events, ["load"], "{d}");
        let second_items = owners[1].items.get().unwrap();
        assert_eq!(second_items.len(), 2, "{d}");
        assert!(
            second_items
                .iter()
                .any(|item| item.id == 2 && item.events == ["load"]),
            "{d}"
        );
        assert!(
            second_items
                .iter()
                .any(|item| item.id == 3 && item.events == ["new"]),
            "{d}"
        );
        let before = s.connection().statements().len();
        assert_eq!(
            expect_outcome(
                s.load_one_to_many(cx, &mut owners, |p| &mut p.items, |p| Value::from(p.id))
                    .await,
                d
            ),
            0,
            "{d}"
        );
        assert_eq!(s.connection().statements().len(), before, "{d}");

        // A failure in a different relationship shape also preserves caller
        // metadata, pending link intent, and every preexisting identity.
        s.expunge(&fresh_four);
        let mut shared = vec![
            LifecycleLoadOwner::new(1, 1),
            LifecycleLoadOwner::new(2, 2),
            LifecycleLoadOwner::new(99, 98),
        ];
        shared[0].shared.set_parent_pk(888i64);
        shared[0].shared.link(&new_item);
        let pending_links = shared[0].shared.pending_changes();
        shared[2].shared.set_loaded(vec![cached]).unwrap();
        lifecycle_load_behavior(cx, s.connection(), 2, 1).await;
        assert!(
            matches!(
                s.load_many_to_many(
                    cx,
                    &mut shared,
                    |p| &mut p.shared,
                    |p| Value::from(p.id),
                    &LIFECYCLE_LOAD_LINKS
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}"
        );
        assert_eq!(s.tracked_count(), 3, "{d}");
        assert!(!s.contains(&fresh_four), "{d}");
        assert_eq!(s.pending_dirty_count(), 1, "{d}");
        assert_eq!(s.pending_new_count(), 1, "{d}");
        assert_eq!(
            s.tracked::<LifecycleLoadItem>(&second_key).unwrap().events,
            ["load"],
            "{d}"
        );
        assert!(!shared[0].shared.is_loaded(), "{d}");
        assert!(!shared[1].shared.is_loaded(), "{d}");
        assert_eq!(
            shared[0].shared.parent_pk(),
            Some(&Value::BigInt(888)),
            "{d}"
        );
        assert_eq!(shared[1].shared.parent_pk(), None, "{d}");
        assert_eq!(shared[0].shared.pending_changes(), pending_links, "{d}");
        assert_eq!(shared[2].shared.get().unwrap()[0].events, ["cached"], "{d}");
        lifecycle_load_behavior(cx, s.connection(), 2, 0).await;
        assert_eq!(
            expect_outcome(
                s.load_many_to_many(
                    cx,
                    &mut shared,
                    |p| &mut p.shared,
                    |p| Value::from(p.id),
                    &LIFECYCLE_LOAD_LINKS
                )
                .await,
                d
            ),
            5,
            "{d}: database links determine membership before link flush"
        );
        for owner in &shared[..2] {
            let items = owner.shared.get().unwrap();
            assert_eq!(items.len(), if owner.id == 1 { 2 } else { 3 }, "{d}");
            let pending = items.iter().find(|item| item.id == 1).unwrap();
            assert_eq!(pending.label, "local one", "{d}");
            assert_eq!(pending.events, ["pending"], "{d}");
            assert!(
                items
                    .iter()
                    .filter(|item| item.id != 1)
                    .all(|item| item.events == ["load"]),
                "{d}"
            );
        }
        assert_eq!(shared[0].shared.pending_changes(), pending_links, "{d}");
        let first_shared = shared[0]
            .shared
            .get()
            .unwrap()
            .iter()
            .find(|item| item.id == 2)
            .unwrap();
        let repeated_shared = shared[1]
            .shared
            .get()
            .unwrap()
            .iter()
            .find(|item| item.id == 2)
            .unwrap();
        assert_ne!(first_shared.load_sequence, 0, "{d}");
        assert_eq!(
            first_shared.load_sequence, repeated_shared.load_sequence,
            "{d}: a fresh child shared by two groups fires on_load once"
        );
        assert_eq!(
            s.tracked::<LifecycleLoadItem>(&second_key)
                .unwrap()
                .load_sequence,
            first_shared.load_sequence,
            "{d}: both collections use the tracked callback result"
        );
        assert_eq!(
            lifecycle_load_rows(cx, s.connection()).await,
            baseline,
            "{d}"
        );
        assert_eq!(s.pending_dirty_count(), 1, "{d}");
        assert_eq!(s.pending_new_count(), 1, "{d}");
        expect_outcome(s.rollback(cx).await, d);
        for table in tables {
            expect_outcome(
                s.connection()
                    .execute(
                        cx,
                        &format!("DROP TABLE {}", dialect.quote_table(table)),
                        &[],
                    )
                    .await,
                d,
            );
        }
    }
}

#[test]
fn model_load_events_are_atomic_across_native_relationship_batches() {
    let ran = run_owned_on_every_driver(&Cx::for_testing(), &ModelLifecycleLoads);
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_generated_only")]
struct GeneratedOnly {
    #[sqlmodel(primary_key, auto_increment, skip_insert)]
    id: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_bulk_parents", inheritance = "joined")]
struct BulkParent {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    name: String,
    #[sqlmodel(computed)]
    computed_parent_label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_bulk_children", inherits = "BulkParent")]
struct BulkChild {
    #[sqlmodel(parent)]
    parent: BulkParent,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    #[sqlmodel(unique)]
    detail: String,
    #[sqlmodel(computed)]
    computed_child_label: String,
}

impl BulkChild {
    fn new(id: Option<i64>, name: &str, detail: &str) -> Self {
        Self {
            parent: BulkParent {
                id,
                name: name.to_string(),
                computed_parent_label: String::new(),
            },
            id,
            detail: detail.to_string(),
            computed_child_label: String::new(),
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(
    table = "e2e_session_inherited_animals",
    inheritance = "single",
    discriminator = "kind"
)]
struct InheritedAnimal {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_id: i64,
    name: String,
    kind: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "InheritedAnimal", discriminator_value = "cat")]
struct InheritedCat {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_id: i64,
    name: String,
    #[sqlmodel(computed)]
    computed_name: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_inherited_links")]
struct InheritedLink {
    #[sqlmodel(primary_key)]
    owner_id: i64,
    #[sqlmodel(primary_key)]
    child_id: i64,
}

const INHERITED_LINK: LinkTableInfo =
    LinkTableInfo::new("e2e_session_inherited_links", "owner_id", "child_id");

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_inherited_owners")]
struct InheritedOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(skip)]
    joined_one: Lazy<BulkChild>,
    #[sqlmodel(relationship(model = "BulkChild", foreign_key = "name"))]
    joined_children: RelatedMany<BulkChild>,
    #[sqlmodel(relationship(
        model = "BulkChild",
        many_to_many,
        link_table(
            table = "e2e_session_inherited_links",
            local_column = "owner_id",
            remote_column = "child_id"
        )
    ))]
    joined_links: RelatedMany<BulkChild>,
    #[sqlmodel(skip)]
    single_one: Lazy<InheritedCat>,
    #[sqlmodel(relationship(model = "InheritedCat", foreign_key = "owner_id"))]
    single_children: RelatedMany<InheritedCat>,
    #[sqlmodel(relationship(
        model = "InheritedCat",
        many_to_many,
        link_table(
            table = "e2e_session_inherited_links",
            local_column = "owner_id",
            remote_column = "child_id"
        )
    ))]
    single_links: RelatedMany<InheritedCat>,
}

impl InheritedOwner {
    fn new(id: i64) -> Self {
        Self {
            id,
            joined_one: Lazy::from_fk(id),
            joined_children: RelatedMany::new("name"),
            joined_links: RelatedMany::with_link_table(INHERITED_LINK),
            single_one: Lazy::from_fk(id),
            single_children: RelatedMany::new("owner_id"),
            single_links: RelatedMany::with_link_table(INHERITED_LINK),
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_order_roots")]
struct OrderedRoot {
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_order_branches")]
struct OrderedBranch {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_session_order_roots.id")]
    root_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_order_leaves")]
struct OrderedLeaf {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_session_order_branches.id")]
    branch_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_order_nodes")]
struct OrderedNode {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(nullable, foreign_key = "e2e_session_order_nodes.id")]
    parent_id: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_order_cascades")]
struct OrderedCascadeNode {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(
        nullable,
        foreign_key = "e2e_session_order_cascades.id",
        on_delete = "CASCADE"
    )]
    parent_id: Option<i64>,
    #[sqlmodel(
        nullable,
        foreign_key = "e2e_session_order_cascades.id",
        on_delete = "CASCADE"
    )]
    other_parent_id: Option<i64>,
    #[sqlmodel(
        nullable,
        foreign_key = "e2e_session_order_cascades.id",
        on_delete = "RESTRICT"
    )]
    restrict_id: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_order_cascade_leaves")]
struct OrderedCascadeLeaf {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_session_order_cascades.id", on_delete = "RESTRICT")]
    parent_id: i64,
}

/// A hand-written model lets individual rows request a database DEFAULT while
/// retaining ordinary Rust field names for automatic dirty detection.
#[derive(Debug, Clone, Serialize)]
struct PlannedRecord {
    id: i64,
    display_name: String,
    annotation: Value,
    audit_tag: String,
}

impl Model for PlannedRecord {
    const TABLE_NAME: &'static str = "e2e_standalone_uow";
    const PRIMARY_KEY: &'static [&'static str] = &["id"];

    fn fields() -> &'static [sqlmodel_core::FieldInfo] {
        use sqlmodel_core::{FieldInfo, SqlType};
        static FIELDS: &[FieldInfo] = &[
            FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
            FieldInfo::new("display_name", "label", SqlType::Text),
            FieldInfo::new("annotation", "annotation", SqlType::Text).default("'db note'"),
            FieldInfo::new("audit_tag", "audit_tag", SqlType::Text)
                .default("'database'")
                .skip_insert(true)
                .skip_update(true),
        ];
        FIELDS
    }

    fn to_row(&self) -> Vec<(&'static str, Value)> {
        vec![
            ("id", Value::BigInt(self.id)),
            ("label", Value::Text(self.display_name.clone())),
            ("annotation", self.annotation.clone()),
            ("audit_tag", Value::Text(self.audit_tag.clone())),
        ]
    }

    fn from_row(row: &sqlmodel_core::Row) -> sqlmodel_core::Result<Self> {
        Ok(Self {
            id: row.get_named("id")?,
            display_name: row.get_named("label")?,
            annotation: Value::Text(row.get_named("annotation")?),
            audit_tag: row.get_named("audit_tag")?,
        })
    }

    fn primary_key_value(&self) -> Vec<Value> {
        vec![Value::BigInt(self.id)]
    }
}

/// One author's `name` and `email`, read with raw SQL.
async fn name_and_email<C: Connection>(
    cx: &Cx,
    conn: &C,
    authors: &str,
    id: i64,
) -> (String, Option<String>) {
    let rows = expect_outcome(
        conn.query(
            cx,
            &format!("SELECT name, email FROM {authors} WHERE id = {id}"),
            &[],
        )
        .await,
        "read author",
    );
    (
        rows[0].get_as::<String>(0).unwrap(),
        rows[0].get_as::<Option<String>>(1).unwrap(),
    )
}

async fn count<C: Connection>(cx: &Cx, conn: &C, table: &str, label: &str) -> i64 {
    let rows = expect_outcome(
        conn.query(cx, &format!("SELECT COUNT(*) FROM {table}"), &[])
            .await,
        label,
    );
    rows[0].get_as::<i64>(0).expect("count")
}

struct SessionScenario;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cascade_parents")]
struct MappedCascadeParent {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    parent_no: i64,
    code: i64,
    #[sqlmodel(relationship(model = "CascadeByCode", local_keys = ["code"],
        remote_key = "owner_code", cascade_delete))]
    by_code: RelatedMany<CascadeByCode>,
    #[sqlmodel(relationship(model = "CodeProjection", local_keys = ["code"], remote_key = "owner_code"))]
    codes: RelatedMany<CodeProjection>,
    #[sqlmodel(relationship(model = "CascadeByTuple", local_keys = ["parent_no", "tenant"],
        remote_keys = ["ref_no", "ref_tenant"], cascade_delete, passive_deletes))]
    by_tuple: RelatedMany<CascadeByTuple>,
    #[sqlmodel(relationship(model = "CascadeByCode", many_to_many, local_keys = ["parent_no", "tenant"],
        link_table(table = "e2e_cascade_links", local_columns = ["ref_no", "ref_tenant"], remote_column = "child_id"),
        cascade_delete))]
    links: RelatedMany<CascadeByCode>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cascade_by_code")]
struct CascadeByCode {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_code: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cascade_by_tuple")]
struct CascadeByTuple {
    #[sqlmodel(primary_key)]
    id: i64,
    ref_no: i64,
    ref_tenant: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cascade_by_code")]
struct CodeProjection {
    owner_code: i64,
}

struct MappedCascades;

impl OwnedScenario for MappedCascades {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        if driver.dialect() == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await, d);
        }
        for sql in [
            "DROP TABLE IF EXISTS e2e_cascade_links",
            "DROP TABLE IF EXISTS e2e_cascade_by_tuple",
            "DROP TABLE IF EXISTS e2e_cascade_by_code",
            "DROP TABLE IF EXISTS e2e_cascade_parents",
            "CREATE TABLE e2e_cascade_parents (tenant BIGINT NOT NULL, parent_no BIGINT NOT NULL, code BIGINT NOT NULL UNIQUE, PRIMARY KEY(tenant, parent_no))",
            "CREATE TABLE e2e_cascade_by_tuple (id BIGINT PRIMARY KEY, ref_no BIGINT NOT NULL, ref_tenant BIGINT NOT NULL, FOREIGN KEY(ref_tenant, ref_no) REFERENCES e2e_cascade_parents(tenant, parent_no) ON DELETE CASCADE)",
            "CREATE TABLE e2e_cascade_by_code (id BIGINT PRIMARY KEY, owner_code BIGINT NOT NULL)",
            "CREATE TABLE e2e_cascade_links (ref_no BIGINT NOT NULL, ref_tenant BIGINT NOT NULL, child_id BIGINT NOT NULL)",
            "INSERT INTO e2e_cascade_parents VALUES (1,2,101),(2,1,202)",
            "INSERT INTO e2e_cascade_by_tuple VALUES (10,2,1),(20,1,2)",
            "INSERT INTO e2e_cascade_by_code VALUES (10,303),(20,202),(30,101)",
            "INSERT INTO e2e_cascade_links VALUES (2,1,10),(1,2,20)",
        ] {
            expect_outcome(conn.execute(cx, sql, &[]).await, d);
        }
        let mut session = Session::new(conn);
        let parent = expect_outcome(
            session
                .get_by_pk::<MappedCascadeParent>(cx, &[1_i64.into(), 2_i64.into()])
                .await,
            d,
        )
        .unwrap();
        let mirror = expect_outcome(
            session
                .get_by_pk::<MappedCascadeParent>(cx, &[2_i64.into(), 1_i64.into()])
                .await,
            d,
        )
        .unwrap();
        let mut absent = parent.clone();
        absent.tenant = 99;
        let mut parents = vec![parent.clone(), mirror, parent.clone(), absent];
        let loaded = expect_outcome(
            session
                .load_one_to_many(
                    cx,
                    &mut parents,
                    |p| &mut p.by_tuple,
                    |p| Value::Array(p.primary_key_value()),
                )
                .await,
            d,
        );
        assert_eq!(loaded, 3, "{d}: includes the duplicate parent");
        for (parent, expected) in parents.iter().zip([Some(10), Some(20), Some(10), None]) {
            assert_eq!(parent.by_tuple.fk_columns(), &["ref_no", "ref_tenant"]);
            assert_eq!(
                parent.by_tuple.parent_pk(),
                Some(&Value::Array(parent.primary_key_value()))
            );
            let children = parent.by_tuple.get().expect("loaded collection");
            assert_eq!(
                children.iter().map(|c| c.id).collect::<Vec<_>>(),
                expected.into_iter().collect::<Vec<_>>()
            );
        }
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut parents,
                        |p| &mut p.by_tuple,
                        |p| Value::Array(p.primary_key_value())
                    )
                    .await,
                d
            ),
            0
        );
        let alternate_count = expect_outcome(
            session
                .load_one_to_many(
                    cx,
                    &mut parents[..2],
                    |p| &mut p.by_code,
                    |p| Value::Array(p.primary_key_value()),
                )
                .await,
            d,
        );
        assert_eq!(alternate_count, 2, "{d}: match the parent's alternate code");
        assert_eq!(parents[0].by_code.get().unwrap()[0].id, 30);
        assert_eq!(parents[1].by_code.get().unwrap()[0].id, 20);
        let tracked = session.tracked_count();
        let projections = expect_outcome(
            session
                .load_one_to_many(
                    cx,
                    &mut parents[..2],
                    |p| &mut p.codes,
                    |p| Value::Array(p.primary_key_value()),
                )
                .await,
            d,
        );
        assert_eq!(projections, 2);
        assert_eq!(parents[0].codes.get().unwrap()[0].owner_code, 101);
        assert_eq!(parents[1].codes.get().unwrap()[0].owner_code, 202);
        assert_eq!(session.tracked_count(), tracked, "{d}: keyless projection");
        let mut moved = expect_outcome(session.get::<CascadeByTuple>(cx, 10_i64).await, d).unwrap();
        let survivor = expect_outcome(session.get::<CascadeByTuple>(cx, 20_i64).await, d).unwrap();
        // Read the owner's stored alternate key and save a pending move to
        // the surviving owner before the database evaluates its cascade.
        expect_outcome(
            session
                .connection()
                .execute(
                    cx,
                    "UPDATE e2e_cascade_parents SET code = 303 WHERE tenant = 1",
                    &[],
                )
                .await,
            d,
        );
        moved.ref_no = 1;
        moved.ref_tenant = 2;
        session.mark_dirty(&moved);
        session.delete(&parent);
        expect_outcome(session.flush(cx).await, d);
        assert!(
            session.contains(&moved),
            "{d}: retained the row moved to the surviving owner"
        );
        assert!(
            session.contains(&survivor),
            "{d}: retained the mirror tenant's child"
        );
        for (sql, expected) in [
            (
                "SELECT id FROM e2e_cascade_by_code ORDER BY id",
                vec![20, 30],
            ),
            (
                "SELECT id FROM e2e_cascade_by_tuple ORDER BY id",
                vec![10, 20],
            ),
            (
                "SELECT child_id FROM e2e_cascade_links ORDER BY child_id",
                vec![20],
            ),
            (
                "SELECT tenant FROM e2e_cascade_parents ORDER BY tenant",
                vec![2],
            ),
        ] {
            let rows = expect_outcome(session.connection().query(cx, sql, &[]).await, d);
            let ids: Vec<_> = rows
                .iter()
                .map(|row| row.get_as::<i64>(0).unwrap())
                .collect();
            assert_eq!(ids, expected, "{d}: {sql}");
        }
        let moved_row = expect_outcome(
            session
                .connection()
                .query(
                    cx,
                    "SELECT ref_tenant,ref_no FROM e2e_cascade_by_tuple WHERE id = 10",
                    &[],
                )
                .await,
            d,
        );
        assert_eq!(moved_row[0].get_as::<i64>(0).unwrap(), 2, "{d}");
        assert_eq!(moved_row[0].get_as::<i64>(1).unwrap(), 1, "{d}");
        expect_outcome(session.rollback(cx).await, d);
        for (table, expected) in [
            ("e2e_cascade_by_code", 3),
            ("e2e_cascade_by_tuple", 2),
            ("e2e_cascade_links", 2),
            ("e2e_cascade_parents", 2),
        ] {
            assert_eq!(
                count(cx, session.connection(), table, d).await,
                expected,
                "{d}: rollback {table}"
            );
        }
        let restored = expect_outcome(session.get::<CascadeByTuple>(cx, 10_i64).await, d).unwrap();
        assert_eq!(
            (restored.ref_tenant, restored.ref_no),
            (1, 2),
            "{d}: rollback restores the original owner"
        );
    }
}

static MAPPED_CASCADE_LIFECYCLE_EVENTS: Mutex<Vec<(i64, &'static str)>> = Mutex::new(Vec::new());

impl sqlmodel::ModelEvents for CascadeByCode {
    fn before_delete(&mut self) -> sqlmodel_core::Result<()> {
        MAPPED_CASCADE_LIFECYCLE_EVENTS
            .lock()
            .unwrap()
            .push((self.id, "before"));
        Ok(())
    }

    fn after_delete(&mut self) -> sqlmodel_core::Result<()> {
        MAPPED_CASCADE_LIFECYCLE_EVENTS
            .lock()
            .unwrap()
            .push((self.id, "after"));
        if self.id == 21 {
            return Err(sqlmodel_core::Error::Custom(
                "queued cascade child after_delete veto".into(),
            ));
        }
        Ok(())
    }
}

struct MappedCascadeLifecycle;

impl OwnedScenario for MappedCascadeLifecycle {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        if driver.dialect() == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await, d);
        }
        for sql in [
            "DROP TABLE IF EXISTS e2e_cascade_links",
            "DROP TABLE IF EXISTS e2e_cascade_by_tuple",
            "DROP TABLE IF EXISTS e2e_cascade_by_code",
            "DROP TABLE IF EXISTS e2e_cascade_parents",
            "CREATE TABLE e2e_cascade_parents (tenant BIGINT NOT NULL, parent_no BIGINT NOT NULL, code BIGINT NOT NULL UNIQUE, PRIMARY KEY(tenant, parent_no))",
            "CREATE TABLE e2e_cascade_by_tuple (id BIGINT PRIMARY KEY, ref_no BIGINT NOT NULL, ref_tenant BIGINT NOT NULL, FOREIGN KEY(ref_tenant, ref_no) REFERENCES e2e_cascade_parents(tenant, parent_no) ON DELETE CASCADE)",
            "CREATE TABLE e2e_cascade_by_code (id BIGINT PRIMARY KEY, owner_code BIGINT NOT NULL)",
            "CREATE TABLE e2e_cascade_links (ref_no BIGINT NOT NULL, ref_tenant BIGINT NOT NULL, child_id BIGINT NOT NULL)",
        ] {
            expect_outcome(conn.execute(cx, sql, &[]).await, d);
        }
        let mut session = Session::with_config(
            CapturingConnection::new(conn),
            sqlmodel::SessionConfig {
                auto_flush: false,
                expire_on_commit: false,
                ..Default::default()
            },
        );
        session.enable_model_events::<CascadeByCode>();
        for (queued_id, sibling_id, veto) in [(11_i64, 12_i64, false), (21_i64, 22_i64, true)] {
            expect_outcome(
                session
                    .connection()
                    .execute(cx, "INSERT INTO e2e_cascade_parents VALUES (1,1,101)", &[])
                    .await,
                d,
            );
            expect_outcome(
                session
                    .connection()
                    .execute(
                        cx,
                        &format!(
                            "INSERT INTO e2e_cascade_by_code VALUES ({queued_id},101),({sibling_id},101)"
                        ),
                        &[],
                    )
                    .await,
                d,
            );
            let parent = expect_outcome(
                session
                    .get_by_pk::<MappedCascadeParent>(cx, &[1_i64.into(), 1_i64.into()])
                    .await,
                d,
            )
            .unwrap();
            let child =
                expect_outcome(session.get::<CascadeByCode>(cx, queued_id).await, d).unwrap();
            let sibling =
                expect_outcome(session.get::<CascadeByCode>(cx, sibling_id).await, d).unwrap();
            assert!(session.contains(&sibling), "{d}: sibling is materialized");
            MAPPED_CASCADE_LIFECYCLE_EVENTS.lock().unwrap().clear();

            // The parent's ORM cascade erases both child rows before the
            // explicitly queued child reaches the ordinary DELETE loop.
            session.delete(&parent);
            session.delete(&child);
            let outcome = session.flush(cx).await;
            if veto {
                assert!(matches!(outcome, Outcome::Err(_)), "{d}");
            } else {
                expect_outcome(outcome, d);
            }
            let events = MAPPED_CASCADE_LIFECYCLE_EVENTS.lock().unwrap().clone();
            assert_eq!(
                events,
                [(queued_id, "before"), (queued_id, "after")],
                "{d}: explicit child gets one pair; unqueued sibling gets no callbacks"
            );
            assert_eq!(
                count(cx, session.connection(), "e2e_cascade_by_code", d).await,
                0,
                "{d}: after_delete follows actual cascade SQL"
            );
            if veto {
                assert!(
                    session.contains(&child),
                    "{d}: failed acknowledgement is retained"
                );
                assert!(session.contains(&sibling), "{d}: failure retires no prefix");
                let before = session.connection().statements().len();
                assert!(matches!(session.commit(cx).await, Outcome::Err(_)), "{d}");
                assert!(matches!(session.flush(cx).await, Outcome::Err(_)), "{d}");
                assert_eq!(session.connection().statements().len(), before, "{d}");
                expect_outcome(session.rollback(cx).await, d);
                let rows = expect_outcome(
                    session
                        .connection()
                        .query(
                            cx,
                            "SELECT id,owner_code FROM e2e_cascade_by_code ORDER BY id",
                            &[],
                        )
                        .await,
                    d,
                );
                let restored: Vec<_> = rows
                    .iter()
                    .map(|row| (row.get_as::<i64>(0).unwrap(), row.get_as::<i64>(1).unwrap()))
                    .collect();
                assert_eq!(restored, [(queued_id, 101), (sibling_id, 101)], "{d}");
                assert_eq!(
                    count(cx, session.connection(), "e2e_cascade_parents", d).await,
                    1,
                    "{d}: rollback restores the parent too"
                );
            } else {
                assert!(!session.contains(&child), "{d}");
                assert!(!session.contains(&sibling), "{d}");
                assert_eq!(
                    count(cx, session.connection(), "e2e_cascade_parents", d).await,
                    0,
                    "{d}"
                );
                expect_outcome(session.flush(cx).await, d);
                expect_outcome(session.commit(cx).await, d);
            }
            assert_eq!(
                *MAPPED_CASCADE_LIFECYCLE_EVENTS.lock().unwrap(),
                events,
                "{d}: retry/commit/rollback do not repeat acknowledged callbacks"
            );
        }
        for table in [
            "e2e_cascade_links",
            "e2e_cascade_by_tuple",
            "e2e_cascade_by_code",
            "e2e_cascade_parents",
        ] {
            expect_outcome(
                session
                    .connection()
                    .execute(cx, &format!("DROP TABLE {table}"), &[])
                    .await,
                d,
            );
        }
    }
}

#[test]
fn mapped_cascade_deletes_respect_the_database_relationship_on_every_available_driver() {
    let ran = run_owned_on_every_driver(&Cx::for_testing(), &MappedCascades);
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    // These scenarios intentionally reuse the mapped-cascade tables, so
    // invoke them sequentially inside the same native test.
    let events = run_owned_on_every_driver(&Cx::for_testing(), &MappedCascadeLifecycle);
    assert!(events.contains(&"c-sqlite(memory)"), "{events:?}");
    assert!(events.contains(&"frankensqlite"), "{events:?}");
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_joined_cascade_owners")]
struct JoinedCascadeOwner {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    owner_no: i64,
    #[sqlmodel(relationship(model = "JoinedCascadeMember",
        local_keys = ["owner_no", "tenant"],
        remote_keys = ["owner_no", "owner_tenant"], cascade_delete))]
    members: RelatedMany<JoinedCascadeMember>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_joined_cascade_bases", inheritance = "joined")]
struct JoinedCascadeBase {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    owner_tenant: i64,
    owner_no: i64,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_joined_cascade_members", inherits = "JoinedCascadeBase")]
struct JoinedCascadeMember {
    #[sqlmodel(parent)]
    base: JoinedCascadeBase,
    // Deliberately reverse the base's primary-key declaration order.
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(primary_key)]
    tenant: i64,
    detail: String,
}

struct JoinedCascades;

impl OwnedScenario for JoinedCascades {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        if driver.dialect() == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await, d);
        }
        for sql in [
            "DROP TABLE IF EXISTS e2e_joined_cascade_members",
            "DROP TABLE IF EXISTS e2e_joined_cascade_bases",
            "DROP TABLE IF EXISTS e2e_joined_cascade_owners",
            "CREATE TABLE e2e_joined_cascade_owners (tenant BIGINT NOT NULL, owner_no BIGINT NOT NULL, PRIMARY KEY(tenant, owner_no))",
            "CREATE TABLE e2e_joined_cascade_bases (tenant BIGINT NOT NULL, id BIGINT NOT NULL, owner_tenant BIGINT NOT NULL, owner_no BIGINT NOT NULL, label VARCHAR(100) NOT NULL, PRIMARY KEY(tenant,id), FOREIGN KEY(owner_tenant,owner_no) REFERENCES e2e_joined_cascade_owners(tenant,owner_no))",
            "CREATE TABLE e2e_joined_cascade_members (tenant BIGINT NOT NULL, id BIGINT NOT NULL, detail VARCHAR(100) NOT NULL, PRIMARY KEY(tenant,id), FOREIGN KEY(tenant,id) REFERENCES e2e_joined_cascade_bases(tenant,id))",
            "INSERT INTO e2e_joined_cascade_owners VALUES (1,2),(2,1)",
            "INSERT INTO e2e_joined_cascade_bases VALUES (1,10,1,2,'delete'),(1,11,1,2,'move'),(2,10,2,1,'other tenant')",
            "INSERT INTO e2e_joined_cascade_members VALUES (1,10,'first'),(1,11,'second'),(2,10,'survivor')",
        ] {
            expect_outcome(conn.execute(cx, sql, &[]).await, d);
        }
        let mut session = Session::new(conn);
        let owner = expect_outcome(
            session
                .get_by_pk::<JoinedCascadeOwner>(cx, &[1_i64.into(), 2_i64.into()])
                .await,
            d,
        )
        .unwrap();
        let deleted = expect_outcome(
            session
                .get_by_pk::<JoinedCascadeMember>(cx, &[10_i64.into(), 1_i64.into()])
                .await,
            d,
        )
        .unwrap();
        let deleted_base = expect_outcome(
            session
                .get_by_pk::<JoinedCascadeBase>(cx, &[1_i64.into(), 10_i64.into()])
                .await,
            d,
        )
        .unwrap();
        let survivor = expect_outcome(
            session
                .get_by_pk::<JoinedCascadeMember>(cx, &[10_i64.into(), 2_i64.into()])
                .await,
            d,
        )
        .unwrap();
        let mut moved = expect_outcome(
            session
                .get_by_pk::<JoinedCascadeBase>(cx, &[1_i64.into(), 11_i64.into()])
                .await,
            d,
        )
        .unwrap();
        moved.owner_tenant = 2;
        moved.owner_no = 1;
        session.mark_dirty(&moved);
        session.delete(&owner);
        expect_outcome(session.flush(cx).await, d);
        assert!(!session.contains(&deleted), "{d}: joined identity removed");
        assert!(!session.contains(&deleted_base), "{d}: base alias removed");
        assert!(
            session.contains(&survivor),
            "{d}: complete tuple isolates the other tenant"
        );
        assert!(
            session.contains(&moved),
            "{d}: base-only pending move survives"
        );
        for table in ["e2e_joined_cascade_bases", "e2e_joined_cascade_members"] {
            let rows = expect_outcome(
                session
                    .connection()
                    .query(
                        cx,
                        &format!("SELECT tenant,id FROM {table} ORDER BY tenant,id"),
                        &[],
                    )
                    .await,
                d,
            );
            let keys: Vec<_> = rows
                .iter()
                .map(|row| (row.get_as::<i64>(0).unwrap(), row.get_as::<i64>(1).unwrap()))
                .collect();
            assert_eq!(keys, vec![(1, 11), (2, 10)], "{d}: {table}");
        }
        let moved_row = expect_outcome(session.connection().query(cx,
            "SELECT owner_tenant,owner_no FROM e2e_joined_cascade_bases WHERE tenant = 1 AND id = 11",
            &[]).await, d);
        assert_eq!(moved_row[0].get_as::<i64>(0).unwrap(), 2, "{d}");
        assert_eq!(moved_row[0].get_as::<i64>(1).unwrap(), 1, "{d}");
        expect_outcome(session.rollback(cx).await, d);
        let restored = expect_outcome(
            session
                .get_by_pk::<JoinedCascadeMember>(cx, &[10_i64.into(), 1_i64.into()])
                .await,
            d,
        )
        .unwrap();
        assert_eq!(
            (restored.base.label.as_str(), restored.detail.as_str()),
            ("delete", "first"),
            "{d}"
        );
        let restored_move = expect_outcome(
            session
                .get_by_pk::<JoinedCascadeBase>(cx, &[1_i64.into(), 11_i64.into()])
                .await,
            d,
        )
        .unwrap();
        assert_eq!(
            (restored_move.owner_tenant, restored_move.owner_no),
            (1, 2),
            "{d}: rollback restores pending move"
        );

        // A fresh acknowledged delete removes both dependents and both bases;
        // the matching id in another tenant must remain durable.
        let owner = expect_outcome(
            session
                .get_by_pk::<JoinedCascadeOwner>(cx, &[1_i64.into(), 2_i64.into()])
                .await,
            d,
        )
        .unwrap();
        session.delete(&owner);
        expect_outcome(session.commit(cx).await, d);
        let connection = session.into_connection();
        for table in ["e2e_joined_cascade_bases", "e2e_joined_cascade_members"] {
            let rows = expect_outcome(
                connection
                    .query(cx, &format!("SELECT tenant,id FROM {table}"), &[])
                    .await,
                d,
            );
            assert_eq!(rows.len(), 1, "{d}: committed {table}");
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 2, "{d}");
            assert_eq!(rows[0].get_as::<i64>(1).unwrap(), 10, "{d}");
        }
    }
}

#[test]
fn joined_cascade_deletes_preserve_complete_models_and_moves_on_every_available_driver() {
    let ran = run_owned_on_every_driver(&Cx::for_testing(), &JoinedCascades);
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}

impl OwnedScenario for SessionScenario {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let authors = dialect.quote_identifier(<Author as Model>::TABLE_NAME);
        let books = dialect.quote_identifier(<Book as Model>::TABLE_NAME);
        // `Author.tags` cascades through the link table, so the session deletes
        // from it whenever an author is deleted; it must exist here too.
        let tags = dialect.quote_identifier(<Tag as Model>::TABLE_NAME);
        let links = dialect.quote_identifier(<AuthorTag as Model>::TABLE_NAME);

        for t in [&links, &books, &tags, &authors] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {t}"), &[])
                    .await,
                &format!("{d}: drop stale {t}"),
            );
        }
        if dialect == Dialect::Sqlite {
            expect_outcome(
                conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await,
                &format!("{d}: enable foreign keys"),
            );
        }
        for stmt in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<Author>()
            .create_table::<Tag>()
            .create_table::<Book>()
            .create_table::<AuthorTag>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &stmt, &[]).await,
                &format!("{d}: ddl `{stmt}`"),
            );
        }

        // Every statement the session sends is recorded, so the scenario can
        // assert the SQL shape (which columns an UPDATE sets), not only rows.
        let mut s = Session::new(CapturingConnection::new(conn));

        // add -> flush -> visible inside the transaction; commit -> persisted; expired after.
        let ann = Author::new(1, "Ann", None);
        let bob = Author::new(2, "Bob", Some("bob@example.com"));
        s.add(&ann);
        s.add(&bob);
        assert_eq!(s.object_state(&ann), Some(ObjectState::New), "{d}");
        assert_eq!(s.pending_new_count(), 2, "{d}");
        expect_outcome(s.flush(cx).await, &format!("{d}: flush inserts"));
        assert!(s.in_transaction(), "{d}: auto_begin opened a transaction");
        assert_eq!(s.pending_new_count(), 0, "{d}");
        assert_eq!(
            s.object_state(&ann),
            Some(ObjectState::Persistent),
            "{d}: flushed object is persistent"
        );
        assert_eq!(
            count(cx, s.connection(), &authors, "count after flush").await,
            2,
            "{d}: rows visible to the flushing connection"
        );
        expect_outcome(s.commit(cx).await, &format!("{d}: commit"));
        assert!(!s.in_transaction(), "{d}");
        assert_eq!(
            s.object_state(&ann),
            Some(ObjectState::Expired),
            "{d}: expire_on_commit"
        );
        assert_eq!(
            count(cx, s.connection(), &authors, "count after commit").await,
            2,
            "{d}"
        );

        // get() reloads an expired object from the database.
        let loaded: Author = expect_outcome(s.get(cx, 2i64).await, &format!("{d}: get 2"))
            .unwrap_or_else(|| panic!("{d}: author 2 missing"));
        assert_eq!(loaded.name, "Bob", "{d}");
        assert_eq!(loaded.email.as_deref(), Some("bob@example.com"), "{d}");

        // The documented get/edit/add/commit path must update both a loaded
        // row and an expired row without overwriting an unrelated column.
        let mut edited_ann = ann.clone();
        edited_ann.email = Some("ann@example.com".into());
        let mut edited_bob = loaded.clone();
        edited_bob.name = "Bobby".into();
        s.add_all([&edited_ann, &edited_bob]);
        assert_eq!(s.pending_dirty_count(), 2, "{d}: both edits queued");
        expect_outcome(s.commit(cx).await, &format!("{d}: commit re-added clones"));
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 1).await,
            ("Ann".into(), Some("ann@example.com".into())),
            "{d}"
        );
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 2).await,
            ("Bobby".into(), Some("bob@example.com".into())),
            "{d}"
        );

        // Retry an identical edit after two flushed versions are rolled back.
        // A raw read observes the stored value without refreshing the Session.
        for name in ["First tentative edit", "Final tentative edit"] {
            edited_bob.name = name.into();
            s.add(&edited_bob);
            expect_outcome(s.flush(cx).await, d);
        }
        expect_outcome(s.rollback(cx).await, d);
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 2).await.0,
            "Bobby",
            "{d}"
        );
        s.add(&edited_bob);
        expect_outcome(s.commit(cx).await, d);
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 2).await.0,
            "Final tentative edit",
            "{d}: identical rolled-back edit must reach the database"
        );

        // rollback discards a flushed-but-uncommitted insert.
        let cy = Author::new(3, "Cy", None);
        s.add(&cy);
        expect_outcome(s.flush(cx).await, &format!("{d}: flush cy"));
        assert_eq!(
            count(cx, s.connection(), &authors, "count with cy").await,
            3,
            "{d}"
        );
        expect_outcome(s.rollback(cx).await, &format!("{d}: rollback"));
        assert_eq!(
            count(cx, s.connection(), &authors, "count after rollback").await,
            2,
            "{d}: rollback removed the flushed row"
        );

        // Dirty tracking: only the changed column is written.
        let mut bob2 = loaded.clone();
        bob2.name = "Robert".into();
        s.connection().clear();
        s.mark_dirty(&bob2);
        assert!(s.is_modified(&bob2), "{d}: mark_dirty records a change");
        let changed = s.modified_attributes(&bob2);
        assert!(
            changed.iter().any(|c| c.contains("name")),
            "{d}: modified attributes {changed:?} must name `name`"
        );
        expect_outcome(s.commit(cx).await, &format!("{d}: commit update"));
        let updates: Vec<String> = s
            .connection()
            .statements()
            .into_iter()
            .filter(|(sql, _)| sql.starts_with("UPDATE"))
            .map(|(sql, _)| sql)
            .collect();
        assert_eq!(updates.len(), 1, "{d}: exactly one UPDATE: {updates:?}");
        assert!(
            updates[0].contains(&format!("SET {} = ", dialect.quote_identifier("name")))
                && !updates[0].contains(&dialect.quote_identifier("email")),
            "{d}: the UPDATE must set only the changed column: {}",
            updates[0]
        );
        let row = expect_outcome(
            s.connection()
                .query(
                    cx,
                    &format!("SELECT name, email FROM {authors} WHERE id = 2"),
                    &[],
                )
                .await,
            &format!("{d}: read bob"),
        );
        assert_eq!(
            row[0].get_as::<String>(0).unwrap(),
            "Robert",
            "{d}: update written"
        );
        assert_eq!(
            row[0].get_as::<Option<String>>(1).unwrap().as_deref(),
            Some("bob@example.com"),
            "{d}: untouched column kept"
        );

        // Another write can already have applied the queued value. MySQL then
        // reports zero changed rows, while the complete tracked identity still
        // exists. Verification must accept that row and keep rollback ownership.
        expect_outcome(s.begin(cx).await, "begin already-applied update");
        let mut already_applied = bob2.clone();
        already_applied.name = "already applied".into();
        expect_outcome(
            s.connection()
                .execute(
                    cx,
                    &format!(
                        "UPDATE {authors} SET {} = {} WHERE {} = {}",
                        dialect.quote_identifier("name"),
                        dialect.placeholder(1),
                        dialect.quote_identifier("id"),
                        dialect.placeholder(2),
                    ),
                    &[
                        already_applied.name.clone().into(),
                        already_applied.id.into(),
                    ],
                )
                .await,
            "store queued value before tracked update",
        );
        s.mark_dirty(&already_applied);
        assert_eq!(s.pending_dirty_count(), 1, "{d}");
        expect_outcome(s.flush(cx).await, "verify already-applied tracked update");
        assert_eq!(s.pending_dirty_count(), 0, "{d}");
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 2).await.0,
            "already applied",
            "{d}: surviving identity accepts an unchanged-row acknowledgement"
        );
        expect_outcome(s.rollback(cx).await, "rollback already-applied update");
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 2).await.0,
            "Robert",
            "{d}: verification must not commit its caller's transaction"
        );

        // Reading a row queued for deletion must not silently cancel the
        // DELETE. Rollback restores lookup, then every read path preserves a
        // second deletion until commit.
        s.delete(&ann);
        assert!(
            expect_outcome(
                s.get::<Author>(cx, ann.id).await,
                &format!("{d}: deleted get")
            )
            .is_none(),
            "{d}: pending deletion is hidden from session reads"
        );
        expect_outcome(
            s.rollback(cx).await,
            &format!("{d}: rollback pending delete"),
        );
        assert!(
            expect_outcome(
                s.get::<Author>(cx, ann.id).await,
                &format!("{d}: restored get")
            )
            .is_some(),
            "{d}: rollback restores lookup"
        );
        s.delete(&ann);
        s.connection().clear();
        assert!(expect_outcome(s.get::<Author>(cx, ann.id).await, "deleted get").is_none());
        assert!(
            expect_outcome(
                s.get_by_pk::<Author>(cx, &[Value::BigInt(ann.id)]).await,
                "deleted get_by_pk",
            )
            .is_none()
        );
        assert!(
            expect_outcome(
                s.get_with_options::<Author>(
                    cx,
                    &[Value::BigInt(ann.id)],
                    &sqlmodel_session::GetOptions::new().with_for_update(true),
                )
                .await,
                "deleted locking get",
            )
            .is_none()
        );
        assert!(matches!(s.refresh(cx, &ann).await, Outcome::Err(_)), "{d}");
        assert_eq!(s.object_state(&ann), Some(ObjectState::Deleted), "{d}");
        assert_eq!(s.pending_delete_count(), 1, "{d}");
        assert!(
            s.connection().statements().is_empty(),
            "{d}: pending-deletion reads do not fetch or reattach the database row"
        );
        assert!(matches!(
            s.get::<AuthorTag>(cx, 1_i64).await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            s.get_by_pk::<AuthorTag>(cx, &[Value::BigInt(1), Value::Null])
                .await,
            Outcome::Err(_)
        ));

        let mut revised = bob2.clone();
        revised.email = Some("robert@example.com".into());
        s.add(&revised);
        s.expire(&revised, None);
        assert!(s.is_modified(&revised), "{d}: expiration retains edits");
        let candidates = [book(100, 1, "A", "a"), book(101, 2, "B", "b")];
        let loaded = expect_outcome(s.load_many(cx, &candidates, |b| &b.author).await, d);
        assert_eq!(loaded, 1, "{d}: omit the author pending deletion");
        assert!(candidates[0].author.get().is_none());
        assert_eq!(
            candidates[1].author.get().unwrap().email.as_deref(),
            Some("robert@example.com"),
            "{d}: resolve the locally edited author"
        );
        expect_outcome(s.commit(cx).await, &format!("{d}: commit delete"));
        assert_eq!(
            count(cx, s.connection(), &authors, "count after delete").await,
            1,
            "{d}"
        );

        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 2)
                .await
                .1
                .as_deref(),
            Some("robert@example.com"),
            "{d}: the batch read retained the pending UPDATE"
        );

        // A constraint violation surfaces as an error and the session stays usable.
        s.add(&book(1, 2, "First", "isbn-1"));
        s.add(&book(2, 2, "Second", "isbn-1"));
        match s.flush(cx).await {
            Outcome::Err(e) => eprintln!("{d}: unique violation surfaced as: {e}"),
            other => panic!("{d}: duplicate isbn must fail the flush, got {other:?}"),
        }
        expect_outcome(
            s.rollback(cx).await,
            &format!("{d}: rollback after violation"),
        );
        s.add(&book(3, 2, "Third", "isbn-3"));
        expect_outcome(s.commit(cx).await, &format!("{d}: commit after violation"));
        assert_eq!(
            count(cx, s.connection(), &books, "books after recovery").await,
            1,
            "{d}: only the valid book exists"
        );

        // One-to-many loading through the session.
        s.add(&book(4, 2, "Fourth", "isbn-4"));
        expect_outcome(s.commit(cx).await, &format!("{d}: commit fourth book"));
        let fetched = expect_outcome(
            select!(Author)
                .filter(Expr::col("id").eq(2_i64))
                .one(cx, s.connection())
                .await,
            d,
        );
        assert!(
            !fetched.books.is_loaded(),
            "{d}: collection starts unloaded"
        );
        assert_eq!(fetched.tags.link_table(), Some(&AUTHOR_TAGS));
        let mut parents = vec![fetched];
        let loaded_children = expect_outcome(
            s.load_one_to_many(cx, &mut parents, |a| &mut a.books, |a| Value::from(a.id))
                .await,
            &format!("{d}: load_one_to_many"),
        );
        let titles: Vec<&str> = parents[0]
            .books
            .get()
            .unwrap_or(&[])
            .iter()
            .map(|b| b.title.as_str())
            .collect();
        assert_eq!(loaded_children, 2, "{d}: two children loaded");
        assert!(parents[0].books.is_loaded(), "{d}");
        assert!(
            titles.contains(&"Third") && titles.contains(&"Fourth"),
            "{d}: children {titles:?}"
        );

        // Database-side cascade: deleting the author removes the books.
        s.delete(&bob2);
        expect_outcome(s.commit(cx).await, &format!("{d}: commit delete author"));
        assert_eq!(
            count(cx, s.connection(), &authors, "authors after cascade").await,
            0,
            "{d}"
        );
        assert_eq!(
            count(cx, s.connection(), &books, "books after cascade").await,
            0,
            "{d}: ON DELETE CASCADE removed the books"
        );

        // A cancelled Cx makes flush return Cancelled and leaves the database unchanged.
        let cancelled = Cx::for_testing();
        cancelled.cancel_with(CancelKind::User, Some("e2e session"));
        s.add(&Author::new(9, "Never", None));
        match s.flush(&cancelled).await {
            Outcome::Cancelled(_) => {}
            other => panic!("{d}: flush with a cancelled Cx must be Cancelled, got {other:?}"),
        }
        if s.in_transaction() {
            expect_outcome(s.rollback(cx).await, &format!("{d}: rollback after cancel"));
        }
        assert_eq!(
            count(
                cx,
                s.connection(),
                &authors,
                "authors after cancelled flush"
            )
            .await,
            0,
            "{d}: cancelled flush wrote nothing"
        );

        for t in [&links, &books, &tags, &authors] {
            expect_outcome(
                s.connection()
                    .execute(cx, &format!("DROP TABLE {t}"), &[])
                    .await,
                &format!("{d}: drop {t}"),
            );
        }
    }
}

/// Bulk methods must share the Session transaction across chunks and rows.
struct BulkTransactions;

impl OwnedScenario for BulkTransactions {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        fresh_tables(cx, &conn, driver).await;
        let authors_table = dialect.quote_identifier(<Author as Model>::TABLE_NAME);
        let tags_table = dialect.quote_identifier(<Tag as Model>::TABLE_NAME);
        let mut s = Session::new(conn);
        let authors = [Author::new(1, "Ann", None), Author::new(2, "Bob", None)];

        assert_eq!(
            expect_outcome(
                s.bulk_insert_with_batch_size(cx, &authors, 1).await,
                "bulk insert"
            ),
            2,
            "{d}"
        );
        assert!(
            s.in_transaction(),
            "{d}: chunked inserts must remain uncommitted"
        );
        assert_eq!(
            count(cx, s.connection(), &authors_table, "inserted authors").await,
            2
        );
        expect_outcome(s.rollback(cx).await, "rollback whole bulk insert");
        assert_eq!(
            count(
                cx,
                s.connection(),
                &authors_table,
                "authors after bulk rollback"
            )
            .await,
            0,
            "{d}: rollback must remove every chunk"
        );
        expect_outcome(
            s.bulk_insert(cx, &authors).await,
            "seed authors with bulk insert",
        );
        expect_outcome(s.commit(cx).await, "commit author seed");

        // The first chunk succeeds before the second conflicts with an existing
        // primary key. Neither that prefix nor a retry may become durable.
        let conflict = [
            Author::new(3, "prefix", None),
            Author::new(2, "duplicate", None),
        ];
        let outcome = s.bulk_insert_with_batch_size(cx, &conflict, 1).await;
        assert!(
            matches!(outcome, Outcome::Err(_)),
            "{d}: duplicate key must fail"
        );
        assert!(
            matches!(s.commit(cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == TransactionErrorKind::RollbackRequired),
            "{d}: partial bulk insert cannot commit"
        );
        expect_outcome(s.rollback(cx).await, "rollback failed bulk insert");
        assert_eq!(
            count(
                cx,
                s.connection(),
                &authors_table,
                "authors after failed bulk insert"
            )
            .await,
            2,
            "{d}: the successful prefix must be rolled back"
        );

        let books = [
            book(1, 1, "First", "isbn-1"),
            book(2, 2, "Second", "isbn-2"),
        ];
        expect_outcome(s.bulk_insert(cx, &books).await, "seed books");
        expect_outcome(s.commit(cx).await, "commit books");
        let conflicting_updates = [
            book(1, 1, "uncommitted first", "same-isbn"),
            book(2, 2, "uncommitted second", "same-isbn"),
        ];
        assert!(
            matches!(
                s.bulk_update(cx, &conflicting_updates).await,
                Outcome::Err(_)
            ),
            "{d}: the second UPDATE must fail its unique constraint"
        );
        expect_outcome(s.rollback(cx).await, "rollback failed bulk update");
        let restored = expect_outcome(
            select!(Book)
                .order_by(Expr::col("id").asc())
                .all(cx, s.connection())
                .await,
            "books after bulk rollback",
        );
        assert_eq!(
            restored
                .iter()
                .map(|row| (row.title.as_str(), row.isbn.as_str()))
                .collect::<Vec<_>>(),
            [("First", "isbn-1"), ("Second", "isbn-2")],
            "{d}: a later failed UPDATE must not leave an autocommitted prefix"
        );

        // Joining an existing transaction must not acquire a nested typed
        // transaction or commit unrelated work owned by the caller.
        expect_outcome(s.begin(cx).await, "explicit session BEGIN");
        expect_outcome(
            insert!(&Tag::new(9, "also uncommitted"))
                .execute(cx, s.connection())
                .await,
            "write before bulk methods",
        );
        let extra = [
            Author::new(3, "third", None),
            Author::new(4, "fourth", None),
        ];
        expect_outcome(
            s.bulk_insert_with_batch_size(cx, &extra, 1).await,
            "bulk into active transaction",
        );
        let changed = [
            book(1, 1, "Changed", "isbn-1"),
            book(2, 2, "Changed too", "isbn-2"),
        ];
        expect_outcome(
            s.bulk_update(cx, &changed).await,
            "updates in active transaction",
        );
        expect_outcome(s.rollback(cx).await, "rollback caller-owned transaction");
        assert_eq!(
            count(
                cx,
                s.connection(),
                &authors_table,
                "authors after outer rollback"
            )
            .await,
            2
        );
        assert_eq!(
            count(cx, s.connection(), &tags_table, "tags after outer rollback").await,
            0
        );
        let restored = expect_outcome(
            select!(Book)
                .order_by(Expr::col("id").asc())
                .all(cx, s.connection())
                .await,
            "books after outer rollback",
        );
        assert_eq!(
            restored
                .iter()
                .map(|row| row.title.as_str())
                .collect::<Vec<_>>(),
            ["First", "Second"],
            "{d}: bulk methods must leave an existing transaction under caller control"
        );

        let generated = dialect.quote_identifier(<GeneratedRecord as Model>::TABLE_NAME);
        expect_outcome(
            s.connection()
                .execute(cx, &format!("DROP TABLE IF EXISTS {generated}"), &[])
                .await,
            "drop stale generated bulk table",
        );
        for statement in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<GeneratedRecord>()
            .build()
        {
            expect_outcome(
                s.connection().execute(cx, &statement, &[]).await,
                "create generated bulk table",
            );
        }
        let mut explicit = GeneratedRecord::new("explicit identity");
        explicit.id = Some(100);
        let mixed = [explicit, GeneratedRecord::new("generated identity")];
        expect_outcome(s.begin(cx).await, "BEGIN before mixed bulk shapes");
        assert_eq!(
            expect_outcome(s.bulk_insert(cx, &mixed).await, "mixed bulk shapes"),
            2
        );
        expect_outcome(s.rollback(cx).await, "rollback mixed bulk shapes");
        assert_eq!(
            count(
                cx,
                s.connection(),
                &generated,
                "generated rows after rollback"
            )
            .await,
            0,
            "{d}: both generated-key shapes share the existing session transaction"
        );

        // Joined inheritance expands one model into parent and child writes.
        // Generated IDs, every chunk, and both sides of an UPDATE must remain
        // in the same transaction owned by the Session.
        let parents = dialect.quote_identifier(<BulkParent as Model>::TABLE_NAME);
        let children = dialect.quote_identifier(<BulkChild as Model>::TABLE_NAME);
        for table in [&children, &parents] {
            expect_outcome(
                s.connection()
                    .execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                "drop stale joined bulk table",
            );
        }
        for statement in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<BulkParent>()
            .create_table::<BulkChild>()
            .build()
        {
            expect_outcome(
                s.connection().execute(cx, &statement, &[]).await,
                "create joined bulk tables",
            );
        }
        let joined = [
            BulkChild::new(None, "first", "one"),
            BulkChild::new(Some(99), "second", "two"),
        ];
        expect_outcome(s.begin(cx).await, "BEGIN before joined bulk insert");
        assert_eq!(
            expect_outcome(
                s.bulk_insert_with_batch_size(cx, &joined, 1).await,
                "joined bulk insert in caller transaction",
            ),
            2,
            "{d}: joined models must not silently become an empty SQL batch"
        );
        assert!(
            s.in_transaction(),
            "{d}: joined bulk insert must not commit"
        );
        assert_eq!(
            count(cx, s.connection(), &parents, "joined parents").await,
            2
        );
        assert_eq!(
            count(cx, s.connection(), &children, "joined children").await,
            2
        );
        expect_outcome(s.rollback(cx).await, "rollback joined bulk insert");
        assert_eq!(
            count(cx, s.connection(), &parents, "rolled back parents").await,
            0
        );
        assert_eq!(
            count(cx, s.connection(), &children, "rolled back children").await,
            0
        );

        expect_outcome(s.bulk_insert(cx, &joined).await, "seed joined bulk rows");
        expect_outcome(s.commit(cx).await, "commit joined bulk seed");
        let joined_sql = format!(
            "SELECT p.id, p.name, c.detail FROM {parents} p \
             JOIN {children} c ON p.id = c.id ORDER BY p.name"
        );
        let seeded = expect_outcome(
            s.connection().query(cx, &joined_sql, &[]).await,
            "read joined bulk seed",
        );
        assert_eq!(
            seeded.len(),
            2,
            "{d}: generated parent IDs must reach child rows"
        );
        let first_id = seeded[0].get_as::<i64>(0).expect("first joined id");
        let second_id = seeded[1].get_as::<i64>(0).expect("second joined id");
        assert_eq!(second_id, 99, "{d}");
        let joined_updates = [
            BulkChild::new(Some(first_id), "changed first", "changed one"),
            BulkChild::new(Some(second_id), "changed second", "changed two"),
        ];
        assert_eq!(
            expect_outcome(
                s.bulk_update(cx, &joined_updates).await,
                "joined bulk updates"
            ),
            4,
            "{d}: update counts include parent and child rows"
        );
        let updated = expect_outcome(
            s.connection().query(cx, &joined_sql, &[]).await,
            "read updated parent and child values",
        );
        assert_eq!(
            updated[0].get_as::<String>(1).expect("parent name"),
            "changed first"
        );
        assert_eq!(
            updated[0].get_as::<String>(2).expect("child detail"),
            "changed one"
        );
        expect_outcome(s.rollback(cx).await, "rollback joined bulk update");
        let restored = expect_outcome(
            s.connection().query(cx, &joined_sql, &[]).await,
            "read restored parent and child values",
        );
        assert_eq!(
            restored[0].get_as::<String>(1).expect("parent name"),
            "first"
        );
        assert_eq!(
            restored[0].get_as::<String>(2).expect("child detail"),
            "one"
        );

        // A later child constraint failure must roll back earlier children and
        // the new parent inserted immediately before the failing child.
        let joined_conflict = [
            BulkChild::new(Some(200), "prefix parent", "prefix child"),
            BulkChild::new(Some(201), "would be orphan", "two"),
        ];
        assert!(
            matches!(
                s.bulk_insert_with_batch_size(cx, &joined_conflict, 1).await,
                Outcome::Err(_)
            ),
            "{d}: conflicting joined child must fail"
        );
        assert!(
            matches!(s.commit(cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == TransactionErrorKind::RollbackRequired),
            "{d}: a failed joined bulk insert cannot commit its parents"
        );
        expect_outcome(s.rollback(cx).await, "rollback joined child failure");
        assert_eq!(
            count(cx, s.connection(), &parents, "parents after child failure").await,
            2
        );
        assert_eq!(
            count(
                cx,
                s.connection(),
                &children,
                "children after child failure"
            )
            .await,
            2
        );

        let joined_conflicting_updates = [
            BulkChild::new(Some(first_id), "uncommitted first", "collision"),
            BulkChild::new(Some(second_id), "uncommitted second", "collision"),
        ];
        assert!(
            matches!(
                s.bulk_update(cx, &joined_conflicting_updates).await,
                Outcome::Err(_)
            ),
            "{d}: later joined child UPDATE must fail"
        );
        expect_outcome(s.rollback(cx).await, "rollback failed joined bulk update");
        let restored = expect_outcome(
            s.connection().query(cx, &joined_sql, &[]).await,
            "joined rows after failed update rollback",
        );
        assert_eq!(
            restored
                .iter()
                .map(|row| (
                    row.get_as::<String>(1).expect("parent name"),
                    row.get_as::<String>(2).expect("child detail"),
                ))
                .collect::<Vec<_>>(),
            [
                ("first".to_string(), "one".to_string()),
                ("second".to_string(), "two".to_string())
            ],
            "{d}: both parent and child UPDATE prefixes must be rolled back"
        );
    }
}

/// Relationships, lifecycle events, `merge`, and session-side cascades on a
/// real database. The link table has plain foreign keys, so deleting an author
/// succeeds only if the session removes that author's link rows first.
struct Relations;

impl OwnedScenario for Relations {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let authors = dialect.quote_identifier(<Author as Model>::TABLE_NAME);
        let books = dialect.quote_identifier(<Book as Model>::TABLE_NAME);
        let tags = dialect.quote_identifier(<Tag as Model>::TABLE_NAME);
        let links = dialect.quote_identifier(<AuthorTag as Model>::TABLE_NAME);

        for t in [&links, &books, &tags, &authors] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {t}"), &[])
                    .await,
                &format!("{d}: drop stale {t}"),
            );
        }
        if dialect == Dialect::Sqlite {
            expect_outcome(
                conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await,
                &format!("{d}: enable foreign keys"),
            );
        }
        for stmt in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<Author>()
            .create_table::<Tag>()
            .create_table::<Book>()
            .create_table::<AuthorTag>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &stmt, &[]).await,
                &format!("{d}: ddl `{stmt}`"),
            );
        }

        let mut s = Session::new(conn);

        // Lifecycle events, recorded in the order they fire.
        let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let hook = |name: &'static str| {
            let log = Arc::clone(&log);
            move || -> sqlmodel_core::Result<()> {
                log.lock().unwrap().push(name);
                Ok(())
            }
        };
        s.on_before_flush(hook("before_flush"));
        s.on_after_flush(hook("after_flush"));
        s.on_before_commit(hook("before_commit"));
        s.on_after_commit(hook("after_commit"));
        s.on_after_rollback(hook("after_rollback"));
        let take_events = || {
            let mut guard = log.lock().unwrap();
            std::mem::take(&mut *guard)
        };

        let mut ann = Author::new(1, "Ann", None);
        let mut bob = Author::new(2, "Bob", None);
        let mut rust = Tag::new(1, "rust");
        let mut sql = Tag::new(2, "sql");
        let orm = Tag::new(3, "orm");
        s.add(&ann);
        s.add(&bob);
        s.add(&rust);
        s.add(&sql);
        s.add(&orm);
        expect_outcome(s.commit(cx).await, &format!("{d}: commit seed rows"));
        assert_eq!(
            take_events(),
            [
                "before_flush",
                "after_flush",
                "before_commit",
                "after_commit"
            ],
            "{d}: commit flushes first and fires every event once, in order"
        );

        // A relationship batch must not autocommit a successful prefix or
        // consume the caller's pending work when a later link fails. Seed one
        // conflicting link so the first INSERT succeeds and the second fails.
        expect_outcome(
            insert!(&AuthorTag {
                author_id: 1,
                tag_id: 1
            })
            .execute(cx, s.connection())
            .await,
            &format!("{d}: seed conflicting relationship"),
        );
        ann.tags.link(&sql);
        ann.tags.link(&rust);
        ann.tags.unlink(&orm);
        let failed = s
            .flush_related_many(
                cx,
                std::slice::from_mut(&mut ann),
                |a| &mut a.tags,
                |a| Value::from(a.id),
                &AUTHOR_TAGS,
            )
            .await;
        assert!(
            matches!(failed, Outcome::Err(_)),
            "{d}: duplicate link must fail"
        );
        assert!(
            s.in_transaction(),
            "{d}: relationship writes need rollback ownership"
        );
        assert_eq!(
            ann.tags.pending_links().len(),
            2,
            "{d}: retain the complete link batch"
        );
        assert_eq!(
            ann.tags.pending_unlinks().len(),
            1,
            "{d}: retain the unsent unlink"
        );
        assert!(
            matches!(s.commit(cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == TransactionErrorKind::RollbackRequired),
            "{d}: do not commit or replay a partial relationship batch"
        );
        expect_outcome(
            s.rollback(cx).await,
            &format!("{d}: rollback partial links"),
        );
        assert_eq!(
            count(cx, s.connection(), &links, "links after partial rollback").await,
            1,
            "{d}: only the preexisting link survives rollback"
        );
        expect_outcome(
            s.connection()
                .execute(cx, &format!("DELETE FROM {links}"), &[])
                .await,
            &format!("{d}: remove the conflicting link before retry"),
        );
        assert_eq!(
            expect_outcome(
                s.flush_related_many(
                    cx,
                    std::slice::from_mut(&mut ann),
                    |a| &mut a.tags,
                    |a| Value::from(a.id),
                    &AUTHOR_TAGS,
                )
                .await,
                &format!("{d}: retry retained relationship batch"),
            ),
            3
        );
        assert!(
            !ann.tags.has_pending_ops(),
            "{d}: acknowledge the complete batch"
        );
        assert_eq!(
            count(cx, s.connection(), &links, "retried links").await,
            2,
            "{d}"
        );
        expect_outcome(
            s.rollback(cx).await,
            &format!("{d}: rollback successful link flush"),
        );
        assert_eq!(
            count(
                cx,
                s.connection(),
                &links,
                "links after successful flush rollback"
            )
            .await,
            0,
            "{d}: even a successful relationship flush remains uncommitted"
        );

        // Many-to-many: relate in memory, persist the link rows explicitly.
        s.relate_many_to_many(&mut ann, |a| &mut a.tags, &mut rust, |t| &mut t.authors);
        s.relate_many_to_many(&mut ann, |a| &mut a.tags, &mut sql, |t| &mut t.authors);
        s.relate_many_to_many(&mut bob, |a| &mut a.tags, &mut rust, |t| &mut t.authors);
        let linked = expect_outcome(
            s.flush_related_many(
                cx,
                std::slice::from_mut(&mut ann),
                |a| &mut a.tags,
                |a| Value::from(a.id),
                &AUTHOR_TAGS,
            )
            .await,
            &format!("{d}: flush ann's links"),
        );
        assert_eq!(linked, 2, "{d}: two link rows for ann");
        let linked = expect_outcome(
            s.flush_related_many(
                cx,
                std::slice::from_mut(&mut bob),
                |a| &mut a.tags,
                |a| Value::from(a.id),
                &AUTHOR_TAGS,
            )
            .await,
            &format!("{d}: flush bob's links"),
        );
        assert_eq!(linked, 1, "{d}");
        assert_eq!(count(cx, s.connection(), &links, "links").await, 3, "{d}");

        // Load the many-to-many collection back through the link table.
        let mut fresh = vec![Author::new(1, "Ann", None), Author::new(2, "Bob", None)];
        let loaded = expect_outcome(
            s.load_many_to_many_pk(
                cx,
                &mut fresh,
                |a| &mut a.tags,
                |a| vec![Value::from(a.id)],
                &AUTHOR_TAGS,
            )
            .await,
            &format!("{d}: load_many_to_many"),
        );
        assert_eq!(loaded, 3, "{d}: three links resolved");
        let labels = |a: &Author| {
            let mut v: Vec<String> = a
                .tags
                .get()
                .unwrap_or(&[])
                .iter()
                .map(|t| t.label.clone())
                .collect();
            v.sort();
            v
        };
        assert_eq!(labels(&fresh[0]), ["rust", "sql"], "{d}: ann's tags");
        assert_eq!(labels(&fresh[1]), ["rust"], "{d}: bob's tags");

        // Many-to-one through `Lazy`: one query resolves every book's author.
        s.add(&book(1, 1, "Ann's book", "isbn-a"));
        s.add(&book(2, 2, "Bob's book", "isbn-b"));
        expect_outcome(s.commit(cx).await, &format!("{d}: commit books"));
        let library = vec![
            book(1, 1, "Ann's book", "isbn-a"),
            book(2, 2, "Bob's book", "isbn-b"),
        ];
        let loaded = expect_outcome(
            s.load_many(cx, &library, |b| &b.author).await,
            &format!("{d}: load_many"),
        );
        assert_eq!(loaded, 2, "{d}: two authors resolved");
        assert_eq!(
            library[0].author.get().map(|a| a.name.as_str()),
            Some("Ann"),
            "{d}: lazy author of book 1"
        );
        assert_eq!(
            library[1].author.get().map(|a| a.name.as_str()),
            Some("Bob"),
            "{d}: lazy author of book 2"
        );

        // Unrelate removes exactly one link row.
        s.unrelate_many_to_many(&mut fresh[0], |a| &mut a.tags, &mut sql, |t| &mut t.authors);
        let unlinked = expect_outcome(
            s.flush_related_many(
                cx,
                &mut fresh,
                |a| &mut a.tags,
                |a| Value::from(a.id),
                &AUTHOR_TAGS,
            )
            .await,
            &format!("{d}: flush unlink"),
        );
        assert_eq!(unlinked, 1, "{d}");
        assert_eq!(
            count(cx, s.connection(), &links, "links after unlink").await,
            2,
            "{d}"
        );

        assert!(
            !fresh[0].tags.is_loaded(),
            "{d}: flushed membership must be reloaded"
        );
        assert!(
            fresh[1].tags.is_loaded(),
            "{d}: untouched membership stays loaded"
        );
        let resolved = expect_outcome(
            s.load_many_to_many(
                cx,
                &mut fresh,
                |a| &mut a.tags,
                |a| Value::from(a.id),
                &AUTHOR_TAGS,
            )
            .await,
            &format!("{d}: reload after unlink"),
        );
        assert_eq!(resolved, 1, "{d}: only Ann's remaining tag was loaded");
        assert_eq!(labels(&fresh[0]), ["rust"]);
        assert_eq!(labels(&fresh[1]), ["rust"]);
        let resolved = expect_outcome(
            s.load_many_to_many(
                cx,
                &mut fresh,
                |a| &mut a.tags,
                |a| Value::from(a.id),
                &AUTHOR_TAGS,
            )
            .await,
            &format!("{d}: repeat collection load"),
        );
        assert_eq!(resolved, 0, "{d}: both collections are cached");

        // Bob already has the link. Executing the INSERT before the DELETE would
        // violate its unique key or remove the relationship at the end of the batch.
        fresh[1].tags.unlink(&rust);
        fresh[1].tags.link(&rust);
        let changed = expect_outcome(
            s.flush_related_many(
                cx,
                &mut fresh,
                |a| &mut a.tags,
                |a| Value::from(a.id),
                &AUTHOR_TAGS,
            )
            .await,
            &format!("{d}: unlink then relink"),
        );
        assert_eq!(changed, 2);
        assert_eq!(
            count(cx, s.connection(), &links, "links after relink").await,
            2
        );
        let loaded = expect_outcome(
            s.load_many_to_many(
                cx,
                &mut fresh,
                |a| &mut a.tags,
                |a| Value::from(a.id),
                &AUTHOR_TAGS,
            )
            .await,
            &format!("{d}: verify relink"),
        );
        assert_eq!(loaded, 1);
        assert_eq!(labels(&fresh[1]), ["rust"]);

        // merge: a detached instance's state reaches the database on commit.
        let merged: Tag = expect_outcome(
            s.merge(cx, Tag::new(3, "object mapping"), true).await,
            &format!("{d}: merge"),
        );
        assert_eq!(
            merged.label, "object mapping",
            "{d}: merge returns the attached state"
        );
        expect_outcome(s.commit(cx).await, &format!("{d}: commit merge"));
        let rows = expect_outcome(
            s.connection()
                .query(
                    cx,
                    &format!(
                        "SELECT {} FROM {tags} WHERE {} = {}",
                        dialect.quote_identifier("label"),
                        dialect.quote_identifier("id"),
                        dialect.placeholder(1)
                    ),
                    &[Value::from(3i64)],
                )
                .await,
            &format!("{d}: read merged tag"),
        );
        assert_eq!(
            rows[0].get_as::<String>(0).unwrap(),
            "object mapping",
            "{d}: merged change persisted"
        );

        // Rollback fires its event and discards the flushed insert.
        take_events();
        s.add(&Tag::new(4, "temporary"));
        expect_outcome(s.flush(cx).await, &format!("{d}: flush temporary"));
        expect_outcome(s.rollback(cx).await, &format!("{d}: rollback temporary"));
        assert_eq!(
            take_events(),
            ["before_flush", "after_flush", "after_rollback"],
            "{d}: rollback event order"
        );
        assert_eq!(
            count(cx, s.connection(), &tags, "tags after rollback").await,
            3,
            "{d}"
        );

        // Session-side cascade: the link rows have no database cascade, so the
        // session must delete them before the author, or the FK rejects it.
        s.delete(&ann);
        expect_outcome(
            s.commit(cx).await,
            &format!("{d}: delete an author who still has link rows"),
        );
        assert_eq!(
            count(cx, s.connection(), &links, "links after delete").await,
            1,
            "{d}: only bob's link remains"
        );
        assert_eq!(
            count(cx, s.connection(), &authors, "authors after delete").await,
            1,
            "{d}"
        );
        assert_eq!(
            count(cx, s.connection(), &books, "books after delete").await,
            1,
            "{d}: database cascade removed ann's book"
        );

        for t in [&links, &books, &tags, &authors] {
            expect_outcome(
                s.connection()
                    .execute(cx, &format!("DROP TABLE {t}"), &[])
                    .await,
                &format!("{d}: drop {t}"),
            );
        }
    }
}

/// Both scenarios share table names on the shared network databases, so they
/// run in sequence inside one test; two test threads racing to
/// `DROP`/`CREATE` the same PostgreSQL table fail with a catalog conflict.
#[test]
fn session_unit_of_work_and_relationships_work_on_every_available_driver() {
    let cx = Cx::for_testing();
    let ran = run_owned_on_every_driver(&cx, &SessionScenario);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &BulkTransactions);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &Relations);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &TrackedMemberships);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &CollectionUnitOfWork);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &NativeCollectionMembership);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &InheritedRelationshipLoads);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &BatchOps);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &IdentityAndLoads);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &CompositeLazyLoads);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &PendingNaturalKeys);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &StatementReuse);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &GeneratedKeys);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &GeneratedRelationshipGraphs);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &StandaloneUnitOfWork);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &ForeignKeyOrdering);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &RollbackSnapshots);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");

    let ran = run_owned_on_every_driver(&cx, &SessionSavepoints);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
}

struct TrackedMemberships;

impl OwnedScenario for TrackedMemberships {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let dialect = driver.dialect();
        let d = driver.name();
        for table in [
            AuthorTag::TABLE_NAME,
            Book::TABLE_NAME,
            Tag::TABLE_NAME,
            Author::TABLE_NAME,
        ] {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE IF EXISTS {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                &format!("{d}: reset tracked membership table"),
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<Author>()
            .create_table::<Tag>()
            .create_table::<AuthorTag>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                &format!("{d}: create tracked membership table"),
            );
        }
        let mut session = Session::new(conn);
        let author = session.add(&Author::new(1, "tracked", None));
        let first = session.add(&Tag::new(1, "old"));
        let second = session.add(&Tag::new(2, "new"));
        session
            .link_tracked::<Author, Tag>(&author, "tags", &first)
            .unwrap();
        expect_outcome(
            session.commit(cx).await,
            &format!("{d}: initial membership"),
        );

        session
            .unlink_tracked::<Author, Tag>(&author, "tags", &first)
            .unwrap();
        session
            .link_tracked::<Author, Tag>(&author, "tags", &second)
            .unwrap();
        expect_outcome(
            session.savepoint(cx, "membership_batch").await,
            &format!("{d}: save pending membership intent"),
        );
        expect_outcome(session.flush(cx).await, &format!("{d}: replace membership"));
        assert_eq!(tracked_membership_ids(cx, session.connection()).await, [2]);
        expect_outcome(
            session.rollback_to(cx, "membership_batch").await,
            &format!("{d}: restore membership intent"),
        );
        assert_eq!(tracked_membership_ids(cx, session.connection()).await, [1]);
        expect_outcome(session.flush(cx).await, &format!("{d}: replay membership"));
        assert_eq!(tracked_membership_ids(cx, session.connection()).await, [2]);
        expect_outcome(
            session.release(cx, "membership_batch").await,
            &format!("{d}: release membership savepoint"),
        );
        expect_outcome(session.commit(cx).await, &format!("{d}: commit membership"));

        // A later transaction can undo its own changes without undoing the
        // durable association or either endpoint.
        session
            .link_tracked::<Author, Tag>(&author, "tags", &first)
            .unwrap();
        session
            .unlink_tracked::<Author, Tag>(&author, "tags", &second)
            .unwrap();
        expect_outcome(session.flush(cx).await, &format!("{d}: provisional change"));
        assert_eq!(tracked_membership_ids(cx, session.connection()).await, [1]);
        expect_outcome(session.rollback(cx).await, &format!("{d}: rollback change"));
        assert_eq!(tracked_membership_ids(cx, session.connection()).await, [2]);

        // Repeated removal of an absent membership is a no-op. The final
        // request for an existing membership determines its persisted state.
        for _ in 0..2 {
            session
                .unlink_tracked::<Author, Tag>(&author, "tags", &first)
                .unwrap();
        }
        session
            .unlink_tracked::<Author, Tag>(&author, "tags", &second)
            .unwrap();
        session
            .link_tracked::<Author, Tag>(&author, "tags", &second)
            .unwrap();
        expect_outcome(
            session.commit(cx).await,
            &format!("{d}: retain final intent"),
        );
        assert_eq!(tracked_membership_ids(cx, session.connection()).await, [2]);
        for (table, expected) in [(Author::TABLE_NAME, 1_i64), (Tag::TABLE_NAME, 2_i64)] {
            let row = expect_outcome(
                session
                    .connection()
                    .query_one(
                        cx,
                        &format!("SELECT COUNT(*) FROM {}", dialect.quote_table(table)),
                        &[],
                    )
                    .await,
                &format!("{d}: endpoint retention"),
            )
            .unwrap();
            assert_eq!(row.get_as::<i64>(0).unwrap(), expected);
        }
        // The association must disappear before its referenced tag, while
        // the same pending work remains replayable after a savepoint rollback.
        session
            .unlink_tracked::<Author, Tag>(&author, "tags", &second)
            .unwrap();
        session.delete_tracked(&second);
        expect_outcome(session.savepoint(cx, "unlink_delete").await, d);
        expect_outcome(session.flush(cx).await, d);
        assert!(
            tracked_membership_ids(cx, session.connection())
                .await
                .is_empty()
        );
        expect_outcome(session.rollback_to(cx, "unlink_delete").await, d);
        assert_eq!(tracked_membership_ids(cx, session.connection()).await, [2]);
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.release(cx, "unlink_delete").await, d);
        expect_outcome(session.commit(cx).await, d);
        assert!(
            tracked_membership_ids(cx, session.connection())
                .await
                .is_empty()
        );
        let remaining = expect_outcome(
            session
                .connection()
                .query(cx, "SELECT id FROM e2e_session_tags ORDER BY id", &[])
                .await,
            d,
        );
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].get_as::<i64>(0).unwrap(), 1);
        for table in [AuthorTag::TABLE_NAME, Tag::TABLE_NAME, Author::TABLE_NAME] {
            expect_outcome(
                session
                    .connection()
                    .execute(
                        cx,
                        &format!("DROP TABLE {}", dialect.quote_table(table)),
                        &[],
                    )
                    .await,
                &format!("{d}: drop tracked membership table"),
            );
        }
    }
}

async fn tracked_membership_ids<C: Connection>(cx: &Cx, conn: &C) -> Vec<i64> {
    expect_outcome(
        conn.query(
            cx,
            "SELECT tag_id FROM e2e_session_author_tags WHERE author_id=1 ORDER BY tag_id",
            &[],
        )
        .await,
        "stored tracked memberships",
    )
    .iter()
    .map(|row| row.get_as(0).expect("tag id"))
    .collect()
}

struct GeneratedRelationshipGraphs;

impl OwnedScenario for GeneratedRelationshipGraphs {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = dialect.quote_table(GeneratedGraphNode::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            d,
        );
        if dialect == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await, d);
        }
        for statement in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<GeneratedGraphNode>()
            .build()
        {
            expect_outcome(conn.execute(cx, &statement, &[]).await, d);
        }
        let mut session = Session::new(conn);
        session.enable_model_events::<GeneratedGraphNode>();
        let leaf = session.add(&GeneratedGraphNode::new("leaf", true));
        let middle = session.add(&GeneratedGraphNode::new("middle", true));
        let root = session.add(&GeneratedGraphNode::new("root", false));
        session
            .bind_relationship::<GeneratedGraphNode, GeneratedGraphNode>(
                &leaf,
                "parent",
                &middle,
                assign_graph_parent,
            )
            .unwrap();
        session
            .bind_relationship::<GeneratedGraphNode, GeneratedGraphNode>(
                &middle,
                "parent",
                &root,
                assign_graph_parent,
            )
            .unwrap();
        expect_outcome(session.savepoint(cx, "graph").await, d);
        expect_outcome(session.flush(cx).await, d);
        for (child_token, parent_token, label) in
            [(&middle, &root, "middle"), (&leaf, &middle, "leaf")]
        {
            let child = session.tracked::<GeneratedGraphNode>(child_token).unwrap();
            let parent = session.tracked::<GeneratedGraphNode>(parent_token).unwrap();
            assert_eq!(child.parent_id, parent.id, "{d}");
            assert_eq!(
                child.hook_parent, parent.id,
                "{d}: deferred hook sees generated FK"
            );
            assert_eq!(child.payload, 1, "{d}: hook ran once");
            assert_eq!(child.local_note, format!("local {label}"), "{d}");
            let stored = expect_outcome(
                session
                    .connection()
                    .query_one(
                        cx,
                        &format!(
                            "SELECT parent_id FROM {table} WHERE id={}",
                            dialect.placeholder(1)
                        ),
                        &[child.id.unwrap().into()],
                    )
                    .await,
                d,
            )
            .unwrap();
            assert_eq!(
                stored.get_named::<i64>("parent_id").unwrap(),
                parent.id.unwrap(),
                "{d}"
            );
        }
        expect_outcome(session.rollback_to(cx, "graph").await, d);
        assert_eq!(
            count(cx, session.connection(), &table, "graph savepoint rollback").await,
            0,
            "{d}"
        );
        for token in [&root, &middle, &leaf] {
            let node = session.tracked::<GeneratedGraphNode>(token).unwrap();
            assert_eq!(
                (node.id, node.parent_id, node.payload),
                (None, None, 0),
                "{d}"
            );
        }
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.release(cx, "graph").await, d);
        expect_outcome(session.commit(cx).await, d);
        let later = session.add(&GeneratedGraphNode::new("later", true));
        session
            .bind_relationship::<GeneratedGraphNode, GeneratedGraphNode>(
                &later,
                "parent",
                &root,
                assign_graph_parent,
            )
            .unwrap();
        expect_outcome(session.commit(cx).await, d);
        assert_eq!(
            session
                .tracked::<GeneratedGraphNode>(&later)
                .unwrap()
                .parent_id,
            session.tracked::<GeneratedGraphNode>(&root).unwrap().id,
            "{d}: stable parent token after commit"
        );

        let failing_child = session.add(&GeneratedGraphNode::new("leaf", true));
        let retry_parent = session.add(&GeneratedGraphNode::new("retry parent", false));
        session
            .bind_relationship::<GeneratedGraphNode, GeneratedGraphNode>(
                &failing_child,
                "parent",
                &retry_parent,
                assign_graph_parent,
            )
            .unwrap();
        expect_outcome(session.savepoint(cx, "retry").await, d);
        assert!(
            matches!(session.flush(cx).await, Outcome::Err(_)),
            "{d}: later unique failure"
        );
        assert!(
            matches!(session.commit(cx).await, Outcome::Err(Error::Transaction(error))
            if error.kind == TransactionErrorKind::RollbackRequired),
            "{d}"
        );
        expect_outcome(session.rollback_to(cx, "retry").await, d);
        assert_eq!(
            count(cx, session.connection(), &table, "failed graph rollback").await,
            4,
            "{d}"
        );
        assert_eq!(
            session
                .tracked::<GeneratedGraphNode>(&retry_parent)
                .unwrap()
                .id,
            None,
            "{d}"
        );
        session.delete_tracked(&failing_child);
        let retry_child = session.add(&GeneratedGraphNode::new("retried child", true));
        session
            .bind_relationship::<GeneratedGraphNode, GeneratedGraphNode>(
                &retry_child,
                "parent",
                &retry_parent,
                assign_graph_parent,
            )
            .unwrap();
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.release(cx, "retry").await, d);
        expect_outcome(session.commit(cx).await, d);
        assert_eq!(
            count(cx, session.connection(), &table, "complete graph commit").await,
            6,
            "{d}"
        );

        let rollback_child = session.add(&GeneratedGraphNode::new("rolled child", true));
        let rollback_parent = session.add(&GeneratedGraphNode::new("rolled parent", false));
        session
            .bind_relationship::<GeneratedGraphNode, GeneratedGraphNode>(
                &rollback_child,
                "parent",
                &rollback_parent,
                assign_graph_parent,
            )
            .unwrap();
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.rollback(cx).await, d);
        assert!(
            session
                .tracked::<GeneratedGraphNode>(&rollback_child)
                .is_none(),
            "{d}"
        );
        assert!(
            session
                .tracked::<GeneratedGraphNode>(&rollback_parent)
                .is_none(),
            "{d}"
        );
        assert_eq!(
            count(cx, session.connection(), &table, "outer graph rollback").await,
            6,
            "{d}"
        );
        expect_outcome(
            session
                .connection()
                .execute(cx, &format!("DROP TABLE {table}"), &[])
                .await,
            d,
        );
    }
}

/// Partial rollback owns both database rows and the heterogeneous unit of work,
/// including generated identities, skipped fields and the outer rollback log.
struct SessionSavepoints;

impl OwnedScenario for SessionSavepoints {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = dialect.quote_table(GeneratedRecord::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            d,
        );
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<GeneratedRecord>()
            .build()
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let mut session = Session::new(conn);
        let durable_token = session.add(&GeneratedRecord::new("durable"));
        expect_outcome(session.commit(cx).await, d);
        let mut durable = session.tracked::<GeneratedRecord>(&durable_token).unwrap();
        durable.name = "outer update".into();
        session.mark_dirty(&durable);
        expect_outcome(session.flush(cx).await, d);
        let pending = GeneratedRecord::new("saved pending");
        let pending_token = session.add(&pending);
        expect_outcome(session.savepoint(cx, "batch").await, d);
        assert_eq!(
            session
                .tracked::<GeneratedRecord>(&pending_token)
                .unwrap()
                .id,
            None,
            "{d}: no implicit flush"
        );
        expect_outcome(session.flush(cx).await, d);
        assert!(
            session
                .tracked::<GeneratedRecord>(&pending_token)
                .unwrap()
                .id
                .is_some(),
            "{d}"
        );
        let prefix = session.add(&GeneratedRecord::new("successful prefix"));
        let duplicate = session.add(&GeneratedRecord::new("saved pending"));
        assert!(
            matches!(session.flush(cx).await, Outcome::Err(_)),
            "{d}: duplicate must abort this flush"
        );
        assert!(
            matches!(session.commit(cx).await,
            Outcome::Err(Error::Transaction(error)) if error.kind == TransactionErrorKind::RollbackRequired),
            "{d}"
        );
        // PostgreSQL reaches this with an aborted transaction; only ROLLBACK TO
        // restores it. MySQL and SQLite must keep the earlier outer UPDATE too.
        expect_outcome(session.rollback_to(cx, "batch").await, d);
        assert!(session.in_transaction(), "{d}");
        assert_eq!(
            count(cx, session.connection(), &table, "after savepoint rollback").await,
            1,
            "{d}"
        );
        let restored = session.tracked::<GeneratedRecord>(&pending_token).unwrap();
        assert_eq!(restored.id, None, "{d}");
        assert_eq!(
            restored.local_notes, pending.local_notes,
            "{d}: skipped fields survive checkpoint cloning"
        );
        assert_eq!(session.pending_new_count(), 1, "{d}");
        assert!(session.tracked::<GeneratedRecord>(&prefix).is_none(), "{d}");
        assert!(
            session.tracked::<GeneratedRecord>(&duplicate).is_none(),
            "{d}"
        );
        assert_eq!(
            session
                .tracked::<GeneratedRecord>(&durable_token)
                .unwrap()
                .name,
            "outer update",
            "{d}"
        );

        expect_outcome(session.savepoint(cx, "inner").await, d);
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.release(cx, "inner").await, d);
        expect_outcome(session.rollback_to(cx, "batch").await, d);
        assert_eq!(
            session
                .tracked::<GeneratedRecord>(&pending_token)
                .unwrap()
                .id,
            None,
            "{d}"
        );
        expect_outcome(session.release(cx, "batch").await, d);
        expect_outcome(session.commit(cx).await, d);
        assert_eq!(
            count(cx, session.connection(), &table, "committed outer work").await,
            2,
            "{d}"
        );

        // Releasing an inner scope never loses the history needed by a later
        // full rollback of the enclosing transaction.
        let mut changed = session.tracked::<GeneratedRecord>(&durable_token).unwrap();
        changed.name = "must roll back".into();
        session.mark_dirty(&changed);
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.savepoint(cx, "remove").await, d);
        session.delete_tracked(&pending_token);
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.release(cx, "remove").await, d);
        expect_outcome(session.rollback(cx).await, d);
        assert_eq!(
            count(
                cx,
                session.connection(),
                &table,
                "outer rollback after release"
            )
            .await,
            2,
            "{d}"
        );
        let rows = expect_outcome(
            session
                .connection()
                .query(cx, &format!("SELECT name FROM {table} ORDER BY name"), &[])
                .await,
            d,
        );
        assert_eq!(
            rows.iter()
                .map(|row| row.get_named::<String>("name").unwrap())
                .collect::<Vec<_>>(),
            ["outer update", "saved pending"],
            "{d}"
        );
        expect_outcome(
            session
                .connection()
                .execute(cx, &format!("DROP TABLE {table}"), &[])
                .await,
            d,
        );
    }
}

/// Refreshes may observe transactional writes issued outside normal dirty
/// tracking. Rolling back must restore the prior dependency snapshot, as well
/// as identities removed by DELETEs that the database subsequently rolls back.
struct RollbackSnapshots;

impl OwnedScenario for RollbackSnapshots {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let roots = dialect.quote_table(OrderedRoot::TABLE_NAME);
        let branches = dialect.quote_table(OrderedBranch::TABLE_NAME);
        for table in [&branches, &roots] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                d,
            );
        }
        if dialect == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await, d);
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<OrderedRoot>()
            .create_table::<OrderedBranch>()
            .build()
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let root = OrderedRoot { id: 1 };
        let other_root = OrderedRoot { id: 2 };
        let committed = OrderedBranch { id: 10, root_id: 1 };
        let changed = OrderedBranch { id: 10, root_id: 2 };
        let mut session = Session::new(conn);
        let root_token = session.add(&root);
        session.add(&other_root);
        let branch_token = session.add(&committed);
        expect_outcome(session.commit(cx).await, &format!("{d}: rollback seeds"));

        for reload in ["refresh", "expire", "lock"] {
            if reload == "lock" && dialect == Dialect::Sqlite {
                continue; // SQLite has no SELECT FOR UPDATE.
            }
            let old = expect_outcome(session.get::<OrderedBranch>(cx, 10_i64).await, d)
                .expect("committed branch");
            assert_eq!(old.root_id, 1, "{d}: {reload} baseline");
            if reload == "expire" {
                expect_outcome(
                    session
                        .bulk_update(cx, std::slice::from_ref(&changed))
                        .await,
                    &format!("{d}: transactional bulk update"),
                );
            } else {
                expect_outcome(session.begin(cx).await, d);
                expect_outcome(
                    session
                        .connection()
                        .execute(
                            cx,
                            &format!("UPDATE {branches} SET root_id = 2 WHERE id = 10"),
                            &[],
                        )
                        .await,
                    &format!("{d}: transactional raw update"),
                );
            }
            let observed = match reload {
                "refresh" => expect_outcome(session.refresh(cx, &old).await, d),
                "expire" => {
                    session.expire(&old, None);
                    expect_outcome(session.get::<OrderedBranch>(cx, 10_i64).await, d)
                }
                _ => expect_outcome(
                    session
                        .get_with_options::<OrderedBranch>(
                            cx,
                            &[Value::BigInt(10)],
                            &sqlmodel_session::GetOptions::new().with_for_update(true),
                        )
                        .await,
                    d,
                ),
            }
            .expect("updated branch");
            assert_eq!(observed.root_id, 2, "{d}: {reload} observes the write");
            expect_outcome(session.rollback(cx).await, d);
            let stored = expect_outcome(
                session
                    .connection()
                    .query(
                        cx,
                        &format!("SELECT root_id FROM {branches} WHERE id = 10"),
                        &[],
                    )
                    .await,
                d,
            );
            assert_eq!(
                stored[0].get_as::<i64>(0).unwrap(),
                1,
                "{d}: rollback witness"
            );

            // Do not reload the branch: delete ordering must use its restored
            // snapshot, even though its cached clone still contains root_id=2.
            session.delete(&root);
            session.delete(&observed);
            expect_outcome(
                session.flush(cx).await,
                &format!("{d}: {reload} rollback restores FK ordering"),
            );
            assert!(session.tracked::<OrderedRoot>(&root_token).is_none());
            assert!(session.tracked::<OrderedBranch>(&branch_token).is_none());
            expect_outcome(session.rollback(cx).await, d);
            assert!(session.tracked::<OrderedRoot>(&root_token).is_some());
            assert!(session.tracked::<OrderedBranch>(&branch_token).is_some());
            session.add(&committed);
            assert_eq!(
                session.pending_new_count(),
                0,
                "{d}: restored deletion identity"
            );
            assert_eq!(
                session.pending_dirty_count(),
                0,
                "{d}: restored committed snapshot"
            );
        }

        // Reuse the primary key after a flushed DELETE, then roll everything
        // back. The pre-transaction row must win over the replacement INSERT.
        session.delete(&committed);
        expect_outcome(session.flush(cx).await, d);
        session.add(&changed);
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.rollback(cx).await, d);
        assert!(session.tracked::<OrderedBranch>(&branch_token).is_some());
        session.add(&committed);
        assert_eq!(session.pending_new_count(), 0, "{d}: replacement is gone");
        assert_eq!(
            session.pending_dirty_count(),
            0,
            "{d}: original snapshot returned"
        );
        expect_outcome(session.commit(cx).await, d);

        // A fresh Session has no transaction-start snapshot to journal when
        // the first load follows a raw/bulk FK change. Rollback must recover
        // delete ordering from the database even if merge changes Expired
        // back to Persistent before the caller schedules the deletion.
        let mut session = Session::new(CapturingConnection::new(session.into_connection()));
        for update in ["raw", "bulk", "merge"] {
            expect_outcome(session.begin(cx).await, d);
            if update == "bulk" {
                expect_outcome(
                    session
                        .bulk_update(cx, std::slice::from_ref(&changed))
                        .await,
                    &format!("{d}: first observation after bulk update"),
                );
            } else {
                expect_outcome(
                    session
                        .connection()
                        .execute(
                            cx,
                            &format!("UPDATE {branches} SET root_id = 2 WHERE id = 10"),
                            &[],
                        )
                        .await,
                    d,
                );
            }
            let first_root = expect_outcome(session.get::<OrderedRoot>(cx, 1_i64).await, d)
                .expect("first observed root");
            let first_branch = expect_outcome(session.get::<OrderedBranch>(cx, 10_i64).await, d)
                .expect("first observed branch");
            assert_eq!(first_branch.root_id, 2, "{d}: {update} uncommitted FK");
            expect_outcome(session.rollback(cx).await, d);
            if update == "merge" {
                expect_outcome(
                    session.merge_without_load(cx, first_branch.clone()).await,
                    d,
                );
            }

            session.delete(&first_root);
            session.delete(&first_branch);
            session.connection().clear();
            expect_outcome(
                session.flush(cx).await,
                &format!("{d}: {update} first-observation rollback DELETEs"),
            );
            let statements = session.connection().statements();
            let first_delete = statements
                .iter()
                .position(|(sql, _)| sql.starts_with("DELETE"))
                .expect("DELETE was executed");
            assert_eq!(
                statements[..first_delete]
                    .iter()
                    .filter(|(sql, _)| sql.starts_with("SELECT"))
                    .count(),
                2,
                "{d}: {update} refresh both snapshots before any DELETE"
            );
            let deletes: Vec<_> = statements
                .iter()
                .filter(|(sql, _)| sql.starts_with("DELETE"))
                .collect();
            assert_eq!(deletes.len(), 2, "{d}: {update} complete delete batch");
            assert!(
                deletes[0].0.contains(OrderedBranch::TABLE_NAME),
                "{d}: child first"
            );
            assert!(
                deletes[1].0.contains(OrderedRoot::TABLE_NAME),
                "{d}: parent last"
            );
            assert_eq!(count(cx, session.connection(), &branches, d).await, 0);
            assert_eq!(count(cx, session.connection(), &roots, d).await, 1);

            expect_outcome(session.rollback(cx).await, d);
            assert_eq!(count(cx, session.connection(), &branches, d).await, 1);
            assert_eq!(count(cx, session.connection(), &roots, d).await, 2);
            session = Session::new(session.into_connection());
        }

        // Existing child-only Session writes can track a joined-inheritance
        // child after its base row exists. Its rollback DELETE refresh needs
        // parent-prefixed projections even though DELETE still targets only
        // the child table, matching the original Session write behavior.
        let inherited_parent = dialect.quote_table(BulkParent::TABLE_NAME);
        let inherited_child = dialect.quote_table(BulkChild::TABLE_NAME);
        for table in [&inherited_child, &inherited_parent] {
            expect_outcome(
                session
                    .connection()
                    .execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                d,
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<BulkParent>()
            .create_table::<BulkChild>()
            .build()
        {
            expect_outcome(session.connection().execute(cx, &sql, &[]).await, d);
        }
        let inherited = BulkChild::new(Some(71), "Parent remains", "Child is deleted");
        session.add(&inherited.parent);
        expect_outcome(session.commit(cx).await, d);
        session.add(&inherited);
        expect_outcome(session.commit(cx).await, d);
        expect_outcome(session.begin(cx).await, d);
        expect_outcome(session.rollback(cx).await, d);
        session.delete(&inherited);
        session.connection().clear();
        expect_outcome(
            session.flush(cx).await,
            &format!("{d}: joined child refresh"),
        );
        assert!(session.connection().statements().iter().any(|(sql, _)| {
            sql.starts_with("SELECT")
                && sql.contains("INNER JOIN")
                && sql.contains(BulkParent::TABLE_NAME)
                && sql.contains(BulkChild::TABLE_NAME)
        }));
        assert_eq!(
            count(cx, session.connection(), &inherited_child, d).await,
            0
        );
        assert_eq!(
            count(cx, session.connection(), &inherited_parent, d).await,
            1
        );
        expect_outcome(session.rollback(cx).await, d);
        assert_eq!(
            count(cx, session.connection(), &inherited_child, d).await,
            1
        );
        for table in [&inherited_child, &inherited_parent] {
            expect_outcome(
                session
                    .connection()
                    .execute(cx, &format!("DROP TABLE {table}"), &[])
                    .await,
                d,
            );
        }

        for table in [&branches, &roots] {
            expect_outcome(
                session
                    .connection()
                    .execute(cx, &format!("DROP TABLE {table}"), &[])
                    .await,
                d,
            );
        }
    }
}

/// Exercise the primary Session path with immediate FK constraints and queues
/// deliberately opposed to database dependency order. No cascade masks ordering.
struct ForeignKeyOrdering;

impl OwnedScenario for ForeignKeyOrdering {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let roots = dialect.quote_table(OrderedRoot::TABLE_NAME);
        let branches = dialect.quote_table(OrderedBranch::TABLE_NAME);
        let leaves = dialect.quote_table(OrderedLeaf::TABLE_NAME);
        let nodes = dialect.quote_table(OrderedNode::TABLE_NAME);
        let cascades = dialect.quote_table(OrderedCascadeNode::TABLE_NAME);
        let cascade_leaves = dialect.quote_table(OrderedCascadeLeaf::TABLE_NAME);
        for table in [
            &leaves,
            &branches,
            &roots,
            &nodes,
            &cascade_leaves,
            &cascades,
        ] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                d,
            );
        }
        if dialect == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await, d);
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<OrderedRoot>()
            .create_table::<OrderedBranch>()
            .create_table::<OrderedLeaf>()
            .create_table::<OrderedNode>()
            .create_table::<OrderedCascadeNode>()
            .create_table::<OrderedCascadeLeaf>()
            .build()
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }

        let root = OrderedRoot { id: 1 };
        let mut branch = OrderedBranch { id: 2, root_id: 1 };
        let leaf = OrderedLeaf {
            id: 3,
            branch_id: 2,
        };
        let tree = [
            OrderedNode {
                id: 1,
                parent_id: None,
            },
            OrderedNode {
                id: 2,
                parent_id: Some(1),
            },
            OrderedNode {
                id: 3,
                parent_id: Some(2),
            },
        ];
        let mut session = Session::new(CapturingConnection::new(conn));
        session.add(&leaf);
        session.add(&branch);
        session.add(&root);
        for node in tree.iter().rev() {
            session.add(node);
        }
        expect_outcome(
            session.commit(cx).await,
            &format!("{d}: reversed FK inserts"),
        );
        for table in [&roots, &branches, &leaves] {
            assert_eq!(
                count(cx, session.connection(), table, d).await,
                1,
                "{d}: {table}"
            );
        }
        assert_eq!(
            count(cx, session.connection(), &nodes, d).await,
            3,
            "{d}: tree rows"
        );

        // A database-managed DELETE cycle is legal. Seed and load it directly
        // so immediate INSERT constraints are not involved in this witness.
        for id in [1_i64, 2_i64, 3_i64] {
            expect_outcome(
                insert!(&OrderedCascadeNode {
                    id,
                    parent_id: None,
                    other_parent_id: None,
                    restrict_id: None,
                })
                .execute(cx, session.connection())
                .await,
                d,
            );
        }
        expect_outcome(
            session
                .connection()
                .execute(
                    cx,
                    &format!(
                        "UPDATE {cascades} SET \
                         parent_id = CASE id WHEN 1 THEN 2 WHEN 2 THEN 1 ELSE NULL END, \
                         other_parent_id = CASE id WHEN 2 THEN 3 ELSE NULL END, \
                         restrict_id = CASE id WHEN 3 THEN 2 ELSE NULL END"
                    ),
                    &[],
                )
                .await,
            d,
        );
        expect_outcome(
            insert!(&OrderedCascadeLeaf {
                id: 9,
                parent_id: 2
            })
            .execute(cx, session.connection())
            .await,
            d,
        );
        for id in [1_i64, 2_i64, 3_i64] {
            let row = expect_outcome(session.get::<OrderedCascadeNode>(cx, id).await, d)
                .expect("existing cascade-cycle row");
            session.delete(&row);
        }
        // Queue the restrictive grandchild last. It must precede the whole
        // component. Within the cycle, row 3 must precede row 1: deleting row 1
        // cascades to row 2, which row 3 still references with RESTRICT.
        let cascade_leaf = expect_outcome(session.get::<OrderedCascadeLeaf>(cx, 9_i64).await, d)
            .expect("restrictive cascade grandchild");
        session.delete(&cascade_leaf);
        expect_outcome(
            session.commit(cx).await,
            &format!("{d}: managed delete cycle"),
        );
        assert_eq!(
            count(cx, session.connection(), &cascade_leaves, d).await,
            0,
            "{d}: restrictive grandchild removed first"
        );
        assert_eq!(
            count(cx, session.connection(), &cascades, d).await,
            0,
            "{d}: cascade cycle removed"
        );

        // Model metadata cannot distinguish immediate and deferred constraints.
        // An immediate cycle must still fail in the database, and rollback must
        // remove the independent row inserted before that failure.
        session.add(&OrderedRoot { id: 99 });
        session.add(&OrderedNode {
            id: 4,
            parent_id: Some(5),
        });
        session.add(&OrderedNode {
            id: 5,
            parent_id: Some(4),
        });
        session.connection().clear();
        assert!(
            matches!(session.flush(cx).await, Outcome::Err(_)),
            "{d}: database rejects an immediate foreign-key cycle"
        );
        assert!(
            session
                .connection()
                .statements()
                .iter()
                .any(|(sql, params)| sql.starts_with("INSERT")
                    && sql.contains(&roots)
                    && params == &[Value::BigInt(99)]),
            "{d}: independent INSERT preceded the rejected cycle"
        );
        assert!(
            session.in_transaction(),
            "{d}: failed flush retains transaction"
        );
        assert_eq!(session.pending_new_count(), 2, "{d}: cycle remains queued");
        expect_outcome(session.rollback(cx).await, d);
        assert_eq!(
            count(cx, session.connection(), &roots, d).await,
            1,
            "{d}: rollback removed the acknowledged independent INSERT"
        );
        assert_eq!(
            count(cx, session.connection(), &nodes, d).await,
            3,
            "{d}: rollback preserved the previously committed tree"
        );

        // The unflushed FK edit must not hide the database's dependency when
        // delete() withdraws that update. Use the stored snapshot for ordering.
        branch.root_id = 999;
        session.mark_dirty(&branch);
        session.delete(&root);
        session.delete(&branch);
        session.delete(&leaf);
        for node in &tree {
            session.delete(node);
        }
        expect_outcome(
            session.commit(cx).await,
            &format!("{d}: reversed FK deletes"),
        );
        for table in [&leaves, &branches, &roots, &nodes] {
            assert_eq!(
                count(cx, session.connection(), table, d).await,
                0,
                "{d}: {table}"
            );
        }

        // Dirty reference moves precede parent DELETEs. Destination rows
        // queued in the same flush are prerequisites of those UPDATEs.
        for new_parent in [false, true] {
            let previous = OrderedRoot { id: 10 };
            let destination = OrderedRoot { id: 11 };
            let original = OrderedBranch {
                id: 20,
                root_id: 10,
            };
            let moved = OrderedBranch {
                id: 20,
                root_id: 11,
            };
            session.add(&previous);
            session.add(&original);
            if !new_parent {
                session.add(&destination);
            }
            expect_outcome(session.commit(cx).await, d);
            for commit in [false, true] {
                if new_parent {
                    session.add(&destination);
                }
                session.mark_dirty(&moved);
                session.delete(&previous);
                expect_outcome(
                    session.flush(cx).await,
                    &format!("{d}: move before parent DELETE"),
                );
                let stored = expect_outcome(
                    session
                        .connection()
                        .query(
                            cx,
                            &format!("SELECT root_id FROM {branches} WHERE id = 20"),
                            &[],
                        )
                        .await,
                    d,
                );
                assert_eq!(stored[0].get_named::<i64>("root_id").unwrap(), 11, "{d}");
                if commit {
                    expect_outcome(session.commit(cx).await, d);
                } else {
                    expect_outcome(session.rollback(cx).await, d);
                    let restored =
                        expect_outcome(session.get::<OrderedBranch>(cx, 20_i64).await, d).unwrap();
                    assert_eq!(restored.root_id, 10, "{d}: rolled-back move");
                    assert!(
                        expect_outcome(session.get::<OrderedRoot>(cx, 10_i64).await, d).is_some()
                    );
                    assert_eq!(
                        expect_outcome(session.get::<OrderedRoot>(cx, 11_i64).await, d).is_none(),
                        new_parent,
                        "{d}: prerequisite rollback",
                    );
                }
            }
            session.delete(&moved);
            session.delete(&destination);
            expect_outcome(session.commit(cx).await, d);
        }

        // An orphan write proves that the scenario ran with real FK checking.
        let orphan = format!("INSERT INTO {branches} (id, root_id) VALUES (9, 999)");
        assert!(
            matches!(
                session.connection().execute(cx, &orphan, &[]).await,
                Outcome::Err(_)
            ),
            "{d}: FK enforcement witness"
        );
        for table in [
            &leaves,
            &branches,
            &roots,
            &nodes,
            &cascade_leaves,
            &cascades,
        ] {
            expect_outcome(
                session
                    .connection()
                    .execute(cx, &format!("DROP TABLE {table}"), &[])
                    .await,
                d,
            );
        }
    }
}

#[test]
fn session_preserves_database_managed_deferred_foreign_key_cycles() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = sqlmodel_sqlite::SqliteConnection::open_memory().expect("open SQLite");
        expect_outcome(
            conn.execute(&cx, "PRAGMA foreign_keys = ON", &[]).await,
            "enable deferred-cycle foreign keys",
        );
        expect_outcome(
            conn.execute(
                &cx,
                "CREATE TABLE e2e_session_order_nodes (
                    id BIGINT NOT NULL PRIMARY KEY,
                    parent_id BIGINT,
                    FOREIGN KEY (parent_id) REFERENCES e2e_session_order_nodes(id)
                        DEFERRABLE INITIALLY DEFERRED
                )",
                &[],
            )
            .await,
            "create table with deferred foreign key",
        );
        let mut session = Session::new(CapturingConnection::new(conn));
        let nodes = [
            OrderedNode {
                id: 6,
                parent_id: Some(7),
            },
            OrderedNode {
                id: 8,
                parent_id: None,
            },
            OrderedNode {
                id: 7,
                parent_id: Some(6),
            },
        ];
        session.add_all(&nodes);
        expect_outcome(session.commit(&cx).await, "commit deferred insert cycle");
        let inserted_ids: Vec<_> = session
            .connection()
            .statements()
            .into_iter()
            .filter(|(sql, _)| sql.starts_with("INSERT INTO"))
            .map(|(_, values)| values[0].as_i64().unwrap())
            .collect();
        assert_eq!(
            inserted_ids,
            vec![6, 8, 7],
            "retain the entire caller order"
        );
        assert_eq!(
            count(
                &cx,
                session.connection(),
                "e2e_session_order_nodes",
                "count deferred cycle",
            )
            .await,
            3
        );
        for node in &nodes {
            session.delete(node);
        }
        expect_outcome(session.commit(&cx).await, "commit deferred delete cycle");
        assert_eq!(
            count(
                &cx,
                session.connection(),
                "e2e_session_order_nodes",
                "count after deferred deletes",
            )
            .await,
            0
        );

        // A definitive constraint rejection is different from a lost COMMIT
        // acknowledgement. SQLite keeps this transaction open for repair.
        session.add(&OrderedNode {
            id: 10,
            parent_id: Some(11),
        });
        assert!(matches!(
            session.commit(&cx).await,
            Outcome::Err(Error::Query(error))
                if error.kind == sqlmodel_core::error::QueryErrorKind::Constraint
        ));
        session.add(&OrderedNode {
            id: 11,
            parent_id: None,
        });
        expect_outcome(session.commit(&cx).await, "repair rejected deferred COMMIT");
        assert_eq!(
            count(
                &cx,
                session.connection(),
                "e2e_session_order_nodes",
                "count repaired deferred transaction",
            )
            .await,
            2
        );
    });
}

#[derive(Debug, Clone, Copy)]
enum LostBoundary {
    Begin,
    Commit,
    Write(&'static str),
}

/// Apply a real transaction boundary or write, then withhold its acknowledgement once.
/// This exercises Session bookkeeping after database effects already happened.
#[derive(Debug)]
struct LoseBoundaryAck<C> {
    inner: C,
    boundary: LostBoundary,
    suspend: bool,
    armed: std::sync::atomic::AtomicBool,
}

impl<C> LoseBoundaryAck<C> {
    fn new(inner: C, boundary: LostBoundary, suspend: bool) -> Self {
        Self {
            inner,
            boundary,
            suspend,
            armed: std::sync::atomic::AtomicBool::new(true),
        }
    }
}

impl<C: Connection> Connection for LoseBoundaryAck<C> {
    type Tx<'conn>
        = C::Tx<'conn>
    where
        Self: 'conn;

    fn dialect(&self) -> Dialect {
        self.inner.dialect()
    }

    async fn acquire_migration_lease(
        &self,
        cx: &Cx,
    ) -> Outcome<sqlmodel_core::MigrationLease, Error> {
        self.inner.acquire_migration_lease(cx).await
    }

    async fn query(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<Vec<Row>, Error> {
        self.inner.query(cx, sql, params).await
    }

    async fn query_one(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<Option<Row>, Error> {
        self.inner.query_one(cx, sql, params).await
    }

    async fn execute(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<u64, Error> {
        let outcome = self.inner.execute(cx, sql, params).await;
        let lose_ack = match self.boundary {
            LostBoundary::Begin => sql == "BEGIN",
            LostBoundary::Write(prefix) => sql.starts_with(prefix),
            LostBoundary::Commit => false,
        };
        if outcome.is_ok() && lose_ack && self.armed.swap(false, Ordering::Relaxed) {
            if self.suspend {
                return std::future::pending().await;
            }
            return Outcome::Cancelled(asupersync::CancelReason::user(
                "write acknowledgement lost",
            ));
        }
        outcome
    }

    async fn insert(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<i64, Error> {
        self.inner.insert(cx, sql, params).await
    }

    async fn batch(
        &self,
        cx: &Cx,
        statements: &[(String, Vec<Value>)],
    ) -> Outcome<Vec<u64>, Error> {
        self.inner.batch(cx, statements).await
    }

    async fn begin(&self, cx: &Cx) -> Outcome<Self::Tx<'_>, Error> {
        self.inner.begin(cx).await
    }

    async fn begin_with(
        &self,
        cx: &Cx,
        isolation: sqlmodel_core::IsolationLevel,
    ) -> Outcome<Self::Tx<'_>, Error> {
        self.inner.begin_with(cx, isolation).await
    }

    fn supports_transaction_mode(&self, mode: sqlmodel_core::TransactionMode) -> bool {
        self.inner.supports_transaction_mode(mode)
    }

    async fn commit_transaction(&self, cx: &Cx) -> Outcome<(), Error> {
        let outcome = self.inner.commit_transaction(cx).await;
        if outcome.is_ok()
            && matches!(self.boundary, LostBoundary::Commit)
            && self.armed.swap(false, Ordering::Relaxed)
        {
            if self.suspend {
                return std::future::pending().await;
            }
            return Outcome::Err(Error::Timeout);
        }
        outcome
    }

    async fn rollback_transaction(&self, cx: &Cx) -> Outcome<(), Error> {
        self.inner.rollback_transaction(cx).await
    }

    async fn prepare(
        &self,
        cx: &Cx,
        sql: &str,
    ) -> Outcome<sqlmodel_core::PreparedStatement, Error> {
        self.inner.prepare(cx, sql).await
    }

    async fn query_prepared(
        &self,
        cx: &Cx,
        statement: &sqlmodel_core::PreparedStatement,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        self.inner.query_prepared(cx, statement, params).await
    }

    async fn execute_prepared(
        &self,
        cx: &Cx,
        statement: &sqlmodel_core::PreparedStatement,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        self.inner.execute_prepared(cx, statement, params).await
    }

    async fn ping(&self, cx: &Cx) -> Outcome<(), Error> {
        self.inner.ping(cx).await
    }

    async fn close(self, cx: &Cx) -> sqlmodel_core::Result<()> {
        self.inner.close(cx).await
    }
}

fn expect_unknown_commit<T: std::fmt::Debug>(outcome: Outcome<T, Error>) {
    assert!(
        matches!(outcome, Outcome::Err(Error::Transaction(ref error))
            if error.kind == TransactionErrorKind::CommitOutcomeUnknown),
        "expected uncertain COMMIT durability, got {outcome:?}"
    );
}

#[test]
fn sqlite_session_recovers_a_dispatched_begin_after_its_future_is_dropped() {
    use std::future::Future;

    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = sqlmodel_sqlite::SqliteConnection::open_memory().expect("open SQLite");
        expect_outcome(
            conn.execute(&cx, "CREATE TABLE e2e_session_order_roots (id BIGINT PRIMARY KEY)", &[]).await,
            "create boundary table",
        );
        let mut session = Session::new(LoseBoundaryAck::new(conn, LostBoundary::Begin, true));
        {
            let mut begin = Box::pin(session.begin(&cx));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(begin.as_mut().poll(&mut context).is_pending());
        }
        assert!(matches!(
            session.connection().execute(&cx, "BEGIN", &[]).await,
            Outcome::Err(_)
        ), "SQLite still owns the first transaction");
        assert!(matches!(
            session.flush(&cx).await,
            Outcome::Err(Error::Transaction(error)) if error.kind == TransactionErrorKind::RollbackRequired
        ));
        expect_outcome(session.rollback(&cx).await, "recover unacknowledged BEGIN");
        session.add(&OrderedRoot { id: 1 });
        expect_outcome(session.commit(&cx).await, "commit after BEGIN recovery");
        assert_eq!(count(&cx, session.connection(), "e2e_session_order_roots", "recovered row").await, 1);
    });
}

#[test]
fn sqlite_session_requires_rollback_after_unacknowledged_flush_writes() {
    use std::future::Future;

    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    for statement in ["INSERT", "UPDATE", "DELETE"] {
        for suspend in [false, true] {
            rt.block_on(async {
                let conn = sqlmodel_sqlite::SqliteConnection::open_memory().expect("open SQLite");
                for sql in [
                    "CREATE TABLE e2e_session_order_nodes (id BIGINT PRIMARY KEY, parent_id BIGINT)",
                    "INSERT INTO e2e_session_order_nodes VALUES (1, NULL)",
                    "CREATE TABLE write_audit (action TEXT)",
                    "CREATE TRIGGER log_update AFTER UPDATE ON e2e_session_order_nodes \
                     BEGIN INSERT INTO write_audit VALUES ('update'); END",
                ] {
                    expect_outcome(conn.execute(&cx, sql, &[]).await, sql);
                }
                let mut session = Session::new(LoseBoundaryAck::new(
                    conn,
                    LostBoundary::Write(statement),
                    suspend,
                ));
                let existing = expect_outcome(session.get::<OrderedNode>(&cx, 1_i64).await, "load")
                    .expect("seed row");
                let inserted = OrderedNode { id: 2, parent_id: None };
                let changed = OrderedNode { id: 1, parent_id: Some(1) };
                match statement {
                    "INSERT" => { session.add(&inserted); }
                    "UPDATE" => session.mark_dirty(&changed),
                    _ => session.delete(&existing),
                }
                if suspend {
                    let mut flush = Box::pin(session.flush(&cx));
                    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                    assert!(flush.as_mut().poll(&mut context).is_pending());
                    drop(flush);
                } else {
                    assert!(matches!(session.flush(&cx).await, Outcome::Cancelled(_)));
                }

                let expected = match statement { "INSERT" => 2, "DELETE" => 0, _ => 1 };
                assert_eq!(
                    count(&cx, session.connection(), "e2e_session_order_nodes", "uncommitted write").await,
                    expected,
                    "{statement}: the statement really executed before losing its acknowledgement"
                );
                for outcome in [session.flush(&cx).await, session.commit(&cx).await] {
                    assert!(matches!(
                        outcome,
                        Outcome::Err(Error::Transaction(error))
                            if error.kind == TransactionErrorKind::RollbackRequired
                    ), "{statement}: replay and commit must be blocked");
                }
                assert_eq!(
                    count(&cx, session.connection(), "write_audit", "write was not replayed").await,
                    i64::from(statement == "UPDATE"),
                    "the trigger fires once before recovery, never once per flush attempt"
                );
                expect_outcome(session.rollback(&cx).await, "recover interrupted flush");
                assert_eq!(
                    count(&cx, session.connection(), "e2e_session_order_nodes", "rolled back write").await,
                    1
                );
                assert_eq!(count(&cx, session.connection(), "write_audit", "rolled back trigger").await, 0);
                match statement {
                    "INSERT" => { session.add(&inserted); }
                    "UPDATE" => session.mark_dirty(&changed),
                    _ => session.delete(&existing),
                }
                expect_outcome(session.commit(&cx).await, "retry after acknowledged rollback");
                assert_eq!(
                    count(&cx, session.connection(), "e2e_session_order_nodes", "recovered write").await,
                    expected
                );
                assert_eq!(
                    count(&cx, session.connection(), "write_audit", "recovered trigger").await,
                    i64::from(statement == "UPDATE")
                );
            });
        }
    }
}

#[test]
fn sqlite_session_never_replays_a_durable_but_unacknowledged_commit() {
    use std::future::Future;

    let _watchdog = SessionWatchdog::start("SQLite Session lost COMMIT acknowledgement");
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    for suspend in [false, true] {
        let path = sqlmodel_e2e::temp_db_path("session_lost_commit");
        rt.block_on(async {
            let filename = path.to_string_lossy().into_owned();
            let conn = sqlmodel_sqlite::SqliteConnection::open_file(filename.clone())
                .expect("open writer");
            expect_outcome(
                conn.execute(
                    &cx,
                    "CREATE TABLE e2e_session_order_roots (id BIGINT PRIMARY KEY)",
                    &[],
                )
                .await,
                "create durable boundary table",
            );
            let observer =
                sqlmodel_sqlite::SqliteConnection::open_file(filename).expect("open observer");
            let mut session =
                Session::new(LoseBoundaryAck::new(conn, LostBoundary::Commit, suspend));
            let bodies = AtomicUsize::new(0);
            if suspend {
                session.add(&OrderedRoot { id: 1 });
                let mut commit = Box::pin(session.commit(&cx));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(commit.as_mut().poll(&mut context).is_pending());
                drop(commit);
            } else {
                expect_unknown_commit(
                    session
                        .with_retry(
                            &cx,
                            &sqlmodel_core::RetryPolicy::immediate().max_attempts(2),
                            async |_, session| {
                                bodies.fetch_add(1, Ordering::Relaxed);
                                session.add(&OrderedRoot { id: 1 });
                                Outcome::Ok(())
                            },
                        )
                        .await,
                );
                assert_eq!(bodies.load(Ordering::Relaxed), 1);
            }
            assert_eq!(
                count(
                    &cx,
                    &observer,
                    "e2e_session_order_roots",
                    "independent durability witness"
                )
                .await,
                1,
                "the first COMMIT was durable even though its acknowledgement was lost"
            );

            // A later empty transaction can roll back successfully. That says
            // nothing about the previous COMMIT, so the Session must stay blocked.
            expect_outcome(
                session.connection().execute(&cx, "BEGIN", &[]).await,
                "begin later empty transaction",
            );
            expect_unknown_commit(session.rollback(&cx).await);
            let before = bodies.load(Ordering::Relaxed);
            expect_unknown_commit(
                session
                    .with_retry(
                        &cx,
                        &sqlmodel_core::RetryPolicy::immediate().max_attempts(2),
                        async |_, _| {
                            bodies.fetch_add(1, Ordering::Relaxed);
                            Outcome::Ok(())
                        },
                    )
                    .await,
            );
            assert_eq!(bodies.load(Ordering::Relaxed), before);
            assert_eq!(
                count(
                    &cx,
                    &observer,
                    "e2e_session_order_roots",
                    "durable row after cleanup"
                )
                .await,
                1
            );
            expect_outcome(
                session
                    .into_connection()
                    .close(&cx)
                    .await
                    .map_or_else(Outcome::Err, Outcome::Ok),
                "close writer",
            );
            expect_outcome(
                observer
                    .close(&cx)
                    .await
                    .map_or_else(Outcome::Err, Outcome::Ok),
                "close observer",
            );
        });
        sqlmodel_e2e::remove_db_family(&path);
    }
}

/// Independent of the async runtime's deadline machinery. Completing a case
/// cancels and joins this watchdog rather than leaving a detached sleeper.
struct SessionWatchdog {
    done: mpsc::Sender<()>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl SessionWatchdog {
    fn start(label: &'static str) -> Self {
        let (done, completion) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            if completion.recv_timeout(Duration::from_secs(30))
                == Err(mpsc::RecvTimeoutError::Timeout)
            {
                eprintln!("{label}: production Session regression exceeded the 30-second watchdog");
                std::process::abort();
            }
        });
        Self {
            done,
            thread: Some(thread),
        }
    }
}

impl Drop for SessionWatchdog {
    fn drop(&mut self) {
        let _ = self.done.send(());
        if let Some(thread) = self.thread.take() {
            thread.join().expect("Session watchdog must join");
        }
    }
}

fn postgres_session_config() -> Option<PgConfig> {
    match std::env::var(POSTGRES_URL_ENV) {
        Ok(url) => Some(parse_postgres_url(&url).expect("valid SQLMODEL_TEST_POSTGRES_URL")),
        Err(std::env::VarError::NotPresent) => {
            eprintln!("skipping PostgreSQL Session finalization tests: set {POSTGRES_URL_ENV}");
            assert_ne!(
                std::env::var("SQLMODEL_TEST_REQUIRE_SERVICES").as_deref(),
                Ok("1"),
                "PostgreSQL Session witnesses require SQLMODEL_TEST_POSTGRES_URL"
            );
            None
        }
        Err(error) => panic!("invalid {POSTGRES_URL_ENV}: {error}"),
    }
}

async fn postgres_session_backend<C: Connection>(cx: &Cx, connection: &C) -> i64 {
    expect_outcome(
        connection.query(cx, "SELECT pg_backend_pid()", &[]).await,
        "Session backend PID",
    )[0]
    .get_as::<i64>(0)
    .expect("PostgreSQL backend PID")
}

fn record_session_finalization<C: Connection>(
    session: &mut Session<C>,
) -> Arc<Mutex<Vec<&'static str>>> {
    let events = Arc::new(Mutex::new(Vec::new()));
    let hook = |name| {
        let events = Arc::clone(&events);
        move || {
            events.lock().expect("finalization events").push(name);
            Ok(())
        }
    };
    session.on_before_commit(hook("before_commit"));
    session.on_after_commit(hook("after_commit"));
    session.on_after_rollback(hook("after_rollback"));
    events
}

#[test]
fn postgres_session_locking_get_holds_row_until_rollback_or_commit() {
    let Some(cfg) = postgres_session_config() else {
        return;
    };
    let _watchdog = SessionWatchdog::start("PostgreSQL Session locking get");
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = rt.request_cx_with_budget(
        Budget::new().with_deadline(asupersync::time::wall_now() + Duration::from_secs(5)),
    );
    rt.block_on(async {
        let writer = expect_outcome(
            SharedPgConnection::connect(&cx, cfg.clone()).await,
            "lock owner",
        );
        let observer = expect_outcome(SharedPgConnection::connect(&cx, cfg).await, "lock observer");
        let schema = sqlmodel_e2e::unique_table("session_row_lock");
        let table = format!("{schema}.{}", Tag::TABLE_NAME);
        for sql in [
            format!("CREATE SCHEMA {schema}"),
            format!("SET search_path TO {schema}"),
            format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, label TEXT NOT NULL)"),
            format!("INSERT INTO {table} VALUES (1, 'initial')"),
        ] {
            expect_outcome(writer.execute(&cx, &sql, &[]).await, "seed lock witness");
        }

        let mut session = Session::new(writer);
        let options = sqlmodel_session::GetOptions::new().with_for_update(true);
        let probe = format!("SELECT id FROM {table} WHERE id = 1 FOR UPDATE SKIP LOCKED");
        for commit in [false, true] {
            let locked = expect_outcome(
                session
                    .get_with_options::<Tag>(&cx, &[Value::BigInt(1)], &options)
                    .await,
                "get and lock row without explicit BEGIN",
            )
            .expect("target row");
            assert_eq!(locked.id, 1);
            assert!(
                expect_outcome(observer.query(&cx, &probe, &[]).await, "probe held lock")
                    .is_empty()
            );
            if commit {
                expect_outcome(session.commit(&cx).await, "release lock by commit");
            } else {
                expect_outcome(session.rollback(&cx).await, "release lock by rollback");
            }
            assert_eq!(
                expect_outcome(
                    observer.query(&cx, &probe, &[]).await,
                    "probe released lock"
                )
                .len(),
                1
            );
        }
        // A bulk update expires compatible model views. A different transaction
        // can lock that still-present row before the Session next checks it.
        let mut tag = Tag::new(1, "updated");
        expect_outcome(
            session.bulk_update(&cx, std::slice::from_ref(&tag)).await,
            "invalidate the tracked Tag",
        );
        expect_outcome(session.commit(&cx).await, "publish bulk change");
        expect_outcome(observer.execute(&cx, "BEGIN", &[]).await, "start observer");
        assert_eq!(
            expect_outcome(observer.query(&cx, &probe, &[]).await, "lock as observer").len(),
            1
        );
        let skip = options.skip_locked(true);
        let result = expect_outcome(
            session
                .get_with_options::<Tag>(&cx, &[Value::BigInt(1)], &skip)
                .await,
            "skip the observer's locked row",
        );
        assert!(result.is_none());
        assert!(session.contains(&tag));
        expect_outcome(observer.rollback_transaction(&cx).await, "unlock Tag");
        tag.label = "edited after skip".into();
        session.mark_dirty(&tag);
        assert_eq!(session.pending_dirty_count(), 1);
        expect_outcome(session.commit(&cx).await, "commit the tracked edit");
        let sql = format!("SELECT label FROM {table} WHERE id = 1");
        let rows = expect_outcome(observer.query(&cx, &sql, &[]).await, "verify tracked edit");
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), tag.label);
        expect_outcome(
            observer
                .execute(&cx, &format!("DROP SCHEMA {schema} CASCADE"), &[])
                .await,
            "clean up lock witness",
        );
    });
}

#[test]
fn postgres_session_commit_rejects_server_rollback_after_statement_error() {
    let Some(cfg) = postgres_session_config() else {
        return;
    };
    let _watchdog = SessionWatchdog::start("PostgreSQL Session server rollback");
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production Session runtime");
    let cx = rt.request_cx_with_budget(
        Budget::new().with_deadline(asupersync::time::wall_now() + Duration::from_secs(5)),
    );
    rt.block_on(async {
        let writer = expect_outcome(
            SharedPgConnection::connect(&cx, cfg.clone()).await,
            "connect Session writer",
        );
        // Both generic wrappers must forward semantic finalization to the
        // driver; falling back to execute("COMMIT") loses the rollback tag.
        let writer = CancelAt::new(CapturingConnection::new(writer), 0);
        let observer = expect_outcome(
            SharedPgConnection::connect(&cx, cfg).await,
            "connect independent Session observer",
        );
        let original_backend = postgres_session_backend(&cx, &writer).await;
        let observer_backend = postgres_session_backend(&cx, &observer).await;
        let table = sqlmodel_e2e::unique_table("session_commit_outcome");
        expect_outcome(
            writer
                .execute(&cx, &format!("CREATE TABLE {table} (marker INTEGER)"), &[])
                .await,
            "create Session commit marker table",
        );
        let mut session = Session::new(writer);
        let events = record_session_finalization(&mut session);
        expect_outcome(session.begin(&cx).await, "begin Session before server error");
        expect_outcome(
            session
                .connection()
                .execute(&cx, &format!("INSERT INTO {table} VALUES (1)"), &[])
                .await,
            "insert uncommitted Session marker",
        );
        let visible_before = count(&cx, &observer, &table, "visibility before server error").await;
        let statement_error = session.connection().execute(&cx, "SELECT 1 / 0", &[]).await;
        // No pending ORM writes remain: commit must reach PostgreSQL's COMMIT
        // acknowledgment rather than fail earlier while flushing an aborted tx.
        let committed = session.commit(&cx).await;
        let still_in_transaction = session.in_transaction();
        let commit_events = events.lock().expect("finalization events").clone();
        let commit_checkpoints = session
            .connection()
            .log()
            .iter()
            .filter(|call| call.sql.as_deref() == Some("COMMIT"))
            .count();
        let captured_commits = session
            .connection()
            .inner()
            .statements()
            .iter()
            .filter(|(sql, _)| sql == "COMMIT")
            .count();
        let cancellation_injected = session.connection().cancellation_injected();
        let persisted = count(&cx, &observer, &table, "durability after failed transaction").await;
        let backend_after = postgres_session_backend(&cx, session.connection()).await;
        let healthy_query = session.connection().query(&cx, "SELECT 7", &[]).await;

        // A definitive rollback must also reset Session's transaction flag.
        // Otherwise begin() can become a no-op and this INSERT autocommits.
        expect_outcome(session.begin(&cx).await, "begin Session recovery transaction");
        expect_outcome(
            session
                .connection()
                .execute(&cx, &format!("INSERT INTO {table} VALUES (2)"), &[])
                .await,
            "insert Session recovery marker",
        );
        let visible_during_recovery =
            count(&cx, &observer, &table, "recovery transaction isolation").await;
        expect_outcome(session.rollback(&cx).await, "rollback Session recovery");
        let persisted_after_recovery =
            count(&cx, &observer, &table, "durability after recovery rollback").await;
        let recovery_backend = postgres_session_backend(&cx, session.connection()).await;

        // Cleanup precedes the expected RED assertion: a false Ok must not
        // leave its table or either physical connection behind.
        expect_outcome(
            observer.execute(&cx, &format!("DROP TABLE {table}"), &[]).await,
            "remove Session commit marker table",
        );
        session
            .into_connection()
            .close(&cx)
            .await
            .expect("close Session writer");
        observer.close(&cx).await.expect("close Session observer");

        eprintln!(
            "PostgreSQL Session finalization: commit={committed:?}, persisted={persisted}, \
             in_transaction={still_in_transaction}, events={commit_events:?}, \
             original_backend={original_backend}, backend_after={backend_after}, \
             commit_checkpoints={commit_checkpoints}, captured_commits={captured_commits}"
        );
        assert!(
            matches!(statement_error, Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("22012")),
            "the fixture must abort its transaction with division by zero"
        );
        assert!(
            matches!(&committed, Outcome::Err(Error::Transaction(error)) if error.kind == TransactionErrorKind::AlreadyRolledBack),
            "Session must reject a COMMIT acknowledged as ROLLBACK, got {committed:?} with {persisted} durable rows"
        );
        assert!(!still_in_transaction, "the server acknowledged a terminal rollback");
        assert!(!commit_events.contains(&"after_commit"));
        assert_eq!(commit_events.iter().filter(|event| **event == "before_commit").count(), 1);
        assert_eq!(commit_events.iter().filter(|event| **event == "after_rollback").count(), 1);
        assert_eq!(commit_checkpoints, 1, "one recorded COMMIT checkpoint");
        assert_eq!(captured_commits, 1, "one captured COMMIT statement");
        assert!(!cancellation_injected, "checkpoint zero records without cancellation");
        assert_ne!(observer_backend, original_backend, "observer must be independent");
        assert_eq!(visible_before, 0);
        assert_eq!(persisted, 0);
        assert_eq!(backend_after, original_backend);
        assert_eq!(recovery_backend, original_backend);
        let healthy_rows = expect_outcome(healthy_query, "writer remains usable after server rollback");
        assert_eq!(healthy_rows[0].get_as::<i64>(0).expect("healthy SELECT 7"), 7);
        assert_eq!(visible_during_recovery, 0, "recovery BEGIN must preserve isolation");
        assert_eq!(persisted_after_recovery, 0, "recovery rollback must discard its marker");
    });
}

#[test]
fn postgres_session_commit_and_rollback_preserve_backend_and_persistence() {
    let Some(cfg) = postgres_session_config() else {
        return;
    };
    let _watchdog = SessionWatchdog::start("PostgreSQL Session healthy finalization");
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production Session runtime");
    let cx = rt.request_cx_with_budget(
        Budget::new().with_deadline(asupersync::time::wall_now() + Duration::from_secs(5)),
    );
    rt.block_on(async {
        let writer = expect_outcome(
            SharedPgConnection::connect(&cx, cfg.clone()).await,
            "connect healthy Session writer",
        );
        let observer = expect_outcome(
            SharedPgConnection::connect(&cx, cfg).await,
            "connect healthy Session observer",
        );
        let original_backend = postgres_session_backend(&cx, &writer).await;
        let observer_backend = postgres_session_backend(&cx, &observer).await;
        let mut session = Session::new(writer);
        let events = record_session_finalization(&mut session);
        for commit in [true, false] {
            let table = sqlmodel_e2e::unique_table("session_healthy_finish");
            expect_outcome(
                session
                    .connection()
                    .execute(&cx, &format!("CREATE TABLE {table} (marker INTEGER)"), &[])
                    .await,
                "create healthy Session marker table",
            );
            expect_outcome(
                session.begin(&cx).await,
                "begin healthy Session transaction",
            );
            expect_outcome(
                session
                    .connection()
                    .execute(&cx, &format!("INSERT INTO {table} VALUES (1)"), &[])
                    .await,
                "insert healthy Session marker",
            );
            let visible_before = count(&cx, &observer, &table, "uncommitted visibility").await;
            let finalized = if commit {
                session.commit(&cx).await
            } else {
                session.rollback(&cx).await
            };
            let still_in_transaction = session.in_transaction();
            let finish_events = std::mem::take(&mut *events.lock().expect("finalization events"));
            let persisted = count(&cx, &observer, &table, "healthy finalization durability").await;
            let backend_after = postgres_session_backend(&cx, session.connection()).await;
            expect_outcome(
                observer
                    .execute(&cx, &format!("DROP TABLE {table}"), &[])
                    .await,
                "remove healthy Session marker table",
            );

            eprintln!(
                "PostgreSQL Session healthy finalization: commit={commit}, outcome={finalized:?}, \
                 persisted={persisted}, backend={backend_after}, events={finish_events:?}"
            );
            expect_outcome(finalized, "healthy Session finalization");
            assert_ne!(
                observer_backend, original_backend,
                "observer must be independent"
            );
            assert_eq!(visible_before, 0);
            assert_eq!(persisted, i64::from(commit));
            assert!(!still_in_transaction);
            assert_eq!(backend_after, original_backend);
            let expected_events = if commit {
                vec!["before_commit", "after_commit"]
            } else {
                vec!["after_rollback"]
            };
            assert_eq!(finish_events, expected_events);
        }
        session
            .into_connection()
            .close(&cx)
            .await
            .expect("close healthy Session writer");
        observer
            .close(&cx)
            .await
            .expect("close healthy Session observer");
    });
}

#[test]
fn postgres_session_retry_does_not_replay_after_commit_callback_failure() {
    let Some(cfg) = postgres_session_config() else {
        return;
    };
    let _watchdog = SessionWatchdog::start("PostgreSQL Session committed callback failure");
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production Session runtime");
    let cx = rt.request_cx_with_budget(
        Budget::new().with_deadline(asupersync::time::wall_now() + Duration::from_secs(5)),
    );
    rt.block_on(async {
        let writer = expect_outcome(
            SharedPgConnection::connect(&cx, cfg.clone()).await,
            "connect retry Session writer",
        );
        let observer = expect_outcome(
            SharedPgConnection::connect(&cx, cfg).await,
            "connect independent retry observer",
        );
        let original_backend = postgres_session_backend(&cx, &writer).await;
        let observer_backend = postgres_session_backend(&cx, &observer).await;
        let table = sqlmodel_e2e::unique_table("session_commit_callback");
        // Duplicates are allowed: a replay must remain visible as a second
        // durable row, rather than being hidden by a constraint violation.
        expect_outcome(
            writer
                .execute(&cx, &format!("CREATE TABLE {table} (marker INTEGER)"), &[])
                .await,
            "create retry callback marker table",
        );
        let mut session = Session::new(writer);
        let callback_calls = Arc::new(AtomicUsize::new(0));
        let callback_counter = Arc::clone(&callback_calls);
        session.on_after_commit(move || {
            if callback_counter.fetch_add(1, Ordering::Relaxed) == 0 {
                Err(Error::Timeout)
            } else {
                Ok(())
            }
        });
        let body_calls = AtomicUsize::new(0);
        let insert_sql = format!("INSERT INTO {table} VALUES (1)");
        let policy = RetryPolicy::immediate().max_attempts(2);
        let retried = session
            .with_retry(&cx, &policy, async |cx, session| {
                body_calls.fetch_add(1, Ordering::Relaxed);
                session
                    .connection()
                    .execute(cx, &insert_sql, &[])
                    .await
                    .map(|_| 7)
            })
            .await;
        let attempts = body_calls.load(Ordering::Relaxed);
        let notifications = callback_calls.load(Ordering::Relaxed);
        let still_in_transaction = session.in_transaction();
        let persisted = count(
            &cx,
            &observer,
            &table,
            "durable rows after callback failure",
        )
        .await;
        let backend_after = postgres_session_backend(&cx, session.connection()).await;
        let healthy_query = session.connection().query(&cx, "SELECT 7", &[]).await;

        // Even the unfixed replay path cleans its fixture before the RED
        // assertion, after the observer has independently counted both rows.
        expect_outcome(
            observer
                .execute(&cx, &format!("DROP TABLE {table}"), &[])
                .await,
            "remove retry callback marker table",
        );
        session
            .into_connection()
            .close(&cx)
            .await
            .expect("close retry Session writer");
        observer.close(&cx).await.expect("close retry observer");

        eprintln!(
            "PostgreSQL Session callback failure: outcome={retried:?}, attempts={attempts}, \
             notifications={notifications}, persisted={persisted}, \
             original_backend={original_backend}, backend_after={backend_after}"
        );
        assert!(
            Error::Timeout.is_retryable(),
            "the callback must return a retryable error"
        );
        assert!(
            matches!(retried, Outcome::Err(Error::Timeout)),
            "return the original callback timeout without replaying committed work, got {retried:?}"
        );
        assert_eq!(attempts, 1, "the acknowledged commit must fence replay");
        assert_eq!(notifications, 1, "notify the completed commit only once");
        assert_eq!(
            persisted, 1,
            "the observer must see exactly one durable write"
        );
        assert!(!still_in_transaction);
        assert_ne!(
            observer_backend, original_backend,
            "observer must be independent"
        );
        assert_eq!(
            backend_after, original_backend,
            "callback failure must preserve the healthy backend"
        );
        let healthy_rows = expect_outcome(
            healthy_query,
            "connection remains usable after callback failure",
        );
        assert_eq!(
            healthy_rows[0].get_as::<i64>(0).expect("healthy SELECT 7"),
            7
        );
    });
}

/// A server-side statement counter, where the server keeps one.
#[derive(Clone, Copy)]
enum StatementCounter {
    Prepares,
    Executes,
}

/// Read the counter from the same connection the session uses (both are
/// per-session values). `None` where the server has no such counter.
async fn statement_counter<C: Connection>(
    cx: &Cx,
    conn: &C,
    dialect: Dialect,
    which: StatementCounter,
    label: &str,
) -> Option<i64> {
    match (dialect, which) {
        (Dialect::Mysql, StatementCounter::Prepares) => {
            let rows = expect_outcome(
                conn.query(cx, "SHOW SESSION STATUS LIKE 'Com_stmt_prepare'", &[])
                    .await,
                label,
            );
            Some(
                rows[0]
                    .get_named::<String>("Value")
                    .unwrap()
                    .parse()
                    .unwrap(),
            )
        }
        (Dialect::Mysql, StatementCounter::Executes) => {
            let rows = expect_outcome(
                conn.query(cx, "SHOW SESSION STATUS LIKE 'Com_stmt_execute'", &[])
                    .await,
                label,
            );
            Some(
                rows[0]
                    .get_named::<String>("Value")
                    .unwrap()
                    .parse()
                    .unwrap(),
            )
        }
        (Dialect::Postgres, StatementCounter::Prepares) => {
            let rows = expect_outcome(
                conn.query(cx, "SELECT count(*) FROM pg_prepared_statements", &[])
                    .await,
                label,
            );
            Some(rows[0].get_as::<i64>(0).unwrap())
        }
        (Dialect::Postgres | Dialect::Sqlite, _) => None,
    }
}

/// What server-side statement reuse a `Session` actually gets, read from the
/// server: MySQL prepares each distinct statement once (the driver's
/// per-connection cache) and executes it per call; PostgreSQL prepares each
/// distinct statement once (the driver's 64-entry LRU cache) and executes it
/// per call; the SQLite drivers keep no statement cache. The README says exactly this.
struct StatementReuse;

impl OwnedScenario for StatementReuse {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        fresh_tables(cx, &conn, driver).await;
        // Seed outside the session so the gets below hit the database.
        for i in 1..=20 {
            expect_outcome(
                insert!(&Author::new(i, &format!("author{i}"), None))
                    .execute(cx, &conn)
                    .await,
                &format!("{d}: seed {i}"),
            );
        }
        let mut s = Session::new(conn);
        let prepares_before = statement_counter(
            cx,
            s.connection(),
            dialect,
            StatementCounter::Prepares,
            &format!("{d}: prepares before"),
        )
        .await;
        let executes_before = statement_counter(
            cx,
            s.connection(),
            dialect,
            StatementCounter::Executes,
            &format!("{d}: executes before"),
        )
        .await;
        for i in 1..=20i64 {
            let author: Option<Author> =
                expect_outcome(s.get(cx, i).await, &format!("{d}: get {i}"));
            assert_eq!(
                author.map(|a| a.name),
                Some(format!("author{i}")),
                "{d}: get {i}"
            );
        }
        let prepares_after = statement_counter(
            cx,
            s.connection(),
            dialect,
            StatementCounter::Prepares,
            &format!("{d}: prepares after"),
        )
        .await;
        let executes_after = statement_counter(
            cx,
            s.connection(),
            dialect,
            StatementCounter::Executes,
            &format!("{d}: executes after"),
        )
        .await;
        match dialect {
            Dialect::Mysql => {
                assert_eq!(
                    prepares_after.unwrap() - prepares_before.unwrap(),
                    1,
                    "{d}: the session's SELECT by key is prepared once"
                );
                assert_eq!(
                    executes_after.unwrap() - executes_before.unwrap(),
                    20,
                    "{d}: and executed per get"
                );
                eprintln!("{d}: 20 gets = 1 COM_STMT_PREPARE + 20 COM_STMT_EXECUTE (driver cache)");
            }
            Dialect::Postgres => {
                assert_eq!(
                    prepares_after.unwrap() - prepares_before.unwrap(),
                    1,
                    "{d}: the session's SELECT by key is prepared once"
                );
                eprintln!("{d}: 20 gets = 1 Parse + 20 Execute (driver cache)");
            }
            Dialect::Sqlite => {
                eprintln!("{d}: no statement cache in the driver; every query is prepared afresh");
            }
        }
    }
}

/// Drop and recreate the four tables the session scenarios share.
async fn fresh_tables<C: Connection>(cx: &Cx, conn: &C, driver: &DriverUnderTest) {
    let d = driver.name();
    let dialect = driver.dialect();
    let q = |t: &str| dialect.quote_identifier(t);
    for t in [
        <AuthorTag as Model>::TABLE_NAME,
        <Book as Model>::TABLE_NAME,
        <Tag as Model>::TABLE_NAME,
        <Author as Model>::TABLE_NAME,
    ] {
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {}", q(t)), &[])
                .await,
            &format!("{d}: drop stale {t}"),
        );
    }
    if dialect == Dialect::Sqlite {
        expect_outcome(
            conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await,
            &format!("{d}: enable foreign keys"),
        );
    }
    for stmt in SchemaBuilder::new()
        .dialect(dialect)
        .create_table::<Author>()
        .create_table::<Tag>()
        .create_table::<Book>()
        .create_table::<AuthorTag>()
        .build()
    {
        expect_outcome(
            conn.execute(cx, &stmt, &[]).await,
            &format!("{d}: ddl `{stmt}`"),
        );
    }
}

/// Every relationship loader uses the complete mapped model, including joined
/// parent rows and single-table subtype restrictions.
struct InheritedRelationshipLoads;

impl OwnedScenario for InheritedRelationshipLoads {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        for table in [
            InheritedLink::TABLE_NAME,
            BulkChild::TABLE_NAME,
            BulkParent::TABLE_NAME,
            InheritedAnimal::TABLE_NAME,
        ] {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE IF EXISTS {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                d,
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<BulkParent>()
            .create_table::<BulkChild>()
            .create_table::<InheritedAnimal>()
            .create_table::<InheritedCat>()
            .create_table::<InheritedLink>()
            .build()
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let mut seed = Session::new(CapturingConnection::new(conn));
        seed.add_all(&[
            BulkChild::new(Some(1), "owner-1", "joined-one"),
            BulkChild::new(Some(2), "owner-1", "joined-two"),
            BulkChild::new(Some(3), "owner-2", "joined-three"),
        ]);
        for (id, owner_id, kind) in [(1, 1, "cat"), (2, 1, "dog"), (3, 2, "cat")] {
            seed.add(&InheritedAnimal {
                id,
                owner_id,
                name: format!("{kind}-{id}"),
                kind: kind.into(),
            });
        }
        for (owner_id, child_id) in [(1, 1), (1, 2), (1, 3), (2, 3)] {
            seed.add(&InheritedLink { owner_id, child_id });
        }
        expect_outcome(seed.commit(cx).await, d);

        let mut session = Session::new(seed.into_connection());
        // Resolve UNIQUE child fields and alternate parent fields through the
        // complete joined projection, retaining the actual model identity.
        let by_detail = Lazy::<BulkChild>::from_fk_columns("joined-three", &["detail"]);
        assert!(expect_outcome(session.load_lazy(&by_detail, cx).await, d));
        let found = by_detail.get().unwrap();
        assert_eq!(found.id, Some(3), "{d}");
        assert_eq!(found.parent.id, Some(3), "{d}");
        assert_eq!(found.parent.name, "owner-2", "{d}");
        assert!(session.contains(found), "{d}: enrolled by the surviving PK");
        let mut by_parent = Lazy::<BulkChild>::from_fk_columns("owner-2", &["name"]);
        assert_eq!(
            expect_outcome(by_parent.load(cx, &mut session).await, d)
                .unwrap()
                .detail,
            "joined-three"
        );
        let ambiguous = Lazy::<BulkChild>::from_fk_columns("owner-1", &["name"]);
        let before = session.tracked_count();
        assert!(
            matches!(session.load_lazy(&ambiguous, cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("ambiguous to-one relationship")),
            "{d}"
        );
        assert!(!ambiguous.is_loaded());
        assert_eq!(
            session.tracked_count(),
            before,
            "{d}: no ambiguous result prefix"
        );
        let cat = Lazy::<InheritedCat>::from_fk_columns("cat-1", &["name"]);
        assert!(expect_outcome(session.load_lazy(&cat, cx).await, d));
        assert_eq!(cat.get().unwrap().id, 1, "{d}");
        assert!(cat.get().unwrap().computed_name.is_empty(), "{d}");
        let sibling = Lazy::<InheritedCat>::from_fk_columns("dog-2", &["name"]);
        assert!(!expect_outcome(session.load_lazy(&sibling, cx).await, d));
        assert!(
            sibling.is_loaded() && sibling.get().is_none(),
            "{d}: alternate lookup preserves subtype ownership"
        );
        let owners = || {
            [
                InheritedOwner::new(1),
                InheritedOwner::new(2),
                InheritedOwner::new(3),
            ]
        };
        let mut initial = owners();
        session.connection().clear();
        assert_eq!(
            expect_outcome(
                session
                    .load_many(cx, &initial, |owner| &owner.joined_one)
                    .await,
                d
            ),
            3
        );
        assert_eq!(
            session.connection().statements().len(),
            1,
            "{d}: joined lazy batch"
        );
        for owner in &initial {
            let child = owner.joined_one.get().unwrap();
            assert_eq!(child.id, Some(owner.id), "{d}");
            assert_eq!(child.parent.id, child.id, "{d}: hydrate the base key");
            assert_eq!(
                child.parent.name,
                if owner.id < 3 { "owner-1" } else { "owner-2" },
                "{d}"
            );
            assert!(session.contains(child), "{d}");
        }
        session.connection().clear();
        assert_eq!(
            expect_outcome(
                session
                    .load_many(cx, &initial, |owner| &owner.single_one)
                    .await,
                d
            ),
            2
        );
        assert_eq!(
            session.connection().statements().len(),
            1,
            "{d}: subtype lazy batch"
        );
        assert!(initial[1].single_one.is_loaded(), "{d}");
        assert!(
            initial[1].single_one.get().is_none(),
            "{d}: sibling row must not become a cat"
        );

        session.connection().clear();
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut initial,
                        |owner| &mut owner.joined_children,
                        |owner| Value::Text(format!("owner-{}", owner.id))
                    )
                    .await,
                d
            ),
            3
        );
        assert_eq!(
            session.connection().statements().len(),
            1,
            "{d}: one joined collection batch"
        );
        let joined_ids = |children: &RelatedMany<BulkChild>| {
            let mut ids = children
                .iter()
                .map(|child| child.id.unwrap())
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids
        };
        let cat_ids = |children: &RelatedMany<InheritedCat>| {
            let mut ids = children.iter().map(|child| child.id).collect::<Vec<_>>();
            ids.sort_unstable();
            ids
        };
        assert_eq!(
            joined_ids(&initial[0].joined_children),
            [1, 2],
            "{d}: relationship FK is in the base table"
        );
        assert_eq!(joined_ids(&initial[1].joined_children), [3], "{d}");
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut initial,
                        |owner| &mut owner.single_children,
                        |owner| Value::BigInt(owner.id)
                    )
                    .await,
                d
            ),
            2
        );
        assert_eq!(
            cat_ids(&initial[0].single_children),
            [1],
            "{d}: omit sibling from one-to-many"
        );
        assert_eq!(cat_ids(&initial[1].single_children), [3], "{d}");

        assert_eq!(
            expect_outcome(
                session
                    .load_many_to_many(
                        cx,
                        &mut initial,
                        |owner| &mut owner.joined_links,
                        |owner| Value::BigInt(owner.id),
                        &INHERITED_LINK
                    )
                    .await,
                d
            ),
            4
        );
        assert_eq!(joined_ids(&initial[0].joined_links), [1, 2, 3], "{d}");
        assert_eq!(joined_ids(&initial[1].joined_links), [3], "{d}");
        for child in initial[0].joined_links.iter() {
            assert!(
                !child.parent.name.is_empty(),
                "{d}: link query must hydrate the base row"
            );
            assert!(
                session.contains(child),
                "{d}: link-loaded children are tracked"
            );
            assert!(child.computed_child_label.is_empty(), "{d}");
            assert!(child.parent.computed_parent_label.is_empty(), "{d}");
        }
        assert_eq!(
            expect_outcome(
                session
                    .load_many_to_many(
                        cx,
                        &mut initial,
                        |owner| &mut owner.single_links,
                        |owner| Value::BigInt(owner.id),
                        &INHERITED_LINK
                    )
                    .await,
                d
            ),
            3
        );
        assert_eq!(
            cat_ids(&initial[0].single_links),
            [1, 3],
            "{d}: omit sibling even when its link exists"
        );
        assert_eq!(cat_ids(&initial[1].single_links), [3], "{d}");

        // Current base-table FK values determine pending collection membership.
        let mut moved = initial[0]
            .joined_children
            .iter()
            .find(|child| child.id == Some(1))
            .unwrap()
            .clone();
        let deleted = initial[0]
            .joined_children
            .iter()
            .find(|child| child.id == Some(2))
            .unwrap()
            .clone();
        moved.parent.name = "owner-2".into();
        moved.detail = "edited-through-inherited-collection".into();
        session.mark_dirty(&moved);
        session.delete(&deleted);
        session.add(&BulkChild::new(Some(4), "owner-1", "pending-joined"));
        let mut pending = owners();
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut pending,
                        |owner| &mut owner.joined_children,
                        |owner| Value::Text(format!("owner-{}", owner.id))
                    )
                    .await,
                d
            ),
            3
        );
        assert_eq!(
            joined_ids(&pending[0].joined_children),
            [4],
            "{d}: pending base FK membership"
        );
        assert_eq!(
            joined_ids(&pending[1].joined_children),
            [1, 3],
            "{d}: moved base FK membership"
        );
        assert_eq!(session.pending_new_count(), 1, "{d}");
        assert_eq!(session.pending_dirty_count(), 1, "{d}");
        assert_eq!(session.pending_delete_count(), 1, "{d}");
        expect_outcome(session.commit(cx).await, d);
        let persisted = expect_outcome(
            select!(BulkChild)
                .filter(Expr::qualified(BulkChild::TABLE_NAME, "id").eq(1_i64))
                .one(cx, session.connection())
                .await,
            d,
        );
        assert_eq!(
            persisted.parent.name, "owner-2",
            "{d}: persist base row edit"
        );
        assert_eq!(
            persisted.detail, "edited-through-inherited-collection",
            "{d}: persist child row edit"
        );
        let mut after = owners();
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut after,
                        |owner| &mut owner.joined_children,
                        |owner| Value::Text(format!("owner-{}", owner.id))
                    )
                    .await,
                d
            ),
            3
        );
        assert_eq!(joined_ids(&after[0].joined_children), [4], "{d}");
        assert_eq!(joined_ids(&after[1].joined_children), [1, 3], "{d}");

        for table in [
            InheritedLink::TABLE_NAME,
            BulkChild::TABLE_NAME,
            BulkParent::TABLE_NAME,
            InheritedAnimal::TABLE_NAME,
        ] {
            expect_outcome(
                session
                    .connection()
                    .execute(
                        cx,
                        &format!("DROP TABLE {}", dialect.quote_table(table)),
                        &[],
                    )
                    .await,
                d,
            );
        }
    }
}

/// Relationship collections reconcile database membership with pending Session
/// changes, track their children, and refresh clean rows without losing rollback.
struct CollectionUnitOfWork;

impl OwnedScenario for CollectionUnitOfWork {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        fresh_tables(cx, &conn, driver).await;
        let mut seed = Session::new(CapturingConnection::new(conn));
        seed.add_all(&[
            Author::new(1, "One", None),
            Author::new(2, "Two", None),
            Author::new(3, "Outside requested parents", None),
        ]);
        seed.add_all(&[
            book(1, 1, "Move", "collection-1"),
            book(2, 1, "Delete", "collection-2"),
            book(3, 2, "Clean", "collection-3"),
            book(5, 3, "Move into requested parents", "collection-5"),
        ]);
        seed.add_all(&[Tag::new(1, "One"), Tag::new(2, "Two"), Tag::new(3, "Clean")]);
        seed.add_all(&[
            AuthorTag {
                author_id: 1,
                tag_id: 1,
            },
            AuthorTag {
                author_id: 1,
                tag_id: 2,
            },
            AuthorTag {
                author_id: 1,
                tag_id: 3,
            },
            AuthorTag {
                author_id: 2,
                tag_id: 1,
            },
        ]);
        expect_outcome(
            seed.commit(cx).await,
            &format!("{d}: seed collection state"),
        );
        let mut session = Session::new(seed.into_connection());
        let parents = || [Author::new(1, "One", None), Author::new(2, "Two", None)];
        let mut initial = parents();
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut initial,
                        |author| &mut author.books,
                        |author| Value::BigInt(author.id)
                    )
                    .await,
                d
            ),
            3
        );
        let mut moved = initial[0]
            .books
            .iter()
            .find(|book| book.id == 1)
            .unwrap()
            .clone();
        let deleted = initial[0]
            .books
            .iter()
            .find(|book| book.id == 2)
            .unwrap()
            .clone();
        let mut incoming = expect_outcome(session.get::<Book>(cx, 5_i64).await, d).unwrap();
        expect_outcome(session.begin(cx).await, d);
        moved.author_id = 2;
        moved.title = "Moved locally".into();
        session.mark_dirty(&moved);
        incoming.author_id = 1;
        incoming.title = "Moved into requested parents locally".into();
        session.mark_dirty(&incoming);
        session.delete(&deleted);
        session.add(&book(4, 1, "Pending insert", "collection-4"));
        let books = dialect.quote_table(Book::TABLE_NAME);
        let tags = dialect.quote_table(Tag::TABLE_NAME);
        let raw_update = |table: &str, column: &str| {
            format!(
                "UPDATE {table} SET {} = {} WHERE {} = {}",
                dialect.quote_identifier(column),
                dialect.placeholder(1),
                dialect.quote_identifier("id"),
                dialect.placeholder(2),
            )
        };
        expect_outcome(
            session
                .connection()
                .execute(
                    cx,
                    &raw_update(&books, "title"),
                    &[Value::Text("Uncommitted refresh".into()), Value::BigInt(3)],
                )
                .await,
            d,
        );

        let mut pending = parents();
        session.connection().clear();
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut pending,
                        |author| &mut author.books,
                        |author| Value::BigInt(author.id)
                    )
                    .await,
                d
            ),
            4
        );
        let book_values = |author: &Author| {
            let mut values = author
                .books
                .iter()
                .map(|book| (book.id, book.author_id, book.title.clone()))
                .collect::<Vec<_>>();
            values.sort();
            values
        };
        assert_eq!(
            book_values(&pending[0]),
            [
                (4, 1, "Pending insert".to_string()),
                (5, 1, "Moved into requested parents locally".to_string()),
            ],
            "{d}"
        );
        assert_eq!(
            book_values(&pending[1]),
            [
                (1, 2, "Moved locally".to_string()),
                (3, 2, "Uncommitted refresh".to_string()),
            ],
            "{d}"
        );
        assert_eq!(session.pending_new_count(), 1, "{d}");
        assert_eq!(session.pending_dirty_count(), 2, "{d}");
        assert_eq!(session.pending_delete_count(), 1, "{d}");
        assert_eq!(
            expect_outcome(session.get::<Book>(cx, 3_i64).await, d)
                .unwrap()
                .title,
            "Uncommitted refresh",
            "{d}: collection refresh updates the clean identity"
        );
        let statements = session.connection().statements();
        assert_eq!(statements.len(), 1, "{d}: one read and no implicit flush");
        assert!(statements[0].0.starts_with("SELECT"), "{d}");
        expect_outcome(session.rollback(cx).await, d);
        let mut restored = parents();
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut restored,
                        |author| &mut author.books,
                        |author| Value::BigInt(author.id)
                    )
                    .await,
                d
            ),
            3
        );
        assert_eq!(
            book_values(&restored[0]),
            [(1, 1, "Move".to_string()), (2, 1, "Delete".to_string()),],
            "{d}"
        );
        assert_eq!(
            book_values(&restored[1]),
            [(3, 2, "Clean".to_string())],
            "{d}"
        );

        let mut initial = parents();
        assert_eq!(
            expect_outcome(
                session
                    .load_many_to_many(
                        cx,
                        &mut initial,
                        |author| &mut author.tags,
                        |author| Value::BigInt(author.id),
                        &AUTHOR_TAGS,
                    )
                    .await,
                d
            ),
            4
        );
        for tag in initial[0].tags.iter() {
            assert!(
                session.contains(tag),
                "{d}: linked children must join the identity map"
            );
        }
        let mut edited = initial[0]
            .tags
            .iter()
            .find(|tag| tag.id == 1)
            .unwrap()
            .clone();
        let deleted = initial[0]
            .tags
            .iter()
            .find(|tag| tag.id == 2)
            .unwrap()
            .clone();
        expect_outcome(session.begin(cx).await, d);
        edited.label = "Edited through collection".into();
        session.mark_dirty(&edited);
        session.delete(&deleted);
        session.add(&Tag::new(4, "No link row"));
        expect_outcome(
            session
                .connection()
                .execute(
                    cx,
                    &raw_update(&tags, "label"),
                    &[
                        Value::Text("Uncommitted tag refresh".into()),
                        Value::BigInt(3),
                    ],
                )
                .await,
            d,
        );
        let mut pending = parents();
        session.connection().clear();
        assert_eq!(
            expect_outcome(
                session
                    .load_many_to_many(
                        cx,
                        &mut pending,
                        |author| &mut author.tags,
                        |author| Value::BigInt(author.id),
                        &AUTHOR_TAGS,
                    )
                    .await,
                d
            ),
            3
        );
        let tag_values = |author: &Author| {
            let mut values = author
                .tags
                .iter()
                .map(|tag| (tag.id, tag.label.clone()))
                .collect::<Vec<_>>();
            values.sort();
            values
        };
        assert_eq!(
            tag_values(&pending[0]),
            [
                (1, "Edited through collection".to_string()),
                (3, "Uncommitted tag refresh".to_string()),
            ],
            "{d}"
        );
        assert_eq!(
            tag_values(&pending[1]),
            [(1, "Edited through collection".to_string())],
            "{d}"
        );
        assert_eq!(
            session.pending_new_count(),
            1,
            "{d}: an unlinked insert stays pending"
        );
        assert_eq!(session.pending_dirty_count(), 1, "{d}");
        assert_eq!(session.pending_delete_count(), 1, "{d}");
        assert_eq!(session.connection().statements().len(), 1, "{d}");
        expect_outcome(session.rollback(cx).await, d);

        let mut restored = parents();
        assert_eq!(
            expect_outcome(
                session
                    .load_many_to_many(
                        cx,
                        &mut restored,
                        |author| &mut author.tags,
                        |author| Value::BigInt(author.id),
                        &AUTHOR_TAGS,
                    )
                    .await,
                d
            ),
            4
        );
        assert_eq!(
            tag_values(&restored[0]),
            [
                (1, "One".to_string()),
                (2, "Two".to_string()),
                (3, "Clean".to_string()),
            ],
            "{d}"
        );
        let mut persisted = restored[0]
            .tags
            .iter()
            .find(|tag| tag.id == 3)
            .unwrap()
            .clone();
        persisted.label = "Persisted through collection".into();
        session.mark_dirty(&persisted);
        expect_outcome(session.commit(cx).await, d);
        let durable = expect_outcome(
            select!(Tag)
                .filter(Expr::col("id").eq(3_i64))
                .one(cx, session.connection())
                .await,
            d,
        );
        assert_eq!(durable.label, "Persisted through collection", "{d}");
        assert_eq!(count(cx, session.connection(), &tags, d).await, 3, "{d}");
        for table in [
            AuthorTag::TABLE_NAME,
            Book::TABLE_NAME,
            Tag::TABLE_NAME,
            Author::TABLE_NAME,
        ] {
            expect_outcome(
                session
                    .connection()
                    .execute(
                        cx,
                        &format!("DROP TABLE {}", dialect.quote_table(table)),
                        &[],
                    )
                    .await,
                d,
            );
        }
    }
}

const NATIVE_COLLECTION_LINK: LinkTableInfo = LinkTableInfo::composite(
    "e2e_session_native_collection_links",
    &["parent_tenant", "parent_code"],
    &["child_id"],
);

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_native_collection_children")]
struct NativeCollectionChild {
    #[sqlmodel(primary_key)]
    id: i64,
    tenant: i64,
    code: String,
    label: String,
    #[sqlmodel(computed)]
    computed_label: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_session_native_collection_parents")]
struct NativeCollectionParent {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    code: String,
    #[sqlmodel(relationship(model = "NativeCollectionChild", local_keys = ["tenant", "code"], remote_keys = ["tenant", "code"]))]
    children: RelatedMany<NativeCollectionChild>,
    #[sqlmodel(relationship(
        model = "NativeCollectionChild", many_to_many,
        link_table(table = "e2e_session_native_collection_links", local_columns = ["parent_tenant", "parent_code"], remote_columns = ["child_id"])
    ))]
    linked: RelatedMany<NativeCollectionChild>,
}

/// Native comparisons determine membership; computed Rust fields are defaulted
/// during hydration and must never appear in a database column projection.
struct NativeCollectionMembership;

impl OwnedScenario for NativeCollectionMembership {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = dialect.quote_table(NativeCollectionChild::TABLE_NAME);
        let links = dialect.quote_table(NATIVE_COLLECTION_LINK.table_name);
        for table in [&links, &table] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                d,
            );
        }
        let code_type = if dialect == Dialect::Mysql {
            "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
        } else {
            "VARCHAR(255)"
        };
        for sql in [
            format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, tenant BIGINT NOT NULL, code {code_type} NOT NULL, label VARCHAR(255) NOT NULL)"
            ),
            format!(
                "CREATE TABLE {links} (parent_tenant BIGINT NOT NULL, parent_code {code_type} NOT NULL, child_id BIGINT NOT NULL)"
            ),
            format!(
                "INSERT INTO {table} VALUES (1,7,'Alpha','one'),(2,7,'alpha','two'),(3,7,'Beta','three'),(4,7,'Pending','four'),(5,7,'pending','five'),(6,8,'Alpha','six')"
            ),
            format!(
                "INSERT INTO {links} VALUES (7,'ALPHA',1),(7,'alpha',2),(7,'Alpha',3),(8,'Alpha',6)"
            ),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let mut session = Session::new(conn);
        let mut moved =
            expect_outcome(session.get::<NativeCollectionChild>(cx, 1_i64).await, d).unwrap();
        let deleted =
            expect_outcome(session.get::<NativeCollectionChild>(cx, 2_i64).await, d).unwrap();
        moved.code = "Pending".into();
        moved.label = "moved locally".into();
        session.mark_dirty(&moved);
        session.delete(&deleted);
        for (id, code) in [(9, "Pending"), (10, "pending")] {
            session.add(&NativeCollectionChild {
                id,
                tenant: 7,
                code: code.into(),
                label: "unflushed".into(),
                computed_label: String::new(),
            });
        }
        let mut parents = [
            (7, "Alpha"),
            (7, "alpha"),
            (7, "BETA"),
            (7, "Pending"),
            (7, "pending"),
            (8, "ALPHA"),
            (9, "Alpha"),
        ]
        .map(|(tenant, code)| NativeCollectionParent {
            tenant,
            code: code.into(),
            children: RelatedMany::with_key_columns(&["tenant", "code"], &["tenant", "code"]),
            linked: RelatedMany::with_link_table(NATIVE_COLLECTION_LINK),
        });
        let mut expected_children = Vec::new();
        let mut expected_links = Vec::new();
        for parent in &parents {
            let params = parent.primary_key_value();
            let rows = expect_outcome(
                session
                    .connection()
                    .query(
                        cx,
                        &format!(
                            "SELECT id FROM {table} WHERE tenant = {} AND code = {} ORDER BY id",
                            dialect.placeholder(1),
                            dialect.placeholder(2),
                        ),
                        &params,
                    )
                    .await,
                d,
            );
            let stored: Vec<i64> = rows
                .iter()
                .map(|row| row.get_named("id").unwrap())
                .collect();
            let mut expected: Vec<_> = stored
                .iter()
                .copied()
                .filter(|id| ![1, 2].contains(id))
                .collect();
            if stored.contains(&4) {
                expected.extend([1, 9]);
            }
            if stored.contains(&5) {
                expected.push(10);
            }
            expected.sort_unstable();
            expected_children.push(expected);
            let rows = expect_outcome(session.connection().query(cx, &format!(
                "SELECT child_id FROM {links} WHERE parent_tenant = {} AND parent_code = {} ORDER BY child_id",
                dialect.placeholder(1), dialect.placeholder(2),
            ), &params).await, d);
            let expected: Vec<i64> = rows
                .iter()
                .map(|row| row.get_named("child_id").unwrap())
                .filter(|id| *id != 2)
                .collect();
            expected_links.push(expected);
        }
        assert_eq!(
            expect_outcome(
                session
                    .load_one_to_many(
                        cx,
                        &mut parents,
                        |parent| &mut parent.children,
                        |parent| Value::Array(parent.primary_key_value()),
                    )
                    .await,
                d
            ),
            expected_children.iter().map(Vec::len).sum::<usize>()
        );
        assert_eq!(
            expect_outcome(
                session
                    .load_many_to_many_pk(
                        cx,
                        &mut parents,
                        |parent| &mut parent.linked,
                        Model::primary_key_value,
                        &NATIVE_COLLECTION_LINK,
                    )
                    .await,
                d
            ),
            expected_links.iter().map(Vec::len).sum::<usize>()
        );
        for (index, parent) in parents.iter().enumerate() {
            let mut children: Vec<_> = parent.children.iter().map(|child| child.id).collect();
            let mut linked: Vec<_> = parent.linked.iter().map(|child| child.id).collect();
            children.sort_unstable();
            linked.sort_unstable();
            assert_eq!(
                children, expected_children[index],
                "{d}: native child membership"
            );
            assert_eq!(linked, expected_links[index], "{d}: native link membership");
            for child in parent.children.iter().chain(parent.linked.iter()) {
                assert!(
                    child.computed_label.is_empty(),
                    "{d}: computed field defaults during hydration"
                );
                if child.id == moved.id {
                    assert_eq!(child.label, moved.label, "{d}: local edit survives");
                }
            }
        }
        assert_eq!(session.pending_new_count(), 2, "{d}");
        assert_eq!(session.pending_dirty_count(), 1, "{d}");
        assert_eq!(session.pending_delete_count(), 1, "{d}");
        assert!(
            !session.in_transaction(),
            "{d}: collection reads do not flush"
        );
        let rows = expect_outcome(
            session
                .connection()
                .query(cx, &format!("SELECT id FROM {table}"), &[])
                .await,
            d,
        );
        assert_eq!(rows.len(), 6, "{d}: pending writes remain pending");
        expect_outcome(session.rollback(cx).await, d);
        assert_eq!(
            expect_outcome(session.get::<NativeCollectionChild>(cx, 1_i64).await, d)
                .unwrap()
                .code,
            "Alpha",
            "{d}"
        );
        for table in [&links, &table] {
            expect_outcome(
                session
                    .connection()
                    .execute(cx, &format!("DROP TABLE {table}"), &[])
                    .await,
                d,
            );
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_pending_natural_keys")]
struct PendingNaturalTarget {
    #[sqlmodel(primary_key)]
    id: i64,
    tenant: i64,
    code: String,
}

/// Resolve pending natural keys using native collation without writing rows.
struct PendingNaturalKeys;

impl OwnedScenario for PendingNaturalKeys {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = dialect.quote_table(PendingNaturalTarget::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            d,
        );
        let code_type = if dialect == Dialect::Mysql {
            "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
        } else {
            "VARCHAR(255)"
        };
        expect_outcome(
            conn.execute(cx, &format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, tenant BIGINT NOT NULL, code {code_type} NOT NULL, UNIQUE (tenant, code))"
            ), &[]).await,
            d,
        );
        let mut session = Session::new(conn);
        for (id, tenant) in [(1, 7), (2, 8)] {
            session.add(&PendingNaturalTarget {
                id,
                tenant,
                code: "Alpha".into(),
            });
        }
        for (tenant, code, expected) in [
            (7, "Alpha", Some(1_i64)),
            (8, "Alpha", Some(2)),
            (
                7,
                "ALPHA",
                if dialect == Dialect::Mysql {
                    Some(1)
                } else {
                    None
                },
            ),
            (9, "Alpha", None),
            (7, "missing", None),
        ] {
            let related = Lazy::<PendingNaturalTarget>::from_fk_columns(
                Value::Array(vec![Value::BigInt(tenant), Value::from(code)]),
                &["tenant", "code"],
            );
            assert_eq!(
                expect_outcome(session.load_lazy(&related, cx).await, d),
                expected.is_some(),
                "{d}: pending lookup ({tenant}, {code})",
            );
            assert!(
                related.is_loaded(),
                "{d}: missing keys also publish a complete cache"
            );
            assert_eq!(related.get().map(|target| target.id), expected, "{d}");
        }
        assert_eq!(session.pending_new_count(), 2, "{d}");
        assert!(
            !session.in_transaction(),
            "{d}: reads must not start a write transaction"
        );
        let stored = expect_outcome(
            session
                .connection()
                .query(cx, &format!("SELECT id FROM {table}"), &[])
                .await,
            d,
        );
        assert!(
            stored.is_empty(),
            "{d}: pending lookups must not flush inserts"
        );

        session.add(&PendingNaturalTarget {
            id: 3,
            tenant: 7,
            code: "Alpha".into(),
        });
        let ambiguous = Lazy::<PendingNaturalTarget>::from_fk_columns(
            Value::Array(vec![Value::BigInt(7), Value::from("Alpha")]),
            &["tenant", "code"],
        );
        assert!(
            matches!(session.load_lazy(&ambiguous, cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("ambiguous to-one relationship")),
            "{d}"
        );
        assert!(!ambiguous.is_loaded(), "{d}");
        assert_eq!(session.pending_new_count(), 3, "{d}");
        expect_outcome(session.rollback(cx).await, d);
        assert_eq!(session.pending_new_count(), 0, "{d}");
        expect_outcome(
            session
                .connection()
                .execute(cx, &format!("DROP TABLE {table}"), &[])
                .await,
            d,
        );
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_merge_keys")]
struct MergeKeyRecord {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key, column = "record_key")]
    key: String,
    name: String,
    #[sqlmodel(skip)]
    local_note: String,
    #[sqlmodel(skip)]
    cached_target: Lazy<PendingNaturalTarget>,
}

impl MergeKeyRecord {
    fn detached(key: &str, name: &str) -> Self {
        let cached_target = Lazy::from_fk(99_i64);
        cached_target
            .set_loaded(Some(PendingNaturalTarget {
                id: 99,
                tenant: 7,
                code: "cached relationship".into(),
            }))
            .unwrap();
        Self {
            tenant: 7,
            key: key.into(),
            name: name.into(),
            local_note: "caller-only state".into(),
            cached_target,
        }
    }
}

struct MergeDatabaseIdentity;

impl OwnedScenario for MergeDatabaseIdentity {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = dialect.quote_table(MergeKeyRecord::TABLE_NAME);
        let key_type = match dialect {
            Dialect::Sqlite => "TEXT COLLATE NOCASE",
            Dialect::Mysql => "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
            Dialect::Postgres => "VARCHAR(255)",
        };
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            d,
        );
        expect_outcome(
            conn.execute(cx, &format!(
                "CREATE TABLE {table} (tenant BIGINT NOT NULL, record_key {key_type} NOT NULL, name VARCHAR(255) NOT NULL, PRIMARY KEY (tenant, record_key))"
            ), &[]).await,
            d,
        );
        expect_outcome(
            conn.execute(cx, &format!(
                "INSERT INTO {table} VALUES (7, 'Alpha', 'stored'), (8, 'Alpha', 'other tenant')"
            ), &[]).await,
            d,
        );
        // PostgreSQL's default text equality is case-sensitive. The same
        // lifecycle still runs there; native case aliases are exercised by
        // SQLite's NOCASE and MySQL/MariaDB's case-insensitive collation.
        let alias = if dialect == Dialect::Postgres {
            "Alpha"
        } else {
            "ALPHA"
        };
        let mut session = Session::new(CapturingConnection::new(conn));
        // No stored row exists for either spelling. A native comparison of
        // the pending key must decide whether merge updates the tracked clone
        // or queues a genuinely distinct second INSERT.
        let pending = MergeKeyRecord::detached("Draft", "pending");
        let token = session.add(&pending);
        let alias_key = [Value::BigInt(7), Value::from("DRAFT")];
        let case_sensitive = dialect == Dialect::Postgres;
        let looked_up =
            expect_outcome(session.get_by_pk::<MergeKeyRecord>(cx, &alias_key).await, d);
        assert_eq!(looked_up.is_some(), !case_sensitive, "{d}");
        let alias_update = expect_outcome(
            session
                .merge(cx, MergeKeyRecord::detached("DRAFT", "new value"), true)
                .await,
            d,
        );
        assert_eq!(
            alias_update.key,
            if case_sensitive { "DRAFT" } else { "Draft" },
            "{d}"
        );
        assert_eq!(alias_update.cached_target.get().unwrap().id, 99, "{d}");
        assert_eq!(alias_update.local_note, "caller-only state", "{d}");
        assert_eq!(
            session.pending_new_count(),
            if case_sensitive { 2 } else { 1 },
            "{d}"
        );
        assert_eq!(session.pending_dirty_count(), 0, "{d}");
        assert_eq!(
            session.tracked::<MergeKeyRecord>(&token).unwrap().name,
            if case_sensitive {
                "pending"
            } else {
                "new value"
            },
            "{d}"
        );
        assert!(!session.in_transaction(), "{d}: comparison did not flush");
        session.connection().clear();
        expect_outcome(session.flush(cx).await, d);
        assert_eq!(
            session
                .connection()
                .statements()
                .iter()
                .filter(|(sql, _)| sql.starts_with("INSERT "))
                .count(),
            if case_sensitive { 2 } else { 1 },
            "{d}"
        );
        expect_outcome(session.rollback(cx).await, d);
        assert!(session.tracked::<MergeKeyRecord>(&token).is_none(), "{d}");
        let merged = expect_outcome(
            session
                .merge(cx, MergeKeyRecord::detached(alias, "merged"), true)
                .await,
            &format!("{d}: merge stored composite identity"),
        );
        assert_eq!(merged.key, "Alpha", "{d}: retain the stored spelling");
        assert_eq!(merged.tenant, 7, "{d}");
        assert_eq!(merged.local_note, "caller-only state", "{d}");
        assert_eq!(
            merged.cached_target.get().unwrap().code,
            "cached relationship",
            "{d}"
        );
        assert!(session.contains(&merged), "{d}: returned object is tracked");
        assert_eq!(session.tracked_count(), 1, "{d}");
        assert_eq!(
            session.pending_new_count(),
            0,
            "{d}: an alias is not an INSERT"
        );
        assert_eq!(session.pending_dirty_count(), 1, "{d}");

        session.connection().clear();
        expect_outcome(session.commit(cx).await, d);
        let writes = session.connection().statements();
        assert_eq!(
            writes
                .iter()
                .filter(|(sql, _)| sql.starts_with("UPDATE "))
                .count(),
            1,
            "{d}: {writes:?}"
        );
        assert!(
            !writes.iter().any(|(sql, _)| sql.starts_with("INSERT ")),
            "{d}: {writes:?}"
        );
        let rows = expect_outcome(
            session
                .connection()
                .query(
                    cx,
                    &format!("SELECT tenant, record_key, name FROM {table} ORDER BY tenant"),
                    &[],
                )
                .await,
            d,
        );
        assert_eq!(rows.len(), 2, "{d}");
        assert_eq!(rows[0].get_as::<String>(1).unwrap(), "Alpha", "{d}");
        assert_eq!(rows[0].get_as::<String>(2).unwrap(), "merged", "{d}");
        assert_eq!(rows[1].get_as::<String>(2).unwrap(), "other tenant", "{d}");

        // Another alias must resolve to that same expired identity. Rolling
        // back its UPDATE must restore the committed snapshot, not the merge.
        let changed = expect_outcome(
            session
                .merge(cx, MergeKeyRecord::detached(alias, "rolled back"), true)
                .await,
            d,
        );
        expect_outcome(session.flush(cx).await, d);
        expect_outcome(session.rollback(cx).await, d);
        let key = [Value::BigInt(7), Value::from("Alpha")];
        let restored =
            expect_outcome(session.get_by_pk::<MergeKeyRecord>(cx, &key).await, d).unwrap();
        assert_eq!(
            restored.name, "merged",
            "{d}: rollback restores stored state"
        );
        assert_eq!(session.tracked_count(), 1, "{d}");
        assert_eq!(changed.key, "Alpha", "{d}");

        let unchanged = expect_outcome(
            session
                .merge(cx, MergeKeyRecord::detached(alias, "merged"), true)
                .await,
            d,
        );
        assert_eq!(session.pending_dirty_count(), 0, "{d}: no redundant UPDATE");
        assert_eq!(unchanged.local_note, "caller-only state", "{d}");
        session.delete(&unchanged);
        assert!(
            matches!(
                session.merge(cx, MergeKeyRecord::detached(alias, "must not resurrect"), true).await,
                Outcome::Err(Error::Custom(message)) if message.contains("pending deletion")
            ),
            "{d}"
        );
        assert_eq!(session.pending_delete_count(), 1, "{d}");
        assert_eq!(session.pending_new_count(), 0, "{d}");
        expect_outcome(session.rollback(cx).await, d);

        // Autoflush must not erase the equality witness before merge can see
        // that the alias identifies a pending deletion.
        let mut session = Session::with_config(
            session.into_connection(),
            sqlmodel::SessionConfig {
                auto_flush: true,
                ..Default::default()
            },
        );
        let stored =
            expect_outcome(session.get_by_pk::<MergeKeyRecord>(cx, &key).await, d).unwrap();
        session.delete(&stored);
        session.connection().clear();
        assert!(
            matches!(
                session.merge(cx, MergeKeyRecord::detached(alias, "must not insert"), true).await,
                Outcome::Err(Error::Custom(message)) if message.contains("pending deletion")
            ),
            "{d}"
        );
        assert_eq!(session.pending_delete_count(), 1, "{d}");
        assert!(
            !session
                .connection()
                .statements()
                .iter()
                .any(|(sql, _)| sql.starts_with("DELETE ") || sql.starts_with("INSERT ")),
            "{d}: reject before dispatching writes"
        );
        expect_outcome(session.rollback(cx).await, d);

        // Checked assignment rejects an invalid value before changing any
        // fields, and accepts a renamed natural-key column without rebuilding.
        let mut assigned = MergeKeyRecord::detached("before", "local");
        assert!(
            assigned
                .set_primary_key("tenant", Value::from("not an integer"))
                .is_err(),
            "{d}"
        );
        assert_eq!(assigned.tenant, 7, "{d}");
        assert!(
            assigned
                .set_primary_key("name", Value::from("not a key"))
                .is_err(),
            "{d}"
        );
        assigned
            .set_primary_key("record_key", Value::from("after"))
            .unwrap();
        assert_eq!(assigned.key, "after", "{d}");
        assert_eq!(assigned.local_note, "caller-only state", "{d}");
        assert_eq!(assigned.cached_target.get().unwrap().id, 99, "{d}");

        expect_outcome(
            session
                .connection()
                .execute(cx, &format!("DROP TABLE {table}"), &[])
                .await,
            d,
        );
    }
}

#[test]
fn merge_preserves_database_identity_on_every_available_driver() {
    let ran = run_owned_on_every_driver(&Cx::for_testing(), &MergeDatabaseIdentity);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
}

/// Row-derived lazy relationships preserve mapped columns and resolve complete
/// composite primary keys through both Session and the LazyLoader adapter.
struct CompositeLazyLoads;

impl OwnedScenario for CompositeLazyLoads {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let targets = dialect.quote_table(CompositeLazyTarget::TABLE_NAME);
        let owners = dialect.quote_table(CompositeLazyOwner::TABLE_NAME);
        for table in [&owners, &targets] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                d,
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<CompositeLazyTarget>()
            .create_table::<CompositeLazyOwner>()
            .build()
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        expect_outcome(
            conn.execute(
                cx,
                &format!(
                    "CREATE UNIQUE INDEX {} ON {targets} ({}, {})",
                    dialect.quote_identifier("e2e_session_lazy_target_labels"),
                    dialect.quote_identifier("tenant"),
                    dialect.quote_identifier("label"),
                ),
                &[],
            )
            .await,
            d,
        );
        if dialect == Dialect::Mysql {
            expect_outcome(conn.execute(cx, &format!(
                "ALTER TABLE {targets} MODIFY {} VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL",
                dialect.quote_identifier("label"),
            ), &[]).await, d);
        }
        let mut session = Session::new(CapturingConnection::new(conn));
        session.add_all(&[
            CompositeLazyTarget {
                tenant: 7,
                id: 11,
                label: "Correct tuple".into(),
            },
            CompositeLazyTarget {
                tenant: 11,
                id: 7,
                label: "Reversed tuple".into(),
            },
            CompositeLazyTarget {
                tenant: 8,
                id: 11,
                label: "Correct tuple".into(),
            },
            CompositeLazyTarget {
                tenant: 7,
                id: 7,
                label: "Unrequested crossed pair".into(),
            },
            CompositeLazyTarget {
                tenant: 11,
                id: 11,
                label: "Another unrequested crossed pair".into(),
            },
        ]);
        for (id, target_tenant, target_id) in [
            (1, Some(7), Some(11)),
            (2, Some(7), None),
            (3, Some(11), Some(7)),
            (4, Some(8), Some(11)),
            (5, Some(7), Some(11)),
            (6, Some(99), Some(11)),
            (7, None, Some(11)),
        ] {
            let target_label = match (target_tenant, target_id) {
                (Some(7 | 8), Some(11)) => Some("Correct tuple".into()),
                (Some(11), Some(7)) => Some("Reversed tuple".into()),
                (Some(_), Some(_)) => Some("Missing label".into()),
                _ => None,
            };
            session.add(&CompositeLazyOwner {
                id,
                target_tenant,
                target_id,
                target_label,
                target: Lazy::empty(),
                by_label: Lazy::empty(),
            });
        }
        expect_outcome(session.commit(cx).await, d);
        let mut session = Session::new(session.into_connection());
        let owner = expect_outcome(session.get::<CompositeLazyOwner>(cx, 1_i64).await, d)
            .expect("stored composite owner");
        let batch_owner = owner.clone();
        let mut direct = owner.target.clone();
        assert_eq!(
            owner.target.fk_columns(),
            Some(&["target_key", "tenant"][..])
        );
        assert_eq!(
            owner.target.fk(),
            Some(&Value::Array(vec![Value::BigInt(11), Value::BigInt(7)])),
            "{d}: derive retains local mapped-column order"
        );

        session.connection().clear();
        assert!(expect_outcome(
            session.load_lazy(&owner.target, cx).await,
            d
        ));
        let target = owner.target.get().expect("Session-loaded target");
        assert_eq!(
            (target.tenant, target.id),
            (7, 11),
            "{d}: Session tuple lookup"
        );
        assert_eq!(target.label, "Correct tuple");
        let statements = session.connection().statements();
        assert_eq!(statements.len(), 1, "{d}: one composite SELECT");
        assert_eq!(statements[0].1, [Value::BigInt(7), Value::BigInt(11)]);

        session.expunge(target);
        session.connection().clear();
        let target = expect_outcome(direct.load(cx, &mut session).await, d)
            .expect("direct Lazy::load target");
        assert_eq!(
            (target.tenant, target.id),
            (7, 11),
            "{d}: LazyLoader tuple lookup"
        );
        assert_eq!(target.label, "Correct tuple");
        assert_eq!(session.connection().statements().len(), 1);
        assert_eq!(
            session.connection().statements()[0].1,
            [Value::BigInt(7), Value::BigInt(11)]
        );

        let mut absent = expect_outcome(session.get::<CompositeLazyOwner>(cx, 2_i64).await, d)
            .expect("nullable composite owner");
        assert!(
            absent.target.is_empty(),
            "{d}: one NULL FK component is absent"
        );
        session.connection().clear();
        assert!(!expect_outcome(
            session.load_lazy(&absent.target, cx).await,
            d
        ));
        assert!(expect_outcome(absent.target.load(cx, &mut session).await, d).is_none());
        assert!(session.connection().statements().is_empty());

        let mut alternate = Lazy::<CompositeLazyTarget>::from_fk_columns(
            Value::Array(vec![Value::BigInt(7), Value::from("Correct tuple")]),
            &["tenant", "label"],
        );
        assert!(expect_outcome(session.load_lazy(&alternate, cx).await, d));
        let found = expect_outcome(alternate.load(cx, &mut session).await, d).unwrap();
        assert_eq!(
            (found.tenant, found.id),
            (7, 11),
            "{d}: alternate tuple resolves real PK"
        );
        assert_eq!(
            session.connection().statements().len(),
            1,
            "{d}: alternate result cached"
        );
        let ambiguous = Lazy::<CompositeLazyTarget>::from_fk_columns("Correct tuple", &["label"]);
        let before = session.tracked_count();
        assert!(
            matches!(session.load_lazy(&ambiguous, cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("ambiguous to-one relationship")),
            "{d}"
        );
        assert!(!ambiguous.is_loaded());
        assert_eq!(
            session.tracked_count(),
            before,
            "{d}: no incomplete alternate tuple enrollment"
        );

        // Resolve complete tuples across tenants in one SELECT. Distinct
        // requested pairs deliberately have existing crossed-pair distractors,
        // so independent IN lists would incorrectly enroll additional rows.
        let mut session = Session::new(session.into_connection());
        let mut batch = vec![batch_owner];
        for id in [3_i64, 4, 5, 6, 2, 7] {
            batch.push(
                expect_outcome(session.get::<CompositeLazyOwner>(cx, id).await, d)
                    .expect("batch owner"),
            );
        }
        session.connection().clear();
        assert_eq!(
            expect_outcome(
                session
                    .load_many::<CompositeLazyOwner, CompositeLazyTarget, _>(cx, &batch, |owner| {
                        &owner.target
                    })
                    .await,
                d
            ),
            4,
            "{d}: duplicate parents count independently"
        );
        assert!(batch.iter().all(|owner| owner.target.is_loaded()));
        for (owner, expected) in batch.iter().zip([
            Some((7, 11)),
            Some((11, 7)),
            Some((8, 11)),
            Some((7, 11)),
            None,
            None,
            None,
        ]) {
            assert_eq!(
                owner.target.get().map(|target| (target.tenant, target.id)),
                expected,
                "{d}: complete cache for owner {}",
                owner.id
            );
        }
        for (tenant, id) in [(7, 7), (11, 11)] {
            assert!(
                !session.contains(&CompositeLazyTarget {
                    tenant,
                    id,
                    label: String::new()
                }),
                "{d}: unrequested crossed pair ({tenant}, {id}) was not enrolled"
            );
        }
        let statements = session.connection().statements();
        assert_eq!(
            statements.len(),
            1,
            "{d}: one query for the entire composite batch"
        );
        assert!(statements[0].0.starts_with("SELECT"));
        assert_eq!(
            statements[0].1,
            [
                Value::BigInt(7),
                Value::BigInt(11),
                Value::BigInt(11),
                Value::BigInt(7),
                Value::BigInt(8),
                Value::BigInt(11),
                Value::BigInt(7),
                Value::BigInt(11),
                Value::BigInt(99),
                Value::BigInt(11),
            ]
        );
        assert_eq!(
            expect_outcome(
                session
                    .load_many::<CompositeLazyOwner, CompositeLazyTarget, _>(cx, &batch, |owner| {
                        &owner.target
                    })
                    .await,
                d
            ),
            0
        );
        assert_eq!(
            session.connection().statements().len(),
            1,
            "{d}: complete caches are reused"
        );

        session.connection().clear();
        assert_eq!(
            expect_outcome(
                session.load_many(cx, &batch, |owner| &owner.by_label).await,
                d
            ),
            4
        );
        for owner in &batch {
            assert_eq!(
                owner
                    .by_label
                    .get()
                    .map(|target| (target.tenant, target.id)),
                owner.target.get().map(|target| (target.tenant, target.id)),
                "{d}: derived alternate lookup for owner {}",
                owner.id,
            );
        }
        assert_eq!(
            session.connection().statements().len(),
            1,
            "{d}: one alternate-key batch"
        );

        if dialect == Dialect::Mysql {
            let aliases: Vec<_> = ["CORRECT TUPLE", "Correct tuple"]
                .into_iter()
                .enumerate()
                .map(|(id, label)| {
                    let mut owner = batch[0].clone();
                    owner.id = id as i64;
                    owner.by_label = Lazy::from_fk_columns(
                        Value::Array(vec![Value::from(label), Value::BigInt(7)]),
                        &["label", "tenant"],
                    );
                    owner
                })
                .collect();
            session.connection().clear();
            assert_eq!(
                expect_outcome(
                    session
                        .load_many(cx, &aliases, |owner| &owner.by_label)
                        .await,
                    d
                ),
                2
            );
            for owner in &aliases {
                let found = owner.by_label.get().unwrap();
                assert_eq!(
                    (found.tenant, found.id),
                    (7, 11),
                    "{d}: database collation owns both aliases"
                );
            }
            assert_eq!(session.connection().statements().len(), 1, "{d}");
            let ambiguous =
                Lazy::<CompositeLazyTarget>::from_fk_columns("CORRECT TUPLE", &["label"]);
            assert!(
                matches!(session.load_lazy(&ambiguous, cx).await,
                Outcome::Err(Error::Custom(message)) if message.contains("ambiguous to-one relationship")),
                "{d}: collation ambiguity is not resolved arbitrarily"
            );
            assert!(!ambiguous.is_loaded());
        }

        let mut changed = batch[0].by_label.get().unwrap().clone();
        changed.label = "Moved locally".into();
        session.mark_dirty(&changed);
        let deleted = batch[2].by_label.get().unwrap().clone();
        session.delete(&deleted);
        let inserted = CompositeLazyTarget {
            tenant: 4,
            id: 44,
            label: "Pending alternate".into(),
        };
        session.add(&inserted);
        let pending: Vec<_> = [
            (7_i64, "Correct tuple"),
            (7, "Moved locally"),
            (8, "Correct tuple"),
            (4, "Pending alternate"),
        ]
        .into_iter()
        .enumerate()
        .map(|(id, (tenant, label))| {
            let mut owner = batch[0].clone();
            owner.id = id as i64;
            owner.by_label = Lazy::from_fk_columns(
                Value::Array(vec![Value::from(label), Value::BigInt(tenant)]),
                &["label", "tenant"],
            );
            owner
        })
        .collect();
        assert_eq!(
            expect_outcome(
                session
                    .load_many(cx, &pending, |owner| &owner.by_label)
                    .await,
                d
            ),
            2
        );
        assert!(
            pending[0].by_label.get().is_none(),
            "{d}: old key no longer owns pending object"
        );
        assert_eq!(
            pending[1].by_label.get().unwrap().label,
            changed.label,
            "{d}"
        );
        assert!(
            pending[2].by_label.get().is_none(),
            "{d}: pending DELETE wins"
        );
        assert_eq!(
            pending[3].by_label.get().unwrap().id,
            inserted.id,
            "{d}: pending INSERT visible"
        );
        assert_eq!(session.pending_dirty_count(), 1, "{d}");
        assert_eq!(session.pending_delete_count(), 1, "{d}");
        assert_eq!(session.pending_new_count(), 1, "{d}");
        expect_outcome(session.commit(cx).await, d);
        let durable = expect_outcome(
            session
                .get_by_pk::<CompositeLazyTarget>(cx, &[7_i64.into(), 11_i64.into()])
                .await,
            d,
        )
        .unwrap();
        assert_eq!(
            durable.label, "Moved locally",
            "{d}: alternate-loaded edits persist"
        );
        assert!(
            expect_outcome(
                session
                    .get_by_pk::<CompositeLazyTarget>(cx, &[8_i64.into(), 11_i64.into()])
                    .await,
                d
            )
            .is_none()
        );
        assert_eq!(
            expect_outcome(
                session
                    .get_by_pk::<CompositeLazyTarget>(cx, &[4_i64.into(), 44_i64.into()])
                    .await,
                d
            )
            .unwrap()
            .label,
            inserted.label,
            "{d}"
        );

        for table in [&owners, &targets] {
            expect_outcome(
                session
                    .connection()
                    .execute(cx, &format!("DROP TABLE {table}"), &[])
                    .await,
                d,
            );
        }
    }
}

/// What the identity map guarantees on a real database (counted through the
/// capturing connection), and the N+1 detector on real loads: a per-parent
/// loop crosses the threshold, one batch load does not.
struct IdentityAndLoads;

impl OwnedScenario for IdentityAndLoads {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let authors = dialect.quote_identifier(<Author as Model>::TABLE_NAME);
        fresh_tables(cx, &conn, driver).await;
        let mut s = Session::new(CapturingConnection::new(conn));
        let selects = |s: &Session<CapturingConnection<C>>| {
            s.connection()
                .statements()
                .iter()
                .filter(|(sql, _)| sql.starts_with("SELECT"))
                .count()
        };

        for i in 1..=5 {
            s.add(&Author::new(i, &format!("author{i}"), None));
            for j in 1..=2 {
                s.add(&book(
                    i * 10 + j,
                    i,
                    &format!("book{i}-{j}"),
                    &format!("isbn-{i}-{j}"),
                ));
            }
        }
        expect_outcome(s.commit(cx).await, &format!("{d}: seed"));

        // 1. A second get for a tracked object issues no SELECT.
        s.connection().clear();
        let first: Author = expect_outcome(s.get(cx, 1i64).await, &format!("{d}: get 1"))
            .unwrap_or_else(|| panic!("{d}: author 1 missing"));
        assert_eq!(selects(&s), 1, "{d}: the first get queries");
        let again: Author = expect_outcome(s.get(cx, 1i64).await, &format!("{d}: get 1 again"))
            .unwrap_or_else(|| panic!("{d}: author 1 missing"));
        assert_eq!(
            selects(&s),
            1,
            "{d}: the second get is served by the identity map"
        );
        assert_eq!(first.name, again.name, "{d}");

        // 2. A change made behind the session's back is invisible until expire.
        expect_outcome(
            s.connection()
                .execute(
                    cx,
                    &format!(
                        "UPDATE {authors} SET {} = 'renamed' WHERE {} = 1",
                        dialect.quote_identifier("name"),
                        dialect.quote_identifier("id")
                    ),
                    &[],
                )
                .await,
            &format!("{d}: rename behind the session"),
        );
        let stale: Author = expect_outcome(s.get(cx, 1i64).await, &format!("{d}: get stale"))
            .unwrap_or_else(|| panic!("{d}: author 1 missing"));
        assert_eq!(
            stale.name, "author1",
            "{d}: identity map still serves the old state"
        );
        s.expire(&stale, None);
        assert!(s.is_expired(&stale), "{d}");
        let before = selects(&s);
        let fresh: Author = expect_outcome(s.get(cx, 1i64).await, &format!("{d}: get fresh"))
            .unwrap_or_else(|| panic!("{d}: author 1 missing"));
        assert_eq!(selects(&s), before + 1, "{d}: expire forces one reload");
        assert_eq!(fresh.name, "renamed", "{d}: reloaded state");

        // 3. refresh reloads immediately.
        expect_outcome(
            s.connection()
                .execute(
                    cx,
                    &format!(
                        "UPDATE {authors} SET {} = 'refreshed' WHERE {} = 1",
                        dialect.quote_identifier("name"),
                        dialect.quote_identifier("id")
                    ),
                    &[],
                )
                .await,
            &format!("{d}: rename again"),
        );
        let refreshed: Author =
            expect_outcome(s.refresh(cx, &fresh).await, &format!("{d}: refresh"))
                .unwrap_or_else(|| panic!("{d}: author 1 missing on refresh"));
        assert_eq!(refreshed.name, "refreshed", "{d}");

        // 4. N+1 detection: five per-parent loads of the same relationship
        // cross a threshold of 3; one batch load for the same parents does not.
        s.enable_n1_detection(3);
        s.reset_n1_tracking();
        let mut parents: Vec<Author> = (1..=5)
            .map(|i| Author::new(i, &format!("author{i}"), None))
            .collect();
        s.connection().clear();
        for parent in &mut parents {
            let loaded = expect_outcome(
                s.load_one_to_many(
                    cx,
                    std::slice::from_mut(parent),
                    |a| &mut a.books,
                    |a| Value::from(a.id),
                )
                .await,
                &format!("{d}: per-parent load"),
            );
            assert_eq!(loaded, 2, "{d}: two books per author");
        }
        assert_eq!(selects(&s), 5, "{d}: one SELECT per parent");
        let stats = s.n1_stats().expect("detection enabled");
        assert_eq!(stats.total_loads, 5, "{d}: {stats:?}");
        assert_eq!(
            stats.potential_n1, 1,
            "{d}: the loop is reported once: {stats:?}"
        );

        s.reset_n1_tracking();
        s.connection().clear();
        let mut parents: Vec<Author> = (1..=5)
            .map(|i| Author::new(i, &format!("author{i}"), None))
            .collect();
        let loaded = expect_outcome(
            s.load_one_to_many(cx, &mut parents, |a| &mut a.books, |a| Value::from(a.id))
                .await,
            &format!("{d}: batch load"),
        );
        assert_eq!(loaded, 10, "{d}");
        assert_eq!(selects(&s), 1, "{d}: one SELECT for the batch");
        let stats = s.n1_stats().expect("detection enabled");
        assert_eq!(stats.total_loads, 1, "{d}: {stats:?}");
        assert_eq!(
            stats.potential_n1, 0,
            "{d}: a batch load is not an N+1: {stats:?}"
        );

        // 5. Lazy many-to-one, per book, is the other N+1 shape.
        s.reset_n1_tracking();
        let library: Vec<Book> = (1..=5).map(|i| book(i * 10 + 1, i, "", "")).collect();
        for volume in &library {
            expect_outcome(
                s.load_lazy(&volume.author, cx).await,
                &format!("{d}: lazy author"),
            );
        }
        let stats = s.n1_stats().expect("detection enabled");
        assert_eq!(stats.total_loads, 5, "{d}: {stats:?}");
        assert_eq!(stats.potential_n1, 1, "{d}: {stats:?}");

        for t in [
            <AuthorTag as Model>::TABLE_NAME,
            <Book as Model>::TABLE_NAME,
            <Tag as Model>::TABLE_NAME,
            <Author as Model>::TABLE_NAME,
        ] {
            expect_outcome(
                s.connection()
                    .execute(
                        cx,
                        &format!("DROP TABLE {}", dialect.quote_identifier(t)),
                        &[],
                    )
                    .await,
                &format!("{d}: drop {t}"),
            );
        }
    }
}

/// Generated primary keys must not collapse distinct new objects or leave
/// their tracked snapshots addressed by NULL after a successful insert.
struct GeneratedKeys;

impl OwnedScenario for GeneratedKeys {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = dialect.quote_identifier(<GeneratedRecord as Model>::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            &format!("{d}: drop generated-key table"),
        );
        for statement in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<GeneratedRecord>()
            .build()
        {
            expect_outcome(conn.execute(cx, &statement, &[]).await, "generated-key DDL");
        }

        let mut session = Session::new(conn);
        let first = GeneratedRecord::new("first");
        let second = GeneratedRecord::new("second");
        let first_key = session.add(&first);
        let second_key = session.add(&second);
        assert_ne!(
            first_key, second_key,
            "{d}: NULL keys have separate identities"
        );
        assert_eq!(session.pending_new_count(), 2, "{d}");
        let withdrawn = session.add(&GeneratedRecord::new("withdrawn"));
        let detached = session.add(&GeneratedRecord::new("detached"));
        assert_eq!(session.pending_new_count(), 4, "{d}");
        session.delete_tracked(&withdrawn);
        session.expunge_tracked(&detached);
        assert!(session.tracked::<GeneratedRecord>(&withdrawn).is_none());
        assert!(session.tracked::<GeneratedRecord>(&detached).is_none());
        assert_eq!(
            session.pending_new_count(),
            2,
            "{d}: tokens remove exact pending clones"
        );
        expect_outcome(session.flush(cx).await, "flush generated keys");

        let mut inserted_first = session
            .tracked::<GeneratedRecord>(&first_key)
            .expect("first tracked object survives key assignment");
        let inserted_second = session
            .tracked::<GeneratedRecord>(&second_key)
            .expect("second tracked object survives key assignment");
        let first_id = inserted_first.id.expect("database generated first ID");
        let second_id = inserted_second.id.expect("database generated second ID");
        assert_ne!(first_id, second_id, "{d}: independently generated IDs");
        assert_eq!(inserted_first.local_notes, first.local_notes, "{d}");
        assert_eq!(inserted_second.local_notes, second.local_notes, "{d}");
        assert_eq!(first.id, None, "add stores a clone of the caller's object");
        assert_eq!(
            count(cx, session.connection(), &table, "inserted rows").await,
            2,
            "{d}"
        );
        assert_eq!(session.pending_new_count(), 0, "{d}");

        // Dirty tracking and identity lookup must now use the actual database key.
        inserted_first.name = "updated-first".into();
        session.mark_dirty(&inserted_first);
        expect_outcome(session.commit(cx).await, "commit generated-key update");
        let reloaded = expect_outcome(
            session.get::<GeneratedRecord>(cx, first_id).await,
            "get inserted object by generated key",
        )
        .expect("first row exists");
        assert_eq!(reloaded.name, "updated-first", "{d}");
        assert_eq!(
            session.tracked::<GeneratedRecord>(&first_key).unwrap().id,
            Some(first_id),
            "{d}: retained insertion token survives reload"
        );

        session.delete(&inserted_second);
        expect_outcome(session.commit(cx).await, "delete by generated key");
        assert_eq!(
            count(cx, session.connection(), &table, "after delete").await,
            1,
            "{d}"
        );

        let batch: Vec<_> = ["third", "fourth", "fifth"]
            .into_iter()
            .map(GeneratedRecord::new)
            .collect();
        session.add_all(&batch);
        assert_eq!(
            session.pending_new_count(),
            3,
            "{d}: add_all retains every NULL key"
        );
        expect_outcome(session.commit(cx).await, "commit generated-key batch");
        let rows = expect_outcome(
            session
                .connection()
                .query(cx, &format!("SELECT name FROM {table} ORDER BY name"), &[])
                .await,
            "read generated-key batch",
        );
        let names: Vec<String> = rows.iter().map(|row| row.get_as(0).unwrap()).collect();
        assert_eq!(names, ["fifth", "fourth", "third", "updated-first"], "{d}");

        // Failure after one generated insert still rolls the entire batch back.
        let mut session = Session::new(session.into_connection());
        session.add_all(&[
            GeneratedRecord::new("duplicate"),
            GeneratedRecord::new("duplicate"),
        ]);
        assert!(matches!(session.flush(cx).await, Outcome::Err(_)), "{d}");
        expect_outcome(session.rollback(cx).await, "rollback generated-key batch");
        assert_eq!(
            count(cx, session.connection(), &table, "after failed batch").await,
            4,
            "{d}"
        );
        session.add(&GeneratedRecord::new("recovered"));
        expect_outcome(session.commit(cx).await, "generated-key recovery");
        assert_eq!(
            count(cx, session.connection(), &table, "after recovery").await,
            5,
            "{d}"
        );
        expect_outcome(
            session
                .connection()
                .execute(cx, &format!("DROP TABLE {table}"), &[])
                .await,
            "drop generated-key table",
        );

        // A model containing only a generated key has no bound INSERT columns.
        let only_table = dialect.quote_identifier(<GeneratedOnly as Model>::TABLE_NAME);
        expect_outcome(
            session
                .connection()
                .execute(cx, &format!("DROP TABLE IF EXISTS {only_table}"), &[])
                .await,
            "drop stale generated-only table",
        );
        for statement in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<GeneratedOnly>()
            .build()
        {
            expect_outcome(
                session.connection().execute(cx, &statement, &[]).await,
                "generated-only DDL",
            );
        }
        let one = session.add(&GeneratedOnly { id: None });
        let two = session.add(&GeneratedOnly { id: None });
        expect_outcome(session.flush(cx).await, "flush default-only inserts");
        let one_id = session.tracked::<GeneratedOnly>(&one).unwrap().id.unwrap();
        let two_id = session.tracked::<GeneratedOnly>(&two).unwrap().id.unwrap();
        assert_ne!(
            one_id, two_id,
            "{d}: default-only inserts generate distinct keys"
        );
        let hydrated = session.tracked::<GeneratedOnly>(&one).unwrap();
        assert_eq!(session.add(&hydrated), one, "{d}: reuse the assigned ID");
        assert_eq!(session.pending_new_count(), 0, "{d}: no duplicate insert");
        expect_outcome(session.commit(cx).await, "commit default-only inserts");
        assert_eq!(
            count(cx, session.connection(), &only_table, "default-only rows").await,
            2,
            "{d}"
        );
        expect_outcome(
            session
                .connection()
                .execute(cx, &format!("DROP TABLE {only_table}"), &[])
                .await,
            "drop generated-only table",
        );
    }
}

/// Standalone plans must retain known identity and field metadata through SQL
/// execution, including inserts with different defaulted columns in one table.
struct StandaloneUnitOfWork;

impl OwnedScenario for StandaloneUnitOfWork {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let table = driver.dialect().quote_identifier(PlannedRecord::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            d,
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!(
                    "CREATE TABLE {table} (id BIGINT PRIMARY KEY, label VARCHAR(80) NOT NULL, \
                     annotation VARCHAR(80) NOT NULL DEFAULT 'db note', \
                     audit_tag VARCHAR(80) NOT NULL DEFAULT 'database')"
                ),
                &[],
            )
            .await,
            d,
        );

        let mut first = PlannedRecord {
            id: 1,
            display_name: "first".into(),
            annotation: Value::Default,
            audit_tag: "must not be inserted".into(),
        };
        let second = PlannedRecord {
            id: 2,
            display_name: "second".into(),
            annotation: Value::Text("explicit note".into()),
            audit_tag: "also omitted".into(),
        };
        let first_key = ObjectKey::try_from_model(&first).expect("complete first key");
        let second_key = ObjectKey::try_from_model(&second).expect("complete second key");
        let mut identities = IdentityMap::new();
        let first_ref = identities.insert(first.clone()).expect("known identity");
        assert!(Arc::ptr_eq(
            &first_ref,
            &identities.get::<PlannedRecord>(&[Value::Int(1)]).unwrap(),
        ));

        let mut uow = UnitOfWork::new();
        assert!(
            uow.track_new(&second, first_key).is_err(),
            "{d}: mismatched identity"
        );
        assert!(
            uow.compute_flush_plan().unwrap().is_empty(),
            "{d}: rejection queues nothing"
        );
        uow.track_new(&first, first_key)
            .expect("track defaulted insert");
        uow.track_new(&second, second_key)
            .expect("track explicit insert");
        let plan = uow.compute_flush_plan().expect("valid insert plan");
        let tx = expect_outcome(conn.begin(cx).await, d);
        assert_eq!(
            expect_outcome(
                plan.execute_in_transaction(cx, driver.dialect(), &tx).await,
                d,
            )
            .inserted,
            2,
            "{d}"
        );
        expect_outcome(tx.commit(cx).await, d);
        uow.clear();

        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT * FROM {table} ORDER BY id"), &[])
                .await,
            d,
        );
        assert_eq!(rows.len(), 2, "{d}");
        assert_eq!(
            rows[0].get_named::<String>("annotation").unwrap(),
            "db note",
            "{d}"
        );
        assert_eq!(
            rows[1].get_named::<String>("annotation").unwrap(),
            "explicit note",
            "{d}"
        );
        for row in &rows {
            assert_eq!(
                row.get_named::<String>("audit_tag").unwrap(),
                "database",
                "{d}"
            );
        }

        // Different INSERT shapes force separate statements. The first write
        // succeeds, the second conflicts, and the typed transaction rolls both
        // back without reacquiring the connection held by a network driver.
        let pending = PlannedRecord {
            id: 3,
            ..first.clone()
        };
        let duplicate = PlannedRecord {
            annotation: Value::Text("conflicting insert".into()),
            ..first.clone()
        };
        uow.track_new(&pending, ObjectKey::try_from_model(&pending).unwrap())
            .expect("track rollback witness");
        uow.track_new(&duplicate, first_key)
            .expect("track database conflict");
        let plan = uow.compute_flush_plan().expect("valid failing plan");
        let tx = expect_outcome(conn.begin(cx).await, d);
        assert!(
            matches!(
                plan.execute_in_transaction(cx, driver.dialect(), &tx).await,
                Outcome::Err(_)
            ),
            "{d}: expected duplicate primary key"
        );
        expect_outcome(tx.rollback(cx).await, d);
        uow.clear();
        assert_eq!(
            count(cx, &conn, &table, "rolled back standalone plan").await,
            2,
            "{d}: successful first statement must roll back with failed second statement"
        );

        first = PlannedRecord::from_row(&rows[0]).expect("read persisted defaults");
        uow.snapshot(first_key, &first)
            .expect("snapshot persistent object");
        first.display_name = "changed".into();
        first.audit_tag = "must not be updated".into();
        uow.track_dirty_auto(&first, first_key)
            .expect("track alias update");
        let plan = uow.compute_flush_plan().expect("valid update plan");
        let tx = expect_outcome(conn.begin(cx).await, d);
        assert_eq!(
            expect_outcome(
                plan.execute_in_transaction(cx, driver.dialect(), &tx).await,
                d,
            )
            .updated,
            1,
            "{d}"
        );
        expect_outcome(tx.commit(cx).await, d);
        uow.clear();
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT * FROM {table} WHERE id = 1"), &[])
                .await,
            d,
        );
        assert_eq!(
            rows[0].get_named::<String>("label").unwrap(),
            "changed",
            "{d}"
        );
        assert_eq!(
            rows[0].get_named::<String>("annotation").unwrap(),
            "db note",
            "{d}"
        );
        assert_eq!(
            rows[0].get_named::<String>("audit_tag").unwrap(),
            "database",
            "{d}"
        );

        uow.track_deleted(&first, first_key).expect("delete first");
        uow.track_deleted(&second, second_key)
            .expect("delete second");
        let plan = uow.compute_flush_plan().expect("valid delete plan");
        let tx = expect_outcome(conn.begin(cx).await, d);
        assert_eq!(
            expect_outcome(
                plan.execute_in_transaction(cx, driver.dialect(), &tx).await,
                d,
            )
            .deleted,
            2,
            "{d}"
        );
        expect_outcome(tx.commit(cx).await, d);
        assert_eq!(
            count(cx, &conn, &table, "standalone deletion").await,
            0,
            "{d}"
        );
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            d,
        );
    }
}

/// The batch-shaped entry points: `add_all` and the `sqlmodel_update` family
/// (dictionary update, patch-model update that leaves `None` alone, and the
/// `update_fields` filter), each proven on the database with raw SQL.
struct BatchOps;

impl OwnedScenario for BatchOps {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        use sqlmodel_core::validate::{SqlModelUpdate, UpdateOptions};
        use std::collections::HashMap;

        let d = driver.name();
        let dialect = driver.dialect();
        let authors = dialect.quote_identifier(<Author as Model>::TABLE_NAME);
        fresh_tables(cx, &conn, driver).await;
        let mut s = Session::new(conn);

        // add_all: fifty objects, one flush, one commit.
        let batch: Vec<Author> = (1..=50)
            .map(|i| Author::new(i, &format!("author{i}"), None))
            .collect();
        s.add_all(&batch);
        assert_eq!(s.pending_new_count(), 50, "{d}");
        expect_outcome(s.flush(cx).await, &format!("{d}: flush add_all"));
        expect_outcome(s.commit(cx).await, &format!("{d}: commit add_all"));
        assert_eq!(
            count(cx, s.connection(), &authors, "after add_all").await,
            50,
            "{d}"
        );
        assert_eq!(s.debug_state().tracked, 50, "{d}: all fifty tracked");

        // A duplicate key inside a later batch fails the flush with the
        // driver's constraint error; after rollback the session is usable.
        let conn = s.into_connection();
        let mut s = Session::new(conn);
        s.add_all(&[Author::new(51, "new", None), Author::new(1, "dup", None)]);
        match s.flush(cx).await {
            Outcome::Err(e) => {
                assert!(matches!(e, Error::Query(_)), "{d}: {e}");
                eprintln!("{d}: duplicate key in add_all surfaced as: {e}");
            }
            other => panic!("{d}: duplicate key must fail the flush, got {other:?}"),
        }
        expect_outcome(s.rollback(cx).await, &format!("{d}: rollback dup"));
        assert_eq!(
            count(cx, s.connection(), &authors, "after failed batch").await,
            50,
            "{d}: nothing from the failed batch persisted"
        );
        s.add(&Author::new(51, "new", None));
        expect_outcome(s.commit(cx).await, &format!("{d}: commit after rollback"));
        assert_eq!(
            count(cx, s.connection(), &authors, "after recovery").await,
            51,
            "{d}"
        );

        // sqlmodel_update from a map: both columns change.
        let mut five: Author = expect_outcome(s.get(cx, 5i64).await, &format!("{d}: get 5"))
            .unwrap_or_else(|| panic!("{d}: author 5 missing"));
        five.sqlmodel_update(
            HashMap::from([
                ("name".to_string(), serde_json::json!("Renamed")),
                ("email".to_string(), serde_json::json!("five@example.com")),
            ]),
            UpdateOptions::default(),
        )
        .expect("update from map");
        assert_eq!(five.name, "Renamed", "{d}");
        s.mark_dirty(&five);
        expect_outcome(s.commit(cx).await, &format!("{d}: commit map update"));
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 5).await,
            ("Renamed".to_string(), Some("five@example.com".to_string())),
            "{d}: map update persisted"
        );

        // sqlmodel_update_from a patch model: None fields do not overwrite.
        let mut five: Author = expect_outcome(s.get(cx, 5i64).await, &format!("{d}: get 5 again"))
            .unwrap_or_else(|| panic!("{d}: author 5 missing"));
        let patch = Author::new(5, "Patched", None);
        five.sqlmodel_update_from(&patch, UpdateOptions::default())
            .expect("update from patch");
        assert_eq!(five.name, "Patched", "{d}");
        assert_eq!(
            five.email.as_deref(),
            Some("five@example.com"),
            "{d}: a None in the patch leaves the field alone"
        );
        s.mark_dirty(&five);
        expect_outcome(s.commit(cx).await, &format!("{d}: commit patch update"));
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 5).await,
            ("Patched".to_string(), Some("five@example.com".to_string())),
            "{d}: patch update persisted, email kept"
        );

        // update_fields restricts which keys of the input apply.
        let mut five: Author = expect_outcome(s.get(cx, 5i64).await, &format!("{d}: get 5 third"))
            .unwrap_or_else(|| panic!("{d}: author 5 missing"));
        five.sqlmodel_update(
            HashMap::from([
                ("name".to_string(), serde_json::json!("Only")),
                (
                    "email".to_string(),
                    serde_json::json!("ignored@example.com"),
                ),
            ]),
            UpdateOptions::default().update_fields(["name"]),
        )
        .expect("filtered update");
        assert_eq!(five.name, "Only", "{d}");
        s.mark_dirty(&five);
        expect_outcome(s.commit(cx).await, &format!("{d}: commit filtered update"));
        assert_eq!(
            name_and_email(cx, s.connection(), &authors, 5).await,
            ("Only".to_string(), Some("five@example.com".to_string())),
            "{d}: update_fields kept email"
        );

        for t in [
            <AuthorTag as Model>::TABLE_NAME,
            <Book as Model>::TABLE_NAME,
            <Tag as Model>::TABLE_NAME,
            <Author as Model>::TABLE_NAME,
        ] {
            expect_outcome(
                s.connection()
                    .execute(
                        cx,
                        &format!("DROP TABLE {}", dialect.quote_identifier(t)),
                        &[],
                    )
                    .await,
                &format!("{d}: drop {t}"),
            );
        }
    }
}
