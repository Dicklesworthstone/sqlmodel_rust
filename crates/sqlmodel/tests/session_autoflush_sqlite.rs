#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "parents")]
struct Parent {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(model = "Child", foreign_key = "parent_id"))]
    children: RelatedMany<Child>,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "children")]
struct Child {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "parents.id")]
    parent_id: i64,
}

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        Outcome::Err(error) => panic!("database error: {error}"),
        Outcome::Cancelled(reason) => panic!("cancelled: {reason:?}"),
        Outcome::Panicked(panic) => panic!("panicked: {panic:?}"),
    }
}

#[test]
fn collection_sees_pending_children_while_autoflush_controls_database_visibility() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    for auto_flush in [false, true] {
        rt.block_on(async {
            let conn = SqliteConnection::open_memory().expect("SQLite");
            for ddl in [
                "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
                "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parents(id))",
                "INSERT INTO parents VALUES (1)",
            ] {
                ok(conn.execute(&cx, ddl, &[]).await);
            }
            let mut session = Session::with_config(
                conn,
                SessionConfig {
                    auto_flush,
                    ..SessionConfig::default()
                },
            );
            let mut parent = ok(session.get::<Parent>(&cx, 1_i64).await).expect("parent");
            let child = Child {
                id: 7,
                parent_id: 1,
            };
            session.add(&child);
            let count = ok(session
                .load_one_to_many(
                    &cx,
                    std::slice::from_mut(&mut parent),
                    |p| &mut p.children,
                    |p| Value::BigInt(p.id),
                )
                .await);
            assert_eq!(count, 1);
            assert_eq!(parent.children.get().expect("loaded collection"), std::slice::from_ref(&child));
            let stored = ok(session.connection().query(&cx, "SELECT id FROM children", &[]).await);
            assert_eq!(stored.len(), usize::from(auto_flush));
            if let Some(row) = stored.first() {
                assert_eq!(row.get_as::<i64>(0).unwrap(), child.id);
            }
            assert_eq!(session.in_transaction(), auto_flush);
            assert_eq!(session.pending_new_count(), usize::from(!auto_flush));
            ok(session.rollback(&cx).await);
            assert!(
                ok(session
                    .connection()
                    .query(&cx, "SELECT id FROM children", &[])
                    .await)
                .is_empty()
            );
            let mut refreshed = ok(session.get::<Parent>(&cx, 1_i64).await).expect("parent after rollback");
            let count = ok(session.load_one_to_many(
                &cx, std::slice::from_mut(&mut refreshed),
                |parent| &mut parent.children, |parent| Value::BigInt(parent.id),
            ).await);
            assert_eq!(count, 0);
            assert!(refreshed.children.get().expect("reloaded collection").is_empty());
        });
    }
}

#[test]
fn moving_children_survive_parent_deletion_and_transaction_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    for action in ["RESTRICT", "CASCADE"] {
        for new_parent in [false, true] {
            runtime.block_on(async {
                let connection = SqliteConnection::open_memory().unwrap();
                for sql in [
                    "PRAGMA foreign_keys = ON".to_string(),
                    "CREATE TABLE parents (id INTEGER PRIMARY KEY)".to_string(),
                    format!("CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parents(id) ON DELETE {action})"),
                    "INSERT INTO parents VALUES (1)".to_string(),
                    "INSERT INTO children VALUES (10, 1)".to_string(),
                ] {
                    ok(connection.execute(&cx, &sql, &[]).await);
                }
                if !new_parent {
                    ok(connection.execute(&cx, "INSERT INTO parents VALUES (2)", &[]).await);
                }
                let mut session = Session::new(connection);
                let old_parent = ok(session.get::<Parent>(&cx, 1_i64).await).unwrap();
                if !new_parent {
                    ok(session.begin(&cx).await);
                    ok(session.connection().execute(&cx, "UPDATE children SET parent_id = 2 WHERE id = 10", &[]).await);
                }
                let mut child = ok(session.get::<Child>(&cx, 10_i64).await).unwrap();
                if !new_parent {
                    // The first observation followed a raw write. Its cached
                    // snapshot cannot supply the FK restored by this rollback.
                    ok(session.rollback(&cx).await);
                }
                for commit in [false, true] {
                    if new_parent {
                        session.add(&Parent { id: 2, children: RelatedMany::new("parent_id") });
                    }
                    child.parent_id = 2;
                    session.mark_dirty(&child);
                    session.delete(&old_parent);
                    ok(session.flush(&cx).await);
                    let rows = ok(session.connection().query(&cx, "SELECT parent_id FROM children WHERE id = 10", &[]).await);
                    assert_eq!(rows[0].get_named::<i64>("parent_id").unwrap(), 2);
                    assert!(ok(session.get::<Parent>(&cx, 1_i64).await).is_none());
                    if commit {
                        ok(session.commit(&cx).await);
                        assert_eq!(ok(session.get::<Child>(&cx, 10_i64).await).unwrap().parent_id, 2);
                    } else {
                        ok(session.rollback(&cx).await);
                        child = ok(session.get::<Child>(&cx, 10_i64).await).unwrap();
                        assert_eq!(child.parent_id, 1);
                        assert!(ok(session.get::<Parent>(&cx, 1_i64).await).is_some());
                        assert_eq!(ok(session.get::<Parent>(&cx, 2_i64).await).is_none(), new_parent);
                    }
                }
            });
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "moving_owners")]
struct MovingOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "parents.id")]
    region_id: i64,
    tenant: i64,
    code: String,
    #[sqlmodel(relationship(
        model = "MovingItem",
        local_keys = ["code", "tenant"],
        remote_keys = ["owner_code", "owner_tenant"],
        cascade_delete
    ))]
    items: RelatedMany<MovingItem>,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "moving_items")]
struct MovingItem {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_tenant: Option<i64>,
    owner_code: Option<String>,
    detail: String,
}

#[test]
fn composite_cascade_moves_insert_prerequisites_and_recover_after_a_later_write_fails() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "CREATE TABLE moving_owners (id INTEGER PRIMARY KEY, region_id INTEGER REFERENCES parents(id), tenant INTEGER, code TEXT, UNIQUE(tenant, code))",
            "CREATE TABLE moving_items (id INTEGER PRIMARY KEY, owner_tenant INTEGER, owner_code TEXT, detail TEXT UNIQUE, FOREIGN KEY(owner_tenant, owner_code) REFERENCES moving_owners(tenant, code))",
            "INSERT INTO parents VALUES (1)",
            "INSERT INTO moving_owners VALUES (1, 1, 7, 'old')",
            "INSERT INTO moving_items VALUES (10, 7, 'old', 'kept')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let old = ok(session.get::<MovingOwner>(&cx, 1_i64).await).unwrap();
        let original = ok(session.get::<MovingItem>(&cx, 10_i64).await).unwrap();
        for fail_late in [true, false] {
            // Queue a new owner before the region it needs. The old owner's
            // ORM cascade must run after both INSERTs and the child's move.
            session.add(&MovingOwner {
                id: 2, region_id: 2, tenant: 8, code: "new".into(),
                items: RelatedMany::new("owner_code"),
            });
            session.add(&Parent { id: 2, children: RelatedMany::new("parent_id") });
            let mut moved = original.clone();
            moved.owner_tenant = Some(8);
            moved.owner_code = Some("new".into());
            session.mark_dirty(&moved);
            session.delete(&old);
            if fail_late {
                session.add(&MovingItem { id: 11, ..moved.clone() });
                assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
                assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
                ok(session.rollback(&cx).await);
                assert_eq!(ok(session.get::<MovingItem>(&cx, 10_i64).await), Some(original.clone()));
                assert!(ok(session.get::<MovingOwner>(&cx, 1_i64).await).is_some());
                assert!(ok(session.get::<MovingOwner>(&cx, 2_i64).await).is_none());
                assert!(ok(session.get::<Parent>(&cx, 2_i64).await).is_none());
            } else {
                ok(session.commit(&cx).await);
                assert_eq!(ok(session.get::<MovingItem>(&cx, 10_i64).await), Some(moved.clone()));
                let owner = ok(session.get::<MovingOwner>(&cx, 2_i64).await).unwrap();
                moved.owner_code = None;
                session.mark_dirty(&moved);
                session.delete(&owner);
                ok(session.commit(&cx).await);
                assert_eq!(ok(session.get::<MovingItem>(&cx, 10_i64).await), Some(moved));
            }
        }
    });
}

#[test]
fn reference_moves_merge_dirty_fields_with_live_bulk_updated_foreign_keys() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "CREATE TABLE moving_owners (id INTEGER PRIMARY KEY, region_id INTEGER REFERENCES parents(id), tenant INTEGER, code TEXT, UNIQUE(tenant, code))",
            "CREATE TABLE moving_items (id INTEGER PRIMARY KEY, owner_tenant INTEGER, owner_code TEXT, detail TEXT UNIQUE, FOREIGN KEY(owner_tenant, owner_code) REFERENCES moving_owners(tenant, code))",
            "INSERT INTO parents VALUES (1)",
            "INSERT INTO moving_owners VALUES (1, 1, 7, 'old'), (2, 1, 8, 'bulk'), (3, 1, 8, 'final')",
            "INSERT INTO moving_items VALUES (10, 7, 'old', 'kept')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let original = ok(session.get::<MovingItem>(&cx, 10_i64).await).unwrap();
        let removed = ok(session.get::<MovingOwner>(&cx, 2_i64).await).unwrap();
        let mut bulk = original.clone();
        bulk.owner_tenant = Some(8);
        bulk.owner_code = Some("bulk".into());
        ok(session.bulk_update(&cx, &[bulk]).await);

        // Change only code on the older clone. The tenant written by the bulk
        // update must survive, and the live owner is the row being deleted.
        let mut edited = original.clone();
        edited.owner_code = Some("final".into());
        session.mark_dirty(&edited);
        session.delete(&removed);
        ok(session.flush(&cx).await);
        let stored = ok(session.get::<MovingItem>(&cx, 10_i64).await).unwrap();
        assert_eq!((stored.owner_tenant, stored.owner_code.as_deref()), (Some(8), Some("final")));
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<MovingItem>(&cx, 10_i64).await), Some(original));
        assert!(ok(session.get::<MovingOwner>(&cx, 2_i64).await).is_some());
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "children")]
struct ChildView {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "parents.id")]
    parent_id: i64,
}

#[test]
fn plain_model_views_share_reference_invalidation_before_a_parent_delete() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parents(id) ON DELETE CASCADE)",
            "INSERT INTO parents VALUES (1), (2), (3)",
            "INSERT INTO children VALUES (10, 1)",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let removed = ok(session.get::<Parent>(&cx, 2_i64).await).unwrap();
        let mut child = ok(session.get::<Child>(&cx, 10_i64).await).unwrap();
        let mut alternate = ok(session.get::<ChildView>(&cx, 10_i64).await).unwrap();
        alternate.parent_id = 2;
        session.mark_dirty(&alternate);
        ok(session.flush(&cx).await);
        assert!(session.is_expired(&child));

        child.parent_id = 3;
        session.mark_dirty(&child);
        session.delete(&removed);
        ok(session.flush(&cx).await);
        assert_eq!(ok(session.get::<Child>(&cx, 10_i64).await).unwrap().parent_id, 3);
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<Child>(&cx, 10_i64).await).unwrap().parent_id, 1);
        assert_eq!(ok(session.get::<ChildView>(&cx, 10_i64).await).unwrap().parent_id, 1);
        assert!(ok(session.get::<Parent>(&cx, 2_i64).await).is_some());
    });
}
