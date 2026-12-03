#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "offices")]
struct Office {
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "members", inheritance = "joined")]
struct Member {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(unique)]
    badge: String,
    #[sqlmodel(foreign_key = "offices.id")]
    office_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "staff", inherits = "Member")]
struct Staff {
    #[sqlmodel(parent)]
    member: Member,
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "seats")]
struct Seat {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "members.badge")]
    badge: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.scoped_offices")]
struct ScopedOffice {
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.scoped_members", inheritance = "joined")]
struct ScopedMember {
    #[sqlmodel(primary_key)]
    id: i64,
    badge: String,
    #[sqlmodel(foreign_key = "main.scoped_offices.id")]
    office_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.scoped_staff", inherits = "ScopedMember")]
struct ScopedStaff {
    #[sqlmodel(parent)]
    member: ScopedMember,
    #[sqlmodel(primary_key)]
    id: i64,
    role: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(
    table = "main.scoped_records",
    inheritance = "single",
    discriminator = "kind"
)]
struct ScopedRecord {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    kind: String,
    #[sqlmodel(foreign_key = "main.scoped_offices.id")]
    office_id: i64,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "ScopedRecord", discriminator_value = "note")]
struct ScopedNote {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "main.scoped_offices.id")]
    office_id: i64,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_parents")]
struct NativeParent {
    #[sqlmodel(primary_key)]
    code: String,
    #[sqlmodel(foreign_key = "native_parents.code")]
    ancestor_code: Option<String>,
    #[serde(skip)]
    #[sqlmodel(relationship(
        model = "NativeChild",
        remote_key = "parent_code",
        cascade_delete,
        passive_deletes
    ))]
    children: RelatedMany<NativeChild>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_children")]
struct NativeChild {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "native_parents.code", on_delete = "CASCADE")]
    parent_code: String,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_composite_parents")]
struct NativeCompositeParent {
    #[sqlmodel(primary_key)]
    tenant: String,
    #[sqlmodel(primary_key)]
    code: String,
    #[serde(skip)]
    #[sqlmodel(relationship(model = "NativeCompositeChild", local_keys = ["tenant", "code"],
        remote_keys = ["owner_tenant", "owner_code"], cascade_delete, passive_deletes))]
    children: RelatedMany<NativeCompositeChild>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_composite_children")]
struct NativeCompositeChild {
    #[sqlmodel(primary_key)]
    scope: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    owner_tenant: Option<String>,
    owner_code: Option<String>,
    label: String,
    #[serde(skip)]
    #[sqlmodel(relationship(model = "NativeCompositeParent",
        local_keys = ["owner_tenant", "owner_code"], remote_keys = ["tenant", "code"]))]
    parent: Related<NativeCompositeParent>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_alternate_parents")]
struct NativeAlternateParent {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(unique)]
    code: Option<String>,
    #[serde(skip)]
    #[sqlmodel(relationship(model = "NativeAlternateChild", local_keys = ["code"],
        remote_key = "owner_code", cascade_delete, passive_deletes))]
    children: RelatedMany<NativeAlternateChild>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_alternate_children")]
struct NativeAlternateChild {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "native_alternate_parents.code", on_delete = "CASCADE")]
    owner_code: Option<String>,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_custom_parents")]
struct NativeCustomParent {
    #[sqlmodel(primary_key, sql_type = "TEXT")]
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_custom_children")]
struct NativeCustomChild {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "native_custom_parents.code")]
    owner_code: String,
}

fn ok<T: std::fmt::Debug>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        other => panic!("unexpected outcome: {other:?}"),
    }
}

#[test]
fn primary_key_assignment_keeps_joined_models_consistent() {
    let mut staff = Staff {
        id: 2,
        member: Member {
            id: 2,
            badge: "caller badge".into(),
            office_id: 1,
        },
    };
    staff.set_primary_key("id", Value::BigInt(3)).unwrap();
    assert_eq!(staff.id, 3);
    assert_eq!(staff.member.id, 3);
    assert_eq!(staff.member.badge, "caller badge");
    assert_eq!(staff.member.office_id, 1);

    assert!(
        staff
            .set_primary_key("id", Value::from("invalid integer"))
            .is_err()
    );
    assert_eq!(staff.id, 3);
    assert_eq!(staff.member.id, 3);
    assert!(
        staff
            .set_primary_key("office_id", Value::BigInt(4))
            .is_err()
    );
    assert_eq!(staff.member.office_id, 1);
}

#[test]
fn joined_base_columns_order_pending_inserts_and_deletes() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE offices (id INTEGER PRIMARY KEY)",
            "CREATE TABLE members (id INTEGER PRIMARY KEY, badge TEXT UNIQUE, office_id INTEGER NOT NULL REFERENCES offices(id))",
            "CREATE TABLE staff (id INTEGER PRIMARY KEY REFERENCES members(id))",
            "CREATE TABLE seats (id INTEGER PRIMARY KEY, badge TEXT NOT NULL REFERENCES members(badge))",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let office = Office { id: 1 };
        let mut staff = Staff {
            id: 2,
            member: Member {
                id: 2,
                badge: "A12".into(),
                office_id: 1,
            },
        };
        let seat = Seat {
            id: 3,
            badge: "A12".into(),
        };
        session.add(&seat);
        session.add(&staff);
        session.add(&office);
        ok(session.commit(&cx).await);
        let rows = ok(session.connection().query(&cx,
            "SELECT seats.id FROM seats JOIN members USING (badge) JOIN staff ON staff.id = members.id JOIN offices ON offices.id = members.office_id",
            &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), seat.id);

        // DELETE must order both external edges using stored base columns.
        // Neither of these local edits has been flushed.
        staff.member.office_id = 999;
        staff.member.badge = "unwritten".into();
        session.mark_dirty(&staff);
        session.delete(&office);
        session.delete(&staff);
        session.delete(&seat);
        ok(session.flush(&cx).await);
        for table in ["offices", "members", "staff", "seats"] {
            let rows = ok(session.connection().query(&cx, &format!("SELECT id FROM {table}"), &[]).await);
            assert!(rows.is_empty(), "{table}");
        }
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<Staff>(&cx, 2_i64).await).unwrap();
        assert_eq!(restored.member.badge, seat.badge);
        assert_eq!(restored.member.office_id, office.id);
        assert!(ok(session.get::<Seat>(&cx, 3_i64).await).is_some());

        let second_office = Office { id: 4 };
        session.add(&second_office);
        ok(session.commit(&cx).await);
        for raw_update in [false, true] {
            // The committed row belongs to office 1. Change its parent FK in
            // this transaction without editing the tracked Staff itself.
            let staff = ok(session.get::<Staff>(&cx, 2_i64).await).unwrap();
            ok(session.begin(&cx).await);
            if raw_update {
                ok(session.connection().execute(&cx,
                    "UPDATE members SET office_id = 4 WHERE id = 2", &[]
                ).await);
            } else {
                let mut member = ok(session.get::<Member>(&cx, 2_i64).await).unwrap();
                member.office_id = second_office.id;
                session.mark_dirty(&member);
                ok(session.flush(&cx).await);
            }
            session.delete(&second_office);
            session.delete(&seat);
            session.delete(&staff);
            ok(session.flush(&cx).await);
            ok(session.rollback(&cx).await);
            let restored = ok(session.get::<Staff>(&cx, 2_i64).await).unwrap();
            assert_eq!(restored.member.office_id, office.id);
            assert!(ok(session.get::<Office>(&cx, 4_i64).await).is_some());
        }
    });
}

#[test]
fn namespaced_joined_session_reads_and_rollback_snapshots_keep_the_physical_tables() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.scoped_offices (id INTEGER PRIMARY KEY)",
            "CREATE TABLE main.scoped_members (id INTEGER PRIMARY KEY, badge TEXT NOT NULL, office_id INTEGER NOT NULL REFERENCES scoped_offices(id))",
            "CREATE TABLE main.scoped_staff (id INTEGER PRIMARY KEY REFERENCES scoped_members(id), role TEXT NOT NULL)",
            "INSERT INTO main.scoped_offices VALUES (1),(2)",
            "INSERT INTO main.scoped_members VALUES (7,'stored badge',1),(8,'base only',2)",
            "INSERT INTO main.scoped_staff VALUES (7,'analyst')",
            // Unqualified lookups must not accidentally select these shadows.
            "CREATE TEMP TABLE scoped_members (id INTEGER PRIMARY KEY, badge TEXT, office_id INTEGER)",
            "CREATE TEMP TABLE scoped_staff (id INTEGER PRIMARY KEY, role TEXT)",
            "INSERT INTO temp.scoped_members VALUES (7,'temporary badge',2)",
            "INSERT INTO temp.scoped_staff VALUES (7,'temporary role')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let staff = ok(session.get::<ScopedStaff>(&cx, 7_i64).await).unwrap();
        assert_eq!(staff.member.badge, "stored badge");
        assert_eq!(staff.member.office_id, 1);
        assert_eq!(staff.role, "analyst");
        assert!(ok(session.get::<ScopedStaff>(&cx, 8_i64).await).is_none());

        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx,
            "UPDATE main.scoped_members SET badge = 'new badge', office_id = 2 WHERE id = 7",
            &[],
        ).await);
        ok(session.connection().execute(
            &cx, "UPDATE main.scoped_staff SET role = 'lead' WHERE id = 7", &[],
        ).await);
        let refreshed = ok(session.refresh(&cx, &staff).await).unwrap();
        assert_eq!(refreshed.member.badge, "new badge");
        assert_eq!(refreshed.member.office_id, 2);
        assert_eq!(refreshed.role, "lead");
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<ScopedStaff>(&cx, 7_i64).await).unwrap();
        assert_eq!(restored.member.badge, "stored badge");
        assert_eq!(restored.member.office_id, 1);
        assert_eq!(restored.role, "analyst");

        // First observe the model after an uncommitted FK move. Its retained
        // clone cannot supply the transaction-start row after rollback, so the
        // next flush must run the inherited snapshot SELECT before ordering.
        session.expunge(&restored);
        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx, "UPDATE main.scoped_members SET office_id = 2 WHERE id = 7", &[],
        ).await);
        let stale = ok(session.get::<ScopedStaff>(&cx, 7_i64).await).unwrap();
        assert_eq!(stale.member.office_id, 2);
        ok(session.rollback(&cx).await);
        let office = ok(session.get::<ScopedOffice>(&cx, 1_i64).await).unwrap();
        session.delete(&office);
        session.delete(&stale);
        ok(session.flush(&cx).await);
        for table in ["scoped_offices", "scoped_members", "scoped_staff"] {
            let id = if table == "scoped_offices" { 1_i64 } else { 7 };
            let rows = ok(session.connection().query(
                &cx, &format!("SELECT id FROM main.{table} WHERE id = ?1"), &[id.into()],
            ).await);
            assert!(rows.is_empty(), "{table}");
        }
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<ScopedStaff>(&cx, 7_i64).await).unwrap();
        assert_eq!(restored.member.office_id, 1);
        assert_eq!(restored.member.badge, "stored badge");
        assert_eq!(restored.role, "analyst");
        let rows = ok(session.connection().query(
            &cx, "SELECT role FROM temp.scoped_staff WHERE id = 7", &[],
        ).await);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "temporary role");
    });
}

#[test]
fn namespaced_subtype_session_reads_keep_composite_keys_and_rollback_dependencies() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.scoped_offices (id INTEGER PRIMARY KEY)",
            "CREATE TABLE main.scoped_records (tenant INTEGER NOT NULL, id INTEGER NOT NULL, kind TEXT NOT NULL, office_id INTEGER NOT NULL REFERENCES scoped_offices(id), label TEXT NOT NULL, PRIMARY KEY(tenant,id))",
            "INSERT INTO main.scoped_offices VALUES (1),(2)",
            "INSERT INTO main.scoped_records VALUES (7,3,'note',1,'stored'),(8,3,'note',2,'other tenant'),(7,4,'other',2,'sibling')",
            "CREATE TEMP TABLE scoped_records (tenant INTEGER, id INTEGER, kind TEXT, office_id INTEGER, label TEXT)",
            "INSERT INTO temp.scoped_records VALUES (7,3,'note',2,'temporary')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let key = [7_i64.into(), 3_i64.into()];
        let sibling_key = [7_i64.into(), 4_i64.into()];
        let mut session = Session::new(conn);
        let note = ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).unwrap();
        assert_eq!((note.tenant, note.id, note.office_id), (7, 3, 1));
        assert_eq!(note.label, "stored");
        assert!(ok(session.get_by_pk::<ScopedNote>(&cx, &sibling_key).await).is_none());
        assert_eq!(
            ok(session.get_by_pk::<ScopedRecord>(&cx, &sibling_key).await).unwrap().label,
            "sibling",
        );

        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx,
            "UPDATE main.scoped_records SET label = 'refreshed', office_id = 2 WHERE tenant = 7 AND id = 3",
            &[],
        ).await);
        let refreshed = ok(session.refresh(&cx, &note).await).unwrap();
        assert_eq!(refreshed.label, "refreshed");
        assert_eq!(refreshed.office_id, 2);
        ok(session.rollback(&cx).await);
        let restored = ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).unwrap();
        assert_eq!(restored.label, "stored");
        assert_eq!(restored.office_id, 1);

        session.expunge(&restored);
        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx,
            "UPDATE main.scoped_records SET office_id = 2 WHERE tenant = 7 AND id = 3",
            &[],
        ).await);
        let stale = ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).unwrap();
        assert_eq!(stale.office_id, 2);
        ok(session.rollback(&cx).await);
        let office = ok(session.get::<ScopedOffice>(&cx, 1_i64).await).unwrap();
        session.delete(&office);
        session.delete(&stale);
        ok(session.flush(&cx).await);
        let rows = ok(session.connection().query(
            &cx, "SELECT tenant,id,label FROM main.scoped_records ORDER BY tenant,id", &[],
        ).await);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get_named::<String>("label").unwrap(), "sibling");
        assert_eq!(rows[1].get_named::<String>("label").unwrap(), "other tenant");
        ok(session.rollback(&cx).await);
        let restored = ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).unwrap();
        assert_eq!(restored.label, "stored");
        assert_eq!(restored.office_id, 1);

        // A refresh that no longer matches the subtype must not return a
        // sibling. Rolling back restores the original tracked identity.
        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx, "UPDATE main.scoped_records SET kind = 'other' WHERE tenant = 7 AND id = 3", &[],
        ).await);
        assert!(ok(session.refresh(&cx, &restored).await).is_none());
        ok(session.rollback(&cx).await);
        assert!(ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).is_some());
        let rows = ok(session.connection().query(
            &cx, "SELECT label FROM temp.scoped_records", &[],
        ).await);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "temporary");
    });
}

#[test]
fn native_parent_equality_rescues_reparented_children_and_invalidates_cascaded_aliases() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_parents (code TEXT COLLATE NOCASE PRIMARY KEY, ancestor_code TEXT COLLATE BINARY REFERENCES native_parents(code))",
            "CREATE TABLE native_children (id INTEGER PRIMARY KEY, parent_code TEXT COLLATE BINARY NOT NULL REFERENCES native_parents(code) ON DELETE CASCADE, label TEXT NOT NULL)",
            "INSERT INTO native_parents VALUES ('Alpha',NULL),('Beta',NULL)",
            "INSERT INTO native_children VALUES (1,'ALPHA','move'),(2,'ALPHA','remove'),(3,'BETA','unrelated'),(4,'ALPHA','same parent'),(5,'ALPHA','explicit delete')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::with_config(conn, sqlmodel::SessionConfig {
            expire_on_commit: false,
            ..Default::default()
        });
        for rollback in [true, false] {
            let parent = ok(session.get::<NativeParent>(&cx, "Alpha").await).unwrap();
            let mut moved = ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap();
            let _doomed = ok(session.get::<NativeChild>(&cx, 2_i64).await).unwrap();
            let unrelated = ok(session.get::<NativeChild>(&cx, 3_i64).await).unwrap();
            let mut same_parent = ok(session.get::<NativeChild>(&cx, 4_i64).await).unwrap();
            let explicitly_deleted = ok(session.get::<NativeChild>(&cx, 5_i64).await).unwrap();
            moved.parent_code = "bEtA".into();
            same_parent.parent_code = "alpha".into();
            session.mark_dirty(&moved);
            session.mark_dirty(&same_parent);
            session.delete(&parent);
            session.delete(&explicitly_deleted);
            ok(session.flush(&cx).await);

            let rows = ok(session.connection().query(&cx,
                "SELECT id,parent_code FROM native_children ORDER BY id", &[],
            ).await);
            assert_eq!(rows.len(), 2, "only the rescued child and the unrelated child survive");
            assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 1);
            assert_eq!(rows[0].get_named::<String>("parent_code").unwrap(), "bEtA");
            assert_eq!(rows[1].get_named::<i64>("id").unwrap(), unrelated.id);
            assert!(ok(session.get::<NativeChild>(&cx, 2_i64).await).is_none());
            assert!(ok(session.get::<NativeChild>(&cx, 4_i64).await).is_none());
            assert!(ok(session.get::<NativeChild>(&cx, 5_i64).await).is_none());
            assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "bEtA");
            if rollback {
                ok(session.rollback(&cx).await);
                assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "ALPHA");
                assert!(ok(session.get::<NativeChild>(&cx, 2_i64).await).is_some());
                assert!(ok(session.get::<NativeChild>(&cx, 4_i64).await).is_some());
                assert!(ok(session.get::<NativeChild>(&cx, 5_i64).await).is_some());
            } else {
                ok(session.commit(&cx).await);
                assert!(ok(session.get::<NativeParent>(&cx, "Alpha").await).is_none());
                assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "bEtA");
            }
        }
    });
}

#[test]
fn native_parent_equality_orders_unflushed_destination_chains_before_reparenting() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_parents (code TEXT COLLATE NOCASE PRIMARY KEY, ancestor_code TEXT COLLATE BINARY REFERENCES native_parents(code))",
            "CREATE TABLE native_children (id INTEGER PRIMARY KEY, parent_code TEXT COLLATE BINARY NOT NULL REFERENCES native_parents(code) ON DELETE CASCADE, label TEXT NOT NULL)",
            "INSERT INTO native_parents VALUES ('Alpha',NULL)",
            "INSERT INTO native_children VALUES (1,'ALPHA','move')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let parent = ok(session.get::<NativeParent>(&cx, "Alpha").await).unwrap();
        let mut child = ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap();
        child.parent_code = "bEtA".into();
        session.mark_dirty(&child);
        session.delete(&parent);
        // Caller order opposes the required insert order, and every FK uses
        // an alias that differs from the referenced parent's stored spelling.
        session.add(&NativeParent {
            code: "Beta".into(),
            ancestor_code: Some("gAmMa".into()),
            children: RelatedMany::new("parent_code"),
        });
        session.add(&NativeParent {
            code: "Gamma".into(),
            ancestor_code: None,
            children: RelatedMany::new("parent_code"),
        });
        ok(session.flush(&cx).await);
        assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "bEtA");
        assert_eq!(ok(session.get::<NativeParent>(&cx, "Beta").await).unwrap().ancestor_code.as_deref(), Some("gAmMa"));
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "ALPHA");
        assert!(ok(session.get::<NativeParent>(&cx, "Beta").await).is_none());
        assert!(ok(session.get::<NativeParent>(&cx, "Gamma").await).is_none());
        assert!(ok(session.get::<NativeParent>(&cx, "Alpha").await).is_some());
    });
}

#[test]
fn native_parent_equality_keeps_composite_relationships_and_child_identities_complete() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_composite_parents (tenant TEXT COLLATE NOCASE NOT NULL, code TEXT COLLATE RTRIM NOT NULL, PRIMARY KEY(tenant,code))",
            "CREATE TABLE native_composite_children (scope INTEGER NOT NULL, id INTEGER NOT NULL, owner_tenant TEXT COLLATE BINARY, owner_code TEXT COLLATE BINARY, label TEXT NOT NULL, PRIMARY KEY(scope,id), FOREIGN KEY(owner_tenant,owner_code) REFERENCES native_composite_parents(tenant,code) ON DELETE CASCADE)",
            "INSERT INTO native_composite_parents VALUES ('Tenant','Alpha'),('Tenant','Beta'),('Other','Alpha')",
            "INSERT INTO native_composite_children VALUES (1,7,'TENANT','Alpha  ','move'),(2,7,'OTHER','Alpha  ','unrelated'),(3,7,'TENANT','Alpha  ','clear'),(4,7,'TENANT','Alpha  ','remove')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let parent = ok(session.get_by_pk::<NativeCompositeParent>(&cx,
            &[Value::from("Tenant"), Value::from("Alpha")],
        ).await).unwrap();
        let mut moved = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(1), Value::BigInt(7)],
        ).await).unwrap();
        let unrelated = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(2), Value::BigInt(7)],
        ).await).unwrap();
        let mut cleared = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(3), Value::BigInt(7)],
        ).await).unwrap();
        let _doomed = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(4), Value::BigInt(7)],
        ).await).unwrap();
        moved.owner_tenant = Some("tenant".into());
        moved.owner_code = Some("Beta ".into());
        cleared.owner_tenant = None;
        session.mark_dirty(&moved);
        session.mark_dirty(&cleared);
        session.delete(&parent);
        ok(session.flush(&cx).await);
        let rows = ok(session.connection().query(&cx,
            "SELECT scope,owner_tenant,owner_code FROM native_composite_children ORDER BY scope", &[],
        ).await);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].get_named::<String>("owner_code").unwrap(), "Beta ");
        assert_eq!(rows[1].get_named::<i64>("scope").unwrap(), unrelated.scope);
        assert_eq!(rows[1].get_named::<String>("owner_tenant").unwrap(), "OTHER");
        assert!(rows[2].get_named::<Option<String>>("owner_tenant").unwrap().is_none());
        assert!(ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(4), Value::BigInt(7)],
        ).await).is_none());
        ok(session.rollback(&cx).await);
        let restored = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(1), Value::BigInt(7)],
        ).await).unwrap();
        assert_eq!(restored.owner_tenant.as_deref(), Some("TENANT"));
        assert_eq!(restored.owner_code.as_deref(), Some("Alpha  "));
        assert!(ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(4), Value::BigInt(7)],
        ).await).is_some());
    });
}

#[test]
fn native_reference_planning_resolves_stale_null_alternate_keys_by_stored_identity() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_alternate_parents (id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE)",
            "CREATE TABLE native_alternate_children (id INTEGER PRIMARY KEY, owner_code TEXT COLLATE BINARY REFERENCES native_alternate_parents(code) ON DELETE CASCADE, label TEXT NOT NULL)",
            "INSERT INTO native_alternate_parents VALUES (1,NULL),(2,'Beta')",
            "INSERT INTO native_alternate_children VALUES (7,NULL,'stored')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let stale_parent = ok(session.get::<NativeAlternateParent>(&cx, 1_i64).await).unwrap();
        assert!(stale_parent.code.is_none());
        ok(session.begin(&cx).await);
        ok(session.connection().execute(&cx,
            "UPDATE native_alternate_parents SET code = 'Alpha' WHERE id = 1", &[],
        ).await);
        ok(session.connection().execute(&cx,
            "UPDATE native_alternate_children SET owner_code = 'alpha' WHERE id = 7", &[],
        ).await);
        let mut child = ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap();
        child.owner_code = Some("BETA".into());
        session.mark_dirty(&child);
        session.delete(&stale_parent);
        ok(session.flush(&cx).await);
        assert_eq!(ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap().owner_code.as_deref(), Some("BETA"));
        ok(session.rollback(&cx).await);
        assert!(ok(session.get::<NativeAlternateParent>(&cx, 1_i64).await).unwrap().code.is_none());
        assert!(ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap().owner_code.is_none());
    });
}

#[test]
fn unrelated_pending_custom_domain_inserts_do_not_block_a_unit_of_work() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE offices (id INTEGER PRIMARY KEY)",
            "INSERT INTO offices VALUES (1),(2)",
            "CREATE TABLE native_custom_parents (code TEXT PRIMARY KEY)",
            "CREATE TABLE native_custom_children (id INTEGER PRIMARY KEY, owner_code TEXT REFERENCES native_custom_parents(code))",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let removed = ok(session.get::<Office>(&cx, 1_i64).await).unwrap();
        let unchanged = ok(session.get::<Office>(&cx, 2_i64).await).unwrap();
        session.delete(&removed);
        session.mark_dirty(&unchanged);
        session.add(&NativeCustomChild { id: 7, owner_code: "custom".into() });
        session.add(&NativeCustomParent { code: "custom".into() });
        ok(session.commit(&cx).await);
        assert!(ok(session.get::<Office>(&cx, 1_i64).await).is_none());
        assert!(ok(session.get::<Office>(&cx, 2_i64).await).is_some());
        assert_eq!(ok(session.get::<NativeCustomChild>(&cx, 7_i64).await).unwrap().owner_code, "custom");
    });
}

#[test]
fn post_cascade_readback_preserves_pending_edits_to_set_null_survivors() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for spelling in ["Alpha", "ALPHA"] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE native_alternate_parents (id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE)",
                "CREATE TABLE native_alternate_children (id INTEGER PRIMARY KEY, owner_code TEXT COLLATE BINARY REFERENCES native_alternate_parents(code) ON DELETE SET NULL, label TEXT NOT NULL)",
                "INSERT INTO native_alternate_parents VALUES (1,'Alpha')",
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            ok(conn.execute(&cx,
                "INSERT INTO native_alternate_children VALUES (7,?1,'before'),(8,?1,'clean')", &[spelling.into()],
            ).await);
            let mut session = Session::new(conn);
            let parent = ok(session.get::<NativeAlternateParent>(&cx, 1_i64).await).unwrap();
            let mut child = ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap();
            let _clean = ok(session.get::<NativeAlternateChild>(&cx, 8_i64).await).unwrap();
            child.label = "after".into();
            session.mark_dirty(&child);
            session.delete(&parent);
            ok(session.flush(&cx).await);
            let survivor = ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap();
            assert!(survivor.owner_code.is_none(), "{spelling}: preserve the actual SET NULL result");
            assert_eq!(survivor.label, "after", "{spelling}: retain its pending non-FK edit");
            let clean = ok(session.get::<NativeAlternateChild>(&cx, 8_i64).await).unwrap();
            assert!(clean.owner_code.is_none(), "{spelling}: reload clean tracked survivors too");
            assert_eq!(clean.label, "clean");
            ok(session.rollback(&cx).await);
            let restored = ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap();
            assert_eq!(restored.owner_code.as_deref(), Some(spelling));
            assert_eq!(restored.label, "before");
            assert_eq!(ok(session.get::<NativeAlternateChild>(&cx, 8_i64).await).unwrap().owner_code.as_deref(), Some(spelling));
            assert!(ok(session.get::<NativeAlternateParent>(&cx, 1_i64).await).is_some());
        }
    });
}
