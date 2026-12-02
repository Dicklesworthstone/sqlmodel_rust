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
