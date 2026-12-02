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
