#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use tracing::field::Field;
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use sqlmodel::SchemaBuilder;
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

fn unwrap_outcome<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(v) => v,
        Outcome::Err(e) => panic!("unexpected error: {e}"),
        Outcome::Cancelled(r) => panic!("cancelled: {r:?}"),
        Outcome::Panicked(p) => panic!("panicked: {p:?}"),
    }
}

// Joined table inheritance base model
#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table, inheritance = "joined")]
struct Person {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
}

// Joined table inheritance child model
#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table, inherits = "Person")]
struct Student {
    #[sqlmodel(parent)]
    person: Person,

    // Joined child table PK/FK to the parent table.
    #[sqlmodel(primary_key)]
    id: i64,

    grade: String,
}

// Serialize tests in this binary so the tracing callsite interest cache cannot
// race between a thread running with no subscriber and the diagnostics test's
// scoped `tracing::subscriber::with_default` subscriber.
static TRACING_TEST_LOCK: Mutex<()> = Mutex::new(());

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "study_pairs")]
struct StudyPair {
    #[sqlmodel(primary_key)]
    id: i64,
    first_id: i64,
    second_id: Option<i64>,
    #[sqlmodel(relationship(model = "Student", foreign_key = "first_id"))]
    first: Lazy<Student>,
    #[sqlmodel(relationship(model = "Student", foreign_key = "second_id"))]
    second: Lazy<Student>,
}

#[test]
fn eager_joined_children_keep_separate_parent_rows_and_optional_targets() {
    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let schema = SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .create_table::<StudyPair>()
            .build();
        for stmt in schema {
            unwrap_outcome(conn.execute(&cx, &stmt, &[]).await);
        }
        for stmt in [
            // External writers can leave orphan child rows with FK checks disabled.
            "PRAGMA foreign_keys = OFF".to_string(),
            format!(
                "INSERT INTO {} (id, name) VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol')",
                Person::TABLE_NAME
            ),
            format!(
                "INSERT INTO {} (id, grade) VALUES (1, 'A'), (2, 'B'), (4, 'orphan')",
                Student::TABLE_NAME
            ),
            "PRAGMA foreign_keys = ON".to_string(),
            "INSERT INTO study_pairs (id, first_id, second_id) VALUES (1, 1, 2), (2, 3, NULL), (3, 4, NULL)"
                .to_string(),
        ] {
            unwrap_outcome(conn.execute(&cx, &stmt, &[]).await);
        }
        for paginated in [false, true] {
            let mut query = sqlmodel::select!(StudyPair)
                .eager(EagerLoader::new().include("first").include("second"))
                .order_by(OrderBy::asc(Expr::qualified(StudyPair::TABLE_NAME, "id")));
            if paginated {
                query = query.limit(3);
            }
            let rows = unwrap_outcome(query.all_eager(&cx, &conn).await);
            assert_eq!(rows.len(), 3);
            let first = rows[0].first.get().unwrap();
            let second = rows[0].second.get().unwrap();
            assert_eq!(
                (
                    first.id,
                    first.person.id,
                    first.person.name.as_str(),
                    first.grade.as_str()
                ),
                (1, 1, "Alice", "A")
            );
            assert_eq!(
                (
                    second.id,
                    second.person.id,
                    second.person.name.as_str(),
                    second.grade.as_str()
                ),
                (2, 2, "Bob", "B")
            );
            assert!(rows[1].first.is_loaded() && rows[1].first.get().is_none());
            assert!(rows[1].second.is_loaded() && rows[1].second.get().is_none());
            assert!(rows[2].first.is_loaded() && rows[2].first.get().is_none());
        }
        let query = sqlmodel::select!(StudyPair)
            .eager(EagerLoader::new().include("first").include("second"));
        let second_base = query.eager_base_alias("second").unwrap();
        let matches = unwrap_outcome(
            query
                .filter(Expr::qualified(second_base, "name").eq("Bob"))
                .limit(1)
                .all_eager(&cx, &conn)
                .await,
        );
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].id, 1);
    });
}

#[test]
fn joined_children_inherit_parent_relationships_and_their_key_order() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.inherited_departments")]
    struct Department {
        #[sqlmodel(primary_key)]
        tenant_id: i64,
        #[sqlmodel(primary_key)]
        code: String,
        title: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.inherited_people", inheritance = "joined")]
    struct PersonRecord {
        #[sqlmodel(primary_key)]
        tenant_id: i64,
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        department_code: Option<String>,
        department_tenant: Option<i64>,
        #[sqlmodel(relationship(
            model = "Department",
            local_keys = ["department_code", "department_tenant"],
            remote_keys = ["code", "tenant_id"]
        ))]
        department: Lazy<Department>,
        // This inherited default must keep the base's (tenant_id, id) order.
        // The target's own inherited metadata points back here via a callback.
        #[sqlmodel(relationship(
            model = "Staff",
            remote_keys = ["manager_tenant", "manager_id"]
        ))]
        reports: RelatedMany<Staff>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.inherited_staff", inherits = "PersonRecord")]
    struct Staff {
        #[sqlmodel(parent)]
        person: PersonRecord,
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(primary_key)]
        tenant_id: i64,
        manager_tenant: Option<i64>,
        manager_id: Option<i64>,
        buddy_id: Option<i64>,
        buddy_tenant: Option<i64>,
        #[sqlmodel(relationship(model = "Staff", local_keys = ["buddy_id", "buddy_tenant"]))]
        buddy: Lazy<Staff>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.inherited_directory")]
    struct Directory {
        #[sqlmodel(primary_key)]
        id: i64,
        first_id: i64,
        first_tenant: i64,
        second_id: Option<i64>,
        second_tenant: Option<i64>,
        #[sqlmodel(relationship(model = "Staff", local_keys = ["first_id", "first_tenant"]))]
        first: Lazy<Staff>,
        #[sqlmodel(relationship(model = "Staff", local_keys = ["second_id", "second_tenant"]))]
        second: Lazy<Staff>,
    }

    assert_eq!(
        Staff::RELATIONSHIPS
            .iter()
            .map(|relationship| relationship.name)
            .collect::<Vec<_>>(),
        ["department", "reports", "buddy"]
    );
    assert_eq!(
        Staff::RELATIONSHIPS[1].local_key_cols(),
        ["tenant_id", "id"]
    );
    assert_eq!(Staff::PRIMARY_KEY, ["id", "tenant_id"]);
    assert_eq!(
        (Staff::RELATIONSHIPS[1].related_relationships_fn)(),
        Staff::RELATIONSHIPS,
        "recursive inherited metadata must remain deferred"
    );

    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for statement in [
            "CREATE TABLE inherited_departments (tenant_id BIGINT NOT NULL, code TEXT NOT NULL, title TEXT NOT NULL, PRIMARY KEY (tenant_id, code))",
            "CREATE TABLE inherited_people (tenant_id BIGINT NOT NULL, id BIGINT NOT NULL, name TEXT NOT NULL, department_code TEXT, department_tenant BIGINT, PRIMARY KEY (tenant_id, id))",
            "CREATE TABLE inherited_staff (id BIGINT NOT NULL, tenant_id BIGINT NOT NULL, manager_tenant BIGINT, manager_id BIGINT, buddy_id BIGINT, buddy_tenant BIGINT, PRIMARY KEY (id, tenant_id), FOREIGN KEY (id, tenant_id) REFERENCES inherited_people (id, tenant_id) ON DELETE CASCADE)",
            "CREATE TABLE inherited_directory (id BIGINT PRIMARY KEY, first_id BIGINT NOT NULL, first_tenant BIGINT NOT NULL, second_id BIGINT, second_tenant BIGINT)",
            "INSERT INTO inherited_departments VALUES (1, 'eng', 'Engineering'), (1, 'ops', 'Operations'), (2, 'eng', 'Other tenant')",
            "INSERT INTO inherited_people VALUES (1, 10, 'Alice', 'eng', 1), (1, 20, 'Bob', 'eng', 1), (1, 30, 'Carol', 'ops', 1), (2, 10, 'Other', 'eng', 2), (1, 40, 'Unassigned', NULL, 1), (1, 50, 'Base only', 'eng', 1)",
            "INSERT INTO inherited_staff VALUES (10, 1, NULL, NULL, 10, 2), (20, 1, 1, 10, NULL, NULL), (30, 1, 1, 10, NULL, NULL), (10, 2, NULL, NULL, 10, 1), (40, 1, NULL, NULL, NULL, NULL)",
            "INSERT INTO inherited_directory VALUES (1, 10, 1, 10, 2), (2, 40, 1, NULL, NULL), (3, 50, 1, NULL, NULL)",
        ] {
            unwrap_outcome(connection.execute(&cx, statement, &[]).await);
        }

        let assert_reports = |staff: &Staff| {
            assert!(staff.person.reports.is_loaded());
            let mut reports: Vec<_> = staff.person.reports.iter().collect();
            reports.sort_by_key(|report| report.id);
            assert_eq!(reports.iter().map(|report| report.id).collect::<Vec<_>>(), [20, 30]);
            assert_eq!(reports[0].person.department.get().unwrap().title, "Engineering");
            assert_eq!(reports[1].person.department.get().unwrap().title, "Operations");
            assert_eq!(staff.person.reports.parent_pk(), Some(&Value::Array(vec![Value::BigInt(1), Value::BigInt(10)])));
        };

        for paginated in [false, true] {
            let mut query = sqlmodel::select!(Directory)
                .eager(
                    EagerLoader::new()
                        .include_nested("first.department")
                        .include_nested("first.reports.department")
                        .include_nested("first.buddy.department")
                        .include_nested("second.department")
                        .include_nested("second.buddy.reports.department"),
                )
                .order_by(OrderBy::asc(Expr::table_column(Directory::TABLE_NAME, "id")));
            if paginated {
                query = query.limit(3);
            }
            let rows = unwrap_outcome(query.all_eager(&cx, &connection).await);
            assert_eq!(rows.len(), 3);
            let first = rows[0].first.get().unwrap();
            let second = rows[0].second.get().unwrap();
            assert_eq!((first.id, first.tenant_id), (10, 1));
            assert_eq!(first.person.department.get().unwrap().title, "Engineering");
            assert_reports(first);
            assert_eq!((second.id, second.tenant_id), (10, 2));
            assert_eq!(second.person.department.get().unwrap().title, "Other tenant");
            assert_reports(second.buddy.get().unwrap());
            assert_eq!(first.buddy.get().unwrap().person.department.get().unwrap().title, "Other tenant");
            let unassigned = rows[1].first.get().unwrap();
            assert!(unassigned.person.department.is_loaded());
            assert!(unassigned.person.department.get().is_none());
            assert!(unassigned.person.reports.is_loaded() && unassigned.person.reports.is_empty());
            assert!(rows[1].second.is_loaded() && rows[1].second.get().is_none());
            assert!(rows[2].first.is_loaded() && rows[2].first.get().is_none());
        }

        // A predicate on one inherited collection member qualifies its parent;
        // it must not truncate that parent's fully loaded report collection.
        let query = sqlmodel::select!(Staff)
            .eager(EagerLoader::new().include("department").include_nested("reports.department"));
        let report_base = query.eager_base_alias("reports").unwrap();
        let mut selected = unwrap_outcome(
            query
                .filter(Expr::qualified(report_base, "name").eq("Bob"))
                .limit(1)
                .all_eager(&cx, &connection)
                .await,
        );
        assert_eq!(selected.len(), 1);
        assert_reports(&selected[0]);

        // The leaf hook also targets the embedded base field, and replacement
        // keeps its reversed typed lookup intact for subsequent lazy reloads.
        let department_rows = unwrap_outcome(
            connection.query(&cx, "SELECT * FROM inherited_departments WHERE tenant_id = 1 AND code = 'eng'", &[]).await,
        );
        selected[0].hydrate_relationship("department", &department_rows).unwrap();
        assert_eq!(selected[0].person.department.get().unwrap().title, "Engineering");
        assert!(selected[0].hydrate_relationship("missing", &department_rows).is_err());
        let mut staff = selected.pop().unwrap();
        assert_eq!(staff.person.department.fk_columns(), Some(&["code", "tenant_id"][..]));
        staff.person.department.reset();
        let mut session = Session::new(connection);
        assert_eq!(unwrap_outcome(staff.person.department.load(&cx, &mut session).await).unwrap().title, "Engineering");
    });
}

#[test]
fn eager_relationships_route_inherited_keys_through_nested_and_paginated_joins() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "eager_member_records", inheritance = "joined")]
    struct MemberRecord {
        #[sqlmodel(primary_key)]
        id: i64,
        code: String,
        team_id: i64,
        optional_code: Option<String>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "eager_members", inherits = "MemberRecord")]
    struct Member {
        #[sqlmodel(parent)]
        record: MemberRecord,
        #[sqlmodel(primary_key)]
        id: i64,
        tenant_id: i64,
        #[sqlmodel(relationship(model = "Team", foreign_key = "team_id"))]
        team: Lazy<Team>,
        #[sqlmodel(relationship(model = "Profile", local_keys = ["tenant_id", "code"]))]
        profile: Lazy<Profile>,
        #[sqlmodel(relationship(model = "Profile", local_keys = ["code", "tenant_id"], remote_keys = ["code", "tenant_id"]))]
        profile_reversed: Lazy<Profile>,
        #[sqlmodel(relationship(model = "Profile", local_keys = ["tenant_id", "optional_code"]))]
        optional_profile: Lazy<Profile>,
        #[sqlmodel(relationship(model = "Note", local_keys = ["tenant_id", "code"], remote_keys = ["tenant_id", "member_code"]))]
        notes: RelatedMany<Note>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "eager_profiles")]
    struct Profile {
        #[sqlmodel(primary_key)]
        tenant_id: i64,
        #[sqlmodel(primary_key)]
        code: String,
        label: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "eager_ambiguous_members", inherits = "MemberRecord")]
    struct AmbiguousMember {
        #[sqlmodel(parent)]
        record: MemberRecord,
        #[sqlmodel(primary_key)]
        id: i64,
        code: String,
        #[sqlmodel(relationship(model = "Profile", foreign_key = "code", remote_key = "code"))]
        profile: Lazy<Profile>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "eager_teams")]
    struct Team {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        #[sqlmodel(relationship(model = "Member", remote_key = "team_id"))]
        members: RelatedMany<Member>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "eager_notes")]
    struct Note {
        #[sqlmodel(primary_key)]
        id: i64,
        tenant_id: i64,
        member_code: String,
        detail: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "eager_directory")]
    struct Directory {
        #[sqlmodel(primary_key)]
        id: i64,
        tenant_id: i64,
        member_code: String,
        second_tenant: Option<i64>,
        second_code: Option<String>,
        #[sqlmodel(relationship(model = "Member", local_keys = ["tenant_id", "member_code"], remote_keys = ["tenant_id", "code"]))]
        member: Lazy<Member>,
        #[sqlmodel(relationship(model = "Member", local_keys = ["second_tenant", "second_code"], remote_keys = ["tenant_id", "code"]))]
        second: Lazy<Member>,
    }

    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for statement in SchemaBuilder::new()
            .create_table::<Team>()
            .create_table::<Profile>()
            .create_table::<MemberRecord>()
            .create_table::<Member>()
            .create_table::<Note>()
            .create_table::<Directory>()
            .build()
        {
            unwrap_outcome(connection.execute(&cx, &statement, &[]).await);
        }
        for statement in [
            "INSERT INTO eager_teams VALUES (1, 'north'), (2, 'south')",
            "INSERT INTO eager_profiles VALUES (1, 'alice', 'north-profile'), (2, 'alice', 'south-profile')",
            "INSERT INTO eager_member_records VALUES (10, 'alice', 1, NULL), (20, 'alice', 2, NULL), (30, 'base-only', 1, NULL)",
            "INSERT INTO eager_members VALUES (10, 1), (20, 2)",
            "INSERT INTO eager_notes VALUES (101, 1, 'alice', 'first'), (102, 1, 'alice', 'second'), (201, 2, 'alice', 'south')",
            "INSERT INTO eager_directory VALUES (1, 1, 'alice', 2, 'alice'), (2, 2, 'alice', NULL, NULL), (3, 1, 'missing', NULL, NULL), (4, 1, 'base-only', NULL, NULL)",
        ] {
            unwrap_outcome(connection.execute(&cx, statement, &[]).await);
        }

        // Each natural key spans both inherited tables. Repeated target roles
        // and their descendants must use the correct independent base aliases.
        for paginated in [false, true] {
            let mut query = sqlmodel::select!(Directory)
                .eager(
                    EagerLoader::new()
                        .include_nested("member.team")
                        .include_nested("member.profile")
                        .include_nested("member.profile_reversed")
                        .include_nested("member.notes")
                        .include_nested("second.team")
                        .include_nested("second.profile")
                        .include_nested("second.notes"),
                )
                .order_by(OrderBy::asc(Expr::qualified(Directory::TABLE_NAME, "id")));
            if paginated {
                query = query.limit(4);
            }
            let rows = unwrap_outcome(query.all_eager(&cx, &connection).await);
            assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), [1, 2, 3, 4]);
            let first = rows[0].member.get().unwrap();
            let second = rows[0].second.get().unwrap();
            assert_eq!((first.id, first.record.id, first.tenant_id), (10, 10, 1));
            assert_eq!(first.record.code, "alice");
            assert_eq!(first.team.get().unwrap().name, "north");
            assert_eq!(first.team.fk(), Some(&Value::BigInt(1)));
            assert_eq!(first.profile.get().unwrap().label, "north-profile");
            assert_eq!(first.profile_reversed.get().unwrap().label, "north-profile");
            assert_eq!(first.profile.fk(), Some(&Value::Array(vec![
                Value::BigInt(1), Value::Text("alice".into()),
            ])));
            assert_eq!(first.profile_reversed.fk(), Some(&Value::Array(vec![
                Value::Text("alice".into()), Value::BigInt(1),
            ])));
            assert!(first.optional_profile.fk().is_none());
            assert_eq!(second.id, 20);
            assert_eq!(second.team.get().unwrap().name, "south");
            assert_eq!(second.team.fk(), Some(&Value::BigInt(2)));
            assert_eq!(second.profile.get().unwrap().label, "south-profile");
            let mut notes = first.notes.iter().map(|note| note.id).collect::<Vec<_>>();
            notes.sort_unstable();
            assert_eq!(notes, [101, 102]);
            assert_eq!(second.notes.iter().map(|note| note.id).collect::<Vec<_>>(), [201]);
            assert_eq!(rows[1].member.get().unwrap().id, 20);
            for row in &rows[2..] {
                assert!(row.member.is_loaded() && row.member.get().is_none());
            }
            for row in &rows[1..] {
                assert!(row.second.is_loaded() && row.second.get().is_none());
            }
        }

        // A root joined model's base must be in scope before a relationship ON
        // clause references it. Qualification by one note must retain both notes.
        let all_members = unwrap_outcome(
            sqlmodel::select!(Member)
                .eager(EagerLoader::new().include("team").include("profile").include("profile_reversed").include("notes"))
                .order_by(OrderBy::asc(Expr::qualified(Member::TABLE_NAME, "id")))
                .all_eager(&cx, &connection)
                .await,
        );
        assert_eq!(all_members.len(), 2);
        assert_eq!(all_members[0].team.get().unwrap().id, 1);
        assert_eq!(all_members[0].notes.len(), 2);
        for paginated in [false, true] {
            let query = sqlmodel::select!(Member)
                .eager(EagerLoader::new().include("team").include("notes"));
            let notes = query.eager_alias("notes").unwrap();
            let mut query = query.filter(Expr::qualified(notes, "detail").eq("first"));
            if paginated {
                query = query.limit(1);
            }
            let members = unwrap_outcome(query.all_eager(&cx, &connection).await);
            assert_eq!(members.len(), 1);
            assert_eq!(members[0].id, 10);
            assert_eq!(members[0].team.get().unwrap().id, 1);
            let mut notes = members[0].notes.iter().map(|note| note.id).collect::<Vec<_>>();
            notes.sort_unstable();
            assert_eq!(notes, [101, 102]);
        }

        // The collection's remote foreign key is stored in the target base.
        // The base-only row must not become a partially hydrated child object.
        let teams = unwrap_outcome(
            sqlmodel::select!(Team)
                .eager(EagerLoader::new().include_nested("members.notes"))
                .order_by(OrderBy::asc(Expr::qualified(Team::TABLE_NAME, "id")))
                .limit(2)
                .all_eager(&cx, &connection)
                .await,
        );
        assert_eq!(teams.len(), 2);
        assert_eq!(teams[0].members.iter().map(|member| member.id).collect::<Vec<_>>(), [10]);
        assert_eq!(teams[1].members.iter().map(|member| member.id).collect::<Vec<_>>(), [20]);
        assert_eq!(teams[0].members.iter().next().unwrap().notes.len(), 2);

        // Reset must preserve the inherited lookup, including reversed mixed
        // tuples and a NULL inherited component. Load through the real Session.
        let mut member = all_members[0].clone();
        member.team.reset();
        member.profile.reset();
        member.profile_reversed.reset();
        member.optional_profile.reset();
        let mut session = Session::new(connection);
        assert_eq!(unwrap_outcome(member.team.load(&cx, &mut session).await).unwrap().id, 1);
        assert_eq!(unwrap_outcome(member.profile.load(&cx, &mut session).await).unwrap().label, "north-profile");
        assert_eq!(unwrap_outcome(member.profile_reversed.load(&cx, &mut session).await).unwrap().label, "north-profile");
        assert!(unwrap_outcome(member.optional_profile.load(&cx, &mut session).await).is_none());

        let ambiguous = sqlmodel_core::Row::new(
            ["id", "code", "eager_member_records__id", "eager_member_records__code", "eager_member_records__team_id", "eager_member_records__optional_code"]
                .into_iter().map(String::from).collect(),
            vec![Value::BigInt(10), Value::Text("child-code".into()), Value::BigInt(10), Value::Text("base-code".into()), Value::BigInt(1), Value::Null],
        );
        let error = AmbiguousMember::from_row(&ambiguous).unwrap_err();
        assert!(error.to_string().contains("ambiguous joined relationship key column"), "{error}");
    });
}

#[test]
fn native_composite_key_equality_hydrates_joined_and_eager_relationships() {
    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "main.native_read_teams")]
    struct NativeTeam {
        #[sqlmodel(primary_key)]
        tenant: i64,
        #[sqlmodel(primary_key)]
        code: String,
        name: String,
        #[sqlmodel(relationship(
            model = "NativeMember",
            local_keys = ["code", "tenant"],
            remote_keys = ["team_code", "team_tenant"]
        ))]
        members: RelatedMany<NativeMember>,
        #[sqlmodel(relationship(
            model = "NativeBadge", many_to_many,
            local_keys = ["code", "tenant"], remote_keys = ["code", "tenant"],
            link_table(
                table = "main.native_read_links",
                local_columns = ["team_code", "team_tenant"],
                remote_columns = ["badge_code", "badge_tenant"]
            )
        ))]
        badges: RelatedMany<NativeBadge>,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "main.native_read_people", inheritance = "joined")]
    struct NativePerson {
        #[sqlmodel(primary_key, foreign_key = "native_read_identities.tenant")]
        tenant: i64,
        #[sqlmodel(primary_key, foreign_key = "native_read_identities.code")]
        id: String,
        name: String,
        team_tenant: i64,
        team_code: String,
        #[sqlmodel(relationship(
            model = "NativeTeam",
            local_keys = ["team_code", "team_tenant"],
            remote_keys = ["code", "tenant"]
        ))]
        team: Lazy<NativeTeam>,
        #[sqlmodel(relationship(
            model = "NativeNote",
            local_keys = ["id", "tenant"],
            remote_keys = ["person_id", "person_tenant"]
        ))]
        notes: RelatedMany<NativeNote>,
        #[sqlmodel(relationship(
            model = "NativeProfile", one_to_one,
            local_keys = ["id", "tenant"],
            remote_keys = ["person_id", "person_tenant"]
        ))]
        profile: Lazy<NativeProfile>,
        #[sqlmodel(relationship(
            model = "NativeIdentity",
            local_keys = ["id", "tenant"], remote_keys = ["code", "tenant"]
        ))]
        identity: Lazy<NativeIdentity>,
        #[sqlmodel(relationship(
            model = "NativeIdentity", one_to_one,
            local_keys = ["id", "tenant"], remote_keys = ["code", "tenant"]
        ))]
        single_identity: Lazy<NativeIdentity>,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "main.native_read_members", inherits = "NativePerson")]
    struct NativeMember {
        #[sqlmodel(parent)]
        person: NativePerson,
        // The child deliberately declares the composite key in the opposite order.
        #[sqlmodel(primary_key, foreign_key = "native_read_people.id")]
        id: String,
        #[sqlmodel(primary_key, foreign_key = "native_read_people.tenant")]
        tenant: i64,
        detail: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "main.native_read_badges")]
    struct NativeBadge {
        #[sqlmodel(primary_key)]
        tenant: i64,
        #[sqlmodel(primary_key)]
        code: String,
        label: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "main.native_read_notes")]
    struct NativeNote {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(foreign_key = "native_read_people.tenant")]
        person_tenant: i64,
        #[sqlmodel(foreign_key = "native_read_people.id")]
        person_id: String,
        #[sqlmodel(relationship(
            model = "NativeMember",
            local_keys = ["person_id", "person_tenant"],
            remote_keys = ["id", "tenant"]
        ))]
        member: Lazy<NativeMember>,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "main.native_read_profiles")]
    struct NativeProfile {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(foreign_key = "native_read_people.tenant")]
        person_tenant: i64,
        #[sqlmodel(foreign_key = "native_read_people.id")]
        person_id: String,
        label: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "main.native_read_identities")]
    struct NativeIdentity {
        #[sqlmodel(primary_key)]
        tenant: i64,
        #[sqlmodel(primary_key)]
        code: String,
        #[sqlmodel(relationship(
            model = "NativeMember",
            local_keys = ["code", "tenant"], remote_keys = ["id", "tenant"]
        ))]
        members: RelatedMany<NativeMember>,
    }

    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.native_read_teams (tenant INTEGER NOT NULL, code TEXT COLLATE NOCASE NOT NULL, name TEXT NOT NULL, PRIMARY KEY (tenant, code))",
            "CREATE TABLE main.native_read_identities (tenant INTEGER NOT NULL, code TEXT COLLATE BINARY NOT NULL, PRIMARY KEY (tenant, code))",
            "CREATE TABLE main.native_read_people (tenant INTEGER NOT NULL, id TEXT COLLATE NOCASE NOT NULL, name TEXT NOT NULL, team_tenant INTEGER NOT NULL, team_code TEXT COLLATE BINARY NOT NULL, PRIMARY KEY (tenant, id), FOREIGN KEY (team_tenant, team_code) REFERENCES native_read_teams (tenant, code), FOREIGN KEY (tenant, id) REFERENCES native_read_identities (tenant, code))",
            "CREATE TABLE main.native_read_members (id TEXT COLLATE BINARY NOT NULL, tenant INTEGER NOT NULL, detail TEXT NOT NULL, PRIMARY KEY (id, tenant), FOREIGN KEY (tenant, id) REFERENCES native_read_people (tenant, id))",
            "CREATE TABLE main.native_read_badges (tenant INTEGER NOT NULL, code TEXT COLLATE NOCASE NOT NULL, label TEXT NOT NULL, PRIMARY KEY (tenant, code))",
            "CREATE TABLE main.native_read_links (team_code TEXT COLLATE BINARY NOT NULL, team_tenant INTEGER NOT NULL, badge_code TEXT COLLATE BINARY NOT NULL, badge_tenant INTEGER NOT NULL, FOREIGN KEY (team_tenant, team_code) REFERENCES native_read_teams (tenant, code), FOREIGN KEY (badge_tenant, badge_code) REFERENCES native_read_badges (tenant, code))",
            "CREATE TABLE main.native_read_notes (id INTEGER PRIMARY KEY, person_tenant INTEGER NOT NULL, person_id TEXT COLLATE BINARY NOT NULL, FOREIGN KEY (person_tenant, person_id) REFERENCES native_read_people (tenant, id))",
            "CREATE TABLE main.native_read_profiles (id INTEGER PRIMARY KEY, person_tenant INTEGER NOT NULL, person_id TEXT COLLATE BINARY NOT NULL, label TEXT NOT NULL, UNIQUE (person_tenant, person_id), FOREIGN KEY (person_tenant, person_id) REFERENCES native_read_people (tenant, id))",
            "INSERT INTO main.native_read_teams VALUES (1, 'Alpha', 'north'), (2, 'Alpha', 'south'), (1, 'Beta', 'other')",
            "INSERT INTO main.native_read_identities VALUES (1, 'ALICE'), (1, 'BOB'), (2, 'ALICE'), (1, 'CAROL'), (1, 'BASE')",
            "INSERT INTO main.native_read_people VALUES (1, 'ALICE', 'Alice north', 1, 'ALPHA'), (1, 'BOB', 'Bob', 1, 'alpha'), (2, 'ALICE', 'Alice south', 2, 'alpha'), (1, 'CAROL', 'Carol', 1, 'BETA'), (1, 'BASE', 'Base only', 1, 'ALPHA')",
            "INSERT INTO main.native_read_members VALUES ('alice', 1, 'north member'), ('bob', 1, 'second member'), ('alice', 2, 'south member'), ('carol', 1, 'other member')",
            "INSERT INTO main.native_read_badges VALUES (1, 'Gold', 'north gold'), (1, 'Silver', 'north silver'), (2, 'Gold', 'south gold')",
            "INSERT INTO main.native_read_links VALUES ('ALPHA', 1, 'GOLD', 1), ('alpha', 1, 'silver', 1), ('alpha', 2, 'gold', 2), ('BETA', 1, 'gold', 1)",
            "INSERT INTO main.native_read_notes VALUES (101, 1, 'ALICE'), (102, 1, 'alice'), (201, 2, 'ALICE'), (301, 1, 'CAROL'), (401, 1, 'BASE')",
            "INSERT INTO main.native_read_profiles VALUES (11, 1, 'ALICE', 'north profile'), (21, 2, 'ALICE', 'south profile')",
            // Physical main tables must win over unqualified TEMP shadows in
            // root inheritance, nested eager joins, and link-table joins.
            "CREATE TEMP TABLE native_read_people (shadow INTEGER)",
            "CREATE TEMP TABLE native_read_teams (shadow INTEGER)",
            "CREATE TEMP TABLE native_read_links (shadow INTEGER)",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await);
        }
        assert!(unwrap_outcome(conn.query(&cx, "PRAGMA main.foreign_key_check", &[]).await).is_empty());

        let members = unwrap_outcome(
            select!(NativeMember)
                .order_by(Expr::table_column(NativeMember::TABLE_NAME, "tenant").asc())
                .order_by(Expr::table_column(NativeMember::TABLE_NAME, "id").asc())
                .all(&cx, &conn)
                .await,
        );
        assert_eq!(
            members.iter().map(|member| (
                member.tenant,
                member.id.as_str(),
                member.person.tenant,
                member.person.id.as_str(),
                member.person.name.as_str(),
                member.detail.as_str(),
            )).collect::<Vec<_>>(),
            [
                (1, "alice", 1, "ALICE", "Alice north", "north member"),
                (1, "bob", 1, "BOB", "Bob", "second member"),
                (1, "carol", 1, "CAROL", "Carol", "other member"),
                (2, "alice", 2, "ALICE", "Alice south", "south member"),
            ]
        );

        for paginated in [false, true] {
            let mut query = select!(NativeTeam)
                .eager(EagerLoader::new().include_nested("members.team").include("badges"))
                .order_by(Expr::table_column(NativeTeam::TABLE_NAME, "tenant").asc())
                .order_by(Expr::table_column(NativeTeam::TABLE_NAME, "code").asc());
            if paginated {
                query = query.limit(1);
            }
            let teams = unwrap_outcome(query.all_eager(&cx, &conn).await);
            assert_eq!(teams.len(), if paginated { 1 } else { 3 });
            for team in &teams {
                let mut actual_members = team.members.get().unwrap().iter().map(|member| {
                    assert_eq!(member.tenant, team.tenant);
                    assert_eq!(member.person.tenant, team.tenant);
                    let nested_team = member.person.team.get().unwrap();
                    assert_eq!((nested_team.tenant, nested_team.code.as_str()), (team.tenant, team.code.as_str()));
                    (member.id.as_str(), member.person.name.as_str())
                }).collect::<Vec<_>>();
                actual_members.sort_unstable();
                let mut actual_badges = team.badges.get().unwrap().iter().map(|badge| {
                    assert_eq!(badge.tenant, team.tenant);
                    (badge.code.as_str(), badge.label.as_str())
                }).collect::<Vec<_>>();
                actual_badges.sort_unstable();
                match (team.tenant, team.code.as_str()) {
                    (1, "Alpha") => {
                        assert_eq!(actual_members, [("alice", "Alice north"), ("bob", "Bob")]);
                        assert_eq!(actual_badges, [("Gold", "north gold"), ("Silver", "north silver")]);
                    }
                    (1, "Beta") => {
                        assert_eq!(actual_members, [("carol", "Carol")]);
                        assert_eq!(actual_badges, [("Gold", "north gold")]);
                    }
                    (2, "Alpha") => {
                        assert_eq!(actual_members, [("alice", "Alice south")]);
                        assert_eq!(actual_badges, [("Gold", "south gold")]);
                    }
                    key => panic!("unexpected team {key:?}"),
                }
            }
        }

        let query = select!(NativeMember).eager(EagerLoader::new().include_nested("team.badges"));
        let team_alias = query.eager_alias("team").unwrap();
        let filtered = unwrap_outcome(query
            .filter(Expr::qualified(team_alias, "name").eq("south"))
            .limit(1)
            .all_eager(&cx, &conn).await);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].person.name, "Alice south");
        let badges = filtered[0].person.team.get().unwrap().badges.get().unwrap();
        assert_eq!(badges.len(), 1);
        assert_eq!((badges[0].tenant, badges[0].label.as_str()), (2, "south gold"));

        // These inherited relationships explicitly reference the base PK.
        // Choosing the child's duplicate BINARY column would miss uppercase
        // references even though base/child identity is joined correctly.
        for paginated in [false, true] {
            let mut query = select!(NativeMember)
                .eager(EagerLoader::new()
                    .include_nested("notes.member")
                    .include("profile")
                    .include("identity")
                    .include("single_identity"))
                .order_by(Expr::table_column(NativeMember::TABLE_NAME, "tenant").asc())
                .order_by(Expr::table_column(NativeMember::TABLE_NAME, "id").asc());
            if paginated {
                query = query.limit(1);
            }
            let members = unwrap_outcome(query.all_eager(&cx, &conn).await);
            assert_eq!(members.len(), if paginated { 1 } else { 4 });
            for member in &members {
                let mut note_ids = member.person.notes.get().unwrap().iter().map(|note| {
                    let nested = note.member.get().unwrap();
                    assert_eq!((nested.tenant, nested.id.as_str()), (member.tenant, member.id.as_str()));
                    assert_eq!(nested.person.name, member.person.name);
                    note.id
                }).collect::<Vec<_>>();
                note_ids.sort_unstable();
                let (expected_notes, expected_profile): (&[i64], Option<&str>) = match (member.tenant, member.id.as_str()) {
                    (1, "alice") => (&[101, 102], Some("north profile")),
                    (1, "bob") => (&[], None),
                    (1, "carol") => (&[301], None),
                    (2, "alice") => (&[201], Some("south profile")),
                    key => panic!("unexpected member {key:?}"),
                };
                assert_eq!(note_ids, expected_notes);
                assert!(member.person.profile.is_loaded());
                assert_eq!(member.person.profile.get().map(|profile| profile.label.as_str()), expected_profile);
                // The base's uppercase key is itself an FK to a BINARY target;
                // the child's lowercase PK references the base, not this target.
                for identity in [&member.person.identity, &member.person.single_identity] {
                    let identity = identity.get().unwrap();
                    assert_eq!((identity.tenant, identity.code.as_str()), (member.tenant, member.person.id.as_str()));
                }
            }
        }

        let identities = unwrap_outcome(select!(NativeIdentity)
            .eager(EagerLoader::new().include("members"))
            .all_eager(&cx, &conn).await);
        assert_eq!(identities.len(), 5);
        for identity in &identities {
            let members = identity.members.get().unwrap();
            if identity.code == "BASE" {
                assert!(members.is_empty());
            } else {
                assert_eq!(members.len(), 1);
                assert_eq!((members[0].person.tenant, members[0].person.id.as_str()), (identity.tenant, identity.code.as_str()));
            }
        }

        let notes = unwrap_outcome(select!(NativeNote)
            .eager(EagerLoader::new().include("member"))
            .order_by(Expr::table_column(NativeNote::TABLE_NAME, "id").asc())
            .all_eager(&cx, &conn).await);
        assert_eq!(notes.len(), 5);
        assert_eq!(notes[0].member.get().unwrap().person.name, "Alice north");
        assert_eq!(notes[1].member.get().unwrap().person.name, "Alice north");
        assert_eq!(notes[2].member.get().unwrap().person.name, "Alice south");
        assert!(notes[4].member.is_loaded() && notes[4].member.get().is_none());

        let variants = unwrap_outcome(select!(NativePerson)
            .polymorphic_joined::<NativeMember>()
            .all(&cx, &conn).await);
        assert_eq!(variants.len(), 5);
        assert_eq!(variants.iter().filter(|variant| matches!(variant, PolymorphicJoined::Child(_))).count(), 4);
        assert_eq!(variants.iter().filter(|variant| matches!(variant, PolymorphicJoined::Base(base) if base.id == "BASE" && base.name == "Base only")).count(), 1);
        for variant in &variants {
            if let PolymorphicJoined::Child(member) = variant {
                assert_eq!(member.person.tenant, member.tenant);
                assert_eq!(member.person.id.to_ascii_lowercase(), member.id);
            }
        }

        // Explicit user equality keeps its chosen operand order and BINARY
        // comparison. Only the generated inheritance/relationship joins change.
        let explicit = select!(NativePerson).join(sqlmodel::Join::inner(
            NativeMember::TABLE_NAME,
            Expr::table_column(NativeMember::TABLE_NAME, "id")
                .eq(Expr::table_column(NativePerson::TABLE_NAME, "id"))
                .and(Expr::table_column(NativeMember::TABLE_NAME, "tenant")
                    .eq(Expr::table_column(NativePerson::TABLE_NAME, "tenant"))),
        ));
        assert!(unwrap_outcome(explicit.all(&cx, &conn).await).is_empty());

        let mut session = Session::new(conn);
        let member = unwrap_outcome(session.get_by_pk::<NativeMember>(
            &cx, &[Value::Text("alice".into()), Value::BigInt(1)]
        ).await).unwrap();
        assert_eq!(member.person.name, "Alice north");
        assert!(unwrap_outcome(session.load_lazy(&member.person.team, &cx).await));
        let team = member.person.team.get().unwrap();
        assert_eq!((team.tenant, team.code.as_str()), (1, "Alpha"));
    });
}

#[test]
fn eager_key_affinity_preserves_distinct_text_keys_and_declared_one_to_one_direction() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.native_numeric_parents")]
    struct NumericParent {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(unique)]
        code: String,
        #[sqlmodel(relationship(model = "NumericChild", local_keys = ["code"], remote_key = "parent_code"))]
        children: RelatedMany<NumericChild>,
        #[sqlmodel(relationship(model = "NumericChild", one_to_one, local_keys = ["code"], remote_key = "parent_code"))]
        profile: Lazy<NumericChild>,
        #[sqlmodel(relationship(
            model = "NumericTag", many_to_many, local_keys = ["code"],
            link_table(table = "main.native_numeric_links", local_column = "parent_code", remote_column = "tag_code")
        ))]
        tags: RelatedMany<NumericTag>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.native_numeric_children")]
    struct NumericChild {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(foreign_key = "native_numeric_parents.code", unique)]
        parent_code: i64,
        #[sqlmodel(relationship(model = "NumericParent", local_keys = ["parent_code"], remote_key = "code"))]
        parent: Lazy<NumericParent>,
        #[sqlmodel(relationship(model = "NumericParent", one_to_one, local_keys = ["parent_code"], remote_key = "code"))]
        one_parent: Lazy<NumericParent>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.native_numeric_tags")]
    struct NumericTag {
        #[sqlmodel(primary_key)]
        code: String,
        label: String,
    }

    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.native_numeric_parents (id INTEGER PRIMARY KEY, code TEXT COLLATE BINARY NOT NULL UNIQUE)",
            "CREATE TABLE main.native_numeric_children (id INTEGER PRIMARY KEY, parent_code INTEGER NOT NULL UNIQUE REFERENCES native_numeric_parents (code))",
            "CREATE TABLE main.native_numeric_tags (code TEXT COLLATE BINARY PRIMARY KEY, label TEXT NOT NULL)",
            "CREATE TABLE main.native_numeric_links (parent_code INTEGER NOT NULL REFERENCES native_numeric_parents (code), tag_code INTEGER NOT NULL REFERENCES native_numeric_tags (code))",
            "INSERT INTO main.native_numeric_parents VALUES (1, '1'), (2, '01'), (3, '2')",
            "INSERT INTO main.native_numeric_children VALUES (10, 1)",
            "INSERT INTO main.native_numeric_tags VALUES ('1', 'selected'), ('01', 'unrelated')",
            "INSERT INTO main.native_numeric_links VALUES (1, 1)",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await);
        }
        assert!(unwrap_outcome(conn.query(&cx, "PRAGMA main.foreign_key_check", &[]).await).is_empty());
        // Putting the referenced column on the left alone still allows the
        // INTEGER foreign column to coerce both distinct TEXT owner keys.
        let ordinary = unwrap_outcome(conn.query(&cx,
            "SELECT p.id FROM main.native_numeric_parents AS p JOIN main.native_numeric_children AS c ON p.code = c.parent_code",
            &[]).await);
        assert_eq!(ordinary.len(), 2);

        let children = unwrap_outcome(select!(NumericChild)
            .eager(EagerLoader::new().include("parent").include("one_parent"))
            .all_eager(&cx, &conn).await);
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].id, 10);
        for parent in [&children[0].parent, &children[0].one_parent] {
            let parent = parent.get().unwrap();
            assert_eq!((parent.id, parent.code.as_str()), (1, "1"));
        }

        for paginated in [false, true] {
            let mut query = select!(NumericParent)
                .eager(EagerLoader::new().include("children").include("profile").include("tags"))
                .order_by(Expr::table_column(NumericParent::TABLE_NAME, "id").asc());
            if paginated {
                query = query.limit(2);
            }
            let parents = unwrap_outcome(query.all_eager(&cx, &conn).await);
            assert_eq!(parents.len(), if paginated { 2 } else { 3 });
            assert_eq!(parents[0].code, "1");
            let selected_children = parents[0].children.get().unwrap();
            assert_eq!(selected_children.len(), 1);
            assert_eq!(selected_children[0].id, 10);
            assert_eq!(parents[0].profile.get().unwrap().id, 10);
            let tags = parents[0].tags.get().unwrap();
            assert_eq!(tags.len(), 1);
            assert_eq!((tags[0].code.as_str(), tags[0].label.as_str()), ("1", "selected"));
            for parent in &parents[1..] {
                assert!(parent.children.is_loaded() && parent.children.get().unwrap().is_empty());
                assert!(parent.profile.is_loaded() && parent.profile.get().is_none());
                assert!(parent.tags.is_loaded() && parent.tags.get().unwrap().is_empty());
            }
            assert_eq!(parents[1].code, "01");
        }
    });
}

#[test]
fn schema_qualified_inheritance_and_eager_queries_omit_computed_columns() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.scoped_records", inheritance = "joined")]
    struct ScopedRecord {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        #[sqlmodel(computed)]
        display: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.scoped_members", inherits = "ScopedRecord")]
    struct ScopedMember {
        #[sqlmodel(parent)]
        record: ScopedRecord,
        #[sqlmodel(primary_key)]
        id: i64,
        team_id: Option<i64>,
        #[sqlmodel(computed)]
        description: String,
        #[sqlmodel(relationship(model = "ActiveTeam", foreign_key = "team_id"))]
        team: Lazy<ActiveTeam>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(
        table = "main.scoped_teams",
        inheritance = "single",
        discriminator = "kind"
    )]
    struct ScopedTeam {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        kind: String,
        #[sqlmodel(computed)]
        label: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(inherits = "ScopedTeam", discriminator_value = "active")]
    struct ActiveTeam {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        #[sqlmodel(computed)]
        label: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.scoped_groups")]
    struct ScopedGroup {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(computed)]
        description: String,
        #[sqlmodel(relationship(model = "ScopedMember", remote_key = "team_id"))]
        members: RelatedMany<ScopedMember>,
    }

    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in [
            "CREATE TABLE scoped_records (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE scoped_members (id INTEGER PRIMARY KEY, team_id INTEGER)",
            "CREATE TABLE scoped_teams (id INTEGER PRIMARY KEY, name TEXT NOT NULL, kind TEXT NOT NULL)",
            "CREATE TABLE scoped_groups (id INTEGER PRIMARY KEY)",
            "INSERT INTO scoped_records VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Carol'), (4, 'Base only')",
            "INSERT INTO scoped_members VALUES (1, 10), (2, 20), (3, NULL)",
            "INSERT INTO scoped_teams VALUES (10, 'Active', 'active'), (20, 'Inactive', 'inactive')",
            "INSERT INTO scoped_groups VALUES (10), (20)",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await);
        }

        let plain = unwrap_outcome(
            select!(ScopedMember)
                .order_by(Expr::table_column(ScopedMember::TABLE_NAME, "id").asc())
                .all(&cx, &conn)
                .await,
        );
        assert_eq!(plain.len(), 3);
        assert_eq!(plain[0].record.name, "Alice");
        assert!(plain[0].record.display.is_empty());
        assert!(plain[0].description.is_empty());

        for paginated in [false, true] {
            let mut query = select!(ScopedMember)
                .eager(EagerLoader::new().include("team"))
                .order_by(Expr::table_column(ScopedRecord::TABLE_NAME, "id").asc());
            if paginated {
                query = query.limit(3);
            }
            let rows = unwrap_outcome(query.all_eager(&cx, &conn).await);
            assert_eq!(rows.iter().map(|row| row.id).collect::<Vec<_>>(), vec![1, 2, 3]);
            let team = rows[0].team.get().unwrap();
            assert_eq!((team.id, team.name.as_str()), (10, "Active"));
            assert!(team.label.is_empty());
            assert!(rows[1].team.is_loaded() && rows[1].team.get().is_none());
            assert!(rows[2].team.is_loaded() && rows[2].team.get().is_none());
        }

        // eager_alias returns a literal alias usable by Expr::qualified,
        // even when the related physical table includes a schema.
        let query = select!(ScopedMember).eager(EagerLoader::new().include("team"));
        let team_alias = query.eager_alias("team").unwrap();
        let filtered = unwrap_outcome(
            query
                .filter(Expr::qualified(team_alias, "name").eq("Active"))
                .limit(1)
                .all_eager(&cx, &conn)
                .await,
        );
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].id, 1);

        for paginated in [false, true] {
            let mut query = select!(ScopedGroup)
                .eager(EagerLoader::new().include_nested("members.team"))
                .order_by(Expr::table_column(ScopedGroup::TABLE_NAME, "id").asc());
            if paginated {
                query = query.limit(1);
            }
            let groups = unwrap_outcome(query.all_eager(&cx, &conn).await);
            assert_eq!(groups.len(), if paginated { 1 } else { 2 });
            assert!(groups[0].description.is_empty());
            let members = groups[0].members.get().unwrap();
            assert_eq!(members.len(), 1);
            assert_eq!(members[0].record.name, "Alice");
            assert!(members[0].record.display.is_empty());
            assert!(members[0].description.is_empty());
            assert_eq!(members[0].team.get().unwrap().id, 10);
        }

        let variants = unwrap_outcome(
            select!(ScopedRecord)
                .polymorphic_joined::<ScopedMember>()
                .order_by(Expr::table_column(ScopedRecord::TABLE_NAME, "id").asc())
                .all(&cx, &conn)
                .await,
        );
        assert_eq!(variants.len(), 4);
        assert!(matches!(&variants[0], PolymorphicJoined::Child(member)
            if member.id == 1 && member.description.is_empty() && member.record.display.is_empty()));
        assert!(matches!(&variants[3], PolymorphicJoined::Base(record)
            if record.id == 4 && record.display.is_empty()));

        // Mutation RETURNING uses a separate joined readback projection. Both
        // the child and embedded parent have virtual fields absent from SQL.
        let member = |id| ScopedMember {
            record: ScopedRecord {
                id,
                name: format!("Member {id}"),
                display: "virtual parent value".into(),
            },
            id,
            team_id: Some(10),
            description: "virtual child value".into(),
            team: Lazy::from_fk(10_i64),
        };
        let batch = [member(5), member(6)];
        let inserted = unwrap_outcome(insert_many!(&batch).execute_returning(&cx, &conn).await);
        assert_eq!(inserted.len(), 2);
        for row in &inserted {
            let inserted = ScopedMember::from_row(row).unwrap();
            assert!([5, 6].contains(&inserted.id));
            assert_eq!(inserted.record.name, format!("Member {}", inserted.id));
            assert!(inserted.record.display.is_empty());
            assert!(inserted.description.is_empty());
        }
        let single = member(7);
        let inserted = unwrap_outcome(insert!(&single).execute_returning(&cx, &conn).await).unwrap();
        let inserted = ScopedMember::from_row(&inserted).unwrap();
        assert_eq!((inserted.id, inserted.record.name.as_str()), (7, "Member 7"));
        assert!(inserted.record.display.is_empty());
        assert!(inserted.description.is_empty());

        let updated = unwrap_outcome(
            sqlmodel_query::UpdateBuilder::<ScopedMember>::empty()
                .set_expr("name", Expr::col("name").concat(" updated"))
                .set("team_id", 20_i64)
                .filter(Expr::table_column(ScopedMember::TABLE_NAME, "id").ge(5_i64))
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(updated.len(), 3);
        for row in &updated {
            let updated = ScopedMember::from_row(row).unwrap();
            assert_eq!(updated.record.name, format!("Member {} updated", updated.id));
            assert_eq!(updated.team_id, Some(20));
            assert!(updated.record.display.is_empty());
            assert!(updated.description.is_empty());
        }

        let deleted = unwrap_outcome(
            sqlmodel_query::DeleteBuilder::<ScopedMember>::new()
                .filter(Expr::table_column(ScopedMember::TABLE_NAME, "id").ge(5_i64))
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(deleted.len(), 3);
        for row in &deleted {
            let deleted = ScopedMember::from_row(row).unwrap();
            assert_eq!(deleted.record.name, format!("Member {} updated", deleted.id));
            assert_eq!(deleted.team_id, Some(20));
            assert!(deleted.record.display.is_empty());
            assert!(deleted.description.is_empty());
        }
        assert_eq!(unwrap_outcome(select!(ScopedRecord).count(&cx, &conn).await), 4);
        assert_eq!(unwrap_outcome(select!(ScopedMember).count(&cx, &conn).await), 3);

        let active = unwrap_outcome(select!(ActiveTeam).all(&cx, &conn).await);
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, 10);
        assert_eq!(
            unwrap_outcome(
                sqlmodel_query::UpdateBuilder::<ActiveTeam>::empty()
                    .set("name", "Renamed")
                    .execute(&cx, &conn)
                    .await,
            ),
            1
        );
        let teams = unwrap_outcome(
            select!(ScopedTeam).order_by(Expr::col("id").asc()).all(&cx, &conn).await,
        );
        assert_eq!(teams[0].name, "Renamed");
        assert_eq!(teams[1].name, "Inactive");
        assert!(teams.iter().all(|team| team.label.is_empty()));
        assert_eq!(
            unwrap_outcome(sqlmodel_query::DeleteBuilder::<ActiveTeam>::new().execute(&cx, &conn).await),
            1
        );
        let survivor = unwrap_outcome(select!(ScopedTeam).one(&cx, &conn).await);
        assert_eq!((survivor.id, survivor.kind.as_str()), (20, "inactive"));
    });
}

#[test]
fn sqlite_joined_inheritance_select_hydrates_parent_and_polymorphic_base() {
    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");

        // DDL
        let stmts = SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .build();
        for stmt in stmts {
            unwrap_outcome(conn.execute(&cx, &stmt, &[]).await);
        }

        // Insert one joined child and one base-only row.
        let insert_person = format!(
            "INSERT INTO {} (id, name) VALUES (?1, ?2)",
            <Person as Model>::TABLE_NAME
        );
        unwrap_outcome(
            conn.execute(
                &cx,
                &insert_person,
                &[Value::BigInt(1), Value::Text("Alice".to_string())],
            )
            .await,
        );
        unwrap_outcome(
            conn.execute(
                &cx,
                &insert_person,
                &[Value::BigInt(2), Value::Text("Bob".to_string())],
            )
            .await,
        );

        let insert_student = format!(
            "INSERT INTO {} (id, grade) VALUES (?1, ?2)",
            <Student as Model>::TABLE_NAME
        );
        unwrap_outcome(
            conn.execute(
                &cx,
                &insert_student,
                &[Value::BigInt(1), Value::Text("A".to_string())],
            )
            .await,
        );

        // 1) Child query: must JOIN + hydrate embedded parent.
        let students = unwrap_outcome(sqlmodel::select!(Student).all(&cx, &conn).await);
        assert_eq!(students.len(), 1);
        assert_eq!(
            students[0],
            Student {
                person: Person {
                    id: 1,
                    name: "Alice".to_string(),
                },
                id: 1,
                grade: "A".to_string(),
            }
        );

        // 2) Base polymorphic query: base row stays base, joined row becomes child.
        let rows = unwrap_outcome(
            sqlmodel::select!(Person)
                .polymorphic_joined::<Student>()
                .order_by(OrderBy::asc(Expr::qualified(
                    <Person as Model>::TABLE_NAME,
                    "id",
                )))
                .all(&cx, &conn)
                .await,
        );

        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0],
            PolymorphicJoined::Child(Student {
                person: Person {
                    id: 1,
                    name: "Alice".to_string(),
                },
                id: 1,
                grade: "A".to_string(),
            })
        );
        assert_eq!(
            rows[1],
            PolymorphicJoined::Base(Person {
                id: 2,
                name: "Bob".to_string(),
            })
        );

        let mut session = Session::new(conn);
        let loaded =
            unwrap_outcome(session.get::<Student>(&cx, 1_i64).await).expect("joined student");
        assert_eq!(loaded, students[0]);
        assert!(unwrap_outcome(session.get::<Student>(&cx, 2_i64).await).is_none());
        unwrap_outcome(
            session
                .connection()
                .execute(
                    &cx,
                    &format!(
                        "UPDATE {} SET name = 'Alicia' WHERE id = 1",
                        Person::TABLE_NAME
                    ),
                    &[],
                )
                .await,
        );
        assert_eq!(
            unwrap_outcome(session.get::<Student>(&cx, 1_i64).await),
            Some(loaded.clone())
        );
        let refreshed = unwrap_outcome(session.refresh(&cx, &loaded).await)
            .expect("joined student after parent update");
        assert_eq!(refreshed.person.name, "Alicia");
        assert_eq!(refreshed.grade, "A");
    });
}

#[derive(Default, Clone)]
struct TestCapture(Arc<Mutex<Vec<(tracing::Level, String, String)>>>);

struct TestSubscriber {
    capture: TestCapture,
}

impl Subscriber for TestSubscriber {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _span: &Id, _values: &Record<'_>) {}
    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
    fn event(&self, event: &Event<'_>) {
        struct MessageVisitor(String);
        impl tracing::field::Visit for MessageVisitor {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        let meta = event.metadata();
        let mut visitor = MessageVisitor(String::new());
        event.record(&mut visitor);
        let mut logs = self.capture.0.lock().unwrap();
        logs.push((*meta.level(), meta.target().to_string(), visitor.0));
    }
    fn enter(&self, _span: &Id) {}
    fn exit(&self, _span: &Id) {}
}

#[test]
fn sqlite_joined_inheritance_diagnostics_logging() {
    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();
    let capture = TestCapture::default();
    let subscriber = TestSubscriber {
        capture: capture.clone(),
    };

    tracing::subscriber::with_default(subscriber, || {
        rt.block_on(async {
            let conn = SqliteConnection::open_memory().expect("open sqlite memory db");

            // DDL creates tables with FK constraint logging
            let stmts = SchemaBuilder::new()
                .create_table::<Person>()
                .create_table::<Student>()
                .build();
            for stmt in stmts {
                unwrap_outcome(conn.execute(&cx, &stmt, &[]).await);
            }

            // Insert child model via insert!(...)
            let student = Student {
                person: Person {
                    id: 10,
                    name: "Charlie".to_string(),
                },
                id: 10,
                grade: "B".to_string(),
            };
            unwrap_outcome(sqlmodel::insert!(&student).execute(&cx, &conn).await);

            // Polymorphic query
            let rows = unwrap_outcome(
                sqlmodel::select!(Person)
                    .polymorphic_joined::<Student>()
                    .all(&cx, &conn)
                    .await,
            );
            assert_eq!(rows.len(), 1);
        });
    });

    let logs = capture.0.lock().unwrap().clone();

    // Check schema inheritance logging
    assert!(
        logs.iter().any(|(level, target, msg)| {
            *level == tracing::Level::DEBUG
                && target == "sqlmodel_schema::inheritance"
                && msg.contains("added joined inheritance foreign key to parent primary key")
        }),
        "expected schema FK logging, captured logs: {logs:?}"
    );

    // Check query inheritance mapping resolution logging
    assert!(
        logs.iter().any(|(level, target, msg)| {
            *level == tracing::Level::DEBUG
                && target == "sqlmodel_query::inheritance"
                && msg.contains("resolved inheritance mapping")
        }),
        "expected inheritance mapping resolution log, captured logs: {logs:?}"
    );

    // Check joined DML statement logging
    assert!(
        logs.iter().any(|(level, target, msg)| {
            *level == tracing::Level::DEBUG
                && target == "sqlmodel_query::inheritance"
                && msg.contains("joined DML statement")
        }),
        "expected joined DML statement log, captured logs: {logs:?}"
    );

    // Check polymorphic query TRACE logging: exactly once for the query statement (no per-row spam)
    let poly_trace_count = logs
        .iter()
        .filter(|(level, target, msg)| {
            *level == tracing::Level::TRACE
                && target == "sqlmodel_query::polymorphic"
                && msg.contains("polymorphic select")
        })
        .count();
    assert_eq!(
        poly_trace_count, 1,
        "expected exactly 1 polymorphic query TRACE event, got {poly_trace_count}"
    );
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "people_with_keys", inheritance = "joined")]
struct GeneratedPerson {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    name: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "students_with_keys", inherits = "GeneratedPerson")]
struct GeneratedStudent {
    #[sqlmodel(parent)]
    person: GeneratedPerson,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    course: String,
}

#[test]
fn session_add_inserts_both_joined_rows_and_tracks_the_parent_generated_key() {
    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("SQLite");
        for ddl in [
            "CREATE TABLE people_with_keys (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE students_with_keys (id INTEGER PRIMARY KEY REFERENCES people_with_keys(id), course TEXT UNIQUE)",
        ] {
            unwrap_outcome(conn.execute(&cx, ddl, &[]).await);
        }
        let mut session = Session::new(conn);
        let model = |id, name: &str, course: &str| GeneratedStudent {
            person: GeneratedPerson { id, name: name.to_string() },
            id,
            course: course.to_string(),
        };
        let explicit = model(Some(41), "Alice", "History");
        session.add(&explicit);
        unwrap_outcome(session.commit(&cx).await);
        let enrolled = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 41_i64).await).unwrap();
        assert_eq!(enrolled.person.name, "Alice");
        assert_eq!(enrolled.course, "History");

        let generated = model(None, "Bob", "Physics");
        let token = session.add(&generated);
        unwrap_outcome(session.flush(&cx).await);
        let enrolled = session.tracked::<GeneratedStudent>(&token).unwrap();
        let id = enrolled.id.expect("database-assigned key");
        assert_eq!(enrolled.person.id, Some(id));
        assert_ne!(id, 41);
        assert_eq!(generated.id, None);
        unwrap_outcome(session.rollback(&cx).await);
        assert!(session.tracked::<GeneratedStudent>(&token).is_none());
        assert!(unwrap_outcome(session.get::<GeneratedPerson>(&cx, id).await).is_none());
        assert!(unwrap_outcome(session.get::<GeneratedStudent>(&cx, id).await).is_none());

        // The parent INSERT succeeds, then the child's UNIQUE constraint fails.
        let conflict = session.add(&model(None, "Unenrolled", "History"));
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
        unwrap_outcome(session.rollback(&cx).await);
        assert!(session.tracked::<GeneratedStudent>(&conflict).is_none());
        let parents = unwrap_outcome(
            session.connection().query(&cx, "SELECT name FROM people_with_keys", &[]).await
        );
        assert_eq!(parents.len(), 1);
        assert_eq!(parents[0].get_as::<String>(0).unwrap(), "Alice");

        let mut mismatch = model(Some(50), "Miskeyed", "Biology");
        mismatch.person.id = Some(51);
        session.add(&mismatch);
        assert!(matches!(
            session.flush(&cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("same primary key")
        ));
        unwrap_outcome(session.rollback(&cx).await);
        assert!(unwrap_outcome(session.get::<GeneratedPerson>(&cx, 51_i64).await).is_none());
    });
}

#[test]
fn session_delete_of_joined_child_checks_its_identity_and_recovers_both_tables() {
    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("SQLite");
        for statement in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE people_with_keys (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE students_with_keys (id INTEGER PRIMARY KEY REFERENCES people_with_keys(id), course TEXT)",
            "CREATE TABLE faculty (id INTEGER PRIMARY KEY REFERENCES people_with_keys(id))",
            "CREATE TABLE blockers (id INTEGER PRIMARY KEY REFERENCES people_with_keys(id))",
            "INSERT INTO people_with_keys VALUES (1, 'Target'), (2, 'Sibling'), (3, 'Moved')",
            "INSERT INTO students_with_keys VALUES (1, 'History'), (3, 'Science')",
            "INSERT INTO faculty VALUES (2)",
            "INSERT INTO blockers VALUES (1)",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await);
        }

        let mut session = Session::new(conn);
        let moved = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 3_i64).await).unwrap();
        for statement in [
            "DELETE FROM students_with_keys WHERE id = 3",
            "INSERT INTO faculty VALUES (3)",
        ] {
            unwrap_outcome(session.connection().execute(&cx, statement, &[]).await);
        }
        session.delete(&moved);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message)) if message.contains("both its child and parent")));
        unwrap_outcome(session.rollback(&cx).await);
        assert!(unwrap_outcome(session.get::<GeneratedPerson>(&cx, 3_i64).await).is_some());

        // The second DELETE fails after the first was acknowledged. Rollback
        // restores the child and keeps the cached base reloadable.
        let target = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 1_i64).await).unwrap();
        let base = unwrap_outcome(session.get::<GeneratedPerson>(&cx, 1_i64).await).unwrap();
        session.delete(&target);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
        unwrap_outcome(session.rollback(&cx).await);
        assert!(unwrap_outcome(session.get::<GeneratedStudent>(&cx, 1_i64).await).is_some());
        assert!(unwrap_outcome(session.get::<GeneratedPerson>(&cx, 1_i64).await).is_some());
        unwrap_outcome(session.connection().execute(&cx, "DELETE FROM blockers", &[]).await);

        // Scheduling both views in base-first order still deletes child first.
        session.delete(&base);
        session.delete(&target);
        unwrap_outcome(session.flush(&cx).await);
        assert!(!session.contains(&base));
        assert!(!session.contains(&target));
        unwrap_outcome(session.rollback(&cx).await);
        assert!(unwrap_outcome(session.get::<GeneratedPerson>(&cx, 1_i64).await).is_some());
        assert!(unwrap_outcome(session.get::<GeneratedStudent>(&cx, 1_i64).await).is_some());

        session.delete(&target);
        unwrap_outcome(session.commit(&cx).await);
        assert!(unwrap_outcome(session.get::<GeneratedStudent>(&cx, 1_i64).await).is_none());
        assert!(unwrap_outcome(session.get::<GeneratedPerson>(&cx, 1_i64).await).is_none());
        let rows = unwrap_outcome(session.connection().query(
            &cx, "SELECT faculty.id FROM faculty JOIN people_with_keys USING (id) ORDER BY faculty.id", &[]
        ).await);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 2);
        assert_eq!(rows[1].get_as::<i64>(0).unwrap(), 3);
    });
}

#[test]
fn session_flushes_joined_parent_edits_and_rolls_back_both_tables() {
    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("SQLite");
        for sql in [
            "CREATE TABLE people_with_keys (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE students_with_keys (id INTEGER PRIMARY KEY REFERENCES people_with_keys(id), course TEXT UNIQUE)",
            "INSERT INTO people_with_keys VALUES (10, 'Ava'), (11, 'Ben')",
            "INSERT INTO students_with_keys VALUES (10, 'Biology'), (11, 'Physics')",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let mut student = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 10_i64).await).unwrap();
        student.person.name = "Avery".into();
        session.add(&student);
        assert_eq!(session.modified_attributes(&student), vec!["name"]);
        // A parent-only edit must leave a newer child column alone.
        unwrap_outcome(session.connection().execute(
            &cx, "UPDATE students_with_keys SET course = 'Ecology' WHERE id = 10", &[]
        ).await);
        unwrap_outcome(session.commit(&cx).await);
        let mut student = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 10_i64).await).unwrap();
        assert_eq!(student.person.name, "Avery");
        assert_eq!(student.course, "Ecology");

        student.person.name = "Tentative".into();
        student.course = "History".into();
        session.mark_dirty(&student);
        unwrap_outcome(session.flush(&cx).await);
        let row = unwrap_outcome(session.connection().query_one(&cx,
            "SELECT p.name, s.course FROM people_with_keys p JOIN students_with_keys s ON s.id = p.id WHERE p.id = 10", &[]
        ).await).unwrap();
        assert_eq!(row.get_as::<String>(0).unwrap(), "Tentative");
        assert_eq!(row.get_as::<String>(1).unwrap(), "History");
        unwrap_outcome(session.rollback(&cx).await);
        let mut student = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 10_i64).await).unwrap();
        assert_eq!(student.person.name, "Avery");
        assert_eq!(student.course, "Ecology");

        student.person.name = "Must roll back".into();
        student.course = "Physics".into();
        session.mark_dirty(&student);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
        unwrap_outcome(session.rollback(&cx).await);
        let mut student = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 10_i64).await).unwrap();
        assert_eq!(student.person.name, "Avery");
        assert_eq!(student.course, "Ecology");

        // A stale child identity does not authorize an update to the base.
        unwrap_outcome(session.connection().execute(
            &cx, "DELETE FROM students_with_keys WHERE id = 10", &[]
        ).await);
        student.person.name = "Stale".into();
        session.mark_dirty(&student);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        let row = unwrap_outcome(session.connection().query_one(
            &cx, "SELECT name FROM people_with_keys WHERE id = 10", &[]
        ).await).unwrap();
        assert_eq!(row.get_as::<String>(0).unwrap(), "Avery");
        unwrap_outcome(session.rollback(&cx).await);
    });
}

#[test]
fn joined_views_observe_shared_writes_without_losing_independent_edits() {
    let _guard = TRACING_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in [
            "CREATE TABLE people_with_keys (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE students_with_keys (id INTEGER PRIMARY KEY REFERENCES people_with_keys(id), course TEXT)",
            "INSERT INTO people_with_keys VALUES (1, 'Ada'), (2, 'Other')",
            "INSERT INTO students_with_keys VALUES (1, 'Math'), (2, 'Chemistry')",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await);
        }
        let mut session = Session::with_config(conn, SessionConfig {
            expire_on_commit: false, ..SessionConfig::default()
        });
        let mut base = unwrap_outcome(session.get::<GeneratedPerson>(&cx, 1_i64).await).unwrap();
        let mut child = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 1_i64).await).unwrap();
        let other = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 2_i64).await).unwrap();

        child.person.name = "Ada Lovelace".into();
        session.mark_dirty(&child);
        unwrap_outcome(session.flush(&cx).await);
        assert_eq!(unwrap_outcome(session.get::<GeneratedPerson>(&cx, 1_i64).await).unwrap().name, child.person.name);
        assert!(!session.is_expired(&other));
        unwrap_outcome(session.commit(&cx).await);

        base.name = "A. Lovelace".into();
        session.mark_dirty(&base);
        child.course = "Analysis".into();
        session.mark_dirty(&child);
        unwrap_outcome(session.commit(&cx).await);
        let mut reread = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 1_i64).await).unwrap();
        assert_eq!(reread.person.name, base.name);
        assert_eq!(reread.course, "Analysis");
        assert!(!session.is_expired(&other));

        // A child-only edit does not invalidate a clean base or another identity.
        reread.course = "Logic".into();
        session.mark_dirty(&reread);
        unwrap_outcome(session.flush(&cx).await);
        assert!(!session.is_expired(&base));
        assert!(!session.is_expired(&other));

        // Reuse a previously loaded child clone after another base write. Its
        // unchanged nested name cannot replace the newer database value.
        base.name = "Tentative".into();
        session.mark_dirty(&base);
        unwrap_outcome(session.flush(&cx).await);
        reread.course = "Computing".into();
        session.add(&reread);
        assert_eq!(session.modified_attributes(&reread), vec!["course"]);
        unwrap_outcome(session.flush(&cx).await);
        let changed = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 1_i64).await).unwrap();
        assert_eq!(changed.person.name, "Tentative");
        assert_eq!(changed.course, "Computing");

        unwrap_outcome(session.rollback(&cx).await);
        let restored = unwrap_outcome(session.get::<GeneratedStudent>(&cx, 1_i64).await).unwrap();
        assert_eq!(restored.person.name, "A. Lovelace");
        assert_eq!(restored.course, "Analysis");
        assert_eq!(unwrap_outcome(session.get::<GeneratedPerson>(&cx, 1_i64).await).unwrap().name, "A. Lovelace");
    });
}
