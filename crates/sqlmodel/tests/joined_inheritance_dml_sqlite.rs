#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};
use serde::{Deserialize, Serialize};

use sqlmodel::SchemaBuilder;
use sqlmodel::prelude::*;
use sqlmodel_query::{DeleteBuilder, UpdateBuilder};
use sqlmodel_sqlite::SqliteConnection;

fn unwrap_outcome<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(v) => v,
        Outcome::Err(e) => panic!("unexpected error: {e} // DEBUG {e:?}"),
        Outcome::Cancelled(r) => panic!("cancelled: {r:?}"),
        Outcome::Panicked(p) => panic!("panicked: {p:?}"),
    }
}

async fn assert_joined_counts(cx: &Cx, conn: &SqliteConnection, people: i64, students: i64) {
    for (table, expected) in [
        (Person::TABLE_NAME, people),
        (Student::TABLE_NAME, students),
    ] {
        let sql = format!("SELECT COUNT(*) FROM {}", sqlmodel_core::quote_ident(table));
        let rows = unwrap_outcome(conn.query(cx, &sql, &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), expected, "{table}");
    }
}

// Joined table inheritance base model (auto-increment PK).
#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table, inheritance = "joined")]
struct Person {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    // UNIQUE so it can serve as a non-PK conflict target for the upserts.
    #[sqlmodel(unique)]
    name: String,
}

// Joined table inheritance child model.
#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table, inherits = "Person")]
struct Student {
    #[sqlmodel(parent)]
    person: Person,

    // Child PK/FK to parent PK.
    #[sqlmodel(primary_key)]
    id: Option<i64>,

    grade: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "notes")]
struct Note {
    body: String,
}

#[test]
fn caller_owned_delete_returns_joined_preimages_and_leaves_rollback_to_the_caller() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let dialect = conn.dialect();
        let parent = dialect.quote_table(Person::TABLE_NAME);
        let child = dialect.quote_table(Student::TABLE_NAME);
        for sql in SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .create_table::<Note>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        for sql in [
            format!("INSERT INTO {parent} (id,name) VALUES (1,'one'),(2,'two'),(3,'three')"),
            format!("INSERT INTO {child} (id,grade) VALUES (1,'A'),(2,'B'),(3,'C')"),
            format!("CREATE TRIGGER keep_two BEFORE DELETE ON {parent} WHEN OLD.id=2 BEGIN SELECT RAISE(IGNORE); END"),
        ] {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let target = |id| DeleteBuilder::<Student>::new().filter(Expr::table_column(Person::TABLE_NAME, "id").eq(id));
        let tx = unwrap_outcome(conn.begin(&cx).await);
        unwrap_outcome(tx.execute(&cx, "INSERT INTO notes VALUES ('prefix')", &[]).await);
        let rows = unwrap_outcome(target(1_i64).execute_returning_in_transaction(&cx, &tx, dialect).await);
        assert_eq!(rows.len(), 1);
        let model = Student::from_row(&rows[0]).unwrap();
        assert_eq!((model.id, model.person.name.as_str(), model.grade.as_str()), (Some(1), "one", "A"));
        let failed = target(2_i64).execute_in_transaction(&cx, &tx, dialect).await;
        assert!(matches!(failed, Outcome::Err(_)), "{failed:?}");
        let inside = unwrap_outcome(tx.query(&cx, "SELECT body FROM notes", &[]).await);
        assert_eq!(inside.len(), 1);
        unwrap_outcome(tx.rollback(&cx).await);
        assert_joined_counts(&cx, &conn, 3, 3).await;
        assert!(unwrap_outcome(conn.query(&cx, "SELECT body FROM notes", &[]).await).is_empty());

        let tx = unwrap_outcome(conn.begin(&cx).await);
        assert_eq!(unwrap_outcome(target(1_i64).execute_in_transaction(&cx, &tx, dialect).await), 2);
        assert!(unwrap_outcome(target(1_i64).execute_returning_in_transaction(&cx, &tx, dialect).await).is_empty());
        unwrap_outcome(tx.execute(&cx, "INSERT INTO notes VALUES ('suffix')", &[]).await);
        let notes = unwrap_outcome(DeleteBuilder::<Note>::new().filter(Expr::col("body").eq("suffix")).execute_returning_in_transaction(&cx, &tx, dialect).await);
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].get_as::<String>(0).unwrap(), "suffix");
        unwrap_outcome(tx.commit(&cx).await);
        assert_joined_counts(&cx, &conn, 2, 2).await;
        assert!(unwrap_outcome(conn.query(&cx, "SELECT body FROM notes", &[]).await).is_empty());

        // SQLite reports one affected row even though this AFTER trigger
        // recreates the parent. A joined read alone would miss that orphan.
        let restore = format!("CREATE TRIGGER restore_three AFTER DELETE ON {parent} WHEN OLD.id=3 BEGIN INSERT INTO {parent}(id,name) VALUES(OLD.id,'restored'); END");
        unwrap_outcome(conn.execute(&cx, &restore, &[]).await);
        for returning in [false, true] {
            let result = if returning {
                target(3_i64).execute_returning(&cx, &conn).await.map(|_| ())
            } else {
                target(3_i64).execute(&cx, &conn).await.map(|_| ())
            };
            assert!(matches!(result, Outcome::Err(ref error) if error.to_string().contains("left a selected identity")), "{result:?}");
            assert_joined_counts(&cx, &conn, 2, 2).await;
            let original = unwrap_outcome(select!(Student).filter(Expr::table_column(Person::TABLE_NAME, "id").eq(3_i64)).one(&cx, &conn).await);
            assert_eq!(original.person.name, "three");
            assert_eq!(original.grade, "C");
        }
    });
}

#[test]
fn explicit_joined_updates_compose_with_caller_transaction_commit_and_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (returning, commit) in [(false, false), (false, true), (true, false), (true, true)] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in SchemaBuilder::new()
                .create_table::<Person>()
                .create_table::<Student>()
                .create_table::<Note>()
                .build()
            {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            let people = sqlmodel_core::quote_ident(Person::TABLE_NAME);
            let students = sqlmodel_core::quote_ident(Student::TABLE_NAME);
            for sql in [
                format!(
                    "INSERT INTO {people} (id, name) VALUES
                     (1, 'selected-one'), (2, 'selected-two'), (3, 'neighbor')"
                ),
                format!("INSERT INTO {students} (id, grade) VALUES (1, 'A'), (2, 'B'), (3, 'C')"),
            ] {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            let tx = unwrap_outcome(conn.begin(&cx).await);
            unwrap_outcome(tx.execute(&cx, "INSERT INTO notes VALUES ('before')", &[]).await);
            let update = UpdateBuilder::<Student>::empty()
                    .set_expr("name", Expr::lit("updated-").concat(Expr::col("name")))
                    .set_expr("grade", Expr::col("grade").concat(Expr::lit("+")))
                    .filter(Expr::table_column(Person::TABLE_NAME, "name").starts_with("selected-"));
            if returning {
                let rows = unwrap_outcome(update.execute_returning_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite).await);
                let mut models: Vec<_> = rows.iter().map(|row| Student::from_row(row).unwrap()).collect();
                models.sort_by_key(|model| model.id);
                assert_eq!(models.len(), 2);
                for (model, (id, name, grade)) in models.iter().zip([
                    (1, "updated-selected-one", "A+"),
                    (2, "updated-selected-two", "B+"),
                ]) {
                    assert_eq!(model.id, Some(id));
                    assert_eq!(model.person.id, Some(id));
                    assert_eq!(model.person.name, name);
                    assert_eq!(model.grade, grade);
                }
            } else {
                let count = unwrap_outcome(update.execute_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite).await);
                assert_eq!(count, 4, "both tables must update for every selected model");
            }
            // Parent writes remove the original predicate. Child writes must
            // still use the frozen keys, and the caller's transaction is open.
            unwrap_outcome(tx.execute(&cx, "INSERT INTO notes VALUES ('after')", &[]).await);
            let read = format!(
                "SELECT p.name, s.grade FROM {people} p JOIN {students} s ON p.id = s.id ORDER BY s.id"
            );
            let rows = unwrap_outcome(tx.query(&cx, &read, &[]).await);
            assert_eq!(rows.len(), 3);
            for (row, (name, grade)) in rows.iter().zip([
                ("updated-selected-one", "A+"),
                ("updated-selected-two", "B+"),
                ("neighbor", "C"),
            ]) {
                assert_eq!(row.get_as::<String>(0).unwrap(), name);
                assert_eq!(row.get_as::<String>(1).unwrap(), grade);
            }
            // An empty match also leaves lifecycle ownership with the caller.
            let absent = UpdateBuilder::<Student>::empty()
                .set("grade", "absent")
                .filter(Expr::table_column(Student::TABLE_NAME, "id").eq(99_i64));
            if returning {
                assert!(unwrap_outcome(absent.execute_returning_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite).await).is_empty());
            } else {
                assert_eq!(unwrap_outcome(absent.execute_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite).await), 0);
            }
            if commit {
                unwrap_outcome(tx.commit(&cx).await);
            } else {
                unwrap_outcome(tx.rollback(&cx).await);
            }
            let rows = unwrap_outcome(conn.query(&cx, &read, &[]).await);
            for (row, (name, grade)) in rows.iter().take(2).zip([
                ("selected-one", "A"),
                ("selected-two", "B"),
            ]) {
                let expected_name = if commit { format!("updated-{name}") } else { name.into() };
                let expected_grade = if commit { format!("{grade}+") } else { grade.into() };
                assert_eq!(row.get_as::<String>(0).unwrap(), expected_name);
                assert_eq!(row.get_as::<String>(1).unwrap(), expected_grade);
            }
            let notes = unwrap_outcome(conn.query(&cx, "SELECT body FROM notes ORDER BY body", &[]).await);
            assert_eq!(notes.len(), if commit { 2 } else { 0 });
            if commit {
                assert_eq!(notes[0].get_as::<String>(0).unwrap(), "after");
                assert_eq!(notes[1].get_as::<String>(0).unwrap(), "before");
            }
        }
    });
}

#[test]
fn explicit_joined_update_preflights_all_assignments_in_a_borrowed_transaction() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .create_table::<Note>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let original = Student {
            person: Person {
                id: Some(1),
                name: "original".into(),
            },
            id: Some(1),
            grade: "A".into(),
        };
        unwrap_outcome(insert!(&original).execute(&cx, &conn).await);
        let tx = unwrap_outcome(conn.begin(&cx).await);
        unwrap_outcome(
            tx.execute(&cx, "INSERT INTO notes VALUES ('caller-owned')", &[])
                .await,
        );
        for returning in [false, true] {
            let invalid = UpdateBuilder::<Student>::empty()
                .set("name", "must not write")
                .set_expr("grade", Expr::table_column(Person::TABLE_NAME, "name"));
            let result = if returning {
                invalid
                    .execute_returning_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite)
                    .await
                    .map(|_| ())
            } else {
                invalid
                    .execute_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite)
                    .await
                    .map(|_| ())
            };
            assert!(matches!(result, Outcome::Err(_)), "{result:?}");
        }
        let (sql, params) = select!(Student).build_with_dialect(sqlmodel_core::Dialect::Sqlite);
        let rows = unwrap_outcome(tx.query(&cx, &sql, &params).await);
        assert_eq!(rows.len(), 1);
        assert_eq!(Student::from_row(&rows[0]).unwrap(), original);
        let notes = unwrap_outcome(tx.query(&cx, "SELECT body FROM notes", &[]).await);
        assert_eq!(
            notes.len(),
            1,
            "the builder must not roll back its owner's writes"
        );
        unwrap_outcome(tx.rollback(&cx).await);
        assert!(unwrap_outcome(conn.query(&cx, "SELECT body FROM notes", &[]).await).is_empty());
    });
}

#[test]
fn joined_inserts_reconcile_parent_and_child_identity_before_writing() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let student = |parent_id, child_id, name: &str| Student {
            person: Person {
                id: parent_id,
                name: name.into(),
            },
            id: child_id,
            grade: "A".into(),
        };
        let people = sqlmodel_core::quote_ident(Person::TABLE_NAME);
        let students = sqlmodel_core::quote_ident(Student::TABLE_NAME);
        let seed = format!("INSERT INTO {people} (id, name) VALUES (7, 'unrelated')");
        unwrap_outcome(conn.execute(&cx, &seed, &[]).await);

        // This used to create parent 8 and give the existing parent 7 a child.
        let mismatched = student(Some(8), Some(7), "mismatched");
        assert!(matches!(
            insert!(&mismatched).execute(&cx, &conn).await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            insert!(&mismatched).execute_returning(&cx, &conn).await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            insert!(&mismatched)
                .on_conflict_do_nothing()
                .execute(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            insert!(&mismatched)
                .on_conflict_do_update(&["grade"])
                .execute_returning(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        let batch = [student(None, None, "first"), mismatched];
        assert!(matches!(
            sqlmodel_query::insert_many!(&batch)
                .execute(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        for (table, count) in [(&people, 1), (&students, 0)] {
            let sql = format!("SELECT COUNT(*) FROM {table}");
            let rows = unwrap_outcome(conn.query(&cx, &sql, &[]).await);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), count);
        }

        let suppress = format!(
            "CREATE TRIGGER suppress_child BEFORE INSERT ON {students}
             WHEN NEW.grade = 'skip' BEGIN SELECT RAISE(IGNORE); END"
        );
        unwrap_outcome(conn.execute(&cx, &suppress, &[]).await);
        let mut suppressed = student(None, Some(43), "suppressed");
        suppressed.grade = "skip".into();
        for builder in [
            insert!(&suppressed).on_conflict_do_nothing(),
            insert!(&suppressed).on_conflict_do_update(&["grade"]),
            insert!(&suppressed).on_conflict_do_update(&["name"]),
        ] {
            assert!(matches!(builder.execute(&cx, &conn).await, Outcome::Err(_)));
        }
        let count = format!("SELECT COUNT(*) FROM {people} WHERE name = 'suppressed'");
        let rows = unwrap_outcome(conn.query(&cx, &count, &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 0);

        let from_child = student(None, Some(42), "from-child");
        assert_eq!(
            unwrap_outcome(insert!(&from_child).execute(&cx, &conn).await),
            42
        );
        let same = student(None, Some(42), "renamed");
        assert_eq!(
            unwrap_outcome(
                insert!(&same)
                    .on_conflict_do_update(&["name"])
                    .execute(&cx, &conn)
                    .await
            ),
            42
        );
        let child_only = student(None, Some(80), "upsert-child-id");
        assert_eq!(
            unwrap_outcome(
                insert!(&child_only)
                    .on_conflict_do_nothing()
                    .execute(&cx, &conn)
                    .await
            ),
            80
        );
        let from_parent = student(Some(41), None, "from-parent");
        let row = unwrap_outcome(insert!(&from_parent).execute_returning(&cx, &conn).await)
            .expect("insert returned joined row");
        for table in [Person::TABLE_NAME, Student::TABLE_NAME] {
            assert_eq!(row.get_named::<i64>(&format!("{table}__id")).unwrap(), 41);
        }
        let sql = format!(
            "SELECT p.name, s.id FROM {people} p JOIN {students} s ON p.id = s.id ORDER BY s.id"
        );
        let rows = unwrap_outcome(conn.query(&cx, &sql, &[]).await);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1].get_as::<String>(0).unwrap(), "renamed");
        assert_eq!(rows[1].get_as::<i64>(1).unwrap(), 42);
        assert_eq!(rows[2].get_as::<String>(0).unwrap(), "upsert-child-id");
        assert_eq!(rows[2].get_as::<i64>(1).unwrap(), 80);
    });
}

#[test]
fn joined_writes_verify_trigger_results_before_committing() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for effect in ["redirect child", "remove child", "remove parent"] {
            let conn = SqliteConnection::open_memory().unwrap();
            let foreign_keys = if effect == "remove parent" {
                "OFF"
            } else {
                "ON"
            };
            unwrap_outcome(
                conn.execute(&cx, &format!("PRAGMA foreign_keys = {foreign_keys}"), &[])
                    .await,
            );
            for sql in SchemaBuilder::new()
                .create_table::<Person>()
                .create_table::<Student>()
                .build()
            {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            let people = sqlmodel_core::quote_ident(Person::TABLE_NAME);
            let students = sqlmodel_core::quote_ident(Student::TABLE_NAME);
            unwrap_outcome(
                conn.execute(
                    &cx,
                    &format!("INSERT INTO {people} (id, name) VALUES (7, 'unrelated')"),
                    &[],
                )
                .await,
            );
            let mutation = match effect {
                "redirect child" => format!("UPDATE {students} SET id = 7 WHERE id = NEW.id"),
                "remove child" => format!("DELETE FROM {students} WHERE id = NEW.id"),
                _ => format!("DELETE FROM {people} WHERE id = NEW.id"),
            };
            unwrap_outcome(
                conn.execute(
                    &cx,
                    &format!(
                        "CREATE TRIGGER disturb_joined_insert AFTER INSERT ON {students}
                         WHEN NEW.grade = 'bad' BEGIN {mutation}; END"
                    ),
                    &[],
                )
                .await,
            );
            // SQLite reports one changed child even though the trigger moves
            // or removes part of its identity after that acknowledgement.
            let invalid = Student {
                person: Person {
                    id: None,
                    name: "candidate".into(),
                },
                id: None,
                grade: "bad".into(),
            };
            for builder in [
                insert!(&invalid),
                insert!(&invalid).on_conflict_do_nothing(),
                insert!(&invalid).on_conflict_do_update(&["grade"]),
                insert!(&invalid).on_conflict_do_update(&["name"]),
            ] {
                assert!(
                    matches!(builder.execute(&cx, &conn).await, Outcome::Err(_)),
                    "{effect}"
                );
                let rows = unwrap_outcome(
                    conn.query(
                        &cx,
                        &format!(
                            "SELECT (SELECT COUNT(*) FROM {people}),
                                    (SELECT COUNT(*) FROM {students})"
                        ),
                        &[],
                    )
                    .await,
                );
                assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1, "{effect}");
                assert_eq!(rows[0].get_as::<i64>(1).unwrap(), 0, "{effect}");
            }
            assert!(matches!(
                insert!(&invalid).execute_returning(&cx, &conn).await,
                Outcome::Err(_)
            ));
            // A failed verification must release the owned transaction.
            let valid = Student {
                person: Person {
                    id: Some(8),
                    name: "valid".into(),
                },
                id: Some(8),
                grade: "A".into(),
            };
            assert_eq!(unwrap_outcome(insert!(&valid).execute(&cx, &conn).await), 8);

            unwrap_outcome(
                conn.execute(&cx, "DROP TRIGGER disturb_joined_insert", &[])
                    .await,
            );
            unwrap_outcome(
                conn.execute(
                    &cx,
                    &format!(
                        "CREATE TRIGGER disturb_joined_upsert AFTER UPDATE ON {students}
                         WHEN NEW.grade = 'bad' BEGIN {mutation}; END"
                    ),
                    &[],
                )
                .await,
            );
            let mut upsert = Student {
                person: Person {
                    id: Some(999),
                    name: "valid".into(),
                },
                id: Some(999),
                grade: "bad".into(),
            };
            assert!(
                matches!(
                    insert!(&upsert)
                        .on_conflict_target_do_update(&["name"], &["grade"])
                        .execute(&cx, &conn)
                        .await,
                    Outcome::Err(_)
                ),
                "{effect}"
            );
            let stored = unwrap_outcome(select!(Student).one(&cx, &conn).await);
            assert_eq!(stored, valid, "{effect}");

            // The same alternate target is valid when the surviving key is
            // retained. Verification must use stored ID 8, not input ID 999.
            upsert.grade = "B".into();
            assert_eq!(
                unwrap_outcome(
                    insert!(&upsert)
                        .on_conflict_target_do_update(&["name"], &["grade"])
                        .execute(&cx, &conn)
                        .await
                ),
                8
            );
            let stored = unwrap_outcome(select!(Student).one(&cx, &conn).await);
            assert_eq!(stored.id, Some(8));
            assert_eq!(stored.person.id, Some(8));
            assert_eq!(stored.grade, "B");
        }
    });
}

#[test]
fn session_joined_insert_rejects_suppressed_parents_without_attaching_existing_rows() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for generated in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            unwrap_outcome(conn.execute(&cx, "PRAGMA foreign_keys = ON", &[]).await);
            for sql in SchemaBuilder::new()
                .create_table::<Person>()
                .create_table::<Student>()
                .build()
            {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            let people = sqlmodel_core::quote_ident(Person::TABLE_NAME);
            unwrap_outcome(
                conn.execute(
                    &cx,
                    &format!("INSERT INTO {people} (id, name) VALUES (7, 'unrelated')"),
                    &[],
                )
                .await,
            );
            unwrap_outcome(
                conn.execute(
                    &cx,
                    &format!(
                        "CREATE TRIGGER ignore_session_parent BEFORE INSERT ON {people}
                 WHEN NEW.name = 'ignored' BEGIN SELECT RAISE(IGNORE); END"
                    ),
                    &[],
                )
                .await,
            );

            // An ignored generated INSERT retains SQLite's prior rowid (7).
            // Both variants used to give that unrelated parent a new child.
            let id = if generated { None } else { Some(7) };
            let mut rejected = Student {
                person: Person {
                    id,
                    name: "ignored".into(),
                },
                id,
                grade: "bad".into(),
            };
            let mut session = Session::new(conn);
            let rejected_key = session.add(&rejected);
            assert!(
                matches!(session.flush(&cx).await, Outcome::Err(_)),
                "generated={generated}"
            );
            assert_eq!(session.pending_new_count(), 1);
            assert_joined_counts(&cx, session.connection(), 1, 0).await;
            for retry in [session.flush(&cx).await, session.commit(&cx).await] {
                assert!(matches!(retry, Outcome::Err(Error::Transaction(error))
                    if error.kind == sqlmodel_core::error::TransactionErrorKind::RollbackRequired));
            }
            unwrap_outcome(session.rollback(&cx).await);
            assert_eq!(session.pending_new_count(), 0);
            assert!(session.tracked::<Student>(&rejected_key).is_none());
            assert_joined_counts(&cx, session.connection(), 1, 0).await;

            unwrap_outcome(
                session
                    .connection()
                    .execute(&cx, "DROP TRIGGER ignore_session_parent", &[])
                    .await,
            );
            rejected.id = if generated { None } else { Some(8) };
            rejected.person.id = rejected.id;
            rejected.person.name = "accepted".into();
            rejected.grade = "A".into();
            let accepted_key = session.add(&rejected);
            unwrap_outcome(session.commit(&cx).await);
            let accepted = session.tracked::<Student>(&accepted_key).unwrap();
            assert_ne!(accepted.id, Some(7));
            assert!(accepted.id.is_some());
            assert_eq!(accepted.id, accepted.person.id);
            assert_eq!(
                unwrap_outcome(session.get::<Person>(&cx, 7_i64).await)
                    .unwrap()
                    .name,
                "unrelated"
            );
            assert_joined_counts(&cx, session.connection(), 2, 1).await;
        }
    });
}

#[test]
fn session_joined_insert_rolls_back_a_successful_prefix_after_child_trigger_changes() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for generated in [false, true] {
            for effect in ["redirect child", "remove child", "remove parent", "ignore child"] {
                let conn = SqliteConnection::open_memory().unwrap();
                let foreign_keys = if effect == "remove parent" { "OFF" } else { "ON" };
                unwrap_outcome(conn.execute(&cx, &format!("PRAGMA foreign_keys = {foreign_keys}"), &[]).await);
                for sql in SchemaBuilder::new()
                    .create_table::<Person>()
                    .create_table::<Student>()
                    .build()
                {
                    unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
                }
                let people = sqlmodel_core::quote_ident(Person::TABLE_NAME);
                let students = sqlmodel_core::quote_ident(Student::TABLE_NAME);
                unwrap_outcome(conn.execute(&cx,
                    &format!("INSERT INTO {people} (id, name) VALUES (7, 'unrelated')"), &[],
                ).await);
                let action = match effect {
                    "redirect child" => format!("UPDATE {students} SET id = 7 WHERE id = NEW.id;"),
                    "remove child" => format!("DELETE FROM {students} WHERE id = NEW.id;"),
                    "remove parent" => format!("DELETE FROM {people} WHERE id = NEW.id;"),
                    _ => "SELECT RAISE(IGNORE);".into(),
                };
                let timing = if effect == "ignore child" { "BEFORE" } else { "AFTER" };
                unwrap_outcome(conn.execute(&cx, &format!(
                    "CREATE TRIGGER change_session_child {timing} INSERT ON {students}
                     WHEN NEW.grade = 'bad' BEGIN {action} END"
                ), &[]).await);
                let prefix = Student {
                    person: Person { id: Some(8), name: "prefix".into() },
                    id: Some(8),
                    grade: "A".into(),
                };
                let id = if generated { None } else { Some(9) };
                let rejected = Student {
                    person: Person { id, name: "suffix".into() },
                    id,
                    grade: "bad".into(),
                };
                let mut session = Session::new(conn);
                let prefix_key = session.add(&prefix);
                let rejected_key = session.add(&rejected);
                assert!(matches!(session.flush(&cx).await, Outcome::Err(_)), "{effect}, generated={generated}");
                assert_eq!(session.pending_new_count(), 1, "only the failed suffix remains queued");
                assert!(session.tracked::<Student>(&prefix_key).is_some());
                let rows = unwrap_outcome(session.connection().query(&cx,
                    &format!("SELECT grade FROM {students} WHERE id = 8"), &[],
                ).await);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get_as::<String>(0).unwrap(), "A");
                for retry in [session.flush(&cx).await, session.commit(&cx).await] {
                    assert!(matches!(retry, Outcome::Err(Error::Transaction(error))
                        if error.kind == sqlmodel_core::error::TransactionErrorKind::RollbackRequired));
                }
                unwrap_outcome(session.rollback(&cx).await);
                assert_eq!(session.pending_new_count(), 0);
                assert!(session.tracked::<Student>(&prefix_key).is_none());
                assert!(session.tracked::<Student>(&rejected_key).is_none());
                assert_joined_counts(&cx, session.connection(), 1, 0).await;

                unwrap_outcome(session.connection().execute(&cx,
                    "DROP TRIGGER change_session_child", &[],
                ).await);
                session.add(&prefix);
                let retry_key = session.add(&rejected);
                unwrap_outcome(session.commit(&cx).await);
                let retried = session.tracked::<Student>(&retry_key).unwrap();
                assert!(retried.id.is_some());
                assert_eq!(retried.id, retried.person.id);
                assert_ne!(retried.id, Some(7));
                assert_joined_counts(&cx, session.connection(), 3, 2).await;
            }
        }
    });
}

#[test]
fn session_joined_insert_verifies_complete_identity_in_the_database_key_domain() {
    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "session_identity_bases", inheritance = "joined")]
    struct IdentityBase {
        #[sqlmodel(primary_key)]
        tenant: String,
        #[sqlmodel(primary_key)]
        code: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "session_identity_children", inherits = "IdentityBase")]
    struct IdentityChild {
        #[sqlmodel(parent)]
        parent: IdentityBase,
        #[sqlmodel(primary_key)]
        tenant: String,
        #[sqlmodel(primary_key)]
        code: String,
        label: String,
    }

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE session_identity_bases (tenant TEXT COLLATE NOCASE NOT NULL, code TEXT COLLATE RTRIM NOT NULL, PRIMARY KEY(tenant,code))",
            "CREATE TABLE session_identity_children (tenant TEXT COLLATE NOCASE NOT NULL, code TEXT COLLATE RTRIM NOT NULL, label TEXT NOT NULL, PRIMARY KEY(tenant,code), FOREIGN KEY(tenant,code) REFERENCES session_identity_bases(tenant,code))",
            "INSERT INTO session_identity_bases VALUES ('Team','other')",
            "CREATE TRIGGER normalize_session_identity AFTER INSERT ON session_identity_children WHEN NEW.label = 'alias' BEGIN UPDATE session_identity_children SET tenant = upper(NEW.tenant), code = NEW.code || ' ' WHERE tenant = NEW.tenant AND code = NEW.code; END",
            "CREATE TRIGGER redirect_session_identity AFTER INSERT ON session_identity_children WHEN NEW.label = 'redirect' BEGIN UPDATE session_identity_children SET code = 'other' WHERE tenant = NEW.tenant AND code = NEW.code; END",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let model = |code: &str, label: &str| IdentityChild {
            parent: IdentityBase { tenant: "Team".into(), code: code.into() },
            tenant: "Team".into(),
            code: code.into(),
            label: label.into(),
        };
        let mut session = Session::new(conn);
        session.add(&model("item", "alias"));
        // Both stored components change spelling, while NOCASE and RTRIM
        // preserve the complete database identity. Rust string equality would
        // incorrectly reject this successful parent/child insertion.
        unwrap_outcome(session.commit(&cx).await);
        let rows = unwrap_outcome(session.connection().query(&cx,
            "SELECT tenant,code FROM session_identity_children", &[],
        ).await);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<String>("tenant").unwrap(), "TEAM");
        assert_eq!(rows[0].get_named::<String>("code").unwrap(), "item ");

        // A real change in only the second component points at a different
        // existing parent. Matching the shared tenant alone is insufficient.
        let rejected_key = session.add(&model("next", "redirect"));
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        assert_eq!(session.pending_new_count(), 1);
        unwrap_outcome(session.rollback(&cx).await);
        assert!(session.tracked::<IdentityChild>(&rejected_key).is_none());
        for (table, expected) in [(IdentityBase::TABLE_NAME, 2), (IdentityChild::TABLE_NAME, 1)] {
            let rows = unwrap_outcome(session.connection().query(&cx,
                &format!("SELECT COUNT(*) FROM {}", sqlmodel_core::quote_ident(table)), &[],
            ).await);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), expected);
        }
        let rows = unwrap_outcome(session.connection().query(&cx,
            "SELECT label FROM session_identity_children", &[],
        ).await);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "alias");
    });
}

#[test]
fn joined_insert_returning_propagates_each_composite_key_component() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "editions", inheritance = "joined")]
    struct Edition {
        #[sqlmodel(primary_key)]
        tenant: Option<String>,
        #[sqlmodel(primary_key)]
        revision: Option<i64>,
    }

    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "manuals", inherits = "Edition")]
    struct Manual {
        #[sqlmodel(parent)]
        edition: Edition,
        #[sqlmodel(primary_key)]
        tenant: Option<String>,
        #[sqlmodel(primary_key)]
        revision: Option<i64>,
    }

    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE editions(tenant TEXT NOT NULL, revision INTEGER NOT NULL,
                PRIMARY KEY(tenant, revision))",
            "CREATE TABLE manuals(tenant TEXT NOT NULL, revision INTEGER NOT NULL,
                PRIMARY KEY(tenant, revision),
                FOREIGN KEY(tenant, revision) REFERENCES editions(tenant, revision))",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let manual = Manual {
            edition: Edition {
                tenant: Some("north".into()),
                revision: None,
            },
            tenant: None,
            revision: Some(23),
        };
        let row = unwrap_outcome(insert!(&manual).execute_returning(&cx, &conn).await).unwrap();
        for prefix in ["editions", "manuals"] {
            assert_eq!(
                row.get_named::<String>(&format!("{prefix}__tenant"))
                    .unwrap(),
                "north"
            );
            assert_eq!(
                row.get_named::<i64>(&format!("{prefix}__revision"))
                    .unwrap(),
                23
            );
        }

        // Moving just the suffix of a composite key must not pass a partial
        // parent/child existence check, even with a valid destination parent.
        unwrap_outcome(
            conn.execute(&cx, "INSERT INTO editions VALUES ('north', 24)", &[])
                .await,
        );
        unwrap_outcome(
            conn.execute(
                &cx,
                "CREATE TRIGGER redirect_manual AFTER INSERT ON manuals
                 WHEN NEW.revision = 25 BEGIN
                   UPDATE manuals SET revision = 24
                   WHERE tenant = NEW.tenant AND revision = NEW.revision;
                 END",
                &[],
            )
            .await,
        );
        let redirected = Manual {
            edition: Edition {
                tenant: Some("north".into()),
                revision: Some(25),
            },
            tenant: Some("north".into()),
            revision: Some(25),
        };
        assert!(matches!(
            insert!(&redirected).execute(&cx, &conn).await,
            Outcome::Err(_)
        ));
        let rows = unwrap_outcome(
            conn.query(
                &cx,
                "SELECT (SELECT COUNT(*) FROM editions),
                        (SELECT COUNT(*) FROM manuals),
                        (SELECT revision FROM manuals WHERE tenant = 'north')",
                &[],
            )
            .await,
        );
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 2);
        assert_eq!(rows[0].get_as::<i64>(1).unwrap(), 1);
        assert_eq!(rows[0].get_as::<i64>(2).unwrap(), 23);
    });
}

#[test]
fn instance_dml_cannot_target_unidentified_rows_or_an_absent_subtype() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in SchemaBuilder::new()
            .create_table::<Note>()
            .create_table::<Person>()
            .create_table::<Student>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        unwrap_outcome(
            conn.execute(&cx, "INSERT INTO notes VALUES ('one'), ('two')", &[])
                .await,
        );
        let keyless = Note {
            body: "changed".into(),
        };
        assert_eq!(
            unwrap_outcome(update!(&keyless).execute(&cx, &conn).await),
            0
        );
        assert!(
            unwrap_outcome(
                DeleteBuilder::from_model(&keyless)
                    .execute_returning(&cx, &conn)
                    .await
            )
            .is_empty()
        );
        let notes = unwrap_outcome(
            conn.query(&cx, "SELECT body FROM notes ORDER BY body", &[])
                .await,
        );
        assert_eq!(notes.len(), 2);
        assert_eq!(notes[0].get_as::<String>(0).unwrap(), "one");
        assert_eq!(notes[1].get_as::<String>(0).unwrap(), "two");

        let person = Person {
            id: None,
            name: "parent only".into(),
        };
        let id = unwrap_outcome(insert!(&person).execute(&cx, &conn).await);
        let mut absent = Student {
            id: Some(id),
            person,
            grade: "C".into(),
        };
        absent.person.name = "must not overwrite parent".into();
        assert_eq!(
            unwrap_outcome(update!(&absent).execute(&cx, &conn).await),
            0
        );
        assert!(unwrap_outcome(update!(&absent).execute_returning(&cx, &conn).await).is_empty());
        let tx = unwrap_outcome(conn.begin(&cx).await);
        assert_eq!(
            unwrap_outcome(
                update!(&absent)
                    .execute_in_transaction(&cx, &tx, conn.dialect())
                    .await
            ),
            0
        );
        unwrap_outcome(sqlmodel_core::TransactionOps::commit(tx, &cx).await);
        assert_eq!(
            unwrap_outcome(DeleteBuilder::from_model(&absent).execute(&cx, &conn).await),
            0
        );
        assert!(
            unwrap_outcome(
                DeleteBuilder::from_model(&absent)
                    .execute_returning(&cx, &conn)
                    .await
            )
            .is_empty()
        );
        let survivor = unwrap_outcome(
            select!(Person)
                .filter(Expr::col("id").eq(id))
                .one(&cx, &conn)
                .await,
        );
        assert_eq!(survivor.name, "parent only");
    });
}

#[test]
fn sqlite_joined_inheritance_dml_inserts_updates_deletes_base_and_child() {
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

        // INSERT joined child: must insert base then child in one transaction, propagating id.
        let student0 = Student {
            person: Person {
                id: None,
                name: "Alice".to_string(),
            },
            id: None,
            grade: "A".to_string(),
        };

        let id = unwrap_outcome(insert!(&student0).execute(&cx, &conn).await);
        assert!(id > 0);

        // Verify both tables have the row.
        let person_table = sqlmodel_core::quote_ident(<Person as Model>::TABLE_NAME);
        let student_table = sqlmodel_core::quote_ident(<Student as Model>::TABLE_NAME);

        let people = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id, name FROM {person_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(people.len(), 1);
        assert_eq!(people[0].get_as::<i64>(0).unwrap(), id);
        assert_eq!(people[0].get_named::<String>("name").unwrap(), "Alice");

        let student_rows = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id, grade FROM {student_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(student_rows.len(), 1);
        assert_eq!(student_rows[0].get_as::<i64>(0).unwrap(), id);
        assert_eq!(student_rows[0].get_named::<String>("grade").unwrap(), "A");

        // UPDATE joined child: must update both base and child rows.
        let student1 = Student {
            person: Person {
                id: Some(id),
                name: "Alice2".to_string(),
            },
            id: Some(id),
            grade: "B".to_string(),
        };

        let updated = unwrap_outcome(update!(&student1).execute(&cx, &conn).await);
        // One row updated in each table (sum semantics).
        assert_eq!(updated, 2);

        // Model-based RETURNING must have the same complete, prefixed row
        // shape as joined SELECT and explicit UPDATE RETURNING.
        let returned = unwrap_outcome(update!(&student1).execute_returning(&cx, &conn).await);
        assert_eq!(returned.len(), 1);
        assert_eq!(Student::from_row(&returned[0]).unwrap(), student1);

        let people2 = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT name FROM {person_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(people2[0].get_as::<String>(0).unwrap(), "Alice2");

        let students2 = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT grade FROM {student_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(students2[0].get_as::<String>(0).unwrap(), "B");

        let selective = Student {
            id: Some(id),
            person: Person {
                id: Some(id),
                name: "parent selected".into(),
            },
            grade: "child selected".into(),
        };
        let returned = unwrap_outcome(
            update!(&selective)
                .set_only(&["name"])
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(returned.len(), 1);
        let returned = Student::from_row(&returned[0]).unwrap();
        assert_eq!(returned.id, Some(id));
        assert_eq!(returned.person.id, Some(id));
        assert_eq!(returned.person.name, "parent selected");
        assert_eq!(returned.grade, "B");
        let mut child_only = selective.clone();
        child_only.person.name = "unselected".into();
        let returned = unwrap_outcome(
            update!(&child_only)
                .set_only(&["grade"])
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(returned.len(), 1);
        let returned = Student::from_row(&returned[0]).unwrap();
        assert_eq!(returned.id, Some(id));
        assert_eq!(returned.person.id, Some(id));
        assert_eq!(returned.person.name, "parent selected");
        assert_eq!(returned.grade, "child selected");
        let saved = unwrap_outcome(
            select!(Person)
                .filter(Expr::col("id").eq(id))
                .one(&cx, &conn)
                .await,
        );
        assert_eq!(saved.name, "parent selected");

        // UPDATE joined child (explicit WHERE/SET): base+child table targeting with qualification.
        let updated_explicit = unwrap_outcome(
            UpdateBuilder::<Student>::empty()
                .set(&format!("{}.name", <Person as Model>::TABLE_NAME), "Alice3")
                .set("grade", "A+")
                .filter(Expr::qualified(<Student as Model>::TABLE_NAME, "id").eq(id))
                .execute(&cx, &conn)
                .await,
        );
        assert_eq!(updated_explicit, 2);

        let explicit_rows = unwrap_outcome(
            UpdateBuilder::<Student>::empty()
                .set("grade", "A++")
                .filter(Expr::qualified(<Student as Model>::TABLE_NAME, "id").eq(id))
                .returning()
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(explicit_rows.len(), 1);
        assert_eq!(
            explicit_rows[0]
                .get_named::<String>(&format!("{}__name", <Person as Model>::TABLE_NAME))
                .unwrap(),
            "Alice3"
        );
        assert_eq!(
            explicit_rows[0]
                .get_named::<String>(&format!("{}__grade", <Student as Model>::TABLE_NAME))
                .unwrap(),
            "A++"
        );

        // Joined insert ON CONFLICT: explicit PK upsert updates both base and child tables.
        let upsert_model = Student {
            person: Person {
                id: Some(id),
                name: "Alice4".to_string(),
            },
            id: Some(id),
            grade: "A*".to_string(),
        };
        eprintln!("PHASE: explicit-pk upsert");
        let upsert_id = match insert!(&upsert_model)
            .on_conflict_do_update(&["name", "grade"])
            .execute(&cx, &conn)
            .await
        {
            Outcome::Ok(v) => v,
            Outcome::Err(ref e) => {
                eprintln!("FULL ERROR DEBUG: {e:?}");
                panic!("upsert failed: {e}");
            }
            Outcome::Cancelled(r) => panic!("cancelled: {r:?}"),
            Outcome::Panicked(p) => panic!("panicked: {p:?}"),
        };
        assert_eq!(upsert_id, id);

        let people_after_upsert = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT name FROM {person_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(
            people_after_upsert[0].get_as::<String>(0).unwrap(),
            "Alice4"
        );
        let students_after_upsert = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT grade FROM {student_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(students_after_upsert[0].get_as::<String>(0).unwrap(), "A*");

        // Ambiguous unqualified joined column in explicit SET should fail with a clear error.
        let ambiguous_update = UpdateBuilder::<Student>::empty()
            .set("id", 123_i64)
            .filter(Expr::qualified(<Student as Model>::TABLE_NAME, "id").eq(id))
            .execute(&cx, &conn)
            .await;
        match ambiguous_update {
            Outcome::Err(e) => assert!(
                e.to_string()
                    .contains("ambiguous joined-table inheritance column 'id'"),
                "unexpected error: {e}"
            ),
            other => panic!("expected ambiguity error, got {other:?}"),
        }

        // RETURNING with ON CONFLICT now works for joined inheritance and
        // returns the joined parent__*/child__* row shape. DO NOTHING on an
        // existing row returns no row (the insert was skipped).
        let conflict_returning = unwrap_outcome(
            insert!(&upsert_model)
                .on_conflict_do_nothing()
                .execute_returning(&cx, &conn)
                .await,
        );
        assert!(
            conflict_returning.is_none(),
            "DO NOTHING skips: {conflict_returning:?}"
        );

        // DO UPDATE + RETURNING re-reads the surviving joined row.
        let upsert_rows = unwrap_outcome(
            insert!(&upsert_model)
                .on_conflict_do_update(&["name", "grade"])
                .execute_returning(&cx, &conn)
                .await,
        );
        let upsert_row = upsert_rows.expect("DO UPDATE returns the surviving row");
        assert_eq!(
            upsert_row
                .get_named::<String>(&format!("{}__name", <Person as Model>::TABLE_NAME))
                .unwrap(),
            "Alice4"
        );
        assert_eq!(
            upsert_row
                .get_named::<String>(&format!("{}__grade", <Student as Model>::TABLE_NAME))
                .unwrap(),
            "A*"
        );

        // Auto-increment upsert keyed by a non-PK parent UNIQUE column
        // (person.name): the surviving parent id is learned via the conflict
        // clause and propagated to the child row; parent and child columns
        // both update. Person 1's name is "Alice4" at this point (the
        // explicit-PK upsert above renamed it), so this conflicts on that
        // row and must reuse id 1.
        let auto_upsert = Student {
            person: Person {
                id: None,
                name: "Alice4".to_string(),
            },
            id: None,
            grade: "B".to_string(),
        };
        let upsert_by_name_id = unwrap_outcome(
            insert!(&auto_upsert)
                .on_conflict_target_do_update(&["name"], &["grade"])
                .execute(&cx, &conn)
                .await,
        );
        assert_eq!(upsert_by_name_id, id, "surviving parent id is reused");
        let name_after = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT grade FROM {student_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(name_after[0].get_as::<String>(0).unwrap(), "B");

        // Auto-increment upsert that lands on an unused unique value inserts
        // a brand-new parent+child pair and returns the generated id.
        let auto_insert = Student {
            person: Person {
                id: None,
                name: "Newname".to_string(),
            },
            id: None,
            grade: "F".to_string(),
        };
        let fresh_id = unwrap_outcome(
            insert!(&auto_insert)
                .on_conflict_target_do_update(&["name"], &["grade"])
                .execute(&cx, &conn)
                .await,
        );
        assert!(fresh_id > 0 && fresh_id != id, "new row got a new id");

        // The child-table column cannot be a conflict target: uniqueness
        // cannot be resolved before the parent id is known.
        let child_target = insert!(&auto_insert)
            .on_conflict_target_do_update(&["grade"], &["grade"])
            .execute(&cx, &conn)
            .await;
        match child_target {
            Outcome::Err(e) => assert!(
                e.to_string()
                    .contains("is a child-table column; child uniqueness cannot be resolved"),
                "unexpected error: {e}"
            ),
            other => panic!("expected child-target rejection, got {other:?}"),
        }

        // Insert two more rows for explicit DELETE semantics checks.
        let student_c = Student {
            person: Person {
                id: None,
                name: "Bob".to_string(),
            },
            id: None,
            grade: "C".to_string(),
        };
        let id2 = unwrap_outcome(insert!(&student_c).execute(&cx, &conn).await);
        let student_d = Student {
            person: Person {
                id: None,
                name: "Dana".to_string(),
            },
            id: None,
            grade: "D".to_string(),
        };
        let id3 = unwrap_outcome(insert!(&student_d).execute(&cx, &conn).await);

        // DELETE joined child (explicit WHERE): filter by child table and delete both child+parent.
        let deleted_explicit = unwrap_outcome(
            DeleteBuilder::<Student>::new()
                .filter(Expr::qualified(<Student as Model>::TABLE_NAME, "grade").eq("C"))
                .execute(&cx, &conn)
                .await,
        );
        assert_eq!(deleted_explicit, 2);
        let people_deleted_explicit = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id FROM {person_table} WHERE id = ?1"),
                &[Value::BigInt(id2)],
            )
            .await,
        );
        assert_eq!(people_deleted_explicit.len(), 0);
        let students_deleted_explicit = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id FROM {student_table} WHERE id = ?1"),
                &[Value::BigInt(id2)],
            )
            .await,
        );
        assert_eq!(students_deleted_explicit.len(), 0);

        // DELETE joined child returning uses base+child prefixed row shape.
        let deleted_rows = unwrap_outcome(
            DeleteBuilder::<Student>::new()
                .filter(Expr::qualified(<Student as Model>::TABLE_NAME, "grade").eq("D"))
                .returning()
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(deleted_rows.len(), 1);
        assert_eq!(
            deleted_rows[0]
                .get_named::<String>(&format!("{}__name", <Person as Model>::TABLE_NAME))
                .unwrap(),
            "Dana"
        );
        assert_eq!(
            deleted_rows[0]
                .get_named::<String>(&format!("{}__grade", <Student as Model>::TABLE_NAME))
                .unwrap(),
            "D"
        );
        let people_after_returning_delete = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id FROM {person_table} WHERE id = ?1"),
                &[Value::BigInt(id3)],
            )
            .await,
        );
        assert_eq!(people_after_returning_delete.len(), 0);
        let students_after_returning_delete = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id FROM {student_table} WHERE id = ?1"),
                &[Value::BigInt(id3)],
            )
            .await,
        );
        assert_eq!(students_after_returning_delete.len(), 0);

        // DELETE joined child: must delete child then base.
        let deleted = unwrap_outcome(
            DeleteBuilder::from_model(&student1)
                .execute(&cx, &conn)
                .await,
        );
        // One row deleted in each table (sum semantics).
        assert_eq!(deleted, 2);

        let people3 = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id FROM {person_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(people3.len(), 0);

        let deleted_student_rows = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id FROM {student_table} WHERE id = ?1"),
                &[Value::BigInt(id)],
            )
            .await,
        );
        assert_eq!(deleted_student_rows.len(), 0);
    });
}

#[test]
fn joined_mutations_preserve_distinct_native_parent_and_child_keys() {
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "main.native_dml_parents", inheritance = "joined")]
    struct NativeParent {
        #[sqlmodel(primary_key)]
        tenant: String,
        #[sqlmodel(primary_key)]
        id: i64,
        label: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "main.native_dml_children", inherits = "NativeParent")]
    struct NativeChild {
        #[sqlmodel(parent)]
        parent: NativeParent,
        #[sqlmodel(primary_key)]
        tenant: String,
        #[sqlmodel(primary_key)]
        id: String,
        score: i64,
    }

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.native_dml_parents (
                tenant TEXT COLLATE NOCASE NOT NULL, id INTEGER NOT NULL, label TEXT NOT NULL,
                PRIMARY KEY (tenant, id))",
            "CREATE TABLE main.native_dml_children (
                tenant TEXT COLLATE BINARY NOT NULL, id TEXT COLLATE BINARY NOT NULL,
                score INTEGER NOT NULL, PRIMARY KEY (id, tenant),
                FOREIGN KEY (tenant, id) REFERENCES native_dml_parents (tenant, id))",
            "INSERT INTO main.native_dml_parents VALUES
                ('North', 1, 'original'), ('North', 2, 'neighbor'), ('South', 1, 'other tenant')",
            "INSERT INTO main.native_dml_children VALUES
                ('north', '01', 10), ('north', '02', 20), ('south', '01', 30)",
            "CREATE TEMP TABLE native_dml_parents (tenant TEXT, id INTEGER, label TEXT)",
            "CREATE TEMP TABLE native_dml_children (tenant TEXT, id TEXT, score INTEGER)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let filter = || {
            Expr::table_column(NativeChild::TABLE_NAME, "tenant")
                .eq("north")
                .and(Expr::table_column(NativeChild::TABLE_NAME, "id").eq("01"))
        };
        let original = unwrap_outcome(select!(NativeChild).filter(filter()).one(&cx, &conn).await);
        assert_eq!(original.parent.tenant, "North");
        assert_eq!(original.tenant, "north");
        assert_eq!(original.parent.id, 1);
        assert_eq!(original.id, "01");

        // A decoded model has different physical keys. Rust value equality
        // cannot reject it, and neither table may borrow the other's key.
        let mut changed = original.clone();
        changed.parent.label = "changed".into();
        changed.score = 11;
        assert_eq!(
            unwrap_outcome(update!(&changed).execute(&cx, &conn).await),
            2
        );
        let rows = unwrap_outcome(update!(&changed).execute_returning(&cx, &conn).await);
        assert_eq!(rows.len(), 1);
        assert_eq!(NativeChild::from_row(&rows[0]).unwrap(), changed);

        // Borrowed transactions use the same native identities and leave the
        // lifecycle to the caller; rollback restores both physical images.
        let mut transient = changed.clone();
        transient.parent.label = "temporary".into();
        transient.score = 99;
        for (explicit, returning) in [(false, false), (true, false), (false, true), (true, true)] {
            let tx = unwrap_outcome(conn.begin(&cx).await);
            let update = if explicit {
                UpdateBuilder::<NativeChild>::empty()
                    .set_expr("label", Expr::lit("temporary"))
                    .set_expr("score", Expr::col("score").add(88_i64))
                    .filter(filter())
            } else {
                update!(&transient)
            };
            if returning {
                let rows = unwrap_outcome(
                    update
                        .execute_returning_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite)
                        .await,
                );
                assert_eq!(rows.len(), 1);
                assert_eq!(NativeChild::from_row(&rows[0]).unwrap(), transient);
            } else {
                assert_eq!(
                    unwrap_outcome(
                        update
                            .execute_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite)
                            .await
                    ),
                    2
                );
            }
            let (sql, params) = select!(NativeChild)
                .filter(filter())
                .build_with_dialect(sqlmodel_core::Dialect::Sqlite);
            let rows = unwrap_outcome(tx.query(&cx, &sql, &params).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(NativeChild::from_row(&rows[0]).unwrap(), transient);
            unwrap_outcome(tx.rollback(&cx).await);
            assert_eq!(
                unwrap_outcome(select!(NativeChild).filter(filter()).one(&cx, &conn).await),
                changed
            );
        }

        // Both supplied identities are guards. A different embedded parent
        // cannot donate its values to this child or widen a model DELETE.
        let mut wrong_parent = changed.clone();
        wrong_parent.parent.id = 2;
        assert_eq!(
            unwrap_outcome(update!(&wrong_parent).execute(&cx, &conn).await),
            0
        );
        assert_eq!(
            unwrap_outcome(
                DeleteBuilder::from_model(&wrong_parent)
                    .execute(&cx, &conn)
                    .await
            ),
            0
        );

        let neighbor_rows = unwrap_outcome(
            UpdateBuilder::<NativeChild>::empty()
                .set("label", "neighbor changed")
                .set_expr("score", Expr::col("score").add(2_i64))
                .filter(Expr::table_column(NativeParent::TABLE_NAME, "id").eq(2_i64))
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(neighbor_rows.len(), 1);
        let neighbor = NativeChild::from_row(&neighbor_rows[0]).unwrap();
        assert_eq!(neighbor.id, "02");
        assert_eq!(neighbor.parent.id, 2);
        assert_eq!(neighbor.parent.label, "neighbor changed");
        assert_eq!(neighbor.score, 22);

        assert_eq!(
            unwrap_outcome(
                DeleteBuilder::from_model(&changed)
                    .execute(&cx, &conn)
                    .await
            ),
            2
        );
        let deleted = unwrap_outcome(
            DeleteBuilder::<NativeChild>::new()
                .filter(Expr::table_column(NativeParent::TABLE_NAME, "id").eq(2_i64))
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(deleted.len(), 1);
        assert_eq!(NativeChild::from_row(&deleted[0]).unwrap(), neighbor);
        let survivors = unwrap_outcome(select!(NativeChild).all(&cx, &conn).await);
        assert_eq!(survivors.len(), 1);
        assert_eq!(survivors[0].parent.label, "other tenant");
        assert_eq!(survivors[0].score, 30);
        assert!(unwrap_outcome(conn.query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
    });
}

#[test]
fn joined_mutation_filters_do_not_attach_numeric_children_to_distinct_text_parents() {
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "native_text_parents", inheritance = "joined")]
    struct TextParent {
        #[sqlmodel(primary_key)]
        id: String,
        label: String,
    }
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "native_integer_children", inherits = "TextParent")]
    struct IntegerChild {
        #[sqlmodel(parent)]
        parent: TextParent,
        #[sqlmodel(primary_key)]
        id: i64,
        score: i64,
    }
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_text_parents (id TEXT COLLATE BINARY PRIMARY KEY, label TEXT NOT NULL)",
            "CREATE TABLE native_integer_children (id INTEGER PRIMARY KEY REFERENCES native_text_parents(id), score INTEGER NOT NULL)",
            "INSERT INTO native_text_parents VALUES ('1', 'selected'), ('01', 'unrelated')",
            "INSERT INTO native_integer_children VALUES (1, 10)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let unrelated = || Expr::table_column(TextParent::TABLE_NAME, "id").eq("01");
        let update = || UpdateBuilder::<IntegerChild>::empty()
            .set("label", "corrupted")
            .set("score", 99_i64)
            .filter(unrelated());
        assert_eq!(unwrap_outcome(update().execute(&cx, &conn).await), 0);
        assert!(unwrap_outcome(update().execute_returning(&cx, &conn).await).is_empty());
        assert_eq!(
            unwrap_outcome(DeleteBuilder::<IntegerChild>::new().filter(unrelated()).execute(&cx, &conn).await),
            0
        );
        assert!(unwrap_outcome(
            DeleteBuilder::<IntegerChild>::new().filter(unrelated()).execute_returning(&cx, &conn).await
        ).is_empty());
        let mut model = unwrap_outcome(select!(IntegerChild).one(&cx, &conn).await);
        assert_eq!(model.parent.id, "1");
        assert_eq!(model.parent.label, "selected");
        assert_eq!(model.score, 10);
        model.parent.label = "updated".into();
        model.score = 11;
        let returned = unwrap_outcome(update!(&model).execute_returning(&cx, &conn).await);
        assert_eq!(returned.len(), 1);
        assert_eq!(IntegerChild::from_row(&returned[0]).unwrap(), model);
        let deleted = unwrap_outcome(DeleteBuilder::from_model(&model).execute_returning(&cx, &conn).await);
        assert_eq!(deleted.len(), 1);
        assert_eq!(IntegerChild::from_row(&deleted[0]).unwrap(), model);
        let survivors = unwrap_outcome(select!(TextParent).all(&cx, &conn).await);
        assert_eq!(survivors, vec![TextParent { id: "01".into(), label: "unrelated".into() }]);
    });
}

#[test]
fn joined_upserts_resolve_the_existing_physical_child_before_writing() {
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "claim_parents", inheritance = "joined")]
    struct ClaimParent {
        #[sqlmodel(primary_key)]
        id: String,
        #[sqlmodel(unique)]
        code: String,
        label: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "claim_children", inherits = "ClaimParent")]
    struct ClaimChild {
        #[sqlmodel(parent)]
        parent: ClaimParent,
        #[sqlmodel(primary_key)]
        id: String,
        score: i64,
    }

    let claim = |id: &str, code: &str| ClaimChild {
        parent: ClaimParent {
            id: id.into(),
            code: code.into(),
            label: "changed".into(),
        },
        id: id.into(),
        score: 99,
    };
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for (parent_collation, child_collation) in [("NOCASE", "BINARY"), ("BINARY", "NOCASE")] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "PRAGMA foreign_keys=ON".to_owned(),
                format!("CREATE TABLE claim_parents(id TEXT COLLATE {parent_collation} PRIMARY KEY, code TEXT UNIQUE, label TEXT)"),
                format!("CREATE TABLE claim_children(id TEXT COLLATE {child_collation} PRIMARY KEY REFERENCES claim_parents(id), score INTEGER)"),
                "INSERT INTO claim_parents VALUES('alpha','first','original')".into(),
                "INSERT INTO claim_children VALUES('alpha',10)".into(),
            ] {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            if parent_collation == "NOCASE" {
                unwrap_outcome(conn.execute(&cx, "UPDATE claim_parents SET id='Alpha'", &[]).await);
                let input = claim("unused", "first");
                let row = unwrap_outcome(
                    insert!(&input)
                        .on_conflict_target_do_update(&["code"], &["label", "score"])
                        .execute_returning(&cx, &conn)
                        .await,
                ).unwrap();
                let updated = ClaimChild::from_row(&row).unwrap();
                assert_eq!(updated.id, "alpha");
                assert_eq!(updated.parent.id, "Alpha");
                assert_eq!(updated.score, 99);
                assert_eq!(updated.parent.label, "changed");
                assert_eq!(unwrap_outcome(select!(ClaimChild).all(&cx, &conn).await).len(), 1);

                unwrap_outcome(conn.execute(&cx, "INSERT INTO claim_children VALUES('ALPHA',20)", &[]).await);
                let mut ambiguous = input;
                ambiguous.parent.label = "must roll back".into();
                let result = insert!(&ambiguous)
                    .on_conflict_target_do_update(&["code"], &["label", "score"])
                    .execute_returning(&cx, &conn).await;
                assert!(matches!(result, Outcome::Err(_)), "{result:?}");
                let rows = unwrap_outcome(select!(ClaimChild).all(&cx, &conn).await);
                assert_eq!(rows.len(), 2);
                assert!(rows.iter().all(|model| model.parent.label == "changed"));
            } else {
                unwrap_outcome(conn.execute(&cx, "INSERT INTO claim_parents VALUES('Alpha','second','separate')", &[]).await);
                let batch = [claim("prefix", "prefix"), claim("Alpha", "second")];
                let tx = unwrap_outcome(conn.begin(&cx).await);
                let result = insert_many!(&batch)
                    .on_conflict_target_do_update(&["code"], &["label", "score"])
                    .execute_in_transaction(&cx, &tx, conn.dialect()).await;
                assert!(matches!(result, Outcome::Err(_)), "{result:?}");
                let rows = unwrap_outcome(tx.query(&cx, "SELECT score FROM claim_children WHERE id='alpha'", &[]).await);
                assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 10);
                unwrap_outcome(tx.rollback(&cx).await);
                assert_eq!(unwrap_outcome(select!(ClaimChild).all(&cx, &conn).await).len(), 1);
                let labels = unwrap_outcome(conn.query(&cx, "SELECT label FROM claim_parents ORDER BY code", &[]).await);
                assert_eq!(labels.len(), 2);
                assert_eq!(labels[0].get_as::<String>(0).unwrap(), "original");
                assert_eq!(labels[1].get_as::<String>(0).unwrap(), "separate");
            }
        }
    });
}

#[test]
fn joined_filtered_mutations_reject_parents_shared_with_unselected_native_aliases() {
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "scope_parents", inheritance = "joined")]
    struct ScopeParent {
        #[sqlmodel(primary_key)]
        id: String,
        label: String,
    }
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "scope_children", inherits = "ScopeParent")]
    struct ScopeChild {
        #[sqlmodel(parent)]
        parent: ScopeParent,
        #[sqlmodel(primary_key)]
        id: String,
        score: i64,
    }
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE scope_parents (id TEXT COLLATE NOCASE PRIMARY KEY, label TEXT NOT NULL)",
            "CREATE TABLE scope_children (id TEXT COLLATE BINARY PRIMARY KEY REFERENCES scope_parents(id) ON DELETE CASCADE, score INTEGER NOT NULL)",
            "INSERT INTO scope_parents VALUES ('Alpha', 'original')",
            "INSERT INTO scope_children VALUES ('Alpha', 10), ('alpha', 20)",
            "CREATE TABLE scope_audit (operation TEXT NOT NULL)",
            "CREATE TRIGGER scope_parent_update AFTER UPDATE ON scope_parents BEGIN INSERT INTO scope_audit VALUES ('update'); END",
            "CREATE TRIGGER scope_child_delete AFTER DELETE ON scope_children BEGIN INSERT INTO scope_audit VALUES ('delete'); END",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let filter = || Expr::table_column(ScopeChild::TABLE_NAME, "id").eq("alpha");
        let original = unwrap_outcome(select!(ScopeChild).filter(filter()).one(&cx, &conn).await);
        assert_eq!(original.parent.id, "Alpha");
        assert_eq!(original.id, "alpha");
        let mut changed = original.clone();
        changed.parent.label = "must not write".into();
        changed.score = 99;
        for explicit in [false, true] {
            for returning in [false, true] {
                let update = if explicit {
                    UpdateBuilder::<ScopeChild>::empty()
                        .set("label", "must not write")
                        .set("score", 99_i64)
                        .filter(filter())
                } else {
                    update!(&changed)
                };
                let outcome = if returning {
                    update.execute_returning(&cx, &conn).await.map(|_| ())
                } else {
                    update.execute(&cx, &conn).await.map(|_| ())
                };
                assert!(matches!(outcome, Outcome::Err(_)), "{outcome:?}");
                let delete = if explicit {
                    DeleteBuilder::<ScopeChild>::new().filter(filter())
                } else {
                    DeleteBuilder::from_model(&original)
                };
                let outcome = if returning {
                    delete.execute_returning(&cx, &conn).await.map(|_| ())
                } else {
                    delete.execute(&cx, &conn).await.map(|_| ())
                };
                assert!(matches!(outcome, Outcome::Err(_)), "{outcome:?}");
                let remaining = unwrap_outcome(select!(ScopeChild).order_by(
                    Expr::table_column(ScopeChild::TABLE_NAME, "id").asc()
                ).all(&cx, &conn).await);
                assert_eq!(remaining.len(), 2);
                assert_eq!(remaining[0].id, "Alpha");
                assert_eq!(remaining[0].score, 10);
                assert_eq!(remaining[1], original);
                assert!(remaining.iter().all(|child| child.parent.label == "original"));
            }
        }
        for explicit in [false, true] {
            let tx = unwrap_outcome(conn.begin(&cx).await);
            let update = if explicit {
                UpdateBuilder::<ScopeChild>::empty()
                    .set("label", "must not write")
                    .set_expr("score", Expr::col("score").add(1_i64))
                    .filter(filter())
            } else {
                update!(&changed)
            };
            let outcome = update.execute_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite).await;
            assert!(matches!(outcome, Outcome::Err(_)), "{outcome:?}");
            // Inspect before rollback to prove the guard runs before either write.
            let audit = unwrap_outcome(tx.query(&cx, "SELECT operation FROM scope_audit", &[]).await);
            assert!(audit.is_empty());
            unwrap_outcome(tx.rollback(&cx).await);
        }
    });
}

#[test]
fn joined_instance_returning_reads_stored_composite_rows_and_trigger_effects() {
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "main.returning_parents", inheritance = "joined")]
    struct ReturningParent {
        #[sqlmodel(primary_key)]
        tenant: String,
        #[sqlmodel(primary_key)]
        id: i64,
        label: String,
        #[sqlmodel(computed)]
        display: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "main.returning_children", inherits = "ReturningParent")]
    struct ReturningChild {
        #[sqlmodel(parent)]
        parent: ReturningParent,
        #[sqlmodel(primary_key)]
        tenant: String,
        #[sqlmodel(primary_key)]
        id: i64,
        score: i64,
        #[sqlmodel(skip_update)]
        revision: i64,
        #[sqlmodel(computed)]
        summary: String,
    }

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE main.returning_parents (
                tenant TEXT COLLATE NOCASE NOT NULL, id INTEGER NOT NULL, label TEXT NOT NULL,
                PRIMARY KEY(tenant, id))",
            "CREATE TABLE main.returning_children (
                tenant TEXT COLLATE NOCASE NOT NULL, id INTEGER NOT NULL,
                score INTEGER NOT NULL, revision INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(tenant, id),
                FOREIGN KEY(tenant, id) REFERENCES returning_parents(tenant, id))",
            "INSERT INTO main.returning_parents VALUES
                ('North', 1, 'original'), ('North', 2, 'neighbor'), ('South', 1, 'other tenant')",
            "INSERT INTO main.returning_children(tenant, id, score) VALUES
                ('North', 1, 10), ('North', 2, 11), ('South', 1, 12)",
            "CREATE TRIGGER returning_parent_image AFTER UPDATE OF label ON returning_parents
                WHEN NEW.label <> upper(NEW.label) BEGIN
                UPDATE returning_parents SET label = upper(NEW.label)
                WHERE tenant = NEW.tenant AND id = NEW.id; END",
            "CREATE TRIGGER returning_child_image AFTER UPDATE OF score ON returning_children
                WHEN NEW.score < 100 BEGIN
                UPDATE returning_children SET score = NEW.score + 100, revision = revision + 1
                WHERE tenant = NEW.tenant AND id = NEW.id; END",
            // A TEMP table must not shadow the model's qualified physical table.
            "CREATE TEMP TABLE returning_parents(tenant TEXT, id INTEGER, label TEXT)",
            "CREATE TEMP TABLE returning_children(tenant TEXT, id INTEGER, score INTEGER)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        // Both halves use the same alias, while database equality resolves the
        // stored composite identity. Returned fields must come from that row.
        let mut input = ReturningChild {
            parent: ReturningParent {
                tenant: "north".into(),
                id: 1,
                label: "changed".into(),
                display: "caller-only parent value".into(),
            },
            tenant: "north".into(),
            id: 1,
            score: 20,
            revision: 999,
            summary: "caller-only child value".into(),
        };
        let decode = |rows: Vec<sqlmodel_core::Row>| {
            assert_eq!(rows.len(), 1);
            let saved = ReturningChild::from_row(&rows[0]).unwrap();
            assert_eq!(saved.tenant, "North");
            assert_eq!(saved.parent.tenant, "North");
            assert_eq!(saved.id, 1);
            assert_eq!(saved.parent.id, 1);
            assert!(saved.parent.display.is_empty());
            assert!(saved.summary.is_empty());
            saved
        };
        assert!(
            unwrap_outcome(
                update!(&input)
                    .filter(Expr::table_column(ReturningChild::TABLE_NAME, "score").lt(0_i64))
                    .execute_returning(&cx, &conn)
                    .await
            )
            .is_empty()
        );
        let mut absent = input.clone();
        absent.id = 999;
        absent.parent.id = 999;
        assert!(unwrap_outcome(update!(&absent).execute_returning(&cx, &conn).await).is_empty());

        let saved = decode(unwrap_outcome(
            update!(&input).execute_returning(&cx, &conn).await,
        ));
        assert_eq!(saved.parent.label, "CHANGED");
        assert_eq!((saved.score, saved.revision), (120, 1));

        input.parent.label = "parent only".into();
        input.score = 30;
        let saved = decode(unwrap_outcome(
            update!(&input)
                .set_only(&["label"])
                .execute_returning(&cx, &conn)
                .await,
        ));
        assert_eq!(saved.parent.label, "PARENT ONLY");
        assert_eq!((saved.score, saved.revision), (120, 1));

        input.parent.label = "must remain unwritten".into();
        input.score = 40;
        let saved = decode(unwrap_outcome(
            update!(&input)
                .set_only(&["score"])
                .execute_returning(&cx, &conn)
                .await,
        ));
        assert_eq!(saved.parent.label, "PARENT ONLY");
        assert_eq!((saved.score, saved.revision), (140, 2));
        assert!(
            unwrap_outcome(
                update!(&input)
                    .set_only(&[])
                    .execute_returning(&cx, &conn)
                    .await
            )
            .is_empty()
        );

        let deleted = decode(unwrap_outcome(
            DeleteBuilder::from_model(&input)
                .filter(Expr::table_column(ReturningChild::TABLE_NAME, "score").eq(140_i64))
                .execute_returning(&cx, &conn)
                .await,
        ));
        assert_eq!(
            deleted, saved,
            "instance DELETE returns the full stored pre-image"
        );
        let remaining = unwrap_outcome(
            conn.query(
                &cx,
                "SELECT p.label, c.score, c.revision FROM main.returning_parents p
                 JOIN main.returning_children c ON p.tenant = c.tenant AND p.id = c.id
                 ORDER BY p.tenant, p.id",
                &[],
            )
            .await,
        );
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[0].get_as::<String>(0).unwrap(), "neighbor");
        assert_eq!(remaining[0].get_as::<i64>(1).unwrap(), 11);
        assert_eq!(remaining[1].get_as::<String>(0).unwrap(), "other tenant");
        assert_eq!(remaining[1].get_as::<i64>(1).unwrap(), 12);
        assert!(
            remaining
                .iter()
                .all(|row| row.get_as::<i64>(2).unwrap() == 0)
        );
    });
}

#[test]
fn joined_update_returning_rolls_back_disappearing_or_redirected_identities() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let original = Student {
            person: Person {
                id: Some(1),
                name: "original".into(),
            },
            id: Some(1),
            grade: "A".into(),
        };
        unwrap_outcome(insert!(&original).execute(&cx, &conn).await);
        let decoy = Person {
            id: Some(101),
            name: "decoy parent".into(),
        };
        unwrap_outcome(insert!(&decoy).execute(&cx, &conn).await);
        let people = sqlmodel_core::quote_ident(Person::TABLE_NAME);
        let students = sqlmodel_core::quote_ident(Student::TABLE_NAME);
        for sql in [
            format!(
                "CREATE TRIGGER remove_joined_child AFTER UPDATE OF name ON {people}
                 WHEN NEW.name = 'remove child' BEGIN
                 DELETE FROM {students} WHERE id = NEW.id; END"
            ),
            format!(
                "CREATE TRIGGER redirect_joined_child AFTER UPDATE OF grade ON {students}
                 WHEN NEW.grade = 'redirect' BEGIN
                 UPDATE {students} SET id = NEW.id + 100 WHERE id = NEW.id; END"
            ),
        ] {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }

        for explicit in [false, true] {
            for remove_child in [false, true] {
                let mut changed = original.clone();
                changed.person.name = if remove_child {
                    "remove child"
                } else {
                    "changed"
                }
                .into();
                changed.grade = if remove_child { "B" } else { "redirect" }.into();
                let update = if explicit {
                    UpdateBuilder::<Student>::empty()
                        .set("name", changed.person.name.clone())
                        .set("grade", changed.grade.clone())
                        .filter(Expr::table_column(Student::TABLE_NAME, "id").eq(1_i64))
                } else {
                    update!(&changed)
                };
                match update.execute_returning(&cx, &conn).await {
                    Outcome::Err(error) => assert!(
                        error
                            .to_string()
                            .contains("could not identify every selected row"),
                        "unexpected failure: {error}"
                    ),
                    other => panic!("expected joined readback failure, got {other:?}"),
                }
                let saved = unwrap_outcome(select!(Student).all(&cx, &conn).await);
                assert_eq!(
                    saved,
                    vec![original.clone()],
                    "both joined writes roll back"
                );
                let parents = unwrap_outcome(
                    select!(Person)
                        .order_by(Expr::col("id").asc())
                        .all(&cx, &conn)
                        .await,
                );
                assert_eq!(parents, vec![original.person.clone(), decoy.clone()]);

                let tx = unwrap_outcome(conn.begin(&cx).await);
                let update = if explicit {
                    UpdateBuilder::<Student>::empty()
                        .set("name", changed.person.name.clone())
                        .set("grade", changed.grade.clone())
                        .filter(Expr::table_column(Student::TABLE_NAME, "id").eq(1_i64))
                } else {
                    update!(&changed)
                };
                match update
                    .execute_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite)
                    .await
                {
                    Outcome::Err(error) => assert!(
                        error
                            .to_string()
                            .contains("could not identify every selected row"),
                        "unexpected failure: {error}"
                    ),
                    other => panic!("expected borrowed joined update failure, got {other:?}"),
                }
                unwrap_outcome(tx.rollback(&cx).await);
                assert_eq!(
                    unwrap_outcome(select!(Student).all(&cx, &conn).await),
                    vec![original.clone()]
                );
                assert_eq!(
                    unwrap_outcome(
                        select!(Person)
                            .order_by(Expr::col("id").asc())
                            .all(&cx, &conn)
                            .await
                    ),
                    vec![original.person.clone(), decoy.clone()]
                );
            }
        }
    });
}

#[test]
fn joined_mutations_roll_back_when_a_trigger_suppresses_one_physical_write() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let original = Student {
            person: Person {
                id: Some(1),
                name: "original".into(),
            },
            id: Some(1),
            grade: "A".into(),
        };
        unwrap_outcome(insert!(&original).execute(&cx, &conn).await);
        for sql in [
            format!(
                "CREATE TRIGGER suppress_joined_update BEFORE UPDATE ON {}
                 WHEN NEW.grade = 'skip' BEGIN SELECT RAISE(IGNORE); END",
                sqlmodel_core::quote_ident(Student::TABLE_NAME)
            ),
            format!(
                "CREATE TRIGGER suppress_joined_delete BEFORE DELETE ON {}
                 BEGIN SELECT RAISE(IGNORE); END",
                sqlmodel_core::quote_ident(Person::TABLE_NAME)
            ),
        ] {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let mut changed = original.clone();
        changed.person.name = "must roll back".into();
        changed.grade = "skip".into();
        for explicit in [false, true] {
            for returning in [false, true] {
                let update = if explicit {
                    UpdateBuilder::<Student>::empty()
                        .set("name", changed.person.name.clone())
                        .set("grade", changed.grade.clone())
                } else {
                    update!(&changed)
                };
                let outcome = if returning {
                    update.execute_returning(&cx, &conn).await.map(|_| ())
                } else {
                    update.execute(&cx, &conn).await.map(|_| ())
                };
                assert!(matches!(outcome, Outcome::Err(_)), "{outcome:?}");
                assert_eq!(
                    unwrap_outcome(select!(Student).one(&cx, &conn).await),
                    original
                );

                let delete = if explicit {
                    DeleteBuilder::<Student>::new()
                } else {
                    DeleteBuilder::from_model(&original)
                };
                let outcome = if returning {
                    delete.execute_returning(&cx, &conn).await.map(|_| ())
                } else {
                    delete.execute(&cx, &conn).await.map(|_| ())
                };
                assert!(matches!(outcome, Outcome::Err(_)), "{outcome:?}");
                assert_eq!(
                    unwrap_outcome(select!(Student).one(&cx, &conn).await),
                    original
                );
            }
        }
        for explicit in [false, true] {
            let tx = unwrap_outcome(conn.begin(&cx).await);
            let update = if explicit {
                UpdateBuilder::<Student>::empty()
                    .set("name", changed.person.name.clone())
                    .set("grade", changed.grade.clone())
            } else {
                update!(&changed)
            };
            let outcome = update
                .execute_in_transaction(&cx, &tx, sqlmodel_core::Dialect::Sqlite)
                .await;
            assert!(matches!(outcome, Outcome::Err(_)), "{outcome:?}");
            // The successful parent write is still uncommitted and visible
            // only inside this transaction. The owner must roll it back.
            let parent = unwrap_outcome(
                tx.query(
                    &cx,
                    &format!(
                        "SELECT name FROM {}",
                        sqlmodel_core::quote_ident(Person::TABLE_NAME)
                    ),
                    &[],
                )
                .await,
            );
            assert_eq!(parent[0].get_as::<String>(0).unwrap(), changed.person.name);
            unwrap_outcome(tx.rollback(&cx).await);
            assert_eq!(
                unwrap_outcome(select!(Student).one(&cx, &conn).await),
                original
            );
        }
    });
}

#[test]
fn joined_dml_spans_sqlite_bind_limit_without_partially_writing_or_returning() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let people = sqlmodel_core::quote_ident(Person::TABLE_NAME);
        let students = sqlmodel_core::quote_ident(Student::TABLE_NAME);
        let rows = 32_768;
        let seed = format!(
            "WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<{rows})
             INSERT INTO {people}(id,name) SELECT n, 'person-' || n FROM ids"
        );
        unwrap_outcome(conn.execute(&cx, &seed, &[]).await);
        unwrap_outcome(
            conn.execute(
                &cx,
                &format!("INSERT INTO {students}(id,grade) SELECT id, 'A' FROM {people}"),
                &[],
            )
            .await,
        );

        // Fail once the update reaches a later batch, regardless of the order
        // of the target-key scan. A failure must roll back earlier batches.
        for sql in [
            "CREATE TABLE attempts (n INTEGER NOT NULL)".to_string(),
            "INSERT INTO attempts VALUES (0)".to_string(),
            format!(
                "CREATE TRIGGER reject_last BEFORE UPDATE ON {students} BEGIN
                         UPDATE attempts SET n = n+1;
                         SELECT RAISE(ABORT, 'last row') FROM attempts WHERE n = {rows};
                     END"
            ),
        ] {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let update = || UpdateBuilder::<Student>::empty().set("grade", "B");
        assert!(matches!(
            update().execute(&cx, &conn).await,
            Outcome::Err(_)
        ));
        let unchanged = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT COUNT(*) FROM {students} WHERE grade='A'"),
                &[],
            )
            .await,
        );
        assert_eq!(unchanged[0].get_as::<i64>(0).unwrap(), rows);

        unwrap_outcome(conn.execute(&cx, "DROP TRIGGER reject_last", &[]).await);
        let updated = unwrap_outcome(update().execute_returning(&cx, &conn).await);
        assert_eq!(updated.len(), rows as usize);
        let grade = format!("{}__grade", Student::TABLE_NAME);
        assert!(
            updated
                .iter()
                .all(|r| r.get_named::<String>(&grade).unwrap() == "B")
        );
        drop(updated);

        let deleted = unwrap_outcome(
            DeleteBuilder::<Student>::new()
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(deleted.len(), rows as usize);
        for table in [&students, &people] {
            let remaining = unwrap_outcome(
                conn.query(&cx, &format!("SELECT COUNT(*) FROM {table}"), &[])
                    .await,
            );
            assert_eq!(remaining[0].get_as::<i64>(0).unwrap(), 0);
        }
    });
}
