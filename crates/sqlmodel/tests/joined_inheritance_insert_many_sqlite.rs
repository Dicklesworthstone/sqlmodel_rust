#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};
use serde::{Deserialize, Serialize};

use sqlmodel::SchemaBuilder;
use sqlmodel::prelude::*;
use sqlmodel_query::insert_many;
use sqlmodel_sqlite::SqliteConnection;

fn unwrap_outcome<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(v) => v,
        Outcome::Err(e) => panic!("unexpected error: {e}"),
        Outcome::Cancelled(r) => panic!("cancelled: {r:?}"),
        Outcome::Panicked(p) => panic!("panicked: {p:?}"),
    }
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table, inheritance = "joined")]
struct Person {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(unique)]
    name: String,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table, inherits = "Person")]
struct Student {
    #[sqlmodel(parent)]
    person: Person,

    #[sqlmodel(primary_key)]
    id: Option<i64>,
    grade: String,
}

fn student(id: Option<i64>, name: &str, grade: &str) -> Student {
    Student {
        person: Person {
            id,
            name: name.into(),
        },
        id,
        grade: grade.into(),
    }
}

#[test]
fn joined_bulk_upsert_uses_surviving_keys_and_returns_each_input_post_image() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in SchemaBuilder::new().create_table::<Person>().create_table::<Student>().build() {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let seed = [student(Some(42), "Alex", "A")];
        assert_eq!(unwrap_outcome(insert_many!(&seed).execute(&cx, &conn).await), 1);
        let batch = [
            student(None, "Alex", "B"),
            student(Some(2), "Sam", "C"),
            student(Some(999), "Alex", "D"),
        ];
        let rows = unwrap_outcome(insert_many!(&batch)
            .on_conflict_target_do_update(&["name"], &["grade"])
            .execute_returning(&cx, &conn).await);
        let returned: Vec<_> = rows.iter().map(|r| (
            r.get_named::<i64>(&format!("{}__id", Student::TABLE_NAME)).unwrap(),
            r.get_named::<String>(&format!("{}__grade", Student::TABLE_NAME)).unwrap(),
        )).collect();
        assert_eq!(returned, [(42, "B".into()), (2, "C".into()), (42, "D".into())]);

        let parent_only = [student(Some(42), "Alexandra", "must stay D")];
        let updated = unwrap_outcome(insert_many!(&parent_only).on_conflict_do_update(&["name"])
            .execute_returning(&cx, &conn).await);
        assert_eq!(updated[0].get_named::<String>(&format!("{}__name", Person::TABLE_NAME)).unwrap(), "Alexandra");
        assert_eq!(updated[0].get_named::<String>(&format!("{}__grade", Student::TABLE_NAME)).unwrap(), "D");

        let mixed = [student(None, "Alexandra", "ignored"), student(None, "Jo", "E")];
        let inserted = unwrap_outcome(insert_many!(&mixed).on_conflict_do_nothing()
            .execute_returning(&cx, &conn).await);
        assert_eq!(inserted.len(), 1);
        assert_eq!(inserted[0].get_named::<String>(&format!("{}__name", Person::TABLE_NAME)).unwrap(), "Jo");
        assert_eq!(unwrap_outcome(insert_many!(&mixed).on_conflict_do_nothing()
            .execute(&cx, &conn).await), 0);

        let child_table = sqlmodel_core::quote_ident(Student::TABLE_NAME);
        unwrap_outcome(conn.execute(&cx, &format!("CREATE UNIQUE INDEX one_grade ON {child_table}(grade)"), &[]).await);
        let invalid = [student(None, "Alexandra", "changed"), student(None, "Fresh", "C")];
        assert!(matches!(insert_many!(&invalid).on_conflict_target_do_update(&["name"], &["grade"])
            .execute_returning(&cx, &conn).await, Outcome::Err(_)));
        let parent_table = sqlmodel_core::quote_ident(Person::TABLE_NAME);
        let state = unwrap_outcome(conn.query(&cx, &format!(
            "SELECT (SELECT COUNT(*) FROM {parent_table}), (SELECT grade FROM {child_table} WHERE id = 42)"
        ), &[]).await);
        assert_eq!(state[0].get_as::<i64>(0).unwrap(), 3);
        assert_eq!(state[0].get_as::<String>(1).unwrap(), "D");
    });
}

#[test]
fn joined_bulk_writes_roll_back_a_trigger_redirected_suffix() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for path in [
            "owned insert",
            "owned upsert",
            "borrowed insert",
            "borrowed upsert",
        ] {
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
            let students = sqlmodel_core::quote_ident(Student::TABLE_NAME);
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
                        "CREATE TRIGGER redirect_batch_child AFTER INSERT ON {students}
                         WHEN NEW.grade = 'bad' BEGIN
                           UPDATE {students} SET id = 7 WHERE id = NEW.id;
                         END"
                    ),
                    &[],
                )
                .await,
            );
            let batch = [
                student(Some(10), "successful prefix", "A"),
                student(None, "redirected suffix", "bad"),
            ];
            let builder = if path.ends_with("upsert") {
                insert_many!(&batch).on_conflict_do_update(&["grade"])
            } else {
                insert_many!(&batch)
            };
            if path.starts_with("borrowed") {
                let tx = unwrap_outcome(conn.begin(&cx).await);
                assert!(
                    matches!(
                        builder
                            .execute_in_transaction(&cx, &tx, conn.dialect())
                            .await,
                        Outcome::Err(_)
                    ),
                    "{path}"
                );
                // The executor still belongs to its caller, which must undo
                // both the successful prefix and the trigger's redirected row.
                let prefix = unwrap_outcome(
                    sqlmodel_core::TransactionOps::query_one(
                        &tx,
                        &cx,
                        &format!("SELECT id FROM {students} WHERE id = 10"),
                        &[],
                    )
                    .await,
                );
                assert!(prefix.is_some(), "{path}");
                unwrap_outcome(sqlmodel_core::TransactionOps::rollback(tx, &cx).await);
            } else {
                assert!(
                    matches!(builder.execute(&cx, &conn).await, Outcome::Err(_)),
                    "{path}"
                );
            }
            let state = unwrap_outcome(
                conn.query(
                    &cx,
                    &format!(
                        "SELECT (SELECT COUNT(*) FROM {people}),
                                (SELECT COUNT(*) FROM {students}),
                                (SELECT name FROM {people} WHERE id = 7)"
                    ),
                    &[],
                )
                .await,
            );
            assert_eq!(state[0].get_as::<i64>(0).unwrap(), 1, "{path}");
            assert_eq!(state[0].get_as::<i64>(1).unwrap(), 0, "{path}");
            assert_eq!(state[0].get_as::<String>(2).unwrap(), "unrelated", "{path}");
            let retained = [student(Some(20), "retry", "C")];
            assert_eq!(
                unwrap_outcome(insert_many!(&retained).execute(&cx, &conn).await),
                1
            );
        }
    });
}

#[test]
fn sqlite_joined_inheritance_insert_many_inserts_base_and_child_rows() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");

        let stmts = SchemaBuilder::new()
            .create_table::<Person>()
            .create_table::<Student>()
            .build();
        for stmt in stmts {
            unwrap_outcome(conn.execute(&cx, &stmt, &[]).await);
        }

        let empty: Vec<Student> = Vec::new();
        let empty_count = unwrap_outcome(insert_many!(&empty).execute(&cx, &conn).await);
        assert_eq!(empty_count, 0);

        // Mixed defaults: first + third rows use auto-generated PK, second uses explicit PK.
        let students = vec![
            Student {
                person: Person {
                    id: None,
                    name: "Alice".to_string(),
                },
                id: None,
                grade: "A".to_string(),
            },
            Student {
                person: Person {
                    id: Some(50),
                    name: "Bob".to_string(),
                },
                id: Some(50),
                grade: "B".to_string(),
            },
            Student {
                person: Person {
                    id: None,
                    name: "Cara".to_string(),
                },
                id: None,
                grade: "C".to_string(),
            },
        ];

        let inserted = unwrap_outcome(insert_many!(&students).execute(&cx, &conn).await);
        assert_eq!(inserted, 3);

        let person_table = sqlmodel_core::quote_ident(<Person as Model>::TABLE_NAME);
        let student_table = sqlmodel_core::quote_ident(<Student as Model>::TABLE_NAME);

        let people = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id, name FROM {person_table} ORDER BY id"),
                &[],
            )
            .await,
        );
        let student_rows = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT id, grade FROM {student_table} ORDER BY id"),
                &[],
            )
            .await,
        );

        assert_eq!(people.len(), 3);
        assert_eq!(student_rows.len(), 3);

        let people_ids: Vec<i64> = people
            .iter()
            .map(|r| r.get_as::<i64>(0).expect("person id"))
            .collect();
        let student_ids: Vec<i64> = student_rows
            .iter()
            .map(|r| r.get_as::<i64>(0).expect("student id"))
            .collect();

        assert_eq!(people_ids, student_ids);
        assert!(people_ids.contains(&50));

        let joined = unwrap_outcome(
            conn.query(
                &cx,
                &format!(
                    "SELECT p.name, s.grade \
                     FROM {person_table} p \
                     JOIN {student_table} s ON s.id = p.id \
                     ORDER BY p.id"
                ),
                &[],
            )
            .await,
        );
        assert_eq!(joined.len(), 3);
        assert!(joined.iter().any(|r| {
            r.get_as::<String>(0).expect("name") == "Alice"
                && r.get_as::<String>(1).expect("grade") == "A"
        }));
        assert!(joined.iter().any(|r| {
            r.get_as::<String>(0).expect("name") == "Bob"
                && r.get_as::<String>(1).expect("grade") == "B"
        }));
        assert!(joined.iter().any(|r| {
            r.get_as::<String>(0).expect("name") == "Cara"
                && r.get_as::<String>(1).expect("grade") == "C"
        }));
    });
}

#[test]
fn joined_writes_reconcile_shared_keys_and_reject_contradictory_identities() {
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
        let parent = sqlmodel_core::quote_ident(Person::TABLE_NAME);
        let child = sqlmodel_core::quote_ident(Student::TABLE_NAME);
        unwrap_outcome(
            conn.execute(
                &cx,
                &format!("INSERT INTO {parent} (id, name) VALUES (40, 'Existing')"),
                &[],
            )
            .await,
        );

        // Without validation the first INSERT creates parent 41, while the
        // child INSERT attaches to the unrelated parent already at key 40.
        let mut invalid = student(Some(40), "Contradictory", "Wrong");
        invalid.person.id = Some(41);
        assert!(matches!(
            insert!(&invalid).execute(&cx, &conn).await,
            Outcome::Err(_)
        ));
        let batch = [student(Some(42), "Earlier", "First"), invalid.clone()];
        assert!(matches!(
            insert_many!(&batch).execute_returning(&cx, &conn).await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            insert!(&invalid)
                .on_conflict_do_update(&["grade"])
                .execute_returning(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        let rows = unwrap_outcome(
            conn.query(
                &cx,
                &format!("SELECT (SELECT COUNT(*) FROM {parent}), (SELECT COUNT(*) FROM {child})"),
                &[],
            )
            .await,
        );
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
        assert_eq!(rows[0].get_as::<i64>(1).unwrap(), 0);

        let mut from_child = student(Some(60), "Child supplied", "A");
        from_child.person.id = None;
        assert_eq!(
            unwrap_outcome(insert!(&from_child).execute(&cx, &conn).await),
            60
        );
        let mut from_parent = student(None, "Parent supplied", "B");
        from_parent.person.id = Some(70);
        let result = unwrap_outcome(
            insert_many!(&[from_parent])
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(
            result[0]
                .get_named::<i64>(&format!("{}__id", Student::TABLE_NAME))
                .unwrap(),
            70
        );
        let rows = unwrap_outcome(
            conn.query(
                &cx,
                &format!(
                    "SELECT s.id, p.name FROM {child} s JOIN {parent} p ON p.id=s.id ORDER BY s.id"
                ),
                &[],
            )
            .await,
        );
        assert_eq!(rows[0].get_as::<String>(1).unwrap(), "Child supplied");
        assert_eq!(rows[1].get_as::<String>(1).unwrap(), "Parent supplied");

        let mut wrong_edit = from_child;
        wrong_edit.person.id = Some(70);
        assert!(matches!(
            update!(&wrong_edit).execute(&cx, &conn).await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            sqlmodel_query::DeleteBuilder::from_model(&wrong_edit)
                .execute_returning(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));

        // A caller-supplied condition guards an instance write; it cannot
        // transfer that write to a different student matching the condition.
        wrong_edit.person.id = wrong_edit.id;
        let other = Expr::raw(format!(
            "{table}.id = 70 OR {table}.id = 71",
            table = Student::TABLE_NAME
        ));
        assert_eq!(
            unwrap_outcome(
                update!(&wrong_edit)
                    .filter(other.clone())
                    .execute(&cx, &conn)
                    .await
            ),
            0
        );
        assert!(
            unwrap_outcome(
                sqlmodel_query::DeleteBuilder::from_model(&wrong_edit)
                    .filter(other)
                    .execute_returning(&cx, &conn)
                    .await
            )
            .is_empty()
        );
        assert_eq!(
            unwrap_outcome(
                conn.query(&cx, &format!("SELECT COUNT(*) FROM {child}"), &[])
                    .await
            )[0]
            .get_as::<i64>(0)
            .unwrap(),
            2
        );
    });
}
