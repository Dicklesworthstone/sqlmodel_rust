#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};
use serde::{Deserialize, Serialize};

use sqlmodel::SchemaBuilder;
use sqlmodel::prelude::*;
use sqlmodel_core::{FieldInfo, Row, SqlType, TransactionOps, Value};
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

/// Preserve SQL DEFAULT separately from an explicitly supplied NULL.
#[derive(Debug)]
struct DefaultedNote {
    id: Option<i64>,
    name: String,
    note: Value,
}

impl Model for DefaultedNote {
    const TABLE_NAME: &'static str = "returning_notes";
    const PRIMARY_KEY: &'static [&'static str] = &["id"];

    fn fields() -> &'static [FieldInfo] {
        static FIELDS: &[FieldInfo] = &[
            FieldInfo::new("id", "id", SqlType::BigInt)
                .primary_key(true)
                .auto_increment(true),
            FieldInfo::new("name", "name", SqlType::Text).unique(true),
            FieldInfo::new("note", "note", SqlType::Text)
                .nullable(true)
                .default("'server-default'"),
        ];
        FIELDS
    }

    fn to_row(&self) -> Vec<(&'static str, Value)> {
        vec![
            ("id", self.id.map_or(Value::Null, Value::BigInt)),
            ("name", Value::from(self.name.clone())),
            ("note", self.note.clone()),
        ]
    }

    fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
        Ok(Self {
            id: row.get_named("id")?,
            name: row.get_named("name")?,
            note: row.get_named("note")?,
        })
    }

    fn primary_key_value(&self) -> Vec<Value> {
        vec![self.id.map_or(Value::Null, Value::BigInt)]
    }

    fn is_new(&self) -> bool {
        self.id.is_none()
    }
}

#[test]
fn expression_upsert_batches_preserve_defaults_nulls_alternate_identity_and_atomicity() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys=ON;
            CREATE TABLE returning_notes(id INTEGER PRIMARY KEY, name TEXT UNIQUE, note TEXT DEFAULT 'server-default');
            CREATE TABLE note_references(note_id INTEGER REFERENCES returning_notes(id));
            INSERT INTO returning_notes VALUES(11,'first','old-one'),(12,'second','old-two');
            INSERT INTO note_references VALUES(11);").unwrap();
        let models = [
            DefaultedNote { id: Some(21), name: "first".into(), note: Value::Default },
            DefaultedNote { id: Some(22), name: "second".into(), note: Value::Null },
            DefaultedNote { id: Some(23), name: "third".into(), note: Value::Default },
        ];
        let upsert = || insert_many!(&models)
            .on_conflict_target_do_update_exprs(&["name"], [("note", Expr::qualified("excluded", "note"))])
            .on_conflict_update_where(Expr::lit(true));
        let batches = upsert().try_build_batches_with_dialect(Dialect::Sqlite).unwrap();
        assert_eq!(batches.len(), 3, "DEFAULT and explicit NULL preserve distinct input masks");
        assert!(upsert().try_build_with_dialect(Dialect::Sqlite).is_err());
        assert_eq!(batches[0].1, [Value::BigInt(21), Value::from("first"), Value::Bool(true)]);
        assert_eq!(batches[1].1, [Value::BigInt(22), Value::from("second"), Value::Null, Value::Bool(true)]);
        let tx = unwrap_outcome(conn.begin(&cx).await);
        unwrap_outcome(tx.execute(&cx, "INSERT INTO returning_notes VALUES(99,'owner prefix','preserved')", &[]).await);
        let rows = unwrap_outcome(upsert().execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await);
        assert_eq!(rows.iter().map(|row|row.get_named::<i64>("id").unwrap()).collect::<Vec<_>>(), [11,12,23]);
        assert_eq!(rows[0].get_named::<String>("note").unwrap(), "server-default");
        assert_eq!(rows[1].get_by_name("note"), Some(&Value::Null));
        assert_eq!(rows[2].get_named::<String>("note").unwrap(), "server-default");
        assert!(unwrap_outcome(tx.query_one(&cx, "SELECT note_id FROM note_references WHERE note_id=11", &[]).await).is_some());
        assert!(unwrap_outcome(tx.query_one(&cx, "SELECT id FROM returning_notes WHERE id=99", &[]).await).is_some());
        unwrap_outcome(tx.rollback(&cx).await);
        let restored = unwrap_outcome(select!(DefaultedNote).order_by(Expr::col("id").asc()).all(&cx, &conn).await);
        assert_eq!(restored.len(), 2);
        assert_eq!(restored[0].note, Value::from("old-one"));

        let rows = unwrap_outcome(upsert().execute_returning(&cx, &conn).await);
        assert_eq!(rows.len(), 3);
        assert_eq!(unwrap_outcome(upsert().execute(&cx, &conn).await), 3);
        for returning in [false, true] {
            unwrap_outcome(conn.execute(&cx, "UPDATE returning_notes SET note='before failed batch' WHERE id=11", &[]).await);
            let failing = [
                DefaultedNote { id: Some(100), name: "first".into(), note: Value::Default },
                // The selected name is new, but the primary key belongs to
                // 'second'. This unrelated unique conflict must undo chunk 1.
                DefaultedNote { id: Some(12), name: "never imported".into(), note: Value::Null },
            ];
            let operation = insert_many!(&failing)
                .on_conflict_target_do_update_exprs(&["name"], [("note", Expr::qualified("excluded", "note"))]);
            let outcome = if returning {
                operation.execute_returning(&cx, &conn).await.map(|_| ())
            } else {
                operation.execute(&cx, &conn).await.map(|_| ())
            };
            assert!(matches!(outcome, Outcome::Err(_)), "returning={returning}: {outcome:?}");
            let first = unwrap_outcome(select!(DefaultedNote).filter(Expr::col("id").eq(11_i64)).one(&cx, &conn).await);
            assert_eq!(first.note, Value::from("before failed batch"));
            assert_eq!(unwrap_outcome(select!(DefaultedNote).count(&cx, &conn).await), 3);
        }

        // A joined child must never fall through to ordinary native upsert SQL
        // or begin a multi-table write for this unsupported expression mode.
        let child = student(None, "new child", "A");
        let error = insert_many!(std::slice::from_ref(&child))
            .on_conflict_do_update_exprs([("grade", Expr::lit("B"))])
            .execute(&cx, &conn).await;
        assert!(matches!(error, Outcome::Err(error) if error.to_string().contains("ordinary destination")));
        let tx = unwrap_outcome(conn.begin(&cx).await);
        let error = insert!(&child)
            .on_conflict_do_update(&["grade"])
            .on_conflict_update_where(Expr::lit(true))
            .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await;
        assert!(matches!(error, Outcome::Err(error) if error.to_string().contains("ordinary destination")));
        assert_eq!(unwrap_outcome(tx.query(&cx, "SELECT id FROM returning_notes", &[]).await).len(), 3);
        unwrap_outcome(tx.rollback(&cx).await);
    });
}

#[test]
fn caller_owned_insert_returning_preserves_generated_ids_defaults_and_transaction_ownership() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for commit in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            unwrap_outcome(conn.execute(&cx, "PRAGMA foreign_keys = ON", &[]).await);
            for sql in SchemaBuilder::new().create_table::<DefaultedNote>().build() {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            unwrap_outcome(conn.execute(&cx,
                "CREATE TABLE caller_work (body TEXT NOT NULL, note_id INTEGER REFERENCES returning_notes(id))",
                &[]).await);
            let dialect = conn.dialect();
            let tx = unwrap_outcome(conn.begin(&cx).await);
            unwrap_outcome(tx.execute(&cx, "INSERT INTO caller_work (body) VALUES ('prefix')", &[]).await);

            let single = DefaultedNote { id: None, name: "single".into(), note: Value::Default };
            let row = unwrap_outcome(insert!(&single)
                .execute_returning_in_transaction(&cx, &tx, dialect).await)
                .expect("generated single insert returned a row");
            let inserted = DefaultedNote::from_row(&row).unwrap();
            let generated_id = inserted.id.expect("generated primary key");
            assert!(generated_id > 0);
            assert_eq!(inserted.name, "single");
            assert_eq!(inserted.note, Value::from("server-default"));

            let batch = [
                DefaultedNote { id: None, name: "explicit-null".into(), note: Value::Null },
                DefaultedNote { id: Some(500), name: "explicit-default".into(), note: Value::Default },
                DefaultedNote { id: None, name: "explicit-value".into(), note: Value::from("supplied") },
            ];
            let rows = unwrap_outcome(insert_many!(&batch)
                .execute_returning_in_transaction(&cx, &tx, dialect).await);
            let returned: Vec<_> = rows.iter().map(|row| DefaultedNote::from_row(row).unwrap()).collect();
            assert_eq!(returned.len(), 3);
            let explicit_null = returned.iter().find(|model| model.name == "explicit-null").unwrap();
            assert!(explicit_null.id.is_some());
            assert_eq!(explicit_null.note, Value::Null);
            let explicit_default = returned.iter().find(|model| model.name == "explicit-default").unwrap();
            assert_eq!(explicit_default.id, Some(500));
            assert_eq!(explicit_default.note, Value::from("server-default"));
            let explicit_value = returned.iter().find(|model| model.name == "explicit-value").unwrap();
            assert!(explicit_value.id.is_some());
            assert_eq!(explicit_value.note, Value::from("supplied"));
            let mut ids = returned.iter().map(|model| model.id.unwrap()).collect::<Vec<_>>();
            ids.push(generated_id);
            ids.sort_unstable();
            ids.dedup();
            assert_eq!(ids.len(), 4, "every returned key identifies its own inserted row");

            // The returned key is usable by subsequent dependent writes while
            // both the earlier caller work and all insert batches remain open.
            unwrap_outcome(tx.execute(&cx,
                "INSERT INTO caller_work (body, note_id) VALUES ('suffix', ?1)",
                &[Value::BigInt(generated_id)]).await);
            let inside = unwrap_outcome(tx.query(&cx,
                "SELECT (SELECT COUNT(*) FROM returning_notes), (SELECT COUNT(*) FROM caller_work)",
                &[]).await);
            assert_eq!(inside[0].get_as::<i64>(0).unwrap(), 4);
            assert_eq!(inside[0].get_as::<i64>(1).unwrap(), 2);
            if commit {
                unwrap_outcome(tx.commit(&cx).await);
            } else {
                unwrap_outcome(tx.rollback(&cx).await);
            }
            let stored = unwrap_outcome(conn.query(&cx,
                "SELECT name, note FROM returning_notes ORDER BY name", &[]).await);
            let caller_work = unwrap_outcome(conn.query(&cx,
                "SELECT body, note_id FROM caller_work ORDER BY rowid", &[]).await);
            if commit {
                assert_eq!(stored.len(), 4);
                assert_eq!(stored[0].get_named::<String>("name").unwrap(), "explicit-default");
                assert_eq!(stored[0].get_named::<String>("note").unwrap(), "server-default");
                assert!(stored[1].get_by_name("note").unwrap().is_null());
                assert_eq!(caller_work.len(), 2);
                assert_eq!(caller_work[0].get_named::<String>("body").unwrap(), "prefix");
                assert_eq!(caller_work[1].get_named::<String>("body").unwrap(), "suffix");
                assert_eq!(caller_work[1].get_named::<i64>("note_id").unwrap(), generated_id);
            } else {
                assert!(stored.is_empty(), "rollback must undo every insert shape");
                assert!(caller_work.is_empty(), "rollback must also undo caller prefix and suffix");
            }
        }
    });
}

#[test]
fn caller_owned_joined_insert_returning_hydrates_each_upsert_and_respects_owner_outcome() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for commit in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            let dialect = conn.dialect();
            let people = dialect.quote_table(Person::TABLE_NAME);
            let students = dialect.quote_table(Student::TABLE_NAME);
            unwrap_outcome(conn.execute(&cx, "PRAGMA foreign_keys = ON", &[]).await);
            for sql in SchemaBuilder::new().create_table::<Person>().create_table::<Student>().build() {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            for sql in [
                format!("INSERT INTO {people} (id, name) VALUES (42, 'Alex')"),
                format!("INSERT INTO {students} (id, grade) VALUES (42, 'A')"),
                format!("CREATE TABLE caller_work (body TEXT NOT NULL, person_id INTEGER REFERENCES {people}(id))"),
            ] {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            let tx = unwrap_outcome(conn.begin(&cx).await);
            unwrap_outcome(tx.execute(&cx, "INSERT INTO caller_work (body) VALUES ('prefix')", &[]).await);
            let first = student(None, "Fresh", "F");
            let row = unwrap_outcome(insert!(&first)
                .execute_returning_in_transaction(&cx, &tx, dialect).await)
                .expect("joined single insert returns the complete model");
            let returned = Student::from_row(&row).unwrap();
            let fresh_id = returned.id.expect("generated joined primary key");
            assert_ne!(fresh_id, 42);
            assert_eq!(returned.person.id, returned.id);
            assert_eq!(returned.person.name, "Fresh");
            assert_eq!(returned.grade, "F");

            let batch = [
                student(None, "Alex", "B"),
                student(None, "New", "C"),
                student(Some(999), "Alex", "D"),
            ];
            let rows = unwrap_outcome(insert_many!(&batch)
                .on_conflict_target_do_update(&["name"], &["grade"])
                .execute_returning_in_transaction(&cx, &tx, dialect).await);
            let returned: Vec<_> = rows.iter().map(|row| Student::from_row(row).unwrap()).collect();
            assert_eq!(returned.len(), 3);
            assert_eq!(returned[0], student(Some(42), "Alex", "B"));
            assert_eq!(returned[2], student(Some(42), "Alex", "D"));
            assert_eq!(returned[1].person.name, "New");
            assert_eq!(returned[1].grade, "C");
            assert_eq!(returned[1].person.id, returned[1].id);
            let new_id = returned[1].id.expect("generated batch primary key");
            assert!(new_id != 42 && new_id != fresh_id);

            let skipped = student(None, "Alex", "must not change D");
            assert!(unwrap_outcome(insert!(&skipped).on_conflict_do_nothing()
                .execute_returning_in_transaction(&cx, &tx, dialect).await).is_none());
            let mixed = [student(None, "Alex", "ignored"), student(None, "Jo", "E")];
            let rows = unwrap_outcome(insert_many!(&mixed).on_conflict_do_nothing()
                .execute_returning_in_transaction(&cx, &tx, dialect).await);
            assert_eq!(rows.len(), 1, "DO NOTHING must omit the conflicting input");
            let jo = Student::from_row(&rows[0]).unwrap();
            assert_eq!(jo.person.name, "Jo");
            assert_eq!(jo.grade, "E");
            assert_eq!(jo.person.id, jo.id);
            assert!(jo.id.is_some());

            unwrap_outcome(tx.execute(&cx,
                "INSERT INTO caller_work (body, person_id) VALUES ('suffix', ?1)",
                &[Value::BigInt(fresh_id)]).await);
            let inside = unwrap_outcome(tx.query(&cx, &format!(
                "SELECT (SELECT COUNT(*) FROM {people}), (SELECT COUNT(*) FROM {students}), (SELECT grade FROM {students} WHERE id = 42)"
            ), &[]).await);
            assert_eq!(inside[0].get_as::<i64>(0).unwrap(), 4);
            assert_eq!(inside[0].get_as::<i64>(1).unwrap(), 4);
            assert_eq!(inside[0].get_as::<String>(2).unwrap(), "D");
            if commit {
                unwrap_outcome(tx.commit(&cx).await);
            } else {
                unwrap_outcome(tx.rollback(&cx).await);
            }
            let joined = unwrap_outcome(conn.query(&cx, &format!(
                "SELECT p.id, p.name, s.grade FROM {people} p JOIN {students} s ON s.id = p.id ORDER BY p.name"
            ), &[]).await);
            let expected_count = if commit { 4 } else { 1 };
            assert_eq!(joined.len(), expected_count);
            assert_eq!(joined[0].get_named::<i64>("id").unwrap(), 42);
            assert_eq!(joined[0].get_named::<String>("grade").unwrap(), if commit { "D" } else { "A" });
            let counts = unwrap_outcome(conn.query(&cx, &format!(
                "SELECT (SELECT COUNT(*) FROM {people}), (SELECT COUNT(*) FROM {students}), (SELECT COUNT(*) FROM caller_work)"
            ), &[]).await);
            assert_eq!(counts[0].get_as::<i64>(0).unwrap(), if commit { 4 } else { 1 });
            assert_eq!(counts[0].get_as::<i64>(1).unwrap(), if commit { 4 } else { 1 });
            assert_eq!(counts[0].get_as::<i64>(2).unwrap(), if commit { 2 } else { 0 });
        }
    });
}

#[test]
fn caller_owned_joined_insert_returning_keeps_failed_prefix_until_owner_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for upsert in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            let dialect = conn.dialect();
            let people = dialect.quote_table(Person::TABLE_NAME);
            let students = dialect.quote_table(Student::TABLE_NAME);
            unwrap_outcome(conn.execute(&cx, "PRAGMA foreign_keys = ON", &[]).await);
            for sql in SchemaBuilder::new()
                .create_table::<Person>()
                .create_table::<Student>()
                .build()
            {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            for sql in [
                format!("CREATE UNIQUE INDEX one_grade ON {students}(grade)"),
                format!("INSERT INTO {people} (id, name) VALUES (42, 'Alex'), (7, 'unrelated')"),
                format!("INSERT INTO {students} (id, grade) VALUES (42, 'A'), (7, 'blocked')"),
                "CREATE TABLE caller_work (body TEXT NOT NULL)".into(),
            ] {
                unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
            }
            let tx = unwrap_outcome(conn.begin(&cx).await);
            unwrap_outcome(
                tx.execute(&cx, "INSERT INTO caller_work (body) VALUES ('prefix')", &[])
                    .await,
            );
            let successful_name = if upsert { "Alex" } else { "successful prefix" };
            let batch = [
                student(None, successful_name, "B"),
                student(None, "failed suffix", "blocked"),
            ];
            let builder = if upsert {
                insert_many!(&batch).on_conflict_target_do_update(&["name"], &["grade"])
            } else {
                insert_many!(&batch)
            };
            assert!(matches!(
                builder
                    .execute_returning_in_transaction(&cx, &tx, dialect)
                    .await,
                Outcome::Err(_)
            ));

            // A child-table failure must not finish the caller's transaction.
            // Its earlier writes and the successful input are still visible;
            // the failed input's parent also needs the caller's rollback.
            let inside = unwrap_outcome(
                tx.query(
                    &cx,
                    &format!(
                        "SELECT (SELECT COUNT(*) FROM {people}),
                                (SELECT COUNT(*) FROM {students}),
                                (SELECT COUNT(*) FROM caller_work),
                                (SELECT s.grade FROM {students} s JOIN {people} p ON p.id = s.id WHERE p.name = ?1),
                                (SELECT COUNT(*) FROM {people} WHERE name = 'failed suffix')"
                    ),
                    &[Value::from(successful_name)],
                )
                .await,
            );
            assert_eq!(inside[0].get_as::<i64>(0).unwrap(), if upsert { 3 } else { 4 });
            assert_eq!(inside[0].get_as::<i64>(1).unwrap(), if upsert { 2 } else { 3 });
            assert_eq!(inside[0].get_as::<i64>(2).unwrap(), 1);
            assert_eq!(inside[0].get_as::<String>(3).unwrap(), "B");
            assert_eq!(inside[0].get_as::<i64>(4).unwrap(), 1);
            unwrap_outcome(
                tx.execute(&cx, "INSERT INTO caller_work (body) VALUES ('suffix')", &[])
                    .await,
            );
            unwrap_outcome(tx.rollback(&cx).await);

            let restored = unwrap_outcome(
                conn.query(
                    &cx,
                    &format!(
                        "SELECT (SELECT COUNT(*) FROM {people}),
                                (SELECT COUNT(*) FROM {students}),
                                (SELECT COUNT(*) FROM caller_work),
                                (SELECT grade FROM {students} WHERE id = 42),
                                (SELECT grade FROM {students} WHERE id = 7)"
                    ),
                    &[],
                )
                .await,
            );
            assert_eq!(restored[0].get_as::<i64>(0).unwrap(), 2);
            assert_eq!(restored[0].get_as::<i64>(1).unwrap(), 2);
            assert_eq!(restored[0].get_as::<i64>(2).unwrap(), 0);
            assert_eq!(restored[0].get_as::<String>(3).unwrap(), "A");
            assert_eq!(restored[0].get_as::<String>(4).unwrap(), "blocked");

            // The same connection remains usable after the owner completes
            // rollback, including another generated-key returning insert.
            let tx = unwrap_outcome(conn.begin(&cx).await);
            let retry = student(None, "retry", "C");
            let row = unwrap_outcome(
                insert!(&retry)
                    .execute_returning_in_transaction(&cx, &tx, dialect)
                    .await,
            )
            .expect("retry returns a complete joined model");
            let inserted = Student::from_row(&row).unwrap();
            assert_eq!(inserted.person.name, "retry");
            assert_eq!(inserted.grade, "C");
            assert_eq!(inserted.person.id, inserted.id);
            assert!(inserted.id.is_some());
            unwrap_outcome(tx.commit(&cx).await);
            let stored = unwrap_outcome(
                conn.query(
                    &cx,
                    &format!(
                        "SELECT p.id, p.name, s.grade FROM {people} p JOIN {students} s ON s.id = p.id WHERE p.name = 'retry'"
                    ),
                    &[],
                )
                .await,
            );
            assert_eq!(stored.len(), 1);
            assert_eq!(stored[0].get_named::<i64>("id").unwrap(), inserted.id.unwrap());
            assert_eq!(stored[0].get_named::<String>("grade").unwrap(), "C");
        }
    });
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
        wrong_edit.person.name = "must not be written".into();
        wrong_edit.grade = "must not be written".into();
        // Updates and deletes match both keys against the same stored pair.
        // A crossed pair is an empty selection even when both rows exist.
        assert_eq!(
            unwrap_outcome(update!(&wrong_edit).execute(&cx, &conn).await),
            0
        );
        assert!(
            unwrap_outcome(
                sqlmodel_query::DeleteBuilder::from_model(&wrong_edit)
                    .execute_returning(&cx, &conn)
                    .await
            )
            .is_empty()
        );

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
        let stored = unwrap_outcome(conn.query(
            &cx,
            &format!("SELECT s.id, p.name, s.grade FROM {child} s JOIN {parent} p ON p.id=s.id ORDER BY s.id"),
            &[],
        ).await);
        let contents: Vec<_> = stored
            .iter()
            .map(|row| (
                row.get_as::<i64>(0).unwrap(),
                row.get_as::<String>(1).unwrap(),
                row.get_as::<String>(2).unwrap(),
            ))
            .collect();
        assert_eq!(
            contents,
            [
                (60, "Child supplied".into(), "A".into()),
                (70, "Parent supplied".into(), "B".into()),
            ]
        );
    });
}
