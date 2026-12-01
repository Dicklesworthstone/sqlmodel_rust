#![cfg(feature = "c-sqlite-tests")]

//! Single-table inheritance (STI) end-to-end against a real SQLite database.
//!
//! Before this test, STI was verified only through mocked rows (facade unit
//! tests). Here the whole path runs: schema generation for the shared physical
//! table, discriminator auto-population on insert, implicit discriminator
//! filtering on SELECT / UPDATE / DELETE for child models, and base-model
//! reads that see every row.

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};
use serde::{Deserialize, Serialize};

use sqlmodel::SchemaBuilder;
use sqlmodel::prelude::*;
use sqlmodel_query::DeleteBuilder;
use sqlmodel_sqlite::SqliteConnection;

fn unwrap_outcome<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(v) => v,
        Outcome::Err(e) => panic!("unexpected error: {e}"),
        Outcome::Cancelled(r) => panic!("cancelled: {r:?}"),
        Outcome::Panicked(p) => panic!("panicked: {p:?}"),
    }
}

/// Base model: one physical table `employees`, discriminated by `kind`.
#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "employees", inheritance = "single", discriminator = "kind")]
struct Employee {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    kind: String,
}

/// Child stored in `employees` with `kind = 'manager'`; no `kind` field of its own.
#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(inherits = "Employee", discriminator_value = "manager")]
struct Manager {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    #[sqlmodel(nullable)]
    department: Option<String>,
}

/// Second child stored in the same table with `kind = 'engineer'`.
#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(inherits = "Employee", discriminator_value = "engineer")]
struct Engineer {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    #[sqlmodel(nullable)]
    specialty: Option<String>,
}

async fn count_where(cx: &Cx, conn: &SqliteConnection, predicate: &str) -> i64 {
    let rows = unwrap_outcome(
        conn.query(
            cx,
            &format!("SELECT COUNT(*) FROM employees WHERE {predicate}"),
            &[],
        )
        .await,
    );
    rows[0].get_as::<i64>(0).unwrap()
}

#[test]
fn sti_models_share_one_table_and_children_are_discriminated() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");

        // Metadata: children share the parent's physical table and inherit the discriminator.
        assert_eq!(<Manager as Model>::TABLE_NAME, "employees");
        assert_eq!(<Engineer as Model>::TABLE_NAME, "employees");
        assert_eq!(Manager::inheritance().discriminator_column, Some("kind"));
        assert_eq!(Manager::inheritance().discriminator_value, Some("manager"));
        assert_eq!(
            Engineer::inheritance().discriminator_value,
            Some("engineer")
        );

        // DDL: exactly one CREATE TABLE plus ALTER TABLE ADD COLUMN for each child-only column.
        let stmts = SchemaBuilder::new()
            .create_table::<Employee>()
            .create_table::<Manager>()
            .create_table::<Engineer>()
            .build();
        let creates = stmts
            .iter()
            .filter(|s| s.starts_with("CREATE TABLE"))
            .count();
        assert_eq!(
            creates, 1,
            "STI children must not create their own table: {stmts:?}"
        );
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("ADD COLUMN") && s.contains("\"department\"")),
            "child-only column department must be added to employees: {stmts:?}"
        );
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("ADD COLUMN") && s.contains("\"specialty\"")),
            "child-only column specialty must be added to employees: {stmts:?}"
        );
        for stmt in &stmts {
            unwrap_outcome(conn.execute(&cx, stmt, &[]).await);
        }

        // INSERT through each model. Children carry no `kind` field; to_row() must supply it.
        unwrap_outcome(
            insert!(&Employee {
                id: 1,
                name: "Plain".into(),
                kind: "employee".into(),
            })
            .execute(&cx, &conn)
            .await,
        );
        unwrap_outcome(
            insert!(&Manager {
                id: 2,
                name: "Mia".into(),
                department: Some("Platform".into()),
            })
            .execute(&cx, &conn)
            .await,
        );
        unwrap_outcome(
            insert!(&Engineer {
                id: 3,
                name: "Eli".into(),
                specialty: Some("Storage".into()),
            })
            .execute(&cx, &conn)
            .await,
        );
        unwrap_outcome(
            insert!(&Manager {
                id: 4,
                name: "Max".into(),
                department: None,
            })
            .execute(&cx, &conn)
            .await,
        );

        // Discriminator auto-population, observed with raw SQL (independent of the ORM).
        assert_eq!(count_where(&cx, &conn, "kind = 'manager'").await, 2);
        assert_eq!(count_where(&cx, &conn, "kind = 'engineer'").await, 1);
        assert_eq!(count_where(&cx, &conn, "kind = 'employee'").await, 1);
        assert_eq!(count_where(&cx, &conn, "1 = 1").await, 4);

        // SELECT on a child model is implicitly filtered by its discriminator.
        let managers: Vec<Manager> = unwrap_outcome(
            select!(Manager)
                .order_by(Expr::col("id").asc())
                .all(&cx, &conn)
                .await,
        );
        assert_eq!(
            managers.iter().map(|m| m.id).collect::<Vec<_>>(),
            vec![2, 4],
            "select!(Manager) must return only manager rows"
        );
        assert_eq!(managers[0].department.as_deref(), Some("Platform"));
        assert_eq!(managers[1].department, None);

        let engineers: Vec<Engineer> = unwrap_outcome(select!(Engineer).all(&cx, &conn).await);
        assert_eq!(engineers.len(), 1);
        assert_eq!(engineers[0].specialty.as_deref(), Some("Storage"));

        // Combining the implicit filter with an explicit one still narrows correctly.
        let named: Vec<Manager> = unwrap_outcome(
            select!(Manager)
                .filter(Expr::col("name").eq("Max"))
                .all(&cx, &conn)
                .await,
        );
        assert_eq!(named.len(), 1);
        assert_eq!(named[0].id, 4);

        // A raw disjunction is one predicate. Its first branch matches a sibling.
        let mixed = || select!(Manager).filter(Expr::raw("id = 3 OR id = 2"));
        assert_eq!(
            unwrap_outcome(mixed().all(&cx, &conn).await),
            vec![managers[0].clone()]
        );
        assert_eq!(unwrap_outcome(mixed().count(&cx, &conn).await), 1);
        let sibling_only = || select!(Manager).filter(Expr::raw("id = 3 OR id = 99"));
        assert!(!unwrap_outcome(sibling_only().exists(&cx, &conn).await));
        let embedded = select!(Employee)
            .filter(Expr::col("id").in_query(mixed().columns(&["id"]).into_query()));
        let matches = unwrap_outcome(embedded.all(&cx, &conn).await);
        assert_eq!(matches.iter().map(|row| row.id).collect::<Vec<_>>(), [2]);
        assert!(
            unwrap_outcome(
                select!(Employee)
                    .filter(sibling_only().into_exists())
                    .all(&cx, &conn)
                    .await
            )
            .is_empty()
        );

        // SELECT on the base model sees every row, with the discriminator column populated.
        let everyone: Vec<Employee> = unwrap_outcome(
            select!(Employee)
                .order_by(Expr::col("id").asc())
                .all(&cx, &conn)
                .await,
        );
        assert_eq!(everyone.len(), 4);
        assert_eq!(
            everyone.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(),
            vec!["employee", "manager", "engineer", "manager"]
        );

        let mut session = Session::new(conn);
        let manager =
            unwrap_outcome(session.get::<Manager>(&cx, 2_i64).await).expect("manager subtype");
        assert_eq!(manager, managers[0]);
        assert!(unwrap_outcome(session.get::<Engineer>(&cx, 2_i64).await).is_none());
        assert!(unwrap_outcome(session.get::<Manager>(&cx, 3_i64).await).is_none());
        assert_eq!(
            unwrap_outcome(session.get::<Employee>(&cx, 2_i64).await)
                .expect("base model accepts every subtype")
                .kind,
            "manager"
        );

        // A refresh must evict a row that moved to a sibling subtype. If
        // that change is rolled back, the original model can be loaded again.
        unwrap_outcome(session.begin(&cx).await);
        unwrap_outcome(
            session
                .connection()
                .execute(
                    &cx,
                    "UPDATE employees SET kind = 'engineer' WHERE id = 2",
                    &[],
                )
                .await,
        );
        assert!(unwrap_outcome(session.refresh(&cx, &manager).await).is_none());
        assert!(!session.contains(&manager));
        assert!(unwrap_outcome(session.get::<Engineer>(&cx, 2_i64).await).is_some());
        unwrap_outcome(session.rollback(&cx).await);
        assert_eq!(
            unwrap_outcome(session.get::<Manager>(&cx, 2_i64).await),
            Some(manager)
        );
        let conn = session.into_connection();

        // UPDATE through a child model keeps the discriminator and touches only that row.
        let updated = unwrap_outcome(
            update!(&Manager {
                id: 2,
                name: "Mia Renamed".into(),
                department: Some("Platform".into()),
            })
            .execute(&cx, &conn)
            .await,
        );
        assert_eq!(updated, 1);
        assert_eq!(
            count_where(
                &cx,
                &conn,
                "id = 2 AND kind = 'manager' AND name = 'Mia Renamed'"
            )
            .await,
            1
        );

        // DELETE through a child model with a filter that would match rows of other kinds
        // must only delete rows of that child kind.
        let deleted = unwrap_outcome(
            DeleteBuilder::<Manager>::new()
                .filter(Expr::col("id").ge(1))
                .execute(&cx, &conn)
                .await,
        );
        assert_eq!(
            deleted, 2,
            "delete!(Manager) with a broad filter must remove only manager rows"
        );
        assert_eq!(count_where(&cx, &conn, "kind = 'manager'").await, 0);
        assert_eq!(
            count_where(&cx, &conn, "1 = 1").await,
            2,
            "the plain employee and the engineer must survive a Manager delete"
        );

        // Base-model delete is unfiltered.
        let deleted_all = unwrap_outcome(
            DeleteBuilder::<Employee>::new()
                .filter(Expr::col("id").ge(1))
                .execute(&cx, &conn)
                .await,
        );
        assert_eq!(deleted_all, 2);
        assert_eq!(count_where(&cx, &conn, "1 = 1").await, 0);
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "Employee", discriminator_value = "lead")]
struct Lead {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    kind: String,
    #[sqlmodel(relationship(model = "Assignment", remote_key = "owner_id", cascade_delete))]
    assignments: RelatedMany<Assignment>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "assignments")]
struct Assignment {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_id: i64,
}

#[test]
fn session_subtype_writes_preserve_reclassified_rows_and_their_dependents() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("SQLite");
        for sql in [
            "CREATE TABLE employees (id INTEGER PRIMARY KEY, name TEXT NOT NULL, kind TEXT NOT NULL)",
            "CREATE TABLE assignments (id INTEGER PRIMARY KEY, owner_id INTEGER REFERENCES employees(id))",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let mut lead = Lead {
            id: 4,
            name: "Lee".into(),
            kind: "lead".into(),
            assignments: RelatedMany::new("owner_id"),
        };
        session.add(&lead);
        unwrap_outcome(session.commit(&cx).await);
        unwrap_outcome(
            session.connection()
                .execute(&cx, "INSERT INTO assignments VALUES (9, 4)", &[])
                .await,
        );

        // Another writer can reclassify a shared-table row while a Session
        // still holds the original concrete model.
        unwrap_outcome(
            session.connection()
                .execute(&cx, "UPDATE employees SET kind = 'engineer' WHERE id = 4", &[])
                .await,
        );
        lead.name = "stale edit".into();
        session.mark_dirty(&lead);
        assert!(matches!(
            session.flush(&cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("discriminator")
        ));
        assert_eq!(
            count_where(&cx, session.connection(), "kind = 'engineer' AND name = 'Lee'").await,
            1
        );
        unwrap_outcome(session.rollback(&cx).await);

        // Reload a live typed identity after rollback expired the old snapshot.
        unwrap_outcome(
            session.connection()
                .execute(&cx, "UPDATE employees SET kind = 'lead' WHERE id = 4", &[])
                .await,
        );
        let lead = unwrap_outcome(session.get::<Lead>(&cx, 4_i64).await).unwrap();
        unwrap_outcome(
            session.connection()
                .execute(&cx, "UPDATE employees SET kind = 'engineer' WHERE id = 4", &[])
                .await,
        );
        session.delete(&lead);
        assert!(matches!(
            session.flush(&cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("discriminator")
        ));
        // Check before rollback: even the dependency cleanup must have skipped this row.
        let survivors = unwrap_outcome(
            session.connection()
                .query(&cx, "SELECT id FROM assignments WHERE owner_id = 4", &[])
                .await,
        );
        assert_eq!(survivors.len(), 1);
        assert_eq!(
            count_where(&cx, session.connection(), "kind = 'engineer' AND id = 4").await,
            1
        );
        unwrap_outcome(session.rollback(&cx).await);

        // Restore the tag and exercise legitimate typed edits and cascades.
        unwrap_outcome(
            session.connection()
                .execute(&cx, "UPDATE employees SET kind = 'lead' WHERE id = 4", &[])
                .await,
        );
        let mut current = unwrap_outcome(session.get::<Lead>(&cx, 4_i64).await).unwrap();
        current.name = "Lee updated".into();
        session.mark_dirty(&current);
        unwrap_outcome(session.commit(&cx).await);
        assert_eq!(
            count_where(&cx, session.connection(), "kind = 'lead' AND name = 'Lee updated'").await,
            1
        );
        current.kind = "engineer".into();
        session.mark_dirty(&current);
        assert!(matches!(
            session.flush(&cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("requires kind")
        ));
        unwrap_outcome(session.rollback(&cx).await);
        session.delete(&current);
        unwrap_outcome(session.commit(&cx).await);
        assert_eq!(count_where(&cx, session.connection(), "id = 4").await, 0);
        let assignments = unwrap_outcome(
            session.connection().query(&cx, "SELECT id FROM assignments", &[]).await,
        );
        assert!(assignments.is_empty());
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "Employee", discriminator_value = "report")]
struct Report {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    office_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "offices")]
struct Office {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(model = "Report", remote_key = "office_id", cascade_delete))]
    reports: RelatedMany<Report>,
}

#[test]
fn active_cascade_to_a_subtype_only_deletes_and_detaches_its_matching_kind() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in [
            "CREATE TABLE offices (id INTEGER PRIMARY KEY)",
            "CREATE TABLE employees (id INTEGER PRIMARY KEY, name TEXT, kind TEXT, office_id INTEGER, specialty TEXT)",
            "INSERT INTO offices VALUES (1), (2)",
            "INSERT INTO employees VALUES (11, 'A', 'report', 1, NULL), (12, 'B', 'engineer', 1, 'QA'), (13, 'C', 'report', 2, NULL)",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await);
        }
        let mut session = Session::new(conn);
        let office = unwrap_outcome(session.get::<Office>(&cx, 1_i64).await).unwrap();
        let report = unwrap_outcome(session.get::<Report>(&cx, 11_i64).await).unwrap();
        let other = unwrap_outcome(session.get::<Report>(&cx, 13_i64).await).unwrap();
        let engineer = unwrap_outcome(session.get::<Engineer>(&cx, 12_i64).await).unwrap();
        session.delete(&office);
        unwrap_outcome(session.flush(&cx).await);
        assert_eq!(count_where(&cx, session.connection(), "id = 11").await, 0);
        assert_eq!(count_where(&cx, session.connection(), "id IN (12, 13)").await, 2);
        assert!(!session.contains(&report));
        assert!(session.contains(&other));
        assert!(session.contains(&engineer));
        unwrap_outcome(session.rollback(&cx).await);
        assert_eq!(count_where(&cx, session.connection(), "id = 11").await, 1);
        assert!(session.contains(&report));
    });
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "entries")]
struct ScopedEntry {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    name: String,
}

#[test]
fn instance_dml_filters_guard_the_complete_identity_and_subtype() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("SQLite");
        for statement in [
            "CREATE TABLE entries (tenant INTEGER, id INTEGER, name TEXT, PRIMARY KEY(tenant,id))",
            "INSERT INTO entries VALUES (1,1,'old'),(2,1,'old'),(1,2,'old')",
            "CREATE TABLE employees (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, name TEXT, department TEXT)",
            "INSERT INTO employees VALUES (1,'manager','old',NULL),(2,'manager','old',NULL),(3,'engineer','old',NULL)",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await);
        }
        let entry = ScopedEntry { tenant: 1, id: Some(1), name: "new".into() };
        let broad = || Expr::col("tenant").eq(1_i64).or(Expr::col("id").eq(1_i64));
        let rows = unwrap_outcome(
            update!(&entry).filter(broad()).execute_returning(&cx, &conn).await,
        );
        assert_eq!(rows.len(), 1, "broad filter must narrow the instance update");
        assert_eq!(rows[0].get_named::<String>("name").unwrap(), "new");
        let stale = update!(&entry).filter(Expr::col("name").eq("old"));
        assert_eq!(unwrap_outcome(stale.execute(&cx, &conn).await), 0);

        let incomplete = ScopedEntry { tenant: 1, id: None, name: "missing id".into() };
        let missing_update = update!(&incomplete).filter(broad());
        assert_eq!(unwrap_outcome(missing_update.execute(&cx, &conn).await), 0);
        let missing_delete = DeleteBuilder::from_model(&incomplete).filter(broad());
        assert!(unwrap_outcome(missing_delete.execute_returning(&cx, &conn).await).is_empty());

        // Raw SQL has opaque precedence. The identity must guard the entire OR.
        let delete = DeleteBuilder::from_model(&entry).filter(Expr::raw("tenant = 1 OR id = 1"));
        let deleted = unwrap_outcome(delete.execute_returning(&cx, &conn).await);
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].get_named::<i64>("tenant").unwrap(), 1);
        assert_eq!(deleted[0].get_named::<i64>("id").unwrap(), 1);
        let bulk = sqlmodel_query::UpdateBuilder::<ScopedEntry>::empty()
            .set("name", "bulk")
            .filter(broad());
        assert_eq!(unwrap_outcome(bulk.execute(&cx, &conn).await), 2);

        let manager = Manager { id: 1, name: "updated".into(), department: None };
        let all_employees = || Expr::col("id").ge(1_i64);
        let update = update!(&manager).filter(all_employees());
        assert_eq!(unwrap_outcome(update.execute(&cx, &conn).await), 1);
        let wrong_kind = Manager { id: 3, ..manager.clone() };
        let guarded = DeleteBuilder::from_model(&wrong_kind).filter(all_employees());
        assert!(unwrap_outcome(guarded.execute_returning(&cx, &conn).await).is_empty());
        let delete = DeleteBuilder::from_model(&manager).filter(all_employees());
        assert_eq!(unwrap_outcome(delete.execute(&cx, &conn).await), 1);
        let raw = DeleteBuilder::<Manager>::new().filter(Expr::raw("kind = 'engineer' OR id = 1"));
        assert_eq!(unwrap_outcome(raw.execute(&cx, &conn).await), 0);
        assert_eq!(count_where(&cx, &conn, "kind = 'manager' AND name = 'old'").await, 1);
        assert_eq!(count_where(&cx, &conn, "kind = 'engineer'").await, 1);
    });
}

#[test]
fn session_bulk_update_refreshes_shared_rows_and_preserves_pending_edits() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE employees (id INTEGER PRIMARY KEY, name TEXT, kind TEXT, department TEXT, specialty TEXT)",
            "INSERT INTO employees VALUES (1, 'Old', 'manager', 'Sales', NULL)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::with_config(
            conn,
            SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            },
        );
        let mut base = unwrap_outcome(session.get::<Employee>(&cx, 1_i64).await).unwrap();
        let mut manager = unwrap_outcome(session.get::<Manager>(&cx, 1_i64).await).unwrap();
        manager.department = Some("Support".into());
        session.mark_dirty(&manager);
        base.name = "Renamed".into();
        assert_eq!(
            unwrap_outcome(session.bulk_update(&cx, std::slice::from_ref(&base)).await),
            1
        );
        assert_eq!(
            unwrap_outcome(session.get::<Employee>(&cx, 1_i64).await).unwrap().name,
            "Renamed"
        );
        assert_eq!(session.pending_dirty_count(), 1);
        unwrap_outcome(session.commit(&cx).await);
        let manager = unwrap_outcome(session.get::<Manager>(&cx, 1_i64).await).unwrap();
        assert_eq!(
            (manager.name.as_str(), manager.department.as_deref()),
            ("Renamed", Some("Support"))
        );

        base.kind = "engineer".into();
        unwrap_outcome(session.bulk_update(&cx, &[base]).await);
        assert!(unwrap_outcome(session.get::<Manager>(&cx, 1_i64).await).is_none());
        assert!(unwrap_outcome(session.get::<Engineer>(&cx, 1_i64).await).is_some());
        unwrap_outcome(session.rollback(&cx).await);
        assert!(unwrap_outcome(session.get::<Engineer>(&cx, 1_i64).await).is_none());
        assert_eq!(
            unwrap_outcome(session.get::<Manager>(&cx, 1_i64).await),
            Some(manager)
        );
    });
}

#[test]
fn subtype_upserts_preserve_siblings_and_roll_back_complete_batches() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE employees (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, department TEXT, specialty TEXT)",
            "INSERT INTO employees VALUES (1, 'sibling', 'engineer', NULL, 'Storage'), (2, 'owned', 'manager', 'Sales', NULL)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let snapshot = async || {
            unwrap_outcome(
                select!(Employee)
                    .order_by(Expr::col("id").asc())
                    .all(&cx, &conn)
                    .await,
            )
        };
        let before = snapshot().await;
        let wrong = Manager {
            id: 1,
            name: "sibling".into(),
            department: Some("must-not-write".into()),
        };
        assert!(matches!(
            insert!(&wrong).on_conflict_do_update(&[]).execute(&cx, &conn).await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            insert!(&wrong)
                .on_conflict_do_update(&["department"])
                .execute_returning(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        assert_eq!(snapshot().await, before);

        let mixed = [
            Manager { id: 99, name: "owned".into(), department: Some("changed-prefix".into()) },
            Manager { id: 3, name: "inserted-prefix".into(), department: None },
            Manager { id: 100, ..wrong.clone() },
        ];
        assert!(matches!(
            insert_many!(&mixed)
                .on_conflict_target_do_update(&["name"], &["department"])
                .execute_returning(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        assert_eq!(snapshot().await, before);
        assert!(matches!(
            insert_many!(&mixed)
                .on_conflict_target_do_update(&["name"], &["department"])
                .execute(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        assert_eq!(snapshot().await, before);

        let tx = unwrap_outcome(conn.begin(&cx).await);
        assert!(matches!(
            insert_many!(&mixed)
                .on_conflict_target_do_update(&["name"], &["department"])
                .execute_in_transaction(&cx, &tx, Dialect::Sqlite)
                .await,
            Outcome::Err(_)
        ));
        unwrap_outcome(tx.rollback(&cx).await);
        assert_eq!(snapshot().await, before);

        let repeated = [
            Manager { id: 99, name: "owned".into(), department: Some("first".into()) },
            Manager { id: 100, name: "owned".into(), department: Some("second".into()) },
        ];
        let rows = unwrap_outcome(
            insert_many!(&repeated)
                .on_conflict_target_do_update(&["name"], &["department"])
                .execute_returning(&cx, &conn)
                .await,
        );
        assert_eq!(rows.len(), 2);
        for (row, department) in rows.iter().zip(["first", "second"]) {
            assert_eq!(row.get_named::<i64>("id").unwrap(), 2);
            assert_eq!(row.get_named::<String>("kind").unwrap(), "manager");
            assert_eq!(row.get_named::<String>("department").unwrap(), department);
        }

        let plain = [Manager { id: 3, name: "plain bulk".into(), department: None }];
        assert_eq!(unwrap_outcome(insert_many!(&plain).execute(&cx, &conn).await), 1);
        assert_eq!(count_where(&cx, &conn, "id = 3 AND kind = 'manager'").await, 1);

        let before_trigger = snapshot().await;
        unwrap_outcome(conn.execute(&cx,
            "CREATE TRIGGER retype_manager AFTER UPDATE ON employees WHEN NEW.department = 'redirect' BEGIN UPDATE employees SET kind = 'engineer' WHERE id = NEW.id; END",
            &[]).await);
        let redirected = [
            Manager { id: 4, name: "trigger-prefix".into(), department: None },
            Manager { id: 99, name: "owned".into(), department: Some("redirect".into()) },
        ];
        assert!(matches!(
            insert_many!(&redirected)
                .on_conflict_target_do_update(&["name"], &["department"])
                .execute_returning(&cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        assert_eq!(snapshot().await, before_trigger);
        assert_eq!(count_where(&cx, &conn, "id = 2 AND kind = 'manager' AND department = 'second'").await, 1);
    });
}
