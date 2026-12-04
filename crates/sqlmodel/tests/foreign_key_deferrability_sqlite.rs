#![cfg(feature = "c-sqlite-tests")]

//! Model declarations must keep schema planning, direct DDL and migrations aligned.

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::ForeignKeyDeferrability;
use sqlmodel::prelude::*;
use sqlmodel_schema::expected::{expected_schema, table_schema_from_model};
use sqlmodel_schema::{
    DatabaseSchema, Introspector, SchemaBuilder, create_all, generator_for_dialect,
};
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_fk_parents")]
struct Parent {
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_fk_children")]
struct ChildBefore {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "initially_deferred"
    )]
    parent_id: i64,
    #[sqlmodel(default = "'before'")]
    memo: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_fk_children")]
struct ChildAfter {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "initially_deferred"
    )]
    parent_id: i64,
    #[sqlmodel(default = "'after'")]
    memo: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_fk_modes")]
struct CheckingModes {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "model_fk_parents.id")]
    default_parent: Option<i64>,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "not_deferrable"
    )]
    fixed_parent: Option<i64>,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "initially_immediate"
    )]
    immediate_parent: Option<i64>,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "initially_deferred"
    )]
    deferred_parent: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(
    table = "model_fk_entries",
    inheritance = "single",
    discriminator = "kind"
)]
struct Entry {
    #[sqlmodel(primary_key)]
    id: i64,
    kind: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "Entry", discriminator_value = "linked")]
struct LinkedEntry {
    #[sqlmodel(primary_key)]
    id: i64,
    kind: String,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "initially_deferred",
        on_delete = "CASCADE"
    )]
    parent_id: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(
    table = "model_shared_fks",
    inheritance = "single",
    discriminator = "kind"
)]
struct SharedEntry {
    #[sqlmodel(primary_key)]
    id: i64,
    kind: String,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "initially_deferred"
    )]
    parent_id: Option<i64>,
    #[sqlmodel(foreign_key = "model_fk_parents.id")]
    fixed_parent: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "SharedEntry", discriminator_value = "fixed")]
struct ResetSharedPolicy {
    id: i64,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "not_deferrable"
    )]
    parent_id: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "SharedEntry", discriminator_value = "deferred")]
struct DeferSharedPolicy {
    id: i64,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "initially_deferred"
    )]
    fixed_parent: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "SharedEntry", discriminator_value = "inherited")]
struct InheritSharedPolicy {
    id: i64,
    #[sqlmodel(foreign_key = "model_fk_parents.id")]
    parent_id: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "SharedEntry", discriminator_value = "unchanged")]
struct KeepSharedPolicy {
    id: i64,
    #[sqlmodel(
        foreign_key = "model_fk_parents.id",
        foreign_key_deferrability = "initially_deferred"
    )]
    parent_id: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_group_parents")]
struct GroupParent {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_group_children")]
struct GroupChildBefore {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(
        column = "account_no",
        foreign_key = "model_group_parents.id",
        foreign_key_group = "fk_group_children_parent",
        on_delete = "CASCADE",
        on_update = "CASCADE",
        foreign_key_deferrability = "initially_deferred"
    )]
    parent_number: Option<i64>,
    #[sqlmodel(
        foreign_key = "model_group_parents.tenant",
        foreign_key_group = "fk_group_children_parent",
        on_delete = "CASCADE",
        on_update = "CASCADE",
        foreign_key_deferrability = "initially_deferred"
    )]
    parent_tenant: Option<i64>,
    #[sqlmodel(foreign_key = "model_fk_parents.id")]
    independent_parent: i64,
    #[sqlmodel(default = "'before'")]
    memo: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_group_children")]
struct GroupChildAfter {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(
        column = "account_no",
        foreign_key = "model_group_parents.id",
        foreign_key_group = "fk_group_children_parent",
        on_delete = "CASCADE",
        on_update = "CASCADE",
        foreign_key_deferrability = "initially_deferred"
    )]
    parent_number: Option<i64>,
    #[sqlmodel(
        foreign_key = "model_group_parents.tenant",
        foreign_key_group = "fk_group_children_parent",
        on_delete = "CASCADE",
        on_update = "CASCADE",
        foreign_key_deferrability = "initially_deferred"
    )]
    parent_tenant: Option<i64>,
    #[sqlmodel(foreign_key = "model_fk_parents.id")]
    independent_parent: i64,
    #[sqlmodel(default = "'after'")]
    memo: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_group_nodes")]
struct GroupNode {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(
        foreign_key = "model_group_nodes.tenant",
        foreign_key_group = "fk_group_nodes_parent"
    )]
    parent_tenant: Option<i64>,
    #[sqlmodel(
        foreign_key = "model_group_nodes.id",
        foreign_key_group = "fk_group_nodes_parent"
    )]
    parent_id: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "model_group_dirty_children")]
struct GroupDirtyChild {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(
        column = "account_no",
        foreign_key = "model_group_parents.id",
        foreign_key_group = "fk_group_dirty_parent"
    )]
    parent_number: i64,
    #[sqlmodel(
        foreign_key = "model_group_parents.tenant",
        foreign_key_group = "fk_group_dirty_parent"
    )]
    parent_tenant: i64,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.model_group_scoped_nodes")]
struct ScopedGroupNode {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(
        foreign_key = "model_group_scoped_nodes.tenant",
        foreign_key_group = "fk_scoped_group_parent"
    )]
    parent_tenant: Option<i64>,
    #[sqlmodel(
        foreign_key = "model_group_scoped_nodes.id",
        foreign_key_group = "fk_scoped_group_parent"
    )]
    parent_id: Option<i64>,
}

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        Outcome::Err(error) => panic!("unexpected error: {error}"),
        Outcome::Cancelled(reason) => panic!("cancelled: {reason:?}"),
        Outcome::Panicked(payload) => panic!("panicked: {payload:?}"),
    }
}

async fn child_before_parent(cx: &Cx, conn: &SqliteConnection, id: i64) {
    let tx = ok(conn.begin(cx).await);
    ok(tx
        .execute(
            cx,
            "INSERT INTO model_fk_children (id, parent_id) VALUES (?1, ?1)",
            &[Value::BigInt(id)],
        )
        .await);
    ok(tx
        .execute(
            cx,
            "INSERT INTO model_fk_parents VALUES (?1)",
            &[Value::BigInt(id)],
        )
        .await);
    ok(tx.commit(cx).await);
}

async fn current_child(cx: &Cx, conn: &SqliteConnection) -> DatabaseSchema {
    let mut schema = DatabaseSchema::new(Dialect::Sqlite);
    let table = ok(Introspector::new(Dialect::Sqlite)
        .table_info(cx, conn, "model_fk_children")
        .await);
    schema.tables.insert(table.name.clone(), table);
    schema
}

#[test]
fn model_timing_matches_direct_ddl_and_survives_model_migration_and_rollback() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys=ON").unwrap();
        let parent = create_table::<Parent>().build();
        let child = create_table::<ChildBefore>().build();
        ok(create_all(&cx, &conn, &[&parent, &child]).await);
        child_before_parent(&cx, &conn, 1).await;

        let before = expected_schema::<ChildBefore>(Dialect::Sqlite);
        let after = expected_schema::<ChildAfter>(Dialect::Sqlite);
        let actual = current_child(&cx, &conn).await;
        assert!(sqlmodel_schema::diff::schema_diff(&actual, &before).is_empty());
        let diff = sqlmodel_schema::diff::schema_diff(&actual, &after);
        assert_eq!(diff.operations.len(), 1, "{:#?}", diff.operations);
        let generator = generator_for_dialect(Dialect::Sqlite);
        let runner = MigrationRunner::new(vec![Migration::from_operations(
            &diff.operations,
            &*generator,
            "change a model default without changing FK timing",
        )]);
        ok(runner.migrate(&cx, &conn).await);
        child_before_parent(&cx, &conn, 2).await;
        assert!(
            sqlmodel_schema::diff::schema_diff(&current_child(&cx, &conn).await, &after).is_empty()
        );
        assert!(ok(runner.rollback(&cx, &conn).await).is_some());
        child_before_parent(&cx, &conn, 3).await;
        assert!(
            sqlmodel_schema::diff::schema_diff(&current_child(&cx, &conn).await, &before)
                .is_empty()
        );
        let rows = ok(conn
            .query(&cx, "SELECT memo FROM model_fk_children ORDER BY id", &[])
            .await);
        assert_eq!(
            rows.iter()
                .map(|row| row.get_as::<String>(0).unwrap())
                .collect::<Vec<_>>(),
            ["before", "after", "before"]
        );
    });
}

async fn current_group_child(cx: &Cx, conn: &SqliteConnection) -> DatabaseSchema {
    let table = ok(Introspector::new(Dialect::Sqlite)
        .table_info(cx, conn, "model_group_children")
        .await);
    let grouped: Vec<_> = table
        .foreign_keys
        .iter()
        .filter(|key| key.name.as_deref() == Some("fk_group_children_parent"))
        .collect();
    assert_eq!(table.foreign_keys.len(), 3, "{:#?}", table.foreign_keys);
    assert_eq!(grouped.len(), 2, "{:#?}", table.foreign_keys);
    assert_eq!(
        grouped
            .iter()
            .map(|key| key.column.as_str())
            .collect::<Vec<_>>(),
        ["account_no", "parent_tenant"]
    );
    assert_eq!(
        grouped
            .iter()
            .map(|key| key.foreign_column.as_str())
            .collect::<Vec<_>>(),
        ["id", "tenant"]
    );
    for key in grouped {
        assert_eq!(key.foreign_table, "model_group_parents");
        assert_eq!(key.on_delete.as_deref(), Some("CASCADE"));
        assert_eq!(key.on_update.as_deref(), Some("CASCADE"));
        assert_eq!(
            key.deferrability,
            ForeignKeyDeferrability::InitiallyDeferred
        );
    }
    let scalar = table
        .foreign_keys
        .iter()
        .find(|key| key.column == "independent_parent")
        .unwrap();
    assert_eq!(scalar.foreign_table, "model_fk_parents");
    assert_eq!(scalar.foreign_column, "id");
    assert_eq!(scalar.deferrability, ForeignKeyDeferrability::NotDeferrable);
    let mut schema = DatabaseSchema::new(Dialect::Sqlite);
    schema.tables.insert(table.name.clone(), table);
    schema
}

async fn group_child_before_parent(
    cx: &Cx,
    conn: &SqliteConnection,
    child: i64,
    tenant: i64,
    parent: i64,
) {
    let tx = ok(conn.begin(cx).await);
    ok(tx.execute(
        cx,
        "INSERT INTO model_group_children (id, account_no, parent_tenant, independent_parent) VALUES (?1, ?2, ?3, 5)",
        &[Value::BigInt(child), Value::BigInt(parent), Value::BigInt(tenant)],
    ).await);
    ok(tx
        .execute(
            cx,
            "INSERT INTO model_group_parents (tenant, id) VALUES (?1, ?2)",
            &[Value::BigInt(tenant), Value::BigInt(parent)],
        )
        .await);
    ok(tx.commit(cx).await);
}

async fn group_child_snapshot(cx: &Cx, conn: &SqliteConnection) -> Vec<(i64, i64, i64, String)> {
    ok(conn.query(
        cx,
        "SELECT id, COALESCE(account_no, -1), COALESCE(parent_tenant, -1), memo FROM model_group_children ORDER BY id",
        &[],
    ).await)
        .iter()
        .map(|row| (
            row.get_as::<i64>(0).unwrap(),
            row.get_as::<i64>(1).unwrap(),
            row.get_as::<i64>(2).unwrap(),
            row.get_as::<String>(3).unwrap(),
        ))
        .collect()
}

#[test]
fn named_composite_model_foreign_keys_enforce_complete_tuples_and_survive_rebuilds() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys=ON").unwrap();
        let scalar_parent = create_table::<Parent>().build();
        let tuple_parent = create_table::<GroupParent>().build();
        let child = create_table::<GroupChildBefore>().build();
        assert_eq!(child.matches("REFERENCES").count(), 2, "{child}");
        assert!(child.contains("CONSTRAINT \"fk_group_children_parent\""), "{child}");
        assert!(child.contains("FOREIGN KEY (\"account_no\", \"parent_tenant\")"), "{child}");
        ok(create_all(&cx, &conn, &[&scalar_parent, &tuple_parent, &child]).await);
        conn.execute_raw(
            "INSERT INTO model_fk_parents VALUES (5); \
             INSERT INTO model_group_parents (tenant, id) VALUES (1, 11), (2, 22); \
             INSERT INTO model_group_children (id, account_no, parent_tenant, independent_parent) \
             VALUES (1, 11, 1, 5), (2, 22, 2, 5), (3, 11, NULL, 5)",
        ).unwrap();
        // Both scalar components exist, but this cross-tenant pair does not.
        assert!(matches!(conn.execute(
            &cx,
            "INSERT INTO model_group_children (id, account_no, parent_tenant, independent_parent) VALUES (90, 11, 2, 5)",
            &[],
        ).await, Outcome::Err(_)));
        // The independent scalar foreign key remains independently enforced.
        assert!(matches!(conn.execute(
            &cx,
            "INSERT INTO model_group_children (id, account_no, parent_tenant, independent_parent) VALUES (91, 11, 1, 999)",
            &[],
        ).await, Outcome::Err(_)));
        group_child_before_parent(&cx, &conn, 4, 4, 44).await;
        ok(conn.execute(
            &cx,
            "UPDATE model_group_parents SET tenant = 3, id = 33 WHERE tenant = 1 AND id = 11",
            &[],
        ).await);
        ok(conn.execute(
            &cx,
            "DELETE FROM model_group_parents WHERE tenant = 2 AND id = 22",
            &[],
        ).await);
        let original = vec![
            (1, 33, 3, "before".to_owned()),
            (3, 11, -1, "before".to_owned()),
            (4, 44, 4, "before".to_owned()),
        ];
        assert_eq!(group_child_snapshot(&cx, &conn).await, original);

        let before = expected_schema::<GroupChildBefore>(Dialect::Sqlite);
        let after = expected_schema::<GroupChildAfter>(Dialect::Sqlite);
        let actual = current_group_child(&cx, &conn).await;
        assert!(sqlmodel_schema::diff::schema_diff(&actual, &before).is_empty());
        let diff = sqlmodel_schema::diff::schema_diff(&actual, &after);
        assert_eq!(diff.operations.len(), 1, "{:#?}", diff.operations);
        let generator = generator_for_dialect(Dialect::Sqlite);
        let runner = MigrationRunner::new(vec![Migration::from_operations(
            &diff.operations,
            &*generator,
            "rebuild a grouped foreign key while changing only a default",
        )]);
        ok(runner.migrate(&cx, &conn).await);
        assert_eq!(group_child_snapshot(&cx, &conn).await, original);
        assert!(sqlmodel_schema::diff::schema_diff(&current_group_child(&cx, &conn).await, &after).is_empty());
        group_child_before_parent(&cx, &conn, 5, 5, 55).await;
        let migrated = group_child_snapshot(&cx, &conn).await;
        assert_eq!(migrated.last(), Some(&(5, 55, 5, "after".to_owned())));

        assert!(ok(runner.rollback(&cx, &conn).await).is_some());
        assert_eq!(group_child_snapshot(&cx, &conn).await, migrated);
        assert!(sqlmodel_schema::diff::schema_diff(&current_group_child(&cx, &conn).await, &before).is_empty());
        group_child_before_parent(&cx, &conn, 6, 6, 66).await;
        assert_eq!(group_child_snapshot(&cx, &conn).await.last(), Some(&(6, 66, 6, "before".to_owned())));
        // Rebuilt constraints still apply their actions to the complete pair.
        ok(conn.execute(
            &cx,
            "UPDATE model_group_parents SET tenant = 7, id = 45 WHERE tenant = 4 AND id = 44",
            &[],
        ).await);
        ok(conn.execute(
            &cx,
            "DELETE FROM model_group_parents WHERE tenant = 5 AND id = 55",
            &[],
        ).await);
        assert_eq!(group_child_snapshot(&cx, &conn).await, vec![
            (1, 33, 3, "before".to_owned()),
            (3, 11, -1, "before".to_owned()),
            (4, 45, 7, "before".to_owned()),
            (6, 66, 6, "before".to_owned()),
        ]);
        assert!(ok(conn.query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
    });
}

#[test]
fn session_orders_complete_self_references_without_false_scalar_cycles() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys=ON").unwrap();
        let ddl = create_table::<GroupNode>().build();
        ok(create_all(&cx, &conn, &[&ddl]).await);
        let root = GroupNode { tenant: 1, id: 1, parent_tenant: None, parent_id: None };
        let middle = GroupNode { tenant: 1, id: 2, parent_tenant: Some(1), parent_id: Some(1) };
        let leaf = GroupNode { tenant: 2, id: 1, parent_tenant: Some(1), parent_id: Some(2) };
        let partial = GroupNode { tenant: 2, id: 2, parent_tenant: Some(99), parent_id: None };
        let mut session = sqlmodel_session::Session::new(conn);
        session.add(&leaf);
        session.add(&partial);
        session.add(&middle);
        session.add(&root);
        ok(session.commit(&cx).await);
        let snapshot_sql = "SELECT tenant, id, COALESCE(parent_tenant, -1), COALESCE(parent_id, -1) FROM model_group_nodes ORDER BY tenant, id";
        let snapshot = |rows: Vec<Row>| rows.iter().map(|row| (
            row.get_as::<i64>(0).unwrap(),
            row.get_as::<i64>(1).unwrap(),
            row.get_as::<i64>(2).unwrap(),
            row.get_as::<i64>(3).unwrap(),
        )).collect::<Vec<_>>();
        let original = vec![(1, 1, -1, -1), (1, 2, 1, 1), (2, 1, 1, 2), (2, 2, 99, -1)];
        assert_eq!(snapshot(ok(session.connection().query(&cx, snapshot_sql, &[]).await)), original);

        // An immediate constraint requires leaf-before-root deletion regardless
        // of the order in which application code queues the objects.
        session.delete(&root);
        session.delete(&middle);
        session.delete(&leaf);
        ok(session.flush(&cx).await);
        assert_eq!(snapshot(ok(session.connection().query(&cx, snapshot_sql, &[]).await)), [(2, 2, 99, -1)]);
        ok(session.rollback(&cx).await);
        assert_eq!(snapshot(ok(session.connection().query(&cx, snapshot_sql, &[]).await)), original);
    });
}

#[test]
fn session_resolves_grouped_self_references_in_the_owning_sqlite_namespace() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "PRAGMA foreign_keys=ON; \
             CREATE TABLE main.model_group_scoped_nodes ( \
               tenant INTEGER NOT NULL, id INTEGER NOT NULL, \
               parent_tenant INTEGER, parent_id INTEGER, PRIMARY KEY (tenant, id), \
               CONSTRAINT fk_scoped_group_parent FOREIGN KEY (parent_tenant, parent_id) \
               REFERENCES model_group_scoped_nodes (tenant, id) \
             ); \
             CREATE TEMP TABLE model_group_scoped_nodes ( \
               tenant INTEGER, id INTEGER, parent_tenant INTEGER, parent_id INTEGER \
             ); \
             INSERT INTO temp.model_group_scoped_nodes VALUES (9, 99, 9, 98)",
        ).unwrap();
        let parent = ScopedGroupNode { tenant: 4, id: 2, parent_tenant: None, parent_id: None };
        let child = ScopedGroupNode { tenant: 4, id: 1, parent_tenant: Some(4), parent_id: Some(2) };
        let mut session = sqlmodel_session::Session::new(conn);
        session.add(&child);
        session.add(&parent);
        ok(session.commit(&cx).await);
        let snapshot = |rows: Vec<Row>| rows.iter().map(|row| (
            row.get_as::<i64>(0).unwrap(),
            row.get_as::<i64>(1).unwrap(),
            row.get_as::<i64>(2).unwrap(),
            row.get_as::<i64>(3).unwrap(),
        )).collect::<Vec<_>>();
        assert_eq!(snapshot(ok(session.connection().query(
            &cx,
            "SELECT tenant, id, COALESCE(parent_tenant, -1), COALESCE(parent_id, -1) FROM main.model_group_scoped_nodes ORDER BY tenant, id",
            &[],
        ).await)), [(4, 1, 4, 2), (4, 2, -1, -1)]);
        assert_eq!(snapshot(ok(session.connection().query(
            &cx,
            "SELECT tenant, id, parent_tenant, parent_id FROM temp.model_group_scoped_nodes",
            &[],
        ).await)), [(9, 99, 9, 98)]);
        assert!(ok(session.connection().query(&cx, "PRAGMA main.foreign_key_check", &[]).await).is_empty());
    });
}

#[test]
fn session_dirty_composite_references_ignore_partial_matches_and_rescue_complete_moves() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys=ON").unwrap();
        let parent_ddl = create_table::<GroupParent>().build();
        let child_ddl = create_table::<GroupDirtyChild>().build();
        ok(create_all(&cx, &conn, &[&parent_ddl, &child_ddl]).await);
        let source = GroupParent { tenant: 1, id: 2 };
        let unrelated = GroupParent { tenant: 2, id: 2 };
        let mut child = GroupDirtyChild {
            id: 1,
            parent_number: 2,
            parent_tenant: 1,
            label: "original".to_owned(),
        };
        let mut session = sqlmodel_session::Session::new(conn);
        session.add(&child);
        session.add(&unrelated);
        session.add(&source);
        ok(session.commit(&cx).await);
        let child_sql =
            "SELECT account_no, parent_tenant, label FROM model_group_dirty_children WHERE id = 1";
        let child_snapshot = |rows: Vec<Row>| {
            assert_eq!(rows.len(), 1);
            (
                rows[0].get_as::<i64>(0).unwrap(),
                rows[0].get_as::<i64>(1).unwrap(),
                rows[0].get_as::<String>(2).unwrap(),
            )
        };
        let parent_sql = "SELECT tenant, id FROM model_group_parents ORDER BY tenant, id";
        let parent_snapshot = |rows: Vec<Row>| {
            rows.iter()
                .map(|row| (row.get_as::<i64>(0).unwrap(), row.get_as::<i64>(1).unwrap()))
                .collect::<Vec<_>>()
        };

        child.label = "edited".to_owned();
        session.mark_dirty(&child);
        session.delete(&unrelated);
        ok(session.flush(&cx).await);
        assert_eq!(
            child_snapshot(ok(session.connection().query(&cx, child_sql, &[]).await)),
            (2, 1, "edited".to_owned())
        );
        assert_eq!(
            parent_snapshot(ok(session.connection().query(&cx, parent_sql, &[]).await)),
            [(1, 2)]
        );
        ok(session.rollback(&cx).await);
        assert_eq!(
            child_snapshot(ok(session.connection().query(&cx, child_sql, &[]).await)),
            (2, 1, "original".to_owned())
        );
        assert_eq!(
            parent_snapshot(ok(session.connection().query(&cx, parent_sql, &[]).await)),
            [(1, 2), (2, 2)]
        );

        // The real source cannot be removed until its child moves to a newly
        // inserted destination, even though all three parent IDs are equal.
        let destination = GroupParent { tenant: 3, id: 2 };
        child.parent_tenant = 3;
        child.label = "moved".to_owned();
        session.mark_dirty(&child);
        session.add(&destination);
        session.delete(&source);
        ok(session.flush(&cx).await);
        assert_eq!(
            child_snapshot(ok(session.connection().query(&cx, child_sql, &[]).await)),
            (2, 3, "moved".to_owned())
        );
        assert_eq!(
            parent_snapshot(ok(session.connection().query(&cx, parent_sql, &[]).await)),
            [(2, 2), (3, 2)]
        );
        ok(session.rollback(&cx).await);
        assert_eq!(
            child_snapshot(ok(session.connection().query(&cx, child_sql, &[]).await)),
            (2, 1, "original".to_owned())
        );
        assert_eq!(
            parent_snapshot(ok(session.connection().query(&cx, parent_sql, &[]).await)),
            [(1, 2), (2, 2)]
        );
    });
}

#[test]
fn joined_model_migrations_preserve_complete_parent_keys_and_cascades() {
    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "joined_schema_people", inheritance = "joined")]
    struct Person {
        #[sqlmodel(primary_key)]
        tenant: i64,
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "joined_schema_staff", inherits = "Person")]
    struct StaffBefore {
        #[sqlmodel(parent)]
        person: Person,
        // Reversed declaration order must remain one ordered FK tuple.
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(primary_key)]
        tenant: i64,
        #[sqlmodel(foreign_key = "model_fk_parents.id")]
        reviewer: Option<i64>,
        #[sqlmodel(default = "'before'")]
        memo: String,
    }

    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "joined_schema_staff", inherits = "Person")]
    struct StaffAfter {
        #[sqlmodel(parent)]
        person: Person,
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(primary_key)]
        tenant: i64,
        #[sqlmodel(foreign_key = "model_fk_parents.id")]
        reviewer: Option<i64>,
        #[sqlmodel(default = "'after'")]
        memo: String,
    }

    async fn staff_schema(cx: &Cx, conn: &SqliteConnection) -> DatabaseSchema {
        let mut schema = DatabaseSchema::new(Dialect::Sqlite);
        let table = ok(Introspector::new(Dialect::Sqlite)
            .table_info(cx, conn, "joined_schema_staff")
            .await);
        schema.tables.insert(table.name.clone(), table);
        schema
    }

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys=ON").unwrap();
        for statement in SchemaBuilder::new()
            .create_table::<Parent>()
            .create_table::<Person>()
            .create_table::<StaffBefore>()
            .build()
        {
            ok(conn.execute(&cx, &statement, &[]).await);
        }
        ok(conn.execute(&cx,
            "INSERT INTO joined_schema_people (tenant, id, name) VALUES (1, 10, 'one'), (2, 10, 'two'), (2, 20, 'three')",
            &[]).await);
        ok(conn.execute(&cx,
            "INSERT INTO joined_schema_staff (tenant, id) VALUES (1, 10), (2, 10)", &[]).await);

        let before = expected_schema::<StaffBefore>(Dialect::Sqlite);
        let after = expected_schema::<StaffAfter>(Dialect::Sqlite);
        let actual = staff_schema(&cx, &conn).await;
        let unchanged = sqlmodel_schema::diff::schema_diff(&actual, &before);
        assert!(unchanged.is_empty(), "{:#?}", unchanged.operations);
        let diff = sqlmodel_schema::diff::schema_diff(&actual, &after);
        assert!(matches!(diff.operations.as_slice(),
            [sqlmodel_schema::diff::SchemaOperation::AlterColumnDefault { .. }]),
            "{:#?}", diff.operations);
        let generator = generator_for_dialect(Dialect::Sqlite);
        let runner = MigrationRunner::new(vec![Migration::from_operations(
            &diff.operations, &*generator, "retain joined parent references while changing a default",
        )]);
        ok(runner.migrate(&cx, &conn).await);
        assert!(sqlmodel_schema::diff::schema_diff(&staff_schema(&cx, &conn).await, &after).is_empty());

        // Both components exist individually, but never as this parent tuple.
        assert!(matches!(conn.execute(&cx,
            "INSERT INTO joined_schema_staff (tenant, id) VALUES (1, 20)", &[]).await,
            Outcome::Err(_)));
        ok(conn.execute(&cx,
            "INSERT INTO joined_schema_staff (tenant, id) VALUES (2, 20)", &[]).await);
        assert_eq!(ok(conn.query(&cx,
            "SELECT memo FROM joined_schema_staff WHERE tenant=2 AND id=20", &[]).await)[0]
            .get_as::<String>(0).unwrap(), "after");

        assert!(ok(runner.rollback(&cx, &conn).await).is_some());
        assert!(sqlmodel_schema::diff::schema_diff(&staff_schema(&cx, &conn).await, &before).is_empty());
        assert!(matches!(conn.execute(&cx,
            "INSERT INTO joined_schema_staff (tenant, id) VALUES (1, 20)", &[]).await,
            Outcome::Err(_)));
        // The independent scalar constraint also survives both rebuilds.
        assert!(matches!(conn.execute(&cx,
            "UPDATE joined_schema_staff SET reviewer=999 WHERE tenant=2 AND id=10", &[]).await,
            Outcome::Err(_)));
        ok(conn.execute(&cx,
            "DELETE FROM joined_schema_people WHERE tenant=1 AND id=10", &[]).await);
        let survivors = ok(conn.query(&cx,
            "SELECT tenant, id, memo FROM joined_schema_staff ORDER BY id", &[]).await);
        assert_eq!(survivors.len(), 2);
        assert_eq!(survivors[0].get_as::<i64>(0).unwrap(), 2);
        assert_eq!(survivors[0].get_as::<i64>(1).unwrap(), 10);
        assert_eq!(survivors[0].get_as::<String>(2).unwrap(), "before");
        assert_eq!(survivors[1].get_as::<i64>(0).unwrap(), 2);
        assert_eq!(survivors[1].get_as::<i64>(1).unwrap(), 20);
        assert_eq!(survivors[1].get_as::<String>(2).unwrap(), "after");
        assert!(ok(conn.query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
    });
}

#[test]
fn every_declared_timing_mode_round_trips_through_model_sqlite_schema() {
    use ForeignKeyDeferrability::{InitiallyDeferred, InitiallyImmediate, NotDeferrable};
    let expected_modes = [
        NotDeferrable,
        NotDeferrable,
        InitiallyImmediate,
        InitiallyDeferred,
    ];
    for dialect in [Dialect::Sqlite, Dialect::Postgres] {
        let expected = table_schema_from_model::<CheckingModes>(dialect);
        assert_eq!(
            expected
                .foreign_keys
                .iter()
                .map(|fk| fk.deferrability)
                .collect::<Vec<_>>(),
            expected_modes
        );
        let sql = create_table::<CheckingModes>().dialect(dialect).build();
        assert!(sql.contains("DEFERRABLE INITIALLY IMMEDIATE"));
        assert!(sql.contains("DEFERRABLE INITIALLY DEFERRED"));
        assert!(
            !sql.contains("NOT DEFERRABLE"),
            "the default needs no unsupported MySQL clause"
        );
    }
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let parent = create_table::<Parent>().build();
        let modes = create_table::<CheckingModes>().build();
        ok(create_all(&cx, &conn, &[&parent, &modes]).await);
        let actual = ok(Introspector::new(Dialect::Sqlite)
            .table_info(&cx, &conn, "model_fk_modes")
            .await);
        let expected = expected_schema::<CheckingModes>(Dialect::Sqlite);
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(actual.name.clone(), actual);
        assert!(sqlmodel_schema::diff::schema_diff(&current, &expected).is_empty());
    });
}

#[test]
fn unsupported_model_timing_refuses_the_complete_create_all_batch() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let unsupported = create_table::<CheckingModes>()
            .dialect(Dialect::Mysql)
            .build();
        assert_eq!(
            unsupported,
            "SELECT __sqlmodel_unsupported_foreign_key_deferrability__()"
        );
        let generated = SchemaBuilder::new()
            .dialect(Dialect::Mysql)
            .raw("DROP TABLE existing_data")
            .create_table::<CheckingModes>()
            .raw("CREATE TABLE must_not_exist (id INTEGER)")
            .build();
        assert_eq!(generated, [unsupported.clone()]);
        assert_eq!(
            SchemaBuilder::new()
                .dialect(Dialect::Mysql)
                .create_table::<Entry>()
                .create_table::<LinkedEntry>()
                .build(),
            [unsupported.clone()]
        );
        assert_eq!(
            create_table::<LinkedEntry>()
                .dialect(Dialect::Mysql)
                .build(),
            unsupported
        );
        let result = create_all(
            &cx,
            &conn,
            &["CREATE TABLE must_not_exist (id INTEGER)", &unsupported],
        )
        .await;
        assert!(
            matches!(result, Outcome::Err(error) if error.to_string().contains("checking policy"))
        );
        assert!(
            ok(conn
                .query(
                    &cx,
                    "SELECT name FROM sqlite_master WHERE name = 'must_not_exist'",
                    &[]
                )
                .await)
            .is_empty()
        );
        assert!(
            !create_table::<Parent>()
                .dialect(Dialect::Mysql)
                .build()
                .contains("unsupported")
        );
    });
}

#[test]
fn inherited_scalar_foreign_keys_keep_timing_when_added_to_the_parent_table() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys=ON").unwrap();
        let statements = SchemaBuilder::new()
            .create_table::<Parent>()
            .create_table::<Entry>()
            .create_table::<LinkedEntry>()
            .build();
        let borrowed: Vec<_> = statements.iter().map(String::as_str).collect();
        ok(create_all(&cx, &conn, &borrowed).await);
        let tx = ok(conn.begin(&cx).await);
        ok(tx
            .execute(
                &cx,
                "INSERT INTO model_fk_entries (id, kind, parent_id) VALUES (1, 'linked', 1)",
                &[],
            )
            .await);
        ok(tx
            .execute(&cx, "INSERT INTO model_fk_parents VALUES (1)", &[])
            .await);
        ok(tx.commit(&cx).await);
        let table = ok(Introspector::new(Dialect::Sqlite)
            .table_info(&cx, &conn, "model_fk_entries")
            .await);
        assert_eq!(table.foreign_keys.len(), 1);
        assert_eq!(
            table.foreign_keys[0].deferrability,
            ForeignKeyDeferrability::InitiallyDeferred
        );
        assert_eq!(table.foreign_keys[0].on_delete.as_deref(), Some("CASCADE"));
        ok(conn
            .execute(&cx, "DELETE FROM model_fk_parents WHERE id = 1", &[])
            .await);
        assert!(
            ok(conn
                .query(&cx, "SELECT id FROM model_fk_entries", &[])
                .await)
            .is_empty()
        );
    });
}

#[test]
fn contradictory_inherited_policy_refuses_creation_and_migration_before_earlier_sql() {
    let refusal = "SELECT __sqlmodel_unsupported_inherited_foreign_key_deferrability__()";
    assert_eq!(create_table::<ResetSharedPolicy>().build(), refusal);
    assert_eq!(create_table::<DeferSharedPolicy>().build(), refusal);
    assert_eq!(
        SchemaBuilder::new()
            .raw("DROP TABLE protected")
            .create_table::<ResetSharedPolicy>()
            .build(),
        [refusal]
    );
    assert!(
        SchemaBuilder::new()
            .create_table::<InheritSharedPolicy>()
            .build()
            .is_empty()
    );
    assert!(
        SchemaBuilder::new()
            .create_table::<KeepSharedPolicy>()
            .build()
            .is_empty()
    );
    assert_eq!(
        InheritSharedPolicy::fields()
            .iter()
            .find(|field| field.column_name == "parent_id")
            .unwrap()
            .foreign_key_deferrability,
        None
    );
    assert_eq!(
        ResetSharedPolicy::fields()
            .iter()
            .find(|field| field.column_name == "parent_id")
            .unwrap()
            .foreign_key_deferrability,
        Some(ForeignKeyDeferrability::NotDeferrable)
    );
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let result = create_all(&cx, &conn, &["CREATE TABLE must_not_exist (id INTEGER)", refusal]).await;
        assert!(matches!(result, Outcome::Err(error) if error.to_string().contains("inheritance mapping")));
        assert!(ok(conn.query(&cx, "SELECT name FROM sqlite_master WHERE name = 'must_not_exist'", &[]).await).is_empty());
        conn.execute_raw("CREATE TABLE protected (id INTEGER); INSERT INTO protected VALUES (1)").unwrap();
        let runner = MigrationRunner::new(vec![Migration::new("inherited_policy", "refuse ignored inherited timing",
            format!("DELETE FROM protected; {refusal}"), "SELECT 1")]);
        let result = runner.migrate(&cx, &conn).await;
        assert!(matches!(result, Outcome::Err(error) if error.to_string().contains("inheritance mapping")));
        assert_eq!(ok(conn.query(&cx, "SELECT id FROM protected", &[]).await).len(), 1);
    });
}
