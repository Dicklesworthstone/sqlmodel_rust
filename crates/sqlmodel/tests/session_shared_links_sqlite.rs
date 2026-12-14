#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "tenant_labels")]
struct TenantLabel {
    #[sqlmodel(primary_key)]
    tenant: String,
    #[sqlmodel(primary_key)]
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "tenant_projects")]
struct TenantProject {
    #[sqlmodel(primary_key)]
    tenant: String,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "TenantLabel", many_to_many,
        local_keys = ["id", "tenant"], remote_keys = ["tenant", "code"],
        link_table(table = "main.project_labels", local_columns = ["project_id", "TENANT"], remote_columns = ["tenant", "label_code"])
    ))]
    labels: RelatedMany<TenantLabel>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "tenant_project_bases", inheritance = "joined")]
struct TenantProjectBase {
    #[sqlmodel(primary_key)]
    tenant: String,
    #[sqlmodel(primary_key)]
    id: i64,
    title: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "tenant_projects", inherits = "TenantProjectBase")]
struct JoinedTenantProject {
    #[sqlmodel(parent)]
    base: TenantProjectBase,
    #[sqlmodel(primary_key)]
    tenant: String,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "TenantLabel", many_to_many,
        local_keys = ["id", "tenant"], remote_keys = ["tenant", "code"],
        link_table(table = "main.project_labels", local_columns = ["project_id", "TENANT"], remote_columns = ["tenant", "label_code"])
    ))]
    labels: RelatedMany<TenantLabel>,
}

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        other => panic!("operation failed: {:?}", other.map(|_| ())),
    }
}

fn project(tenant: &str) -> TenantProject {
    TenantProject {
        tenant: tenant.into(),
        id: 41,
        labels: RelatedMany::default(),
    }
}

fn label(tenant: &str) -> TenantLabel {
    TenantLabel {
        tenant: tenant.into(),
        code: "Blue".into(),
    }
}

async fn connection(cx: &Cx) -> SqliteConnection {
    let conn = SqliteConnection::open_memory().unwrap();
    // The BINARY primary-key indexes deliberately permit physical identities
    // that the referenced columns' native NOCASE equality cannot distinguish.
    // No foreign keys: membership proofs must detect corruption themselves.
    for sql in [
        "CREATE TABLE tenant_projects(tenant TEXT COLLATE NOCASE, id INTEGER, PRIMARY KEY(tenant COLLATE BINARY, id))",
        "CREATE TABLE tenant_labels(tenant TEXT COLLATE NOCASE, code TEXT COLLATE NOCASE, PRIMARY KEY(tenant COLLATE BINARY, code COLLATE BINARY))",
        "CREATE TABLE project_labels(tenant TEXT COLLATE BINARY, project_id INTEGER, label_code TEXT COLLATE BINARY, PRIMARY KEY(tenant, project_id, label_code))",
        "CREATE TABLE association_writes(value INTEGER)",
        "CREATE TRIGGER record_link AFTER INSERT ON project_labels BEGIN INSERT INTO association_writes VALUES (1); END",
    ] {
        ok(conn.execute(cx, sql, &[]).await);
    }
    conn
}

async fn count(cx: &Cx, session: &Session<SqliteConnection>, table: &str) -> i64 {
    ok(session
        .connection()
        .query_one(cx, &format!("SELECT COUNT(*) FROM {table}"), &[])
        .await)
    .unwrap()
    .get_as(0)
    .unwrap()
}

#[test]
fn shared_composite_membership_preserves_native_equality_scope_and_savepoint_intent() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let mut session = Session::new(connection(&cx).await);
            let owner = session.add(&project("Acme"));
            let target = session.add(&label("aCME"));
            let other_owner = session.add(&project("Beta"));
            let other_target = session.add(&label("bETA"));
            for (owner, target) in [(&owner, &target), (&other_owner, &other_target)] {
                session
                    .link_tracked::<TenantProject, TenantLabel>(owner, "labels", target)
                    .unwrap();
            }
            ok(session.commit(&cx).await);
            assert_eq!(count(&cx, &session, "project_labels").await, 2);
            let row = ok(session
                .connection()
                .query_one(
                    &cx,
                    "SELECT tenant, project_id, label_code FROM project_labels WHERE tenant='Acme'",
                    &[],
                )
                .await)
            .unwrap();
            assert_eq!(row.get_as::<String>(0).unwrap(), "Acme");
            assert_eq!(row.get_as::<i64>(1).unwrap(), 41);
            assert_eq!(row.get_as::<String>(2).unwrap(), "Blue");

            // The owner supplies one stored value for the shared physical
            // column. Normalized link spellings still resolve through BOTH
            // endpoint domains, and replay must not create another membership.
            ok(session
                .connection()
                .execute(
                    &cx,
                    "UPDATE project_labels SET tenant='acme', label_code='blue' WHERE tenant='Acme'",
                    &[],
                )
                .await);
            session
                .link_tracked::<TenantProject, TenantLabel>(&owner, "labels", &target)
                .unwrap();
            ok(session.commit(&cx).await);
            assert_eq!(count(&cx, &session, "association_writes").await, 2);

            session
                .unlink_tracked::<TenantProject, TenantLabel>(&owner, "labels", &target)
                .unwrap();
            ok(session.savepoint(&cx, "shared_membership").await);
            for _ in 0..2 {
                ok(session.flush(&cx).await);
                assert_eq!(count(&cx, &session, "project_labels").await, 1);
                ok(session.rollback_to(&cx, "shared_membership").await);
                assert_eq!(count(&cx, &session, "project_labels").await, 2);
            }
            ok(session.commit(&cx).await);
            let rows = ok(session
                .connection()
                .query(&cx, "SELECT tenant FROM project_labels", &[])
                .await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_as::<String>(0).unwrap(), "Beta");
            assert!(session.tracked::<TenantProject>(&owner).is_some());
            assert!(session.tracked::<TenantLabel>(&target).is_some());
        });
}

#[test]
fn shared_column_mismatch_refuses_new_links_and_absent_unlink_is_idempotent() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let mut session = Session::new(connection(&cx).await);
            let owner = session.add(&project("Acme"));
            let target = session.add(&label("aCME"));
            let foreign = session.add(&label("Other"));
            ok(session.commit(&cx).await);
            for unlink in [false, true] {
                if unlink {
                    session
                        .unlink_tracked::<TenantProject, TenantLabel>(&owner, "labels", &foreign)
                        .unwrap();
                } else {
                    session
                        .link_tracked::<TenantProject, TenantLabel>(&owner, "labels", &foreign)
                        .unwrap();
                }
                let outcome = session.flush(&cx).await;
                if unlink {
                    // Candidate-value agreement constrains new links. An
                    // absent membership is still a valid unlink, independently
                    // of the endpoints' own tenant spellings.
                    ok(outcome);
                } else {
                    assert!(matches!(outcome,
                        Outcome::Err(Error::Custom(message)) if message.contains("did not uniquely connect")));
                }
                assert_eq!(count(&cx, &session, "project_labels").await, 0);
                assert_eq!(count(&cx, &session, "association_writes").await, 0);
                if unlink {
                    ok(session.commit(&cx).await);
                } else {
                    assert!(matches!(session.commit(&cx).await,
                        Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
                    ok(session.rollback(&cx).await);
                }
            }
            session
                .link_tracked::<TenantProject, TenantLabel>(&owner, "labels", &target)
                .unwrap();
            ok(session.commit(&cx).await);
            assert_eq!(count(&cx, &session, "project_labels").await, 1);
        });
}

#[test]
fn shared_column_membership_rejects_ambiguous_native_endpoint_identities() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            for ambiguous_owner in [false, true] {
                let mut session = Session::new(connection(&cx).await);
                let owner = session.add(&project("Acme"));
                let target = session.add(&label("aCME"));
                session
                    .link_tracked::<TenantProject, TenantLabel>(&owner, "labels", &target)
                    .unwrap();
                ok(session.commit(&cx).await);
                let duplicate = if ambiguous_owner {
                    "INSERT INTO tenant_projects VALUES ('ACME', 41)"
                } else {
                    "INSERT INTO tenant_labels VALUES ('ACME', 'Blue')"
                };
                ok(session.connection().execute(&cx, duplicate, &[]).await);
                session
                    .unlink_tracked::<TenantProject, TenantLabel>(&owner, "labels", &target)
                    .unwrap();
                assert!(matches!(session.flush(&cx).await,
                    Outcome::Err(Error::Custom(message)) if message.contains("more than one association or endpoint")));
                assert_eq!(count(&cx, &session, "project_labels").await, 1);
                ok(session.rollback(&cx).await);
            }
        });
}

#[test]
fn shared_unlink_delete_retains_both_captured_tuples_and_detects_late_restoration() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            for (delete_owner, delete_target) in [(true, false), (false, true), (true, true)] {
                for restore in [false, true] {
                    let mut session = Session::new(connection(&cx).await);
                    let owner = session.add(&project("Acme"));
                    let target = session.add(&label("aCME"));
                    session
                        .link_tracked::<TenantProject, TenantLabel>(&owner, "labels", &target)
                        .unwrap();
                    ok(session.commit(&cx).await);
                    ok(session
                        .connection()
                        .execute(
                            &cx,
                            "UPDATE project_labels SET tenant='aCmE', label_code='blue'",
                            &[],
                        )
                        .await);
                    if restore {
                        let table = if delete_target {
                            "tenant_labels"
                        } else {
                            "tenant_projects"
                        };
                        ok(session.connection().execute(&cx, &format!(
                            "CREATE TRIGGER restore_link AFTER DELETE ON {table} BEGIN INSERT INTO project_labels VALUES ('acME', 41, 'BLUE'); END"
                        ), &[]).await);
                    }
                    session
                        .unlink_tracked::<TenantProject, TenantLabel>(&owner, "labels", &target)
                        .unwrap();
                    if delete_owner {
                        session.delete_tracked(&owner);
                    }
                    if delete_target {
                        session.delete_tracked(&target);
                    }
                    let outcome = session.flush(&cx).await;
                    if restore {
                        assert!(matches!(outcome,
                            Outcome::Err(Error::Custom(message)) if message.contains("was restored after its endpoint deletion")));
                        assert_eq!(count(&cx, &session, "project_labels").await, 1);
                    } else {
                        ok(outcome);
                        assert_eq!(count(&cx, &session, "project_labels").await, 0);
                    }
                    if delete_owner {
                        assert_eq!(count(&cx, &session, "tenant_projects").await, 0);
                    }
                    if delete_target {
                        assert_eq!(count(&cx, &session, "tenant_labels").await, 0);
                    }
                    ok(session.rollback(&cx).await);
                    assert_eq!(count(&cx, &session, "project_labels").await, 1);
                    assert_eq!(count(&cx, &session, "tenant_projects").await, 1);
                    assert_eq!(count(&cx, &session, "tenant_labels").await, 1);
                }
            }
        });
}

#[test]
fn shared_columns_compose_with_joined_identity_proofs_and_endpoint_deletion() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            for lose_base in [false, true] {
                let conn = connection(&cx).await;
                ok(conn.execute(&cx,
                    "CREATE TABLE tenant_project_bases(tenant TEXT COLLATE NOCASE, id INTEGER, title TEXT, PRIMARY KEY(tenant COLLATE BINARY, id))",
                    &[],
                ).await);
                if lose_base {
                    ok(conn.execute(&cx,
                        "CREATE TRIGGER lose_base AFTER INSERT ON project_labels BEGIN DELETE FROM tenant_project_bases WHERE tenant=NEW.tenant AND id=NEW.project_id; END",
                        &[],
                    ).await);
                }
                let mut session = Session::new(conn);
                let owner = session.add(&JoinedTenantProject {
                    base: TenantProjectBase { tenant: "Acme".into(), id: 41, title: "joined project".into() },
                    tenant: "Acme".into(),
                    id: 41,
                    labels: RelatedMany::default(),
                });
                let target = session.add(&label("aCME"));
                session.link_tracked::<JoinedTenantProject, TenantLabel>(&owner, "labels", &target).unwrap();
                let outcome = session.flush(&cx).await;
                if lose_base {
                    assert!(matches!(outcome,
                        Outcome::Err(Error::Custom(message)) if message.contains("complete child/base identity")));
                    assert_eq!(count(&cx, &session, "project_labels").await, 1);
                    assert_eq!(count(&cx, &session, "tenant_project_bases").await, 0);
                    ok(session.rollback(&cx).await);
                    assert_eq!(count(&cx, &session, "project_labels").await, 0);
                    assert_eq!(count(&cx, &session, "tenant_projects").await, 0);
                } else {
                    ok(outcome);
                    ok(session.commit(&cx).await);
                    session.unlink_tracked::<JoinedTenantProject, TenantLabel>(&owner, "labels", &target).unwrap();
                    session.delete_tracked(&owner);
                    ok(session.commit(&cx).await);
                    assert_eq!(count(&cx, &session, "project_labels").await, 0);
                    assert_eq!(count(&cx, &session, "tenant_projects").await, 0);
                    assert_eq!(count(&cx, &session, "tenant_project_bases").await, 0);
                    assert_eq!(count(&cx, &session, "tenant_labels").await, 1);
                }
            }
        });
}
