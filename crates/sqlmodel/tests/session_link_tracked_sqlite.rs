#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "albums")]
struct Album {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    title: String,
    #[sqlmodel(relationship(
        model = "Track",
        many_to_many,
        link_table(
            table = "main.album_tracks",
            local_column = "album",
            remote_column = "track"
        )
    ))]
    tracks: RelatedMany<Track>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "tracks")]
struct Track {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    title: String,
}

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        other => panic!("operation failed: {:?}", other.map(|_| ())),
    }
}

fn album() -> Album {
    Album {
        id: None,
        title: "Album".into(),
        tracks: RelatedMany::default(),
    }
}

fn track(title: &str) -> Track {
    Track {
        id: None,
        title: title.into(),
    }
}

async fn connection(cx: &Cx) -> SqliteConnection {
    let conn = SqliteConnection::open_memory().unwrap();
    for sql in [
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE albums(id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
        "CREATE TABLE tracks(id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
        "CREATE TABLE album_tracks(album INTEGER NOT NULL REFERENCES albums(id), track INTEGER NOT NULL REFERENCES tracks(id), PRIMARY KEY(album, track))",
    ] {
        ok(conn.execute(cx, sql, &[]).await);
    }
    conn
}

async fn track_titles(cx: &Cx, session: &Session<SqliteConnection>) -> Vec<String> {
    ok(session.connection().query(cx, "SELECT t.title FROM main.album_tracks l JOIN tracks t ON l.track=t.id JOIN albums a ON l.album=a.id ORDER BY t.title", &[]).await)
        .into_iter().map(|row| row.get_as::<String>(0).unwrap()).collect()
}

async fn stored_count(cx: &Cx, session: &Session<SqliteConnection>, table: &str) -> i64 {
    ok(session
        .connection()
        .query_one(cx, &format!("SELECT COUNT(*) FROM {table}"), &[])
        .await)
    .unwrap()
    .get_as(0)
    .unwrap()
}

#[test]
fn generated_graph_membership_survives_commit_and_link_only_autoflush() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let mut session = Session::with_config(
                connection(&cx).await,
                SessionConfig {
                    auto_flush: true,
                    ..SessionConfig::default()
                },
            );
            let first = session.add(&track("first"));
            let second = session.add(&track("second"));
            let album = session.add(&album());
            for _ in 0..2 {
                session
                    .link_tracked::<Album, Track>(&album, "tracks", &first)
                    .unwrap();
            }
            ok(session.commit(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["first"]);
            assert!(session.tracked::<Album>(&album).unwrap().id.is_some());
            assert!(session.tracked::<Track>(&first).unwrap().id.is_some());

            // The stored membership is idempotent even after the first queue was retired.
            session
                .link_tracked::<Album, Track>(&album, "tracks", &first)
                .unwrap();
            session
                .link_tracked::<Album, Track>(&album, "tracks", &second)
                .unwrap();
            assert_eq!(track_titles(&cx, &session).await, ["first"]);
            ok(session.exec(&cx, sqlmodel::select!(Track)).await);
            assert_eq!(track_titles(&cx, &session).await, ["first", "second"]);
            ok(session.rollback(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["first"]);
        });
}

#[test]
fn tracked_unlink_uses_last_intent_and_autoflush_without_deleting_endpoints() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let mut session = Session::with_config(
                connection(&cx).await,
                SessionConfig {
                    auto_flush: true,
                    ..SessionConfig::default()
                },
            );
            ok(session
                .connection()
                .execute(
                    &cx,
                    "CREATE TRIGGER reject_cancelled_intent BEFORE INSERT ON album_tracks WHEN (SELECT title FROM tracks WHERE id=NEW.track)='first' BEGIN SELECT RAISE(ABORT, 'superseded link was written'); END",
                    &[],
                )
                .await);
            let album = session.add(&album());
            let first = session.add(&track("first"));
            let second = session.add(&track("second"));
            session
                .link_tracked::<Album, Track>(&album, "tracks", &first)
                .unwrap();
            session
                .unlink_tracked::<Album, Track>(&album, "tracks", &first)
                .unwrap();
            session
                .unlink_tracked::<Album, Track>(&album, "tracks", &second)
                .unwrap();
            session
                .link_tracked::<Album, Track>(&album, "tracks", &second)
                .unwrap();
            ok(session.commit(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["second"]);
            assert!(session.tracked::<Track>(&first).unwrap().id.is_some());
            assert!(session.tracked::<Track>(&second).unwrap().id.is_some());

            // Generated insertion tokens and their current complete keys name
            // the same queue entry. The latest unlink must replace the link.
            session
                .link_tracked::<Album, Track>(&album, "tracks", &second)
                .unwrap();
            let stored_album = ObjectKey::from_model(&session.tracked::<Album>(&album).unwrap());
            let stored_second = ObjectKey::from_model(&session.tracked::<Track>(&second).unwrap());
            for _ in 0..2 {
                session
                    .unlink_tracked::<Album, Track>(&stored_album, "tracks", &stored_second)
                    .unwrap();
            }
            assert_eq!(track_titles(&cx, &session).await, ["second"]);
            let tracks = ok(session.exec(&cx, sqlmodel::select!(Track)).await);
            assert_eq!(tracks.len(), 2);
            assert!(track_titles(&cx, &session).await.is_empty());
            ok(session.rollback(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["second"]);
        });
}

#[test]
fn tracked_unlink_savepoints_restore_pending_intent_and_preserve_other_memberships() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let mut session = Session::new(connection(&cx).await);
            let album = session.add(&album());
            let first = session.add(&track("first"));
            let second = session.add(&track("second"));
            session
                .link_tracked::<Album, Track>(&album, "tracks", &first)
                .unwrap();
            session
                .link_tracked::<Album, Track>(&album, "tracks", &second)
                .unwrap();
            ok(session.commit(&cx).await);

            // A temporary table must not redirect the declared main-schema
            // association. It deliberately contains the same endpoint keys.
            let album_id = session.tracked::<Album>(&album).unwrap().id.unwrap();
            let first_id = session.tracked::<Track>(&first).unwrap().id.unwrap();
            ok(session
                .connection()
                .execute(
                    &cx,
                    "CREATE TEMP TABLE album_tracks(album INTEGER, track INTEGER)",
                    &[],
                )
                .await);
            ok(session
                .connection()
                .execute(
                    &cx,
                    "INSERT INTO temp.album_tracks VALUES (?, ?)",
                    &[Value::BigInt(album_id), Value::BigInt(first_id)],
                )
                .await);

            session
                .unlink_tracked::<Album, Track>(&album, "tracks", &first)
                .unwrap();
            ok(session.savepoint(&cx, "membership").await);
            ok(session.flush(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["second"]);
            ok(session.rollback_to(&cx, "membership").await);
            assert_eq!(track_titles(&cx, &session).await, ["first", "second"]);
            // Replayed without calling unlink again: the Session snapshot owns
            // the pending request as well as the database savepoint.
            ok(session.flush(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["second"]);
            ok(session.release(&cx, "membership").await);
            ok(session.commit(&cx).await);

            // Repeating an already-satisfied unlink is idempotent.
            session
                .unlink_tracked::<Album, Track>(&album, "tracks", &first)
                .unwrap();
            ok(session.commit(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["second"]);
            let untouched = ok(session
                .connection()
                .query(&cx, "SELECT album, track FROM temp.album_tracks", &[])
                .await);
            assert_eq!(untouched.len(), 1);
            assert_eq!(untouched[0].get_as::<i64>(0).unwrap(), album_id);
            assert_eq!(untouched[0].get_as::<i64>(1).unwrap(), first_id);
            assert_eq!(
                ok(session.exec(&cx, sqlmodel::select!(Track)).await).len(),
                2
            );
        });
}

#[test]
fn tracked_unlink_and_endpoint_delete_share_flush_savepoints_and_rollback() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            for (delete_owner, delete_target) in [(true, false), (false, true), (true, true)] {
                let mut session = Session::new(connection(&cx).await);
                let owner = session.add(&album());
                let other_owner = session.add(&album());
                let target = session.add(&track("removed"));
                let other_target = session.add(&track("retained"));
                session
                    .link_tracked::<Album, Track>(&owner, "tracks", &target)
                    .unwrap();
                session
                    .link_tracked::<Album, Track>(&other_owner, "tracks", &other_target)
                    .unwrap();
                ok(session.commit(&cx).await);
                let owner_key = ObjectKey::from_model(&session.tracked::<Album>(&owner).unwrap());
                let target_key = ObjectKey::from_model(&session.tracked::<Track>(&target).unwrap());

                // These links must be withdrawn by endpoint deletion. Original
                // generated tokens and complete current identities share intent.
                if delete_owner {
                    session
                        .link_tracked::<Album, Track>(&owner, "tracks", &other_target)
                        .unwrap();
                } else {
                    session
                        .link_tracked::<Album, Track>(&other_owner, "tracks", &target)
                        .unwrap();
                }
                session
                    .unlink_tracked::<Album, Track>(&owner_key, "tracks", &target)
                    .unwrap();
                if delete_owner {
                    session.delete_tracked(&owner);
                }
                if delete_target {
                    session.delete_tracked(&target_key);
                }
                ok(session.savepoint(&cx, "unlink_delete").await);
                for replay in [false, true] {
                    if replay {
                        ok(session.rollback_to(&cx, "unlink_delete").await);
                        assert_eq!(stored_count(&cx, &session, "main.album_tracks").await, 2);
                        assert_eq!(
                            session.pending_delete_count(),
                            usize::from(delete_owner) + usize::from(delete_target)
                        );
                    }
                    ok(session.flush(&cx).await);
                    assert_eq!(stored_count(&cx, &session, "main.album_tracks").await, 1);
                    assert_eq!(track_titles(&cx, &session).await, ["retained"]);
                    assert_eq!(
                        stored_count(&cx, &session, "albums").await,
                        if delete_owner { 1 } else { 2 }
                    );
                    assert_eq!(
                        stored_count(&cx, &session, "tracks").await,
                        if delete_target { 1 } else { 2 }
                    );
                }
                ok(session.rollback(&cx).await);
                assert_eq!(stored_count(&cx, &session, "main.album_tracks").await, 2);
                assert_eq!(stored_count(&cx, &session, "albums").await, 2);
                assert_eq!(stored_count(&cx, &session, "tracks").await, 2);
                assert!(session.tracked::<Album>(&owner).is_some());
                assert!(session.tracked::<Track>(&target).is_some());
                assert_eq!(session.pending_delete_count(), 0);

                // A caller may also queue the explicit unlink after scheduling
                // deletion. Links cannot resurrect a scheduled endpoint.
                if delete_owner {
                    session.delete_tracked(&owner_key);
                }
                if delete_target {
                    session.delete_tracked(&target);
                }
                assert!(
                    session
                        .link_tracked::<Album, Track>(&owner, "tracks", &target)
                        .is_err()
                );
                session
                    .unlink_tracked::<Album, Track>(&owner, "tracks", &target_key)
                    .unwrap();
                ok(session.commit(&cx).await);
                assert_eq!(stored_count(&cx, &session, "main.album_tracks").await, 1);
                assert_eq!(track_titles(&cx, &session).await, ["retained"]);
            }
        });
}

#[test]
fn unlink_delete_failure_keeps_recovery_and_new_counterparts_preflight_without_writes() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        for trigger in [
            "CREATE TRIGGER reject_change BEFORE DELETE ON album_tracks BEGIN SELECT RAISE(IGNORE); END",
            "CREATE TRIGGER reject_change BEFORE DELETE ON tracks BEGIN SELECT RAISE(ABORT, 'endpoint retained'); END",
        ] {
            let mut session = Session::new(connection(&cx).await);
            let owner = session.add(&album());
            let target = session.add(&track("removed"));
            session.link_tracked::<Album, Track>(&owner, "tracks", &target).unwrap();
            ok(session.commit(&cx).await);
            ok(session.connection().execute(&cx, trigger, &[]).await);
            session.unlink_tracked::<Album, Track>(&owner, "tracks", &target).unwrap();
            session.delete_tracked(&target);
            ok(session.savepoint(&cx, "failed_removal").await);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback_to(&cx, "failed_removal").await);
            assert_eq!(stored_count(&cx, &session, "main.album_tracks").await, 1);
            assert_eq!(stored_count(&cx, &session, "tracks").await, 1);
            ok(session.connection().execute(&cx, "DROP TRIGGER reject_change", &[]).await);
            ok(session.commit(&cx).await);
            assert_eq!(stored_count(&cx, &session, "main.album_tracks").await, 0);
            assert_eq!(stored_count(&cx, &session, "tracks").await, 0);
        }

        let mut session = Session::new(connection(&cx).await);
        let owner = session.add(&album());
        ok(session.commit(&cx).await);
        let new_target = session.add(&track("not yet stored"));
        session.unlink_tracked::<Album, Track>(&owner, "tracks", &new_target).unwrap();
        session.delete_tracked(&owner);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message)) if message.contains("both endpoints to be stored")));
        assert!(!session.in_transaction(), "preflight precedes BEGIN and all DML");
        assert_eq!(stored_count(&cx, &session, "albums").await, 1);
        assert_eq!(stored_count(&cx, &session, "tracks").await, 0);
        assert_eq!(session.tracked::<Track>(&new_target).unwrap().id, None);
        // Deleting the new counterpart withdraws the now-unnecessary unlink.
        session.delete_tracked(&new_target);
        ok(session.commit(&cx).await);
        assert_eq!(stored_count(&cx, &session, "albums").await, 0);
    });
}

#[test]
fn tracked_unlink_rejects_suppressed_restored_and_sibling_trigger_memberships() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            for trigger in [
                "CREATE TRIGGER obstruct BEFORE DELETE ON album_tracks BEGIN SELECT RAISE(IGNORE); END",
                "CREATE TRIGGER obstruct AFTER DELETE ON album_tracks BEGIN INSERT INTO album_tracks VALUES (OLD.album, OLD.track); END",
                "CREATE TRIGGER obstruct AFTER INSERT ON album_tracks WHEN (SELECT title FROM tracks WHERE id=NEW.track)='second' BEGIN INSERT INTO album_tracks SELECT NEW.album, id FROM tracks WHERE title='first'; END",
                "CREATE TRIGGER obstruct AFTER DELETE ON album_tracks BEGIN DELETE FROM tracks WHERE id=OLD.track; END",
            ] {
                let cx = Cx::for_testing();
                let mut session = Session::new(connection(&cx).await);
                let album = session.add(&album());
                let first = session.add(&track("first"));
                let second = session.add(&track("second"));
                session
                    .link_tracked::<Album, Track>(&album, "tracks", &first)
                    .unwrap();
                ok(session.commit(&cx).await);
                ok(session.connection().execute(&cx, trigger, &[]).await);
                session
                    .unlink_tracked::<Album, Track>(&album, "tracks", &first)
                    .unwrap();
                session
                    .link_tracked::<Album, Track>(&album, "tracks", &second)
                    .unwrap();
                assert!(
                    matches!(session.flush(&cx).await,
                        Outcome::Err(Error::Custom(message))
                            if message.contains("stored unlink")
                                && message.contains("no matching association")),
                    "{trigger}",
                );
                assert!(matches!(session.commit(&cx).await,
                    Outcome::Err(Error::Transaction(error))
                        if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
                ok(session.rollback(&cx).await);
                assert_eq!(track_titles(&cx, &session).await, ["first"], "{trigger}");
                assert_eq!(ok(session.exec(&cx, sqlmodel::select!(Track)).await).len(), 2);

                ok(session
                    .connection()
                    .execute(&cx, "DROP TRIGGER obstruct", &[])
                    .await);
                session
                    .unlink_tracked::<Album, Track>(&album, "tracks", &first)
                    .unwrap();
                session
                    .link_tracked::<Album, Track>(&album, "tracks", &second)
                    .unwrap();
                ok(session.commit(&cx).await);
                assert_eq!(track_titles(&cx, &session).await, ["second"]);
            }
        });
}

#[test]
fn rejected_unlink_keeps_prior_intent_and_endpoint_withdrawal_removes_it() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let mut session = Session::new(connection(&cx).await);
            let album = session.add(&album());
            let first = session.add(&track("first"));
            session
                .link_tracked::<Album, Track>(&album, "tracks", &first)
                .unwrap();
            assert!(
                session
                    .unlink_tracked::<Album, Track>(&album, "unknown", &first)
                    .is_err()
            );
            assert!(
                session
                    .unlink_tracked::<Album, Track>(&album, "tracks", &album)
                    .is_err()
            );
            ok(session.commit(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["first"]);

            session
                .unlink_tracked::<Album, Track>(&album, "tracks", &first)
                .unwrap();
            session.delete_tracked(&first);
            session.expunge_tracked(&first);
            ok(session.commit(&cx).await);
            assert_eq!(track_titles(&cx, &session).await, ["first"]);

            let transient = session.add(&track("withdrawn"));
            session
                .unlink_tracked::<Album, Track>(&album, "tracks", &transient)
                .unwrap();
            session.delete_tracked(&transient);
            ok(session.commit(&cx).await);
            assert_eq!(
                ok(session.exec(&cx, sqlmodel::select!(Track)).await).len(),
                1
            );
        });
}

#[test]
fn sibling_trigger_failure_and_savepoint_restore_the_complete_generated_graph() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        let mut session = Session::new(connection(&cx).await);
        ok(session.connection().execute(&cx,
            "CREATE TRIGGER lose_first AFTER INSERT ON album_tracks WHEN (SELECT title FROM tracks WHERE id=NEW.track)='second' BEGIN DELETE FROM album_tracks WHERE album=NEW.album AND track<>NEW.track; END",
            &[]).await);
        let album = session.add(&album());
        let first = session.add(&track("first"));
        let second = session.add(&track("second"));
        session.link_tracked::<Album, Track>(&album, "tracks", &first).unwrap();
        session.link_tracked::<Album, Track>(&album, "tracks", &second).unwrap();
        ok(session.savepoint(&cx, "graph").await);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message)) if message.contains("did not uniquely connect")));
        assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
        ok(session.rollback_to(&cx, "graph").await);
        assert_eq!(session.tracked::<Album>(&album).unwrap().id, None);
        assert_eq!(session.tracked::<Track>(&second).unwrap().id, None);
        assert!(track_titles(&cx, &session).await.is_empty());

        ok(session.connection().execute(&cx, "DROP TRIGGER lose_first", &[]).await);
        ok(session.flush(&cx).await);
        assert_eq!(track_titles(&cx, &session).await, ["first", "second"]);
        ok(session.rollback_to(&cx, "graph").await);
        session.delete_tracked(&second);
        ok(session.commit(&cx).await);
        assert_eq!(track_titles(&cx, &session).await, ["first"]);
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "labels")]
struct Label {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "labels")]
struct OverrideLabel {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key, sql_type = "TEXT")]
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "entries")]
struct Entry {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    number: i64,
    #[sqlmodel(relationship(
        model = "Label", many_to_many, local_keys = ["number", "tenant"], remote_keys = ["code", "tenant"],
        link_table(table = "entry_labels", local_columns = ["entry_number", "entry_tenant"], remote_columns = ["label_code", "label_tenant"])
    ))]
    labels: RelatedMany<Label>,
}

#[test]
fn unlink_delete_rejects_unproven_key_domains_without_restricting_normal_unlink() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE entries(tenant INTEGER, number INTEGER, PRIMARY KEY(tenant, number))",
            "CREATE TABLE labels(tenant INTEGER, code TEXT, PRIMARY KEY(tenant, code))",
            "CREATE TABLE entry_labels(entry_number INTEGER, entry_tenant INTEGER, label_code TEXT, label_tenant INTEGER)",
        ] { ok(conn.execute(&cx, sql, &[]).await); }
        let mut session = Session::new(conn);
        let owner = session.add(&Entry { tenant: 7, number: 41, labels: RelatedMany::default() });
        let model = OverrideLabel { tenant: 23, code: "Blue".into() };
        let target = session.add(&model);
        session.link_tracked::<Entry, OverrideLabel>(&owner, "labels", &target).unwrap();
        ok(session.commit(&cx).await);
        let extra = session.add(&Entry { tenant: 8, number: 42, labels: RelatedMany::default() });
        session.unlink_tracked::<Entry, OverrideLabel>(&owner, "labels", &target).unwrap();
        session.delete_tracked(&target);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message)) if message.contains("plain integer or text primary-key columns")));
        assert!(!session.in_transaction());
        assert_eq!(stored_count(&cx, &session, "entries").await, 1);
        assert_eq!(stored_count(&cx, &session, "labels").await, 1);
        assert_eq!(stored_count(&cx, &session, "entry_labels").await, 1);
        session.expunge_tracked(&extra);
        // Re-adding the stored endpoint cancels its deletion. The ordinary
        // unlink retains its existing support for explicit SQL type mappings.
        session.add(&model);
        ok(session.commit(&cx).await);
        assert_eq!(stored_count(&cx, &session, "labels").await, 1);
        assert_eq!(stored_count(&cx, &session, "entry_labels").await, 0);
    });
}

#[test]
fn unlink_delete_final_proof_retains_native_composite_keys_after_endpoints_are_gone() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        for (delete_owner, delete_target) in [(true, false), (false, true), (true, true)] {
            for restoration in ["none", "delete", "sibling"] {
                let conn = SqliteConnection::open_memory().unwrap();
                // No association FKs: the final proof itself must catch a
                // trigger restoring a dangling, differently spelled link.
                for sql in [
                    "CREATE TABLE entries(tenant INTEGER, number INTEGER, PRIMARY KEY(tenant, number))",
                    "CREATE TABLE labels(tenant INTEGER, code TEXT COLLATE NOCASE, PRIMARY KEY(tenant, code COLLATE BINARY))",
                    "CREATE TABLE entry_labels(entry_number TEXT, entry_tenant INTEGER, label_code TEXT COLLATE BINARY, label_tenant INTEGER)",
                ] {
                    ok(conn.execute(&cx, sql, &[]).await);
                }
                let mut session = Session::new(conn);
                let owner = session.add(&Entry { tenant: 7, number: 41, labels: RelatedMany::default() });
                let target = session.add(&Label { tenant: 23, code: "Blue".into() });
                session.link_tracked::<Entry, Label>(&owner, "labels", &target).unwrap();
                ok(session.commit(&cx).await);
                for sql in [
                    "UPDATE entry_labels SET entry_number='041', label_code='blue'",
                    "INSERT INTO entries VALUES (8, 41)",
                    "INSERT INTO labels VALUES (24, 'Blue')",
                    "INSERT INTO entry_labels VALUES ('041', 8, 'blue', 23), ('041', 7, 'blue', 24)",
                ] {
                    ok(session.connection().execute(&cx, sql, &[]).await);
                }
                if restoration == "delete" {
                    let table = if delete_target { "labels" } else { "entries" };
                    ok(session.connection().execute(&cx, &format!(
                        "CREATE TRIGGER restore_link AFTER DELETE ON {table} BEGIN INSERT INTO entry_labels VALUES ('041', 7, 'BLUE', 23); END"
                    ), &[]).await);
                } else if restoration == "sibling" {
                    ok(session.connection().execute(&cx,
                        "CREATE TRIGGER restore_link AFTER INSERT ON entries WHEN NEW.tenant=55 BEGIN INSERT INTO entry_labels VALUES ('041', 7, 'bLuE', 23); END", &[]).await);
                    session.add(&Entry { tenant: 55, number: 99, labels: RelatedMany::default() });
                }
                session.unlink_tracked::<Entry, Label>(&owner, "labels", &target).unwrap();
                if delete_owner { session.delete_tracked(&owner); }
                if delete_target { session.delete_tracked(&target); }
                let outcome = session.flush(&cx).await;
                if restoration == "none" {
                    ok(outcome);
                    let rows = ok(session.connection().query(&cx,
                        "SELECT entry_tenant, label_tenant FROM entry_labels ORDER BY entry_tenant, label_tenant", &[]).await);
                    assert_eq!(rows.len(), 2);
                    assert_eq!((rows[0].get_as::<i64>(0).unwrap(), rows[0].get_as::<i64>(1).unwrap()), (7, 24));
                    assert_eq!((rows[1].get_as::<i64>(0).unwrap(), rows[1].get_as::<i64>(1).unwrap()), (8, 23));
                } else {
                    assert!(matches!(outcome, Outcome::Err(Error::Custom(message)) if message.contains("was restored after its endpoint deletion")), "{delete_owner} {delete_target} {restoration}");
                    assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
                }
                // The rows were really deleted before the last membership
                // check; a join to those endpoints could no longer detect it.
                if delete_owner {
                    assert_eq!(ok(session.connection().query(&cx, "SELECT 1 FROM entries WHERE tenant=7 AND number=41", &[]).await).len(), 0);
                }
                if delete_target {
                    assert_eq!(ok(session.connection().query(&cx, "SELECT 1 FROM labels WHERE tenant=23 AND code COLLATE BINARY='Blue'", &[]).await).len(), 0);
                }
                ok(session.rollback(&cx).await);
                assert_eq!(stored_count(&cx, &session, "entry_labels").await, 3);
                assert_eq!(stored_count(&cx, &session, "entries").await, 2);
                assert_eq!(stored_count(&cx, &session, "labels").await, 2);
                assert!(session.tracked::<Entry>(&owner).is_some());
                assert!(session.tracked::<Label>(&target).is_some());
            }
        }
    });
}

#[test]
fn composite_membership_resolves_database_collations_and_detects_ambiguous_references() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE entries(tenant INTEGER, number INTEGER, PRIMARY KEY(tenant, number))",
            "CREATE TABLE labels(tenant INTEGER, code TEXT COLLATE NOCASE, PRIMARY KEY(tenant, code COLLATE BINARY))",
            "CREATE TABLE entry_labels(entry_number INTEGER, entry_tenant INTEGER, label_code TEXT, label_tenant INTEGER)",
            "CREATE TRIGGER normalize AFTER INSERT ON entry_labels BEGIN UPDATE entry_labels SET label_code=lower(NEW.label_code) WHERE rowid=NEW.rowid; END",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let entry = session.add(&Entry { tenant: 7, number: 41, labels: RelatedMany::default() });
        let label = session.add(&Label { tenant: 23, code: "Blue".into() });
        session.link_tracked::<Entry, Label>(&entry, "labels", &label).unwrap();
        ok(session.commit(&cx).await);
        let rows = ok(session.connection().query(&cx,
            "SELECT 1 FROM entry_labels WHERE entry_number=41 AND entry_tenant=7 AND label_code='blue' AND label_tenant=23", &[]).await);
        assert_eq!(rows.len(), 1);

        // Unlink uses the endpoint's NOCASE equality, not the link column's
        // BINARY collation or the originally requested spelling.
        for sql in [
            "INSERT INTO entries VALUES (8, 41)",
            "INSERT INTO labels VALUES (24, 'Blue')",
        ] {
            ok(session.connection().execute(&cx, sql, &[]).await);
        }
        ok(session.connection().execute(&cx,
            "INSERT INTO entry_labels VALUES (41, 8, 'blue', 23), (41, 7, 'blue', 24)", &[]).await);
        session.unlink_tracked::<Entry, Label>(&entry, "labels", &label).unwrap();
        ok(session.commit(&cx).await);
        let rows = ok(session.connection().query(&cx,
            "SELECT entry_tenant, label_tenant FROM entry_labels ORDER BY entry_tenant, label_tenant", &[]).await);
        assert_eq!(rows.len(), 2);
        assert_eq!((rows[0].get_as::<i64>(0).unwrap(), rows[0].get_as::<i64>(1).unwrap()), (7, 24));
        assert_eq!((rows[1].get_as::<i64>(0).unwrap(), rows[1].get_as::<i64>(1).unwrap()), (8, 23));
        session.link_tracked::<Entry, Label>(&entry, "labels", &label).unwrap();
        ok(session.commit(&cx).await);

        // The physical PK permits both spellings while the referenced column's
        // native equality matches both. A link no longer identifies one target.
        ok(session.connection().execute(&cx, "INSERT INTO labels VALUES (23, 'BLUE')", &[]).await);
        session.link_tracked::<Entry, Label>(&entry, "labels", &label).unwrap();
        assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message)) if message.contains("did not uniquely connect")));
        ok(session.rollback(&cx).await);
        session.unlink_tracked::<Entry, Label>(&entry, "labels", &label).unwrap();
        assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message)) if message.contains("more than one association or endpoint")));
        ok(session.rollback(&cx).await);
        let rows = ok(session.connection().query(&cx,
            "SELECT 1 FROM entry_labels WHERE entry_number=41 AND entry_tenant=7 AND label_code='blue' AND label_tenant=23", &[]).await);
        assert_eq!(rows.len(), 1);
    });
}
