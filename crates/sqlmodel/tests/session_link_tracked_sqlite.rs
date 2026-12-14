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
