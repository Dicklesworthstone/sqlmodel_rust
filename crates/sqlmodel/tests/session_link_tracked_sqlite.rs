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
    ok(session.connection().query(cx, "SELECT t.title FROM album_tracks l JOIN tracks t ON l.track=t.id JOIN albums a ON l.album=a.id ORDER BY t.title", &[]).await)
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

        // The physical PK permits both spellings while the referenced column's
        // native equality matches both. A link no longer identifies one target.
        ok(session.connection().execute(&cx, "INSERT INTO labels VALUES (23, 'BLUE')", &[]).await);
        session.link_tracked::<Entry, Label>(&entry, "labels", &label).unwrap();
        assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message)) if message.contains("did not uniquely connect")));
        ok(session.rollback(&cx).await);
    });
}
