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

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.joined_track_bases", inheritance = "joined")]
struct JoinedTrackBase {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    title: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.joined_tracks", inherits = "JoinedTrackBase")]
struct JoinedTrack {
    #[sqlmodel(parent)]
    base: JoinedTrackBase,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    duration: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.joined_album_bases", inheritance = "joined")]
struct JoinedAlbumBase {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    title: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.joined_albums", inherits = "JoinedAlbumBase")]
struct JoinedAlbum {
    #[sqlmodel(parent)]
    base: JoinedAlbumBase,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    #[sqlmodel(relationship(
        model = "JoinedTrack",
        many_to_many,
        link_table(
            table = "main.joined_memberships",
            local_column = "album",
            remote_column = "track"
        )
    ))]
    tracks: RelatedMany<JoinedTrack>,
    #[sqlmodel(relationship(
        model = "Track",
        many_to_many,
        link_table(
            table = "main.joined_album_tracks",
            local_column = "album",
            remote_column = "track"
        )
    ))]
    ordinary_tracks: RelatedMany<Track>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "albums")]
struct AlbumWithJoinedTracks {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    title: String,
    #[sqlmodel(relationship(
        model = "JoinedTrack",
        many_to_many,
        link_table(
            table = "main.album_joined_tracks",
            local_column = "album",
            remote_column = "track"
        )
    ))]
    tracks: RelatedMany<JoinedTrack>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.joined_tracks")]
struct FlatJoinedTrack {
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    duration: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.membership_bases", inheritance = "joined")]
struct NativeMembershipBase {
    #[sqlmodel(primary_key)]
    scope: i64,
    #[sqlmodel(primary_key)]
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.membership_targets", inherits = "NativeMembershipBase")]
struct NativeMembershipTarget {
    #[sqlmodel(parent)]
    base: NativeMembershipBase,
    #[sqlmodel(primary_key)]
    code: String,
    #[sqlmodel(primary_key)]
    scope: i64,
    title: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.membership_owners")]
struct NativeMembershipOwner {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    number: i64,
    #[sqlmodel(relationship(model = "NativeMembershipTarget", many_to_many,
        local_keys = ["number", "tenant"], remote_keys = ["scope", "code"],
        link_table(table = "main.native_memberships", local_columns = ["owner_number", "owner_tenant"], remote_columns = ["target_scope", "target_code"])))]
    targets: RelatedMany<NativeMembershipTarget>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.inherited_owner_bases", inheritance = "joined")]
struct InheritedOwnerBase {
    #[sqlmodel(primary_key)]
    id: String,
    tenant: String,
    #[sqlmodel(column = "owner_code", skip_insert)]
    code: Option<String>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.inherited_owners", inherits = "InheritedOwnerBase")]
struct InheritedOwner {
    #[sqlmodel(parent)]
    base: InheritedOwnerBase,
    #[sqlmodel(primary_key)]
    id: String,
    #[sqlmodel(relationship(model = "InheritedTarget", many_to_many,
        local_keys = ["owner_code", "tenant"], remote_keys = ["tenant", "target_code"],
        link_table(table = "main.inherited_links", local_columns = ["owner_key", "tenant"], remote_columns = ["tenant", "target_key"])))]
    targets: RelatedMany<InheritedTarget>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.inherited_target_bases", inheritance = "joined")]
struct InheritedTargetBase {
    #[sqlmodel(primary_key)]
    id: String,
    tenant: String,
    #[sqlmodel(column = "target_code")]
    code: Option<String>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.inherited_targets", inherits = "InheritedTargetBase")]
struct InheritedTarget {
    #[sqlmodel(parent)]
    base: InheritedTargetBase,
    #[sqlmodel(primary_key)]
    id: String,
}

fn joined_album() -> JoinedAlbum {
    JoinedAlbum {
        base: JoinedAlbumBase {
            id: None,
            title: "Joined album".into(),
        },
        id: None,
        tracks: RelatedMany::default(),
        ordinary_tracks: RelatedMany::default(),
    }
}

fn joined_track(title: &str) -> JoinedTrack {
    JoinedTrack {
        base: JoinedTrackBase {
            id: None,
            title: title.into(),
        },
        id: None,
        duration: 60,
    }
}

async fn joined_connection(cx: &Cx) -> SqliteConnection {
    let conn = connection(cx).await;
    for sql in [
        "CREATE TABLE joined_album_bases(id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
        "CREATE TABLE joined_albums(id INTEGER PRIMARY KEY REFERENCES joined_album_bases(id))",
        "CREATE TABLE joined_track_bases(id INTEGER PRIMARY KEY, title TEXT NOT NULL)",
        "CREATE TABLE joined_tracks(id INTEGER PRIMARY KEY REFERENCES joined_track_bases(id), duration INTEGER NOT NULL)",
        "CREATE TABLE joined_memberships(album INTEGER NOT NULL REFERENCES joined_albums(id), track INTEGER NOT NULL REFERENCES joined_tracks(id), PRIMARY KEY(album, track))",
        "CREATE TABLE joined_album_tracks(album INTEGER NOT NULL REFERENCES joined_albums(id), track INTEGER NOT NULL REFERENCES tracks(id), PRIMARY KEY(album, track))",
        "CREATE TABLE album_joined_tracks(album INTEGER NOT NULL REFERENCES albums(id), track INTEGER NOT NULL REFERENCES joined_tracks(id), PRIMARY KEY(album, track))",
    ] {
        ok(conn.execute(cx, sql, &[]).await);
    }
    conn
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
fn joined_tracked_links_connect_generated_mixed_graph_and_replay_savepoints() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        let mut session = Session::new(joined_connection(&cx).await);
        let owner = session.add(&joined_album());
        let target = session.add(&joined_track("joined target"));
        let ordinary_target = session.add(&track("ordinary target"));
        let ordinary_owner = session.add(&AlbumWithJoinedTracks {
            id: None, title: "ordinary owner".into(), tracks: RelatedMany::default(),
        });
        session.link_tracked::<JoinedAlbum, JoinedTrack>(&owner, "tracks", &target).unwrap();
        session.link_tracked::<JoinedAlbum, Track>(&owner, "ordinary_tracks", &ordinary_target).unwrap();
        session.link_tracked::<AlbumWithJoinedTracks, JoinedTrack>(&ordinary_owner, "tracks", &target).unwrap();
        ok(session.savepoint(&cx, "generated_joined_graph").await);
        for replay in [false, true] {
            if replay {
                ok(session.rollback_to(&cx, "generated_joined_graph").await);
                let owner = session.tracked::<JoinedAlbum>(&owner).unwrap();
                let target = session.tracked::<JoinedTrack>(&target).unwrap();
                assert_eq!((owner.id, owner.base.id, target.id, target.base.id), (None, None, None, None));
                assert_eq!(stored_count(&cx, &session, "main.joined_memberships").await, 0);
                assert_eq!(stored_count(&cx, &session, "main.joined_album_bases").await, 0);
                assert_eq!(stored_count(&cx, &session, "main.joined_track_bases").await, 0);
            }
            ok(session.flush(&cx).await);
            for table in ["main.joined_memberships", "main.joined_album_tracks", "main.album_joined_tracks"] {
                assert_eq!(stored_count(&cx, &session, table).await, 1, "{table}");
            }
            let owner = session.tracked::<JoinedAlbum>(&owner).unwrap();
            let target = session.tracked::<JoinedTrack>(&target).unwrap();
            assert!(owner.id.is_some() && target.id.is_some());
            assert_eq!(owner.id, owner.base.id);
            assert_eq!(target.id, target.base.id);
        }
        ok(session.release(&cx, "generated_joined_graph").await);
        ok(session.commit(&cx).await);
        let current_target = ObjectKey::from_model(&session.tracked::<JoinedTrack>(&target).unwrap());
        session.unlink_tracked::<JoinedAlbum, JoinedTrack>(&owner, "tracks", &current_target).unwrap();
        session.link_tracked::<JoinedAlbum, JoinedTrack>(&owner, "tracks", &target).unwrap();
        session.unlink_tracked::<JoinedAlbum, JoinedTrack>(&owner, "tracks", &target).unwrap();
        session.unlink_tracked::<JoinedAlbum, Track>(&owner, "ordinary_tracks", &ordinary_target).unwrap();
        session.unlink_tracked::<AlbumWithJoinedTracks, JoinedTrack>(&ordinary_owner, "tracks", &target).unwrap();
        ok(session.commit(&cx).await);
        for table in ["main.joined_memberships", "main.joined_album_tracks", "main.album_joined_tracks"] {
            assert_eq!(stored_count(&cx, &session, table).await, 0, "{table}");
        }
        assert_eq!(stored_count(&cx, &session, "main.joined_tracks").await, 1);
        assert_eq!(stored_count(&cx, &session, "main.joined_track_bases").await, 1);

        // A same-table alias cannot omit the declared target's base identity.
        let flat = FlatJoinedTrack { id: Some(999), duration: 60 };
        let flat_key = session.add(&flat);
        assert!(matches!(session.link_tracked::<JoinedAlbum, FlatJoinedTrack>(&owner, "tracks", &flat_key),
            Err(Error::Custom(message)) if message.contains("joined parent disagrees")));
        session.expunge_tracked(&flat_key);
        assert!(!session.in_transaction());
    });
}

#[test]
fn joined_tracked_unlinks_delete_complete_endpoints_and_recover_savepoints() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            for (delete_owner, delete_target) in [(true, false), (false, true), (true, true)] {
                let mut session = Session::new(joined_connection(&cx).await);
                let owner = session.add(&joined_album());
                let target = session.add(&joined_track("removed"));
                let other_owner = session.add(&joined_album());
                let other_target = session.add(&joined_track("retained"));
                session
                    .link_tracked::<JoinedAlbum, JoinedTrack>(&owner, "tracks", &target)
                    .unwrap();
                session
                    .link_tracked::<JoinedAlbum, JoinedTrack>(&other_owner, "tracks", &other_target)
                    .unwrap();
                ok(session.commit(&cx).await);
                let current_target =
                    ObjectKey::from_model(&session.tracked::<JoinedTrack>(&target).unwrap());
                session
                    .unlink_tracked::<JoinedAlbum, JoinedTrack>(&owner, "tracks", &current_target)
                    .unwrap();
                if delete_owner {
                    session.delete_tracked(&owner);
                }
                if delete_target {
                    session.delete_tracked(&target);
                }
                ok(session.savepoint(&cx, "joined_removal").await);
                for replay in [false, true] {
                    if replay {
                        ok(session.rollback_to(&cx, "joined_removal").await);
                        assert_eq!(
                            stored_count(&cx, &session, "main.joined_memberships").await,
                            2
                        );
                        assert_eq!(
                            session.pending_delete_count(),
                            usize::from(delete_owner) + usize::from(delete_target)
                        );
                    }
                    ok(session.flush(&cx).await);
                    assert_eq!(
                        stored_count(&cx, &session, "main.joined_memberships").await,
                        1
                    );
                    for table in ["main.joined_albums", "main.joined_album_bases"] {
                        assert_eq!(
                            stored_count(&cx, &session, table).await,
                            if delete_owner { 1 } else { 2 },
                            "{table}"
                        );
                    }
                    for table in ["main.joined_tracks", "main.joined_track_bases"] {
                        assert_eq!(
                            stored_count(&cx, &session, table).await,
                            if delete_target { 1 } else { 2 },
                            "{table}"
                        );
                    }
                }
                ok(session.rollback(&cx).await);
                for table in [
                    "main.joined_memberships",
                    "main.joined_albums",
                    "main.joined_album_bases",
                    "main.joined_tracks",
                    "main.joined_track_bases",
                ] {
                    assert_eq!(stored_count(&cx, &session, table).await, 2, "{table}");
                }
                assert!(session.tracked::<JoinedAlbum>(&owner).is_some());
                assert!(session.tracked::<JoinedTrack>(&target).is_some());
            }
        });
}

#[test]
fn joined_tracked_membership_proves_native_composite_identities_before_and_after_writes() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        for scenario in ["native", "missing", "ambiguous", "late_loss", "late_ambiguity", "survivor_loss", "restored"] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE main.membership_owners(tenant INTEGER, number INTEGER, PRIMARY KEY(tenant,number))",
                "CREATE TABLE main.membership_bases(scope INTEGER, code TEXT COLLATE NOCASE, PRIMARY KEY(scope,code COLLATE BINARY))",
                "CREATE TABLE main.membership_targets(code TEXT COLLATE NOCASE, scope INTEGER, title TEXT, PRIMARY KEY(code COLLATE BINARY,scope))",
                "CREATE TABLE main.native_memberships(owner_number TEXT, owner_tenant INTEGER, target_scope INTEGER, target_code TEXT COLLATE BINARY)",
            ] { ok(conn.execute(&cx, sql, &[]).await); }
            let mut session = Session::new(conn);
            let owner = session.add(&NativeMembershipOwner { tenant: 7, number: 41, targets: RelatedMany::default() });
            let target = session.add(&NativeMembershipTarget {
                base: NativeMembershipBase { scope: 23, code: "Blue".into() },
                code: "Blue".into(), scope: 23, title: "tracked".into(),
            });
            session.link_tracked::<NativeMembershipOwner, NativeMembershipTarget>(&owner, "targets", &target).unwrap();
            ok(session.commit(&cx).await);
            for sql in [
                "UPDATE main.membership_bases SET code='bLuE' WHERE scope=23",
                "UPDATE main.native_memberships SET owner_number='041',target_code='BLUE'",
                "INSERT INTO main.membership_owners VALUES (8,41)",
                "INSERT INTO main.membership_bases VALUES (24,'Blue')",
                "INSERT INTO main.membership_targets VALUES ('Blue',24,'neighbor')",
                "INSERT INTO main.native_memberships VALUES ('041',8,23,'blue'),('041',7,24,'blue')",
            ] { ok(session.connection().execute(&cx, sql, &[]).await); }
            let setup = match scenario {
                "missing" => Some("DELETE FROM main.membership_bases WHERE scope=23"),
                "ambiguous" => Some("INSERT INTO main.membership_bases VALUES (23,'BLUE')"),
                "late_loss" => Some("CREATE TRIGGER main.break_identity AFTER DELETE ON native_memberships WHEN OLD.owner_tenant=7 AND OLD.target_scope=23 BEGIN DELETE FROM membership_bases WHERE scope=23; END"),
                "late_ambiguity" => Some("CREATE TRIGGER main.break_identity AFTER DELETE ON native_memberships WHEN OLD.owner_tenant=7 AND OLD.target_scope=23 BEGIN INSERT INTO membership_bases VALUES (23,'BLUE'); END"),
                "survivor_loss" => Some("CREATE TRIGGER main.break_identity AFTER DELETE ON membership_owners WHEN OLD.tenant=7 BEGIN DELETE FROM membership_bases WHERE scope=23; END"),
                "restored" => Some("CREATE TRIGGER main.restore_membership AFTER DELETE ON membership_bases WHEN OLD.scope=23 BEGIN INSERT INTO native_memberships VALUES ('041',7,23,'blue'); END"),
                _ => None,
            };
            if let Some(sql) = setup { ok(session.connection().execute(&cx, sql, &[]).await); }
            session.unlink_tracked::<NativeMembershipOwner, NativeMembershipTarget>(&owner, "targets", &target).unwrap();
            if scenario == "survivor_loss" { session.delete_tracked(&owner); }
            if scenario == "restored" { session.delete_tracked(&target); }
            let outcome = session.flush(&cx).await;
            if scenario == "native" {
                ok(outcome);
            } else {
                let expected = if scenario == "restored" { "was restored after its endpoint deletion" } else { "complete child/base identity" };
                assert!(matches!(outcome, Outcome::Err(Error::Custom(message)) if message.contains(expected)), "{scenario}");
                assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            }
            if matches!(scenario, "missing" | "ambiguous") {
                // A nonexistent membership would not prove either base identity.
                // These failures occur before changing even an existing link.
                assert_eq!(stored_count(&cx, &session, "main.native_memberships").await, 3);
            } else if scenario == "restored" {
                assert!(ok(session.connection().query(&cx, "SELECT 1 FROM main.membership_targets WHERE scope=23", &[]).await).is_empty());
                assert!(ok(session.connection().query(&cx, "SELECT 1 FROM main.membership_bases WHERE scope=23", &[]).await).is_empty());
            } else {
                let rows = ok(session.connection().query(&cx, "SELECT owner_tenant,target_scope FROM main.native_memberships ORDER BY owner_tenant,target_scope", &[]).await);
                assert_eq!(rows.len(), 2, "{scenario}");
                assert_eq!((rows[0].get_as::<i64>(0).unwrap(), rows[0].get_as::<i64>(1).unwrap()), (7,24));
                assert_eq!((rows[1].get_as::<i64>(0).unwrap(), rows[1].get_as::<i64>(1).unwrap()), (8,23));
            }
            ok(session.rollback(&cx).await);
            assert_eq!(stored_count(&cx, &session, "main.native_memberships").await, 3);
            assert!(session.tracked::<NativeMembershipOwner>(&owner).is_some());
            assert!(session.tracked::<NativeMembershipTarget>(&target).is_some());
        }
    });
}

#[test]
fn joined_inherited_alternate_keys_keep_shared_native_values_nulls_and_full_identity_proofs() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        for scenario in ["stored", "null", "null_link", "late_ambiguity", "null_ambiguity", "delete_restore", "changed_target", "null_changed_target"] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE main.inherited_owner_bases(id TEXT COLLATE NOCASE, tenant TEXT COLLATE NOCASE, owner_code TEXT COLLATE NOCASE DEFAULT 'stored-owner', PRIMARY KEY(id COLLATE BINARY))",
                "CREATE TABLE main.inherited_owners(id TEXT PRIMARY KEY)",
                "CREATE TABLE main.inherited_target_bases(id TEXT COLLATE NOCASE, tenant TEXT COLLATE BINARY, target_code TEXT COLLATE NOCASE, PRIMARY KEY(id COLLATE BINARY))",
                "CREATE TABLE main.inherited_targets(id TEXT PRIMARY KEY)",
                "CREATE TABLE main.inherited_links(owner_key TEXT COLLATE BINARY, tenant TEXT COLLATE BINARY, target_key TEXT COLLATE BINARY)",
                "CREATE TRIGGER main.normalize_inherited_target AFTER INSERT ON inherited_target_bases BEGIN UPDATE inherited_target_bases SET target_code=upper(NEW.target_code) WHERE id COLLATE BINARY=NEW.id; END",
                "CREATE TRIGGER main.normalize_inherited_link AFTER INSERT ON inherited_links BEGIN UPDATE inherited_links SET owner_key=upper(NEW.owner_key),target_key=lower(NEW.target_key) WHERE rowid=NEW.rowid; END",
            ] { ok(conn.execute(&cx, sql, &[]).await); }
            if scenario == "late_ambiguity" {
                // This native-equivalent base has a NULL alternate key and a
                // different tenant, so association filters would hide it.
                ok(conn.execute(&cx, "CREATE TRIGGER main.hide_inherited_alias AFTER INSERT ON inherited_links BEGIN INSERT INTO inherited_target_bases VALUES ('TARGET','Other',NULL); END", &[]).await);
            }
            let mut session = Session::new(conn);
            let owner = session.add(&InheritedOwner {
                base: InheritedOwnerBase { id: "Owner".into(), tenant: "Acme".into(), code: None },
                id: "Owner".into(), targets: RelatedMany::default(),
            });
            let null_key = scenario.starts_with("null");
            let target = session.add(&InheritedTarget {
                base: InheritedTargetBase { id: "Target".into(), tenant: "ACME".into(), code: if null_key { None } else { Some("Blue".into()) } },
                id: "Target".into(),
            });
            if null_key && scenario != "null_link" {
                session.unlink_tracked::<InheritedOwner, InheritedTarget>(&owner, "targets", &target).unwrap();
            } else {
                session.link_tracked::<InheritedOwner, InheritedTarget>(&owner, "targets", &target).unwrap();
            }
            let outcome = session.flush(&cx).await;
            if matches!(scenario, "late_ambiguity" | "null_link") {
                let expected = if scenario == "late_ambiguity" { "complete child/base identity" } else { "did not uniquely connect" };
                assert!(matches!(outcome, Outcome::Err(Error::Custom(message)) if message.contains(expected)), "{scenario}");
                assert_eq!(stored_count(&cx, &session, "main.inherited_links").await, if scenario == "late_ambiguity" { 1 } else { 0 });
                ok(session.rollback(&cx).await);
                assert_eq!(stored_count(&cx, &session, "main.inherited_target_bases").await, 0);
                continue;
            }
            ok(outcome);
            ok(session.commit(&cx).await);
            let rows = ok(session.connection().query(&cx, "SELECT owner_key,tenant,target_key FROM main.inherited_links", &[]).await);
            if null_key {
                assert!(rows.is_empty());
            } else {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get_as::<String>(0).unwrap(), "STORED-OWNER");
                // Owner NOCASE accepts the target's BINARY tenant spelling;
                // the reverse candidate fails, so INSERT must choose target.
                assert_eq!(rows[0].get_as::<String>(1).unwrap(), "ACME");
                assert_eq!(rows[0].get_as::<String>(2).unwrap(), "blue");
            }
            if scenario == "null_ambiguity" {
                ok(session.connection().execute(&cx, "INSERT INTO main.inherited_target_bases VALUES ('TARGET','Other',NULL)", &[]).await);
                session.unlink_tracked::<InheritedOwner, InheritedTarget>(&owner, "targets", &target).unwrap();
                assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message)) if message.contains("complete child/base identity")));
                ok(session.rollback(&cx).await);
                continue;
            }
            let changed_target = scenario.ends_with("changed_target");
            if scenario == "delete_restore" {
                ok(session.connection().execute(&cx, "CREATE TRIGGER main.restore_inherited_link AFTER DELETE ON inherited_target_bases BEGIN INSERT INTO inherited_links VALUES ('stored-owner','ACME','BLUE'); END", &[]).await);
            } else if changed_target {
                // The original captured target tuple (possibly NULL) no
                // longer matches. Prove absence against its current base key
                // as well, while retaining the deleted owner's native seed.
                ok(session.connection().execute(&cx, "CREATE TRIGGER main.move_survivor AFTER DELETE ON inherited_owner_bases BEGIN UPDATE inherited_target_bases SET target_code='Green' WHERE id COLLATE BINARY='Target'; INSERT INTO inherited_links VALUES ('stored-owner','ACME','green'); END", &[]).await);
            }
            session.unlink_tracked::<InheritedOwner, InheritedTarget>(&owner, "targets", &target).unwrap();
            session.delete_tracked(if changed_target { &owner } else { &target });
            let outcome = session.flush(&cx).await;
            if scenario == "delete_restore" || changed_target {
                let expected = if changed_target { "surviving endpoint's current association keys" } else { "was restored after its endpoint deletion" };
                assert!(matches!(outcome, Outcome::Err(Error::Custom(message)) if message.contains(expected)), "{scenario}");
                assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            } else {
                ok(outcome);
            }
            let removed_tables = if changed_target {
                ["main.inherited_owners", "main.inherited_owner_bases"]
            } else {
                ["main.inherited_targets", "main.inherited_target_bases"]
            };
            for table in removed_tables { assert_eq!(stored_count(&cx, &session, table).await, 0); }
            assert_eq!(stored_count(&cx, &session, "main.inherited_links").await, if scenario == "delete_restore" || changed_target { 1 } else { 0 });
            ok(session.rollback(&cx).await);
            for table in ["main.inherited_owners", "main.inherited_owner_bases", "main.inherited_targets", "main.inherited_target_bases"] {
                assert_eq!(stored_count(&cx, &session, table).await, 1, "{scenario} {table}");
            }
            assert_eq!(stored_count(&cx, &session, "main.inherited_links").await, if null_key { 0 } else { 1 });
        }
    });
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

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "catalog_albums")]
struct CatalogAlbum {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(column = "tenant_id", unique_group = "catalog_album_key")]
    tenant: i64,
    #[sqlmodel(column = "album_code", unique_group = "catalog_album_key", skip_insert)]
    code: String,
    #[sqlmodel(relationship(
        model = "CatalogTrack", many_to_many,
        local_keys = ["album_code", "tenant_id"], remote_keys = ["tenant_id", "track_code"],
        link_table(table = "main.catalog_links", local_columns = ["album_key", "tenant"], remote_columns = ["tenant", "track_key"])
    ))]
    tracks: RelatedMany<CatalogTrack>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "catalog_tracks")]
struct CatalogTrack {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(column = "tenant_id", unique_group = "catalog_track_key")]
    tenant: i64,
    #[sqlmodel(column = "track_code", unique_group = "catalog_track_key")]
    code: Option<String>,
}

fn catalog_album(tenant: i64) -> CatalogAlbum {
    CatalogAlbum {
        id: None,
        tenant,
        code: "client value is not inserted".into(),
        tracks: RelatedMany::default(),
    }
}

fn catalog_track(tenant: i64, code: Option<&str>) -> CatalogTrack {
    CatalogTrack {
        id: None,
        tenant,
        code: code.map(str::to_owned),
    }
}

async fn catalog_connection(cx: &Cx) -> SqliteConnection {
    let conn = SqliteConnection::open_memory().unwrap();
    for sql in [
        "PRAGMA foreign_keys=ON",
        "CREATE TABLE catalog_albums(id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, album_code TEXT COLLATE NOCASE NOT NULL DEFAULT 'server-default', UNIQUE(tenant_id, album_code))",
        "CREATE TABLE catalog_tracks(id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, track_code TEXT COLLATE NOCASE, UNIQUE(tenant_id, track_code))",
        "CREATE TABLE catalog_links(tenant INTEGER NOT NULL, album_key TEXT NOT NULL, track_key TEXT NOT NULL, PRIMARY KEY(tenant, album_key, track_key), FOREIGN KEY(tenant, album_key) REFERENCES catalog_albums(tenant_id, album_code) ON UPDATE CASCADE, FOREIGN KEY(tenant, track_key) REFERENCES catalog_tracks(tenant_id, track_code) ON UPDATE CASCADE)",
        "CREATE TRIGGER normalize_catalog_track AFTER INSERT ON catalog_tracks BEGIN UPDATE catalog_tracks SET track_code=upper(NEW.track_code) WHERE id=NEW.id; END",
        "CREATE TRIGGER normalize_catalog_link AFTER INSERT ON catalog_links BEGIN UPDATE catalog_links SET album_key=upper(NEW.album_key), track_key=lower(NEW.track_key) WHERE rowid=NEW.rowid; END",
    ] {
        ok(conn.execute(cx, sql, &[]).await);
    }
    conn
}

async fn unconstrained_catalog_connection(cx: &Cx) -> SqliteConnection {
    let conn = SqliteConnection::open_memory().unwrap();
    for sql in [
        "CREATE TABLE catalog_albums(id INTEGER PRIMARY KEY, tenant_id INTEGER, album_code TEXT COLLATE NOCASE DEFAULT 'stored')",
        "CREATE TABLE catalog_tracks(id INTEGER PRIMARY KEY, tenant_id INTEGER, track_code TEXT COLLATE NOCASE)",
        "CREATE TABLE catalog_links(tenant INTEGER, album_key TEXT, track_key TEXT)",
    ] {
        ok(conn.execute(cx, sql, &[]).await);
    }
    conn
}

async fn catalog_links<C: Connection>(cx: &Cx, conn: &C) -> Vec<(i64, String, String)> {
    ok(conn.query(cx, "SELECT tenant, album_key, track_key FROM catalog_links ORDER BY tenant, album_key, track_key", &[]).await)
        .into_iter()
        .map(|row| (row.get_as(0).unwrap(), row.get_as(1).unwrap(), row.get_as(2).unwrap()))
        .collect()
}

#[test]
fn alternate_graph_keys_use_stored_defaults_and_triggers_with_shared_tenants() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let mut session = Session::new(catalog_connection(&cx).await);
            let album = session.add(&catalog_album(7));
            let track = session.add(&catalog_track(7, Some("Blue")));
            let other_album = session.add(&catalog_album(8));
            let other_track = session.add(&catalog_track(8, Some("Blue")));
            session
                .link_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &track)
                .unwrap();
            session
                .link_tracked::<CatalogAlbum, CatalogTrack>(&other_album, "tracks", &other_track)
                .unwrap();
            ok(session.commit(&cx).await);
            assert_eq!(
                catalog_links(&cx, session.connection()).await,
                [
                    (7, "SERVER-DEFAULT".into(), "blue".into()),
                    (8, "SERVER-DEFAULT".into(), "blue".into()),
                ]
            );

            let album_id = session.tracked::<CatalogAlbum>(&album).unwrap().id.unwrap();
            let track_id = session.tracked::<CatalogTrack>(&track).unwrap().id.unwrap();
            let mut albums = vec![ok(session.get::<CatalogAlbum>(&cx, album_id).await).unwrap()];
            let link = CatalogAlbum::RELATIONSHIPS[0].link_table.unwrap();
            assert_eq!(
                ok(session
                    .load_many_to_many_pk(
                        &cx,
                        &mut albums,
                        |a| &mut a.tracks,
                        |a| vec![a.id.unwrap().into()],
                        &link
                    )
                    .await),
                1
            );
            let loaded = &albums[0].tracks.get().unwrap()[0];
            assert_eq!(loaded.id, Some(track_id));
            assert_eq!(loaded.code.as_deref(), Some("BLUE"));

            // Requeue the original stable tokens after a tracked alternate-key
            // update. ON UPDATE CASCADE preserves the existing membership, and
            // the native read sees that membership despite its earlier spelling.
            ok(session.savepoint(&cx, "alternate_edit").await);
            let mut changed = loaded.clone();
            changed.code = Some("Remix".into());
            session.mark_dirty(&changed);
            session
                .link_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &track)
                .unwrap();
            ok(session.flush(&cx).await);
            assert_eq!(
                catalog_links(&cx, session.connection()).await,
                [
                    (7, "SERVER-DEFAULT".into(), "Remix".into()),
                    (8, "SERVER-DEFAULT".into(), "blue".into()),
                ]
            );
            ok(session.rollback_to(&cx, "alternate_edit").await);
            assert_eq!(
                session
                    .tracked::<CatalogTrack>(&track)
                    .unwrap()
                    .code
                    .as_deref(),
                Some("BLUE")
            );
            assert_eq!(catalog_links(&cx, session.connection()).await[0].2, "blue");
            ok(session.commit(&cx).await);

            session
                .unlink_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &track)
                .unwrap();
            ok(session.savepoint(&cx, "alternate_remove").await);
            ok(session.flush(&cx).await);
            assert_eq!(
                catalog_links(&cx, session.connection()).await,
                [(8, "SERVER-DEFAULT".into(), "blue".into())]
            );
            ok(session.rollback_to(&cx, "alternate_remove").await);
            assert_eq!(catalog_links(&cx, session.connection()).await.len(), 2);
            ok(session.flush(&cx).await);
            ok(session.commit(&cx).await);
            assert_eq!(
                catalog_links(&cx, session.connection()).await,
                [(8, "SERVER-DEFAULT".into(), "blue".into())]
            );
            assert_eq!(
                ok(session
                    .connection()
                    .query(&cx, "SELECT id FROM catalog_tracks", &[])
                    .await)
                .len(),
                2
            );
            albums[0].tracks.reset();
            assert_eq!(
                ok(session
                    .load_many_to_many_pk(
                        &cx,
                        &mut albums,
                        |a| &mut a.tracks,
                        |a| vec![a.id.unwrap().into()],
                        &link
                    )
                    .await),
                0
            );
        });
}

#[test]
fn incomplete_or_conflicting_alternate_graph_keys_require_rollback_without_null_links() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        for (tenant, code) in [(8, Some("wrong tenant")), (7, None)] {
            let mut session = Session::new(catalog_connection(&cx).await);
            let album = session.add(&catalog_album(7));
            let track = session.add(&catalog_track(tenant, code));
            session.link_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &track).unwrap();
            ok(session.savepoint(&cx, "queued_graph").await);
            assert!(matches!(session.flush(&cx).await,
                Outcome::Err(Error::Custom(message)) if message.contains("did not uniquely connect")));
            assert!(catalog_links(&cx, session.connection()).await.is_empty());
            assert!(matches!(session.commit(&cx).await,
                Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback_to(&cx, "queued_graph").await);
            assert_eq!(session.tracked::<CatalogAlbum>(&album).unwrap().id, None);
            assert_eq!(session.tracked::<CatalogTrack>(&track).unwrap().id, None);
            assert!(ok(session.connection().query(&cx, "SELECT id FROM catalog_albums", &[]).await).is_empty());
            // Both the graph and its invalid intent were restored; a retry
            // cannot acknowledge a silently discarded membership.
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            ok(session.rollback_to(&cx, "queued_graph").await);
            // Unlinking an absent association is still a no-op. Incomplete
            // alternate tuples must not force insertion of a NULL link.
            session.unlink_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &track).unwrap();
            ok(session.commit(&cx).await);
            assert!(catalog_links(&cx, session.connection()).await.is_empty());
            assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM catalog_tracks", &[]).await).len(), 1);
        }
    });
}

#[test]
fn alternate_graph_keys_reject_native_ambiguity_and_later_trigger_rewrites() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        for ambiguous in [true, false] {
            let conn = unconstrained_catalog_connection(&cx).await;
            if ambiguous {
                ok(conn.execute(&cx, "INSERT INTO catalog_tracks VALUES(50, 7, 'FIRST')", &[]).await);
            } else {
                ok(conn.execute(&cx,
                    "CREATE TRIGGER move_prior_key AFTER INSERT ON catalog_links WHEN NEW.track_key='second' BEGIN UPDATE catalog_tracks SET track_code='orphaned' WHERE tenant_id=NEW.tenant AND track_code='first'; END",
                    &[]).await);
            }
            let mut session = Session::new(conn);
            let album = session.add(&catalog_album(7));
            let first = session.add(&catalog_track(7, Some("first")));
            session.link_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &first).unwrap();
            if !ambiguous {
                let second = session.add(&catalog_track(7, Some("second")));
                session.link_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &second).unwrap();
            }
            assert!(matches!(session.flush(&cx).await,
                Outcome::Err(Error::Custom(message)) if message.contains("did not uniquely connect")));
            assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
            ok(session.rollback(&cx).await);
            assert!(catalog_links(&cx, session.connection()).await.is_empty());
            let rows = ok(session.connection().query(&cx, "SELECT id FROM catalog_tracks", &[]).await);
            assert_eq!(rows.len(), usize::from(ambiguous));
            assert!(ok(session.connection().query(&cx, "SELECT id FROM catalog_albums", &[]).await).is_empty());
        }

        let mut session = Session::new(unconstrained_catalog_connection(&cx).await);
        let album = session.add(&catalog_album(7));
        let track = session.add(&catalog_track(7, Some("first")));
        session.link_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &track).unwrap();
        ok(session.commit(&cx).await);
        ok(session.connection().execute(&cx, "INSERT INTO catalog_tracks VALUES(50, 7, 'FIRST')", &[]).await);
        session.unlink_tracked::<CatalogAlbum, CatalogTrack>(&album, "tracks", &track).unwrap();
        assert!(matches!(session.flush(&cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("more than one association or endpoint")));
        ok(session.rollback(&cx).await);
        assert_eq!(catalog_links(&cx, session.connection()).await.len(), 1);
    });
}

#[test]
fn alternate_shared_tuples_unlink_before_endpoint_deletes_and_replay_savepoints() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            for (delete_owner, delete_target) in [(true, false), (false, true), (true, true)] {
                let mut session = Session::new(catalog_connection(&cx).await);
                let owner = session.add(&catalog_album(7));
                let target = session.add(&catalog_track(7, Some("blue")));
                let other_owner = session.add(&catalog_album(8));
                let other_target = session.add(&catalog_track(8, Some("blue")));
                session
                    .link_tracked::<CatalogAlbum, CatalogTrack>(&owner, "tracks", &target)
                    .unwrap();
                session
                    .link_tracked::<CatalogAlbum, CatalogTrack>(
                        &other_owner,
                        "tracks",
                        &other_target,
                    )
                    .unwrap();
                ok(session.commit(&cx).await);
                // The stable tokens still identify these rows, but their cached
                // alternate values cannot be used for the deletion proof.
                ok(session
                    .connection()
                    .execute(
                        &cx,
                        "UPDATE catalog_tracks SET track_code='Live' WHERE tenant_id=7",
                        &[],
                    )
                    .await);
                session
                    .unlink_tracked::<CatalogAlbum, CatalogTrack>(&owner, "tracks", &target)
                    .unwrap();
                if delete_owner {
                    session.delete_tracked(&owner);
                }
                if delete_target {
                    session.delete_tracked(&target);
                }
                ok(session.savepoint(&cx, "alternate_delete").await);
                for replay in [false, true] {
                    if replay {
                        ok(session.rollback_to(&cx, "alternate_delete").await);
                        assert_eq!(catalog_links(&cx, session.connection()).await.len(), 2);
                        assert_eq!(
                            session.pending_delete_count(),
                            usize::from(delete_owner) + usize::from(delete_target)
                        );
                    }
                    ok(session.flush(&cx).await);
                    assert_eq!(
                        catalog_links(&cx, session.connection()).await,
                        [(8, "SERVER-DEFAULT".into(), "blue".into())]
                    );
                    assert_eq!(
                        stored_count(&cx, &session, "catalog_albums").await,
                        if delete_owner { 1 } else { 2 }
                    );
                    assert_eq!(
                        stored_count(&cx, &session, "catalog_tracks").await,
                        if delete_target { 1 } else { 2 }
                    );
                }
                ok(session.rollback(&cx).await);
                assert_eq!(catalog_links(&cx, session.connection()).await.len(), 2);
                assert_eq!(stored_count(&cx, &session, "catalog_albums").await, 2);
                assert_eq!(stored_count(&cx, &session, "catalog_tracks").await, 2);
                assert_eq!(session.pending_delete_count(), 0);
                // Queueing the explicit removal after deletion was scheduled is
                // equally valid; the alternate association must disappear first.
                if delete_owner {
                    session.delete_tracked(&owner);
                }
                if delete_target {
                    session.delete_tracked(&target);
                }
                session
                    .unlink_tracked::<CatalogAlbum, CatalogTrack>(&owner, "tracks", &target)
                    .unwrap();
                ok(session.commit(&cx).await);
                assert_eq!(
                    catalog_links(&cx, session.connection()).await,
                    [(8, "SERVER-DEFAULT".into(), "blue".into())]
                );
            }
        });
}

#[test]
fn alternate_unlink_delete_proofs_reject_ambiguity_and_restored_stored_memberships() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        for failure in ["ambiguous", "delete trigger", "later insert"] {
            let mut session = Session::new(unconstrained_catalog_connection(&cx).await);
            let owner = session.add(&catalog_album(7));
            let target = session.add(&catalog_track(7, Some("old")));
            session.link_tracked::<CatalogAlbum, CatalogTrack>(&owner, "tracks", &target).unwrap();
            ok(session.commit(&cx).await);
            for sql in [
                "UPDATE catalog_tracks SET track_code='Live' WHERE tenant_id=7",
                "UPDATE catalog_links SET track_key='LIVE' WHERE tenant=7",
            ] { ok(session.connection().execute(&cx, sql, &[]).await); }
            match failure {
                "ambiguous" => { ok(session.connection().execute(&cx,
                    "INSERT INTO catalog_tracks VALUES(50, 7, 'live')", &[]).await); }
                "delete trigger" => { ok(session.connection().execute(&cx,
                    "CREATE TRIGGER restore_alternate AFTER DELETE ON catalog_tracks WHEN OLD.tenant_id=7 BEGIN INSERT INTO catalog_links VALUES(7, 'STORED', 'LiVe'); END", &[]).await); }
                _ => {
                    ok(session.connection().execute(&cx,
                        "CREATE TRIGGER restore_alternate AFTER INSERT ON catalog_tracks WHEN NEW.tenant_id=8 BEGIN INSERT INTO catalog_links VALUES(7, 'STORED', 'LiVe'); END", &[]).await);
                    session.add(&catalog_track(8, Some("later")));
                }
            }
            session.unlink_tracked::<CatalogAlbum, CatalogTrack>(&owner, "tracks", &target).unwrap();
            session.delete_tracked(&target);
            let outcome = session.flush(&cx).await;
            let expected = if failure == "ambiguous" { "more than one association or endpoint" }
                else { "was restored after its endpoint deletion" };
            assert!(matches!(outcome, Outcome::Err(Error::Custom(message)) if message.contains(expected)), "{failure}");
            let target_rows = ok(session.connection().query(&cx,
                "SELECT id FROM catalog_tracks WHERE tenant_id=7", &[]).await);
            assert_eq!(target_rows.len(), if failure == "ambiguous" { 2 } else { 0 });
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback(&cx).await);
            assert_eq!(catalog_links(&cx, session.connection()).await.len(), 1);
            assert_eq!(stored_count(&cx, &session, "catalog_tracks").await, if failure == "ambiguous" { 2 } else { 1 });
            assert_eq!(stored_count(&cx, &session, "catalog_albums").await, 1);
        }
    });
}

#[test]
fn unlink_delete_accepts_null_alternate_keys_but_refuses_unproven_stored_scalars() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            for unsupported in [false, true] {
                let mut session = Session::new(catalog_connection(&cx).await);
                let owner = session.add(&catalog_album(7));
                let target = session.add(&catalog_track(7, unsupported.then_some("blue")));
                ok(session.commit(&cx).await);
                if unsupported {
                    ok(session
                        .connection()
                        .execute(
                            &cx,
                            "UPDATE catalog_tracks SET track_code=X'626C7565' WHERE tenant_id=7",
                            &[],
                        )
                        .await);
                }
                session
                    .unlink_tracked::<CatalogAlbum, CatalogTrack>(&owner, "tracks", &target)
                    .unwrap();
                session.delete_tracked(&target);
                if unsupported {
                    assert!(
                        matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                    if message.contains("requires native integer or text keys"))
                    );
                    assert_eq!(stored_count(&cx, &session, "catalog_tracks").await, 1);
                    assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
                    ok(session.rollback(&cx).await);
                } else {
                    ok(session.commit(&cx).await);
                    assert_eq!(stored_count(&cx, &session, "catalog_tracks").await, 0);
                }
                assert!(catalog_links(&cx, session.connection()).await.is_empty());
                assert_eq!(stored_count(&cx, &session, "catalog_albums").await, 1);
            }
        });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "shared_key_owners")]
struct SharedKeyOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(column = "owner_code", unique)]
    code: String,
    #[sqlmodel(relationship(
        model = "SharedKeyTarget",
        many_to_many,
        local_key = "owner_code",
        remote_key = "target_code",
        link_table(
            table = "shared_key_links",
            local_column = "common_key",
            remote_column = "common_key"
        )
    ))]
    targets: RelatedMany<SharedKeyTarget>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "shared_key_targets")]
struct SharedKeyTarget {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(column = "target_code", unique)]
    code: String,
}

#[test]
fn shared_keys_use_each_endpoints_collation_for_insertion_idempotency_and_removal() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let cx = Cx::for_testing();
        for (target_collation, owner_value, existing, expected) in [
            ("BINARY", "blue", None, "BLUE"),
            ("BINARY", "blue", Some("BLUE"), "BLUE"),
            // Neither endpoint's stored spelling satisfies the other policy,
            // but this third spelling is a valid already-stored association.
            ("RTRIM", "blue ", Some("BLUE "), "BLUE "),
        ] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "PRAGMA foreign_keys=ON".into(),
                "CREATE TABLE shared_key_owners(id INTEGER PRIMARY KEY, owner_code TEXT COLLATE NOCASE NOT NULL UNIQUE)".into(),
                format!("CREATE TABLE shared_key_targets(id INTEGER PRIMARY KEY, target_code TEXT COLLATE {target_collation} NOT NULL UNIQUE)"),
                "CREATE TABLE shared_key_links(common_key TEXT NOT NULL UNIQUE, FOREIGN KEY(common_key) REFERENCES shared_key_owners(owner_code), FOREIGN KEY(common_key) REFERENCES shared_key_targets(target_code))".into(),
            ] {
                ok(conn.execute(&cx, &sql, &[]).await);
            }
            ok(conn.execute(&cx, "INSERT INTO shared_key_owners VALUES(1, ?1)", &[owner_value.into()]).await);
            ok(conn.execute(&cx, "INSERT INTO shared_key_targets VALUES(2, 'BLUE')", &[]).await);
            if let Some(existing) = existing {
                ok(conn.execute(&cx, "INSERT INTO shared_key_links VALUES(?1)", &[existing.into()]).await);
            }
            let mut session = Session::new(conn);
            let owner = ok(session.get::<SharedKeyOwner>(&cx, 1).await).unwrap();
            let target = ok(session.get::<SharedKeyTarget>(&cx, 2).await).unwrap();
            let owner = ObjectKey::from_model(&owner);
            let target = ObjectKey::from_model(&target);
            for _ in 0..2 {
                session.link_tracked::<SharedKeyOwner, SharedKeyTarget>(&owner, "targets", &target).unwrap();
                ok(session.commit(&cx).await);
                let rows = ok(session.connection().query(&cx, "SELECT common_key FROM shared_key_links", &[]).await);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get_as::<String>(0).unwrap(), expected);
            }
            session.unlink_tracked::<SharedKeyOwner, SharedKeyTarget>(&owner, "targets", &target).unwrap();
            ok(session.savepoint(&cx, "shared_remove").await);
            ok(session.flush(&cx).await);
            assert!(ok(session.connection().query(&cx, "SELECT common_key FROM shared_key_links", &[]).await).is_empty());
            ok(session.rollback_to(&cx, "shared_remove").await);
            let rows = ok(session.connection().query(&cx, "SELECT common_key FROM shared_key_links", &[]).await);
            assert_eq!(rows[0].get_as::<String>(0).unwrap(), expected);
            ok(session.commit(&cx).await);
            assert!(ok(session.connection().query(&cx, "SELECT common_key FROM shared_key_links", &[]).await).is_empty());

            // The two captured endpoint values must keep their independent
            // comparison domains. In the RTRIM case the existing third
            // spelling is accepted by both, while neither endpoint spelling
            // can stand in for the other endpoint's captured value.
            ok(session.connection().execute(&cx, "PRAGMA foreign_keys=OFF", &[]).await);
            ok(session.connection().execute(&cx, "INSERT INTO shared_key_links VALUES(?1)", &[expected.into()]).await);
            ok(session.connection().execute(&cx, &format!(
                "CREATE TRIGGER restore_shared_key AFTER DELETE ON shared_key_targets BEGIN INSERT INTO shared_key_links VALUES('{expected}'); END"
            ), &[]).await);
            session.unlink_tracked::<SharedKeyOwner, SharedKeyTarget>(&owner, "targets", &target).unwrap();
            session.delete_tracked(&target);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains("was restored after its endpoint deletion")));
            assert_eq!(stored_count(&cx, &session, "shared_key_targets").await, 0);
            assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
            ok(session.rollback(&cx).await);
            assert_eq!(stored_count(&cx, &session, "shared_key_targets").await, 1);
            let rows = ok(session.connection().query(&cx, "SELECT common_key FROM shared_key_links", &[]).await);
            assert_eq!(rows[0].get_as::<String>(0).unwrap(), expected);
        }
    });
}
