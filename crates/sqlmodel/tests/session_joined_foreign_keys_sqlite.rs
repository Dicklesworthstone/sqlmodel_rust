#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel_session::ObjectState;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "offices")]
struct Office {
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "members", inheritance = "joined")]
struct Member {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(unique)]
    badge: String,
    #[sqlmodel(foreign_key = "offices.id")]
    office_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "staff", inherits = "Member")]
struct Staff {
    #[sqlmodel(parent)]
    member: Member,
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "seats")]
struct Seat {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "members.badge")]
    badge: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.scoped_offices")]
struct ScopedOffice {
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.scoped_members", inheritance = "joined")]
struct ScopedMember {
    #[sqlmodel(primary_key)]
    id: i64,
    badge: String,
    #[sqlmodel(foreign_key = "main.scoped_offices.id")]
    office_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.scoped_staff", inherits = "ScopedMember")]
struct ScopedStaff {
    #[sqlmodel(parent)]
    member: ScopedMember,
    #[sqlmodel(primary_key)]
    id: i64,
    role: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(
    table = "main.scoped_records",
    inheritance = "single",
    discriminator = "kind"
)]
struct ScopedRecord {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    kind: String,
    #[sqlmodel(foreign_key = "main.scoped_offices.id")]
    office_id: i64,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "ScopedRecord", discriminator_value = "note")]
struct ScopedNote {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "main.scoped_offices.id")]
    office_id: i64,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_parents")]
struct NativeParent {
    #[sqlmodel(primary_key)]
    code: String,
    #[sqlmodel(foreign_key = "native_parents.code")]
    ancestor_code: Option<String>,
    #[serde(skip)]
    #[sqlmodel(relationship(
        model = "NativeChild",
        remote_key = "parent_code",
        cascade_delete,
        passive_deletes
    ))]
    children: RelatedMany<NativeChild>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_children")]
struct NativeChild {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "native_parents.code", on_delete = "CASCADE")]
    parent_code: String,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.cascade_owners")]
struct CascadeOwner {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "CascadeStaff", local_keys = ["id", "tenant"],
        remote_keys = ["owner_id", "owner_tenant"], cascade_delete
    ))]
    staff: RelatedMany<CascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.cascade_bases", inheritance = "joined")]
struct CascadeBase {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    owner_tenant: Option<i64>,
    owner_id: Option<i64>,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_composite_parents")]
struct NativeCompositeParent {
    #[sqlmodel(primary_key)]
    tenant: String,
    #[sqlmodel(primary_key)]
    code: String,
    #[serde(skip)]
    #[sqlmodel(relationship(model = "NativeCompositeChild", local_keys = ["tenant", "code"],
        remote_keys = ["owner_tenant", "owner_code"], cascade_delete, passive_deletes))]
    children: RelatedMany<NativeCompositeChild>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_composite_children")]
struct NativeCompositeChild {
    #[sqlmodel(primary_key)]
    scope: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    owner_tenant: Option<String>,
    owner_code: Option<String>,
    label: String,
    #[serde(skip)]
    #[sqlmodel(relationship(model = "NativeCompositeParent",
        local_keys = ["owner_tenant", "owner_code"], remote_keys = ["tenant", "code"]))]
    parent: Related<NativeCompositeParent>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_alternate_parents")]
struct NativeAlternateParent {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(unique)]
    code: Option<String>,
    #[serde(skip)]
    #[sqlmodel(relationship(model = "NativeAlternateChild", local_keys = ["code"],
        remote_key = "owner_code", cascade_delete, passive_deletes))]
    children: RelatedMany<NativeAlternateChild>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_alternate_children")]
struct NativeAlternateChild {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "native_alternate_parents.code", on_delete = "CASCADE")]
    owner_code: Option<String>,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.cascade_staff", inherits = "CascadeBase")]
struct CascadeStaff {
    #[sqlmodel(parent)]
    base: CascadeBase,
    // Deliberately differs from the parent's declaration order.
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(primary_key)]
    tenant: i64,
    role: String,
    owner_scope: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.cascade_owners")]
struct PassiveCascadeOwner {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "CascadeStaff", local_keys = ["id", "tenant"],
        remote_keys = ["owner_id", "owner_tenant"], cascade_delete, passive_deletes
    ))]
    staff: RelatedMany<CascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.cascade_owners")]
struct MixedCascadeOwner {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "CascadeStaff", local_keys = ["id", "tenant"],
        remote_keys = ["owner_id", "owner_scope"], cascade_delete
    ))]
    staff: RelatedMany<CascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.cascade_owners")]
struct SharedPkCascadeOwner {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "CascadeStaff", local_keys = ["id", "tenant"],
        remote_keys = ["owner_id", "tenant"], cascade_delete
    ))]
    staff: RelatedMany<CascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.native_owner_bases", inheritance = "joined")]
struct NativeCascadeOwnerBase {
    #[sqlmodel(primary_key)]
    id: i64,
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.native_owners", inherits = "NativeCascadeOwnerBase")]
struct NativeCascadeOwner {
    #[sqlmodel(parent)]
    base: NativeCascadeOwnerBase,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "NativeCascadeStaff",
        local_key = "code",
        remote_key = "owner_code",
        cascade_delete
    ))]
    staff: RelatedMany<NativeCascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.native_owners", inherits = "NativeCascadeOwnerBase")]
struct NativePassiveCascadeOwner {
    #[sqlmodel(parent)]
    base: NativeCascadeOwnerBase,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "NativeCascadeStaff",
        local_key = "code",
        remote_key = "owner_code",
        cascade_delete,
        passive_deletes
    ))]
    staff: RelatedMany<NativeCascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.native_owners", inherits = "NativeCascadeOwnerBase")]
struct NumericNativeCascadeOwner {
    #[sqlmodel(parent)]
    base: NativeCascadeOwnerBase,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "NativeCascadeStaff",
        remote_key = "owner_code",
        cascade_delete
    ))]
    staff: RelatedMany<NativeCascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.native_bases", inheritance = "joined")]
struct NativeCascadeBase {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_code: Option<String>,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.native_staff", inherits = "NativeCascadeBase")]
struct NativeCascadeStaff {
    #[sqlmodel(parent)]
    base: NativeCascadeBase,
    #[sqlmodel(primary_key)]
    id: i64,
    role: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.local_owners")]
struct LocalCascadeOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "LocalCascadeStaff",
        remote_key = "owner_id",
        cascade_delete
    ))]
    staff: RelatedMany<LocalCascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.local_bases", inheritance = "joined")]
struct LocalCascadeBase {
    #[sqlmodel(primary_key)]
    id: i64,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_custom_parents")]
struct NativeCustomParent {
    #[sqlmodel(primary_key, sql_type = "TEXT")]
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "native_custom_children")]
struct NativeCustomChild {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "native_custom_parents.code")]
    owner_code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.local_staff", inherits = "LocalCascadeBase")]
struct LocalCascadeStaff {
    #[sqlmodel(parent)]
    base: LocalCascadeBase,
    #[sqlmodel(primary_key)]
    id: i64,
    owner_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.local_owners")]
struct NestedCascadeOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "NestedCascadeStaff",
        remote_key = "owner_id",
        cascade_delete
    ))]
    staff: RelatedMany<NestedCascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.local_staff", inherits = "LocalCascadeBase")]
struct NestedCascadeStaff {
    #[sqlmodel(parent)]
    base: LocalCascadeBase,
    #[sqlmodel(primary_key)]
    id: i64,
    owner_id: i64,
    #[sqlmodel(relationship(model = "CascadeLeaf", remote_key = "staff_id", cascade_delete))]
    leaves: RelatedMany<CascadeLeaf>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.cascade_leaves")]
struct CascadeLeaf {
    #[sqlmodel(primary_key)]
    id: i64,
    staff_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.text_owners")]
struct TextCascadeOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(model = "TextCascadeStaff", remote_key = "owner_id", cascade_delete))]
    staff: RelatedMany<TextCascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.text_bases", inheritance = "joined")]
struct TextCascadeBase {
    #[sqlmodel(primary_key)]
    id: String,
    owner_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.text_staff", inherits = "TextCascadeBase")]
struct TextCascadeStaff {
    #[sqlmodel(parent)]
    base: TextCascadeBase,
    #[sqlmodel(primary_key)]
    id: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.text_siblings", inherits = "TextCascadeBase")]
struct TextCascadeSibling {
    #[sqlmodel(parent)]
    base: TextCascadeBase,
    #[sqlmodel(primary_key)]
    id: String,
}

// A custom decoder may use a native-equivalent spelling without changing the
// Value variant. No primary-key assignment hook is needed for ordinary reads.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct NormalizedTextBase {
    id: String,
}

impl Model for NormalizedTextBase {
    const TABLE_NAME: &'static str = "main.text_bases";
    const PRIMARY_KEY: &'static [&'static str] = &["id"];

    fn fields() -> &'static [sqlmodel_core::FieldInfo] {
        &TextCascadeBase::fields()[..1]
    }

    fn to_row(&self) -> Vec<(&'static str, Value)> {
        vec![("id", self.id.clone().into())]
    }

    fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
        Ok(Self {
            id: row.get_named::<String>("id")?.to_ascii_lowercase(),
        })
    }

    fn primary_key_value(&self) -> Vec<Value> {
        vec![self.id.clone().into()]
    }

    fn is_new(&self) -> bool {
        false
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.uuid_owners")]
struct UuidCascadeOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(model = "UuidCascadeStaff", remote_key = "owner_id", cascade_delete))]
    staff: RelatedMany<UuidCascadeStaff>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.uuid_bases", inheritance = "joined")]
struct UuidCascadeBase {
    #[sqlmodel(primary_key, sql_type = "UUID")]
    id: [u8; 16],
    owner_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.uuid_staff", inherits = "UuidCascadeBase")]
struct UuidCascadeStaff {
    #[sqlmodel(parent)]
    base: UuidCascadeBase,
    #[sqlmodel(primary_key, sql_type = "UUID")]
    id: [u8; 16],
}

// A hand-written read model intentionally does not implement set_primary_key.
// Cache cleanup must still distinguish the deleted and unrelated UUID rows.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ManualUuidBase {
    id: [u8; 16],
}

impl sqlmodel_core::Model for ManualUuidBase {
    const TABLE_NAME: &'static str = "main.uuid_bases";
    const PRIMARY_KEY: &'static [&'static str] = &["id"];

    fn fields() -> &'static [sqlmodel_core::FieldInfo] {
        UuidCascadeBase::fields()
    }

    fn to_row(&self) -> Vec<(&'static str, Value)> {
        vec![("id", Value::Uuid(self.id))]
    }

    fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
        Ok(Self {
            id: row.get_named("id")?,
        })
    }

    fn primary_key_value(&self) -> Vec<Value> {
        vec![Value::Uuid(self.id)]
    }

    fn is_new(&self) -> bool {
        false
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.bound_owner_bases", inheritance = "joined")]
struct BoundOwnerBase {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(column = "owner_code", unique_group = "bound_owner_key")]
    code: String,
    #[sqlmodel(unique_group = "bound_owner_key")]
    scope: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.bound_owners", inherits = "BoundOwnerBase")]
struct BoundOwner {
    #[sqlmodel(parent)]
    base: BoundOwnerBase,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    role: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.bound_member_bases", inheritance = "joined")]
struct BoundMemberBase {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(
        column = "owner_ref",
        foreign_key = "main.bound_owner_bases.owner_code",
        foreign_key_group = "bound_member_owner"
    )]
    owner_code: Option<String>,
    #[sqlmodel(
        foreign_key = "main.bound_owner_bases.scope",
        foreign_key_group = "bound_member_owner"
    )]
    owner_scope: Option<i64>,
    label: String,
    #[sqlmodel(relationship(model = "BoundOwner", local_keys = ["owner_ref", "owner_scope"], remote_keys = ["owner_code", "scope"]))]
    owner: Lazy<BoundOwner>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.bound_members", inherits = "BoundMemberBase")]
struct BoundMember {
    #[sqlmodel(parent)]
    base: BoundMemberBase,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    #[sqlmodel(foreign_key = "main.bound_owners.id")]
    reviewer_id: Option<i64>,
    #[sqlmodel(relationship(model = "BoundOwner", local_key = "reviewer_id"))]
    reviewer: Lazy<BoundOwner>,
    #[sqlmodel(skip)]
    tamper_in_hook: bool,
}

impl sqlmodel_core::ModelEvents for BoundMember {
    fn before_insert(&mut self) -> Result<(), Error> {
        if self.tamper_in_hook {
            self.base.owner_code = Some("hook rewired the dependency".into());
        }
        Ok(())
    }

    fn before_update(&mut self) -> Result<(), Error> {
        if self.tamper_in_hook {
            self.base.owner_code = Some("update hook rewired the dependency".into());
        }
        Ok(())
    }
}

fn bound_owner(scope: i64, code: &str) -> BoundOwner {
    BoundOwner {
        base: BoundOwnerBase {
            id: None,
            code: code.into(),
            scope,
        },
        id: None,
        role: "owner".into(),
    }
}

fn bound_member() -> BoundMember {
    BoundMember {
        base: BoundMemberBase {
            id: None,
            owner_code: None,
            owner_scope: None,
            label: "unchanged".into(),
            owner: Lazy::empty(),
        },
        id: None,
        reviewer_id: None,
        reviewer: Lazy::empty(),
        tamper_in_hook: false,
    }
}

#[allow(clippy::unnecessary_wraps)] // Typed setter signature used by bind_relationship.
fn assign_bound_owner(member: &mut BoundMember, owner: &BoundOwner) -> Result<(), Error> {
    member.base.owner_code = Some(owner.base.code.clone());
    member.base.owner_scope = Some(owner.base.scope);
    Ok(())
}

async fn joined_binding_fixture(cx: &Cx) -> SqliteConnection {
    let conn = SqliteConnection::open_memory().unwrap();
    for sql in [
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE main.bound_owner_bases (id INTEGER PRIMARY KEY, owner_code TEXT COLLATE NOCASE NOT NULL, scope INTEGER NOT NULL, UNIQUE(owner_code,scope))",
        "CREATE TABLE main.bound_owners (id INTEGER PRIMARY KEY REFERENCES bound_owner_bases(id), role TEXT NOT NULL)",
        "CREATE TABLE main.bound_member_bases (id INTEGER PRIMARY KEY, owner_ref TEXT, owner_scope INTEGER, label TEXT NOT NULL, FOREIGN KEY(owner_ref,owner_scope) REFERENCES bound_owner_bases(owner_code,scope))",
        "CREATE TABLE main.bound_members (id INTEGER PRIMARY KEY REFERENCES bound_member_bases(id), reviewer_id INTEGER REFERENCES bound_owners(id))",
        "CREATE TRIGGER main.normalize_bound_owner AFTER INSERT ON bound_owner_bases BEGIN UPDATE bound_owner_bases SET owner_code=upper(NEW.owner_code) WHERE id=NEW.id; END",
        "CREATE TEMP TABLE bound_owner_bases (id INTEGER, owner_code TEXT, scope INTEGER)",
        "CREATE TEMP TABLE bound_owners (id INTEGER, role TEXT)",
    ] {
        ok(conn.execute(cx, sql, &[]).await);
    }
    conn
}

fn bind_joined_graph<C: Connection>(
    session: &mut Session<C>,
) -> (sqlmodel_session::ObjectKey, sqlmodel_session::ObjectKey) {
    let child = session.add(&bound_member());
    let owner = session.add(&bound_owner(7, "alpha"));
    session
        .bind_relationship::<BoundMember, BoundOwner>(&child, "owner", &owner, assign_bound_owner)
        .unwrap();
    session
        .bind_relationship::<BoundMember, BoundOwner>(
            &child,
            "reviewer",
            &owner,
            |child, parent| {
                child.reviewer_id = parent.id;
                Ok(())
            },
        )
        .unwrap();
    (child, owner)
}

#[test]
fn joined_relationship_bindings_propagate_generated_keys_and_stored_composite_keys() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        let cx = Cx::for_testing();
        let mut session = Session::new(joined_binding_fixture(&cx).await);
        let (child, owner) = bind_joined_graph(&mut session);
        ok(session.savepoint(&cx, "before_graph").await);
        ok(session.flush(&cx).await);
        let saved = session.tracked::<BoundMember>(&child).unwrap();
        let parent = session.tracked::<BoundOwner>(&owner).unwrap();
        assert!(saved.id.is_some());
        assert_eq!(saved.id, saved.base.id);
        assert_eq!(parent.id, parent.base.id);
        assert_eq!(saved.reviewer_id, parent.id);
        assert_eq!(saved.base.owner_scope, Some(7));
        assert_eq!(saved.base.owner_code.as_deref(), Some("ALPHA"));
        assert_eq!(saved.base.label, "unchanged");
        ok(session.rollback_to(&cx, "before_graph").await);
        let pending = session.tracked::<BoundMember>(&child).unwrap();
        assert_eq!(
            (pending.id, pending.base.id, pending.reviewer_id),
            (None, None, None)
        );
        assert!(pending.base.owner_code.is_none());
        assert!(session.tracked::<BoundOwner>(&owner).unwrap().id.is_none());
        for table in [
            "main.bound_owner_bases",
            "main.bound_owners",
            "main.bound_member_bases",
            "main.bound_members",
        ] {
            assert_eq!(table_count(&cx, session.connection(), table).await, 0);
        }
        ok(session.flush(&cx).await);
        ok(session.release(&cx, "before_graph").await);
        ok(session.commit(&cx).await);
        let saved = session.tracked::<BoundMember>(&child).unwrap();
        let loaded = ok(session.get::<BoundMember>(&cx, saved.id.unwrap()).await).unwrap();
        assert_eq!(loaded.base.owner_code.as_deref(), Some("ALPHA"));
        assert_eq!(
            loaded.reviewer_id,
            session.tracked::<BoundOwner>(&owner).unwrap().id
        );
        assert!(
            ok(session
                .connection()
                .query(&cx, "PRAGMA foreign_key_check", &[])
                .await)
            .is_empty()
        );
    });
}

#[test]
fn persistent_joined_bindings_move_both_physical_foreign_keys_before_deleting_the_old_parent() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        let cx = Cx::for_testing();
        let mut session = Session::new(joined_binding_fixture(&cx).await);
        let (child, old_owner) = bind_joined_graph(&mut session);
        ok(session.commit(&cx).await);
        let mut edited = session.tracked::<BoundMember>(&child).unwrap();
        let child_id = edited.id;
        let old_id = session.tracked::<BoundOwner>(&old_owner).unwrap().id;
        edited.base.label = "pending inherited edit".into();
        session.mark_dirty(&edited);
        session.enable_model_events::<BoundMember>();
        let owner = session.add(&bound_owner(9, "beta"));
        session.bind_relationship::<BoundMember, BoundOwner>(
            &child, "owner", &owner, assign_bound_owner,
        ).unwrap();
        session.bind_relationship::<BoundMember, BoundOwner>(
            &sqlmodel_session::ObjectKey::from_model(&edited), "reviewer", &owner,
            |child, parent| {
                child.reviewer_id = parent.id;
                Ok(())
            },
        ).unwrap();
        session.delete_tracked(&old_owner);
        ok(session.savepoint(&cx, "reparent_joined").await);
        for attempt in 0..2 {
            ok(session.flush(&cx).await);
            let saved = session.tracked::<BoundMember>(&child).unwrap();
            let parent = session.tracked::<BoundOwner>(&owner).unwrap();
            assert_eq!((saved.id, saved.base.id), (child_id, child_id));
            assert_eq!(saved.reviewer_id, parent.id);
            assert_ne!(saved.reviewer_id, old_id);
            assert_eq!(saved.base.owner_code.as_deref(), Some("BETA"));
            assert_eq!(saved.base.owner_scope, Some(9));
            assert_eq!(saved.base.label, "pending inherited edit");
            for table in ["main.bound_owner_bases", "main.bound_owners", "main.bound_member_bases", "main.bound_members"] {
                assert_eq!(table_count(&cx, session.connection(), table).await, 1, "{table}");
            }
            let rows = ok(session.connection().query(&cx,
                "SELECT b.owner_ref, b.owner_scope, b.label, c.reviewer_id FROM main.bound_member_bases b JOIN main.bound_members c ON c.id=b.id WHERE b.id=?",
                &[child_id.unwrap().into()],
            ).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_named::<String>("owner_ref").unwrap(), "BETA");
            assert_eq!(rows[0].get_named::<i64>("owner_scope").unwrap(), 9);
            assert_eq!(rows[0].get_named::<i64>("reviewer_id").unwrap(), parent.id.unwrap());
            if attempt == 0 {
                ok(session.rollback_to(&cx, "reparent_joined").await);
                let restored = session.tracked::<BoundMember>(&child).unwrap();
                assert_eq!(restored.base.owner_code.as_deref(), Some("ALPHA"));
                assert_eq!(restored.reviewer_id, old_id);
                assert_eq!(restored.base.label, "pending inherited edit");
                assert!(session.tracked::<BoundOwner>(&owner).unwrap().id.is_none());
            }
        }
        ok(session.release(&cx, "reparent_joined").await);
        ok(session.rollback(&cx).await);
        assert!(session.tracked::<BoundOwner>(&owner).is_none());
        let durable = ok(session.get::<BoundMember>(&cx, child_id.unwrap()).await).unwrap();
        assert_eq!(durable.base.owner_code.as_deref(), Some("ALPHA"));
        assert_eq!(durable.reviewer_id, old_id);
        assert_eq!(durable.base.label, "unchanged");
        assert!(ok(session.connection().query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
    });
}

#[test]
fn joined_reparenting_rejects_base_alias_writes_and_embedded_identity_changes() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        for delete_alias in [false, true] {
            let cx = Cx::for_testing();
            let mut session = Session::new(joined_binding_fixture(&cx).await);
            let (child, _) = bind_joined_graph(&mut session);
            ok(session.commit(&cx).await);
            let original = session.tracked::<BoundMember>(&child).unwrap();
            let mut alias = ok(session
                .get::<BoundMemberBase>(&cx, original.id.unwrap())
                .await)
            .unwrap();
            if delete_alias {
                session.delete(&alias);
            } else {
                alias.label = "competing base edit".into();
                session.mark_dirty(&alias);
            }
            let replacement = session.add(&bound_owner(8, "beta"));
            assert!(matches!(
                session.bind_relationship::<BoundMember, BoundOwner>(
                    &child, "owner", &replacement, assign_bound_owner,
                ),
                Err(Error::Custom(message)) if message.contains("overlapping model view")
            ));
            assert!(!session.in_transaction());
            session.expunge(&alias);
            session
                .bind_relationship::<BoundMember, BoundOwner>(
                    &child,
                    "owner",
                    &replacement,
                    |member, owner| {
                        assign_bound_owner(member, owner)?;
                        member.base.id = Some(999);
                        Ok(())
                    },
                )
                .unwrap();
            ok(session.savepoint(&cx, "invalid_identity").await);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            let pending = session.tracked::<BoundMember>(&child).unwrap();
            assert_eq!(
                (pending.id, pending.base.id),
                (original.id, original.base.id)
            );
            assert_eq!(pending.base.owner_code, original.base.owner_code);
            assert_eq!(session.pending_dirty_count(), 1);
            ok(session.rollback_to(&cx, "invalid_identity").await);
            session
                .bind_relationship::<BoundMember, BoundOwner>(
                    &child,
                    "owner",
                    &replacement,
                    assign_bound_owner,
                )
                .unwrap();
            ok(session.commit(&cx).await);
            let stored = ok(session.get::<BoundMember>(&cx, original.id.unwrap()).await).unwrap();
            assert_eq!((stored.id, stored.base.id), (original.id, original.base.id));
            assert_eq!(stored.base.owner_code.as_deref(), Some("BETA"));
        }
    });
}

#[test]
fn persistent_joined_bindings_reject_update_hook_rewiring_and_lost_physical_identity() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        for hook in [false, true] {
            let cx = Cx::for_testing();
            let mut session = Session::new(joined_binding_fixture(&cx).await);
            let (child, old_owner) = bind_joined_graph(&mut session);
            ok(session.commit(&cx).await);
            let mut edited = session.tracked::<BoundMember>(&child).unwrap();
            let original_reviewer = edited.reviewer_id;
            edited.tamper_in_hook = hook;
            session.mark_dirty(&edited);
            session.enable_model_events::<BoundMember>();
            let owner = session.add(&bound_owner(9, "beta"));
            session.bind_relationship::<BoundMember, BoundOwner>(
                &child, "owner", &owner, assign_bound_owner,
            ).unwrap();
            if !hook {
                ok(session.connection().execute(&cx,
                    "CREATE TRIGGER main.remove_rebound_child AFTER UPDATE ON bound_member_bases BEGIN DELETE FROM bound_members WHERE id=NEW.id; END", &[],
                ).await);
            }
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
            if hook {
                assert_eq!(session.tracked::<BoundMember>(&child).unwrap().base.owner_code.as_deref(), Some("ALPHA"));
            }
            ok(session.rollback(&cx).await);
            let saved = ok(session.get::<BoundMember>(&cx, edited.id.unwrap()).await).unwrap();
            assert_eq!(saved.base.owner_code.as_deref(), Some("ALPHA"));
            assert_eq!(saved.reviewer_id, original_reviewer);
            assert!(session.tracked::<BoundOwner>(&old_owner).is_some());
            assert_eq!(table_count(&cx, session.connection(), "main.bound_owners").await, 1);
            assert_eq!(table_count(&cx, session.connection(), "main.bound_members").await, 1);
        }
    });
}

#[test]
fn joined_bindings_reject_unrelated_parent_setter_edits_and_deferred_hook_rewiring() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        for hook in [false, true] {
            let cx = Cx::for_testing();
            let mut session = Session::new(joined_binding_fixture(&cx).await);
            session.enable_model_events::<BoundMember>();
            let mut model = bound_member();
            model.tamper_in_hook = hook;
            let child = session.add(&model);
            let owner = session.add(&bound_owner(7, "alpha"));
            session
                .bind_relationship::<BoundMember, BoundOwner>(
                    &child,
                    "owner",
                    &owner,
                    move |child, parent| {
                        assign_bound_owner(child, parent)?;
                        if !hook {
                            child.base.label = "illegal unrelated edit".into();
                        }
                        Ok(())
                    },
                )
                .unwrap();
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            let pending = session.tracked::<BoundMember>(&child).unwrap();
            assert_eq!(pending.base.label, "unchanged");
            assert!(pending.base.owner_code.is_none());
            assert_eq!(
                table_count(&cx, session.connection(), "main.bound_member_bases").await,
                0
            );
            assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
            ok(session.rollback(&cx).await);
            assert_eq!(
                table_count(&cx, session.connection(), "main.bound_owner_bases").await,
                0
            );
        }
    });
}

#[test]
fn joined_bindings_verify_the_final_target_identity_and_reject_pending_base_aliases() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        for orphan in [false, true] {
            let cx = Cx::for_testing();
            let mut session = Session::new(joined_binding_fixture(&cx).await);
            let owner = session.add(&bound_owner(7, "alpha"));
            session.add(&bound_owner(7, "beta"));
            ok(session.commit(&cx).await);
            let id = session.tracked::<BoundOwner>(&owner).unwrap().id.unwrap();
            let mut alias = ok(session.get::<BoundOwnerBase>(&cx, id).await).unwrap();
            let child = session.add(&bound_member());
            alias.code = "pending alias".into();
            session.mark_dirty(&alias);
            assert!(session.bind_relationship::<BoundMember, BoundOwner>(
                &child, "owner", &owner, assign_bound_owner,
            ).is_err(), "the joined target's base is the same physical entity");
            session.expunge(&alias);
            session.bind_relationship::<BoundMember, BoundOwner>(
                &child, "owner", &owner, assign_bound_owner,
            ).unwrap();
            let action = if orphan {
                format!("DELETE FROM bound_owners WHERE id={id}")
            } else {
                "UPDATE bound_member_bases SET owner_ref='BETA' WHERE id=NEW.id".into()
            };
            ok(session.connection().execute(&cx, &format!(
                "CREATE TRIGGER main.redirect_bound_member AFTER INSERT ON bound_members BEGIN {action}; END"
            ), &[]).await);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
            ok(session.rollback(&cx).await);
            assert_eq!(table_count(&cx, session.connection(), "main.bound_member_bases").await, 0);
            assert_eq!(table_count(&cx, session.connection(), "main.bound_members").await, 0);
            assert_eq!(table_count(&cx, session.connection(), "main.bound_owners").await, 2);
        }
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.final_bound_owners")]
struct FinalBoundOwner {
    #[sqlmodel(primary_key)]
    id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.final_bound_bases", inheritance = "joined")]
struct FinalBoundBase {
    #[sqlmodel(primary_key)]
    id: String,
    #[sqlmodel(unique)]
    code: Option<String>,
    #[sqlmodel(foreign_key = "main.final_bound_owners.id")]
    owner_id: Option<i64>,
    #[sqlmodel(relationship(model = "FinalBoundOwner", local_key = "owner_id"))]
    owner: Lazy<FinalBoundOwner>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.final_bound_rows", inherits = "FinalBoundBase")]
struct FinalBoundJoined {
    #[sqlmodel(parent)]
    base: FinalBoundBase,
    #[sqlmodel(primary_key)]
    id: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.final_bound_consumers")]
struct FinalBoundConsumer {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "main.final_bound_bases.code")]
    target_code: Option<String>,
    #[sqlmodel(relationship(
        model = "FinalBoundJoined",
        local_key = "target_code",
        remote_key = "code"
    ))]
    target: Lazy<FinalBoundJoined>,
}

#[test]
fn joined_bindings_reject_late_base_ambiguity_hidden_by_relationship_filters() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        for joined_is_parent in [false, true] {
            let cx = Cx::for_testing();
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE main.final_bound_owners (id INTEGER PRIMARY KEY)",
                // The index distinguishes stored identities that the native
                // joined-key comparison considers equal. Keep the physical
                // child unconstrained to exercise malformed external schemas.
                "CREATE TABLE main.final_bound_bases (id TEXT COLLATE NOCASE NOT NULL, code TEXT UNIQUE, owner_id INTEGER REFERENCES final_bound_owners(id), PRIMARY KEY(id COLLATE BINARY))",
                "CREATE TABLE main.final_bound_rows (id TEXT PRIMARY KEY)",
                "CREATE TABLE main.final_bound_consumers (id INTEGER PRIMARY KEY, target_code TEXT REFERENCES final_bound_bases(code))",
                "INSERT INTO main.final_bound_owners VALUES (1)",
                "CREATE TRIGGER main.add_ambiguous_bound_base AFTER INSERT ON final_bound_consumers BEGIN INSERT INTO final_bound_bases VALUES ('A',NULL,NULL); END",
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            if joined_is_parent {
                ok(conn
                    .execute(
                        &cx,
                        "INSERT INTO main.final_bound_bases VALUES ('a','primary',NULL)",
                        &[],
                    )
                    .await);
                ok(conn
                    .execute(&cx, "INSERT INTO main.final_bound_rows VALUES ('a')", &[])
                    .await);
            }
            let mut session = Session::new(conn);
            if joined_is_parent {
                let joined = ok(session.get::<FinalBoundJoined>(&cx, "a").await).unwrap();
                let parent = sqlmodel_session::ObjectKey::from_model(&joined);
                let consumer = session.add(&FinalBoundConsumer {
                    id: 1,
                    target_code: None,
                    target: Lazy::empty(),
                });
                session
                    .bind_relationship::<FinalBoundConsumer, FinalBoundJoined>(
                        &consumer,
                        "target",
                        &parent,
                        |child, parent| {
                            child.target_code = parent.base.code.clone();
                            Ok(())
                        },
                    )
                    .unwrap();
            } else {
                let owner = ok(session.get::<FinalBoundOwner>(&cx, 1).await).unwrap();
                let parent = sqlmodel_session::ObjectKey::from_model(&owner);
                let child = session.add(&FinalBoundJoined {
                    base: FinalBoundBase {
                        id: "a".into(),
                        code: Some("primary".into()),
                        owner_id: None,
                        owner: Lazy::empty(),
                    },
                    id: "a".into(),
                });
                session
                    .bind_relationship::<FinalBoundJoined, FinalBoundOwner>(
                        &child,
                        "owner",
                        &parent,
                        |child, parent| {
                            child.base.owner_id = Some(parent.id);
                            Ok(())
                        },
                    )
                    .unwrap();
                // This FK orders the consumer after both physical inserts and
                // their acknowledgement, without adding a second binding.
                session.add(&FinalBoundConsumer {
                    id: 1,
                    target_code: Some("primary".into()),
                    target: Lazy::empty(),
                });
            }
            let outcome = session.flush(&cx).await;
            assert!(
                matches!(&outcome, Outcome::Err(Error::Custom(message))
                    if message.contains("joined relationship endpoint")
                        && message.contains("one complete physical identity")),
                "joined_is_parent={joined_is_parent}: {outcome:?}"
            );
            assert_eq!(
                table_count(&cx, session.connection(), "main.final_bound_bases").await,
                2,
                "the late trigger must have introduced the ambiguity"
            );
            assert_eq!(
                table_count(&cx, session.connection(), "main.final_bound_consumers").await,
                1
            );
            assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
            ok(session.rollback(&cx).await);
            for table in ["main.final_bound_bases", "main.final_bound_rows"] {
                assert_eq!(
                    table_count(&cx, session.connection(), table).await,
                    if joined_is_parent { 1 } else { 0 }
                );
            }
            assert_eq!(
                table_count(&cx, session.connection(), "main.final_bound_consumers").await,
                0
            );
            assert_eq!(
                table_count(&cx, session.connection(), "main.final_bound_owners").await,
                1
            );
        }
    });
}

#[test]
fn joined_binding_cancellation_sweep_restores_every_physical_table() {
    use std::sync::atomic::Ordering::SeqCst;
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        let cx = Cx::for_testing();
        let mut baseline = Session::new(CascadeProbe::new(joined_binding_fixture(&cx).await));
        bind_joined_graph(&mut baseline);
        ok(baseline.flush(&cx).await);
        let checkpoints = baseline.connection().calls.load(SeqCst);
        assert!(
            checkpoints >= 8,
            "both physical inserts, stored readbacks and bindings must run"
        );
        ok(baseline.rollback(&cx).await);
        for checkpoint in 1..=checkpoints {
            let cx = Cx::for_testing();
            let mut session = Session::new(CascadeProbe::new(joined_binding_fixture(&cx).await));
            bind_joined_graph(&mut session);
            session.connection().arm(checkpoint);
            let outcome = session.flush(&cx).await;
            assert!(
                matches!(outcome, Outcome::Cancelled(_)),
                "checkpoint {checkpoint}: {outcome:?}"
            );
            session.connection().arm(0);
            let recovery = Cx::for_testing();
            ok(session.rollback(&recovery).await);
            for table in [
                "main.bound_owner_bases",
                "main.bound_owners",
                "main.bound_member_bases",
                "main.bound_members",
            ] {
                assert_eq!(
                    table_count(&recovery, session.connection(), table).await,
                    0,
                    "checkpoint {checkpoint}: {table}"
                );
            }
        }
    });
}

fn ok<T: std::fmt::Debug>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        other => panic!("unexpected outcome: {other:?}"),
    }
}

async fn cascade_fixture(cx: &Cx, passive: bool) -> SqliteConnection {
    let conn = SqliteConnection::open_memory().unwrap();
    let action = if passive { " ON DELETE CASCADE" } else { "" };
    for sql in [
        "PRAGMA foreign_keys = ON".to_string(),
        "CREATE TABLE main.cascade_owners (tenant INTEGER, id INTEGER, PRIMARY KEY (tenant,id))".into(),
        format!("CREATE TABLE main.cascade_bases (tenant INTEGER, id INTEGER, owner_tenant INTEGER, owner_id INTEGER, label TEXT NOT NULL, PRIMARY KEY (tenant,id), FOREIGN KEY (owner_tenant,owner_id) REFERENCES cascade_owners(tenant,id){action})"),
        format!("CREATE TABLE main.cascade_staff (id INTEGER, tenant INTEGER, role TEXT NOT NULL, owner_scope INTEGER NOT NULL, PRIMARY KEY (id,tenant), FOREIGN KEY (tenant,id) REFERENCES cascade_bases(tenant,id){action})"),
        "CREATE TABLE main.cascade_siblings (tenant INTEGER, id INTEGER, PRIMARY KEY (tenant,id), FOREIGN KEY (tenant,id) REFERENCES cascade_bases(tenant,id))".into(),
        "INSERT INTO main.cascade_owners VALUES (1,1),(1,2),(2,1)".into(),
        "INSERT INTO main.cascade_bases VALUES (1,10,1,1,'delete'),(1,11,1,1,'move'),(2,10,2,1,'other tenant'),(1,12,NULL,NULL,'base only'),(1,13,NULL,NULL,'sibling')".into(),
        "INSERT INTO main.cascade_staff VALUES (10,1,'first',1),(11,1,'second',1),(10,2,'other tenant',2)".into(),
        "INSERT INTO main.cascade_siblings VALUES (1,13)".into(),
        "CREATE TEMP TABLE cascade_bases (tenant INTEGER,id INTEGER,owner_tenant INTEGER,owner_id INTEGER,label TEXT)".into(),
        "CREATE TEMP TABLE cascade_staff (id INTEGER,tenant INTEGER,role TEXT)".into(),
        "INSERT INTO temp.cascade_bases VALUES (1,10,1,1,'shadow')".into(),
        "INSERT INTO temp.cascade_staff VALUES (10,1,'shadow')".into(),
    ] {
        ok(conn.execute(cx, &sql, &[]).await);
    }
    conn
}

async fn native_cascade_fixture(cx: &Cx, numeric: bool, action: &str) -> SqliteConnection {
    let conn = SqliteConnection::open_memory().unwrap();
    let target = if numeric { "id" } else { "code" };
    for sql in [
        "PRAGMA foreign_keys = ON".to_string(),
        "CREATE TABLE main.native_owner_bases (id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE NOT NULL)".into(),
        "CREATE TABLE main.native_owners (id INTEGER PRIMARY KEY REFERENCES native_owner_bases(id))".into(),
        format!("CREATE TABLE main.native_bases (id INTEGER PRIMARY KEY, owner_code TEXT REFERENCES native_owner_bases({target}) ON UPDATE CASCADE ON DELETE {action}, label TEXT NOT NULL)"),
        "CREATE TABLE main.native_staff (id INTEGER PRIMARY KEY REFERENCES native_bases(id) ON DELETE CASCADE, role TEXT NOT NULL)".into(),
        "INSERT INTO main.native_owner_bases VALUES (1,'Alpha'),(2,'Beta')".into(),
        "INSERT INTO main.native_owners VALUES (1),(2)".into(),
        if numeric {
            "INSERT INTO main.native_bases VALUES (10,'01','original'),(20,'02','unrelated')".into()
        } else {
            "INSERT INTO main.native_bases VALUES (10,'ALPHA','original'),(20,'BETA','unrelated')".into()
        },
        "INSERT INTO main.native_staff VALUES (10,'first'),(20,'other')".into(),
        "CREATE TEMP TABLE native_owner_bases (id INTEGER PRIMARY KEY, code TEXT)".into(),
        "INSERT INTO temp.native_owner_bases VALUES (1,'shadow')".into(),
    ] {
        ok(conn.execute(cx, &sql, &[]).await);
    }
    conn
}

async fn table_count(cx: &Cx, conn: &impl Connection, table: &str) -> i64 {
    let rows = ok(conn
        .query(cx, &format!("SELECT count(*) FROM {table}"), &[])
        .await);
    rows[0].get_as::<i64>(0).unwrap()
}

/// Runs the real driver, injecting cancellation before a delegated call or
/// withholding a successful child DELETE acknowledgement until its future is
/// dropped. Neither mode substitutes a mock database result.
struct CascadeProbe {
    inner: SqliteConnection,
    calls: std::sync::atomic::AtomicUsize,
    cancel_at: std::sync::atomic::AtomicUsize,
    hold_child_ack: std::sync::atomic::AtomicBool,
    child_ack_held: std::sync::atomic::AtomicBool,
    cancel_text_identity_probe: std::sync::atomic::AtomicBool,
}

impl CascadeProbe {
    fn new(inner: SqliteConnection) -> Self {
        Self {
            inner,
            calls: std::sync::atomic::AtomicUsize::new(0),
            cancel_at: std::sync::atomic::AtomicUsize::new(0),
            hold_child_ack: std::sync::atomic::AtomicBool::new(false),
            child_ack_held: std::sync::atomic::AtomicBool::new(false),
            cancel_text_identity_probe: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn arm(&self, call: usize) {
        self.calls.store(0, std::sync::atomic::Ordering::SeqCst);
        self.cancel_at
            .store(call, std::sync::atomic::Ordering::SeqCst);
    }

    fn before(&self, cx: &Cx) {
        use std::sync::atomic::Ordering::SeqCst;
        let call = self.calls.fetch_add(1, SeqCst) + 1;
        if call == self.cancel_at.load(SeqCst) {
            cx.set_cancel_requested(true);
        }
    }
}

impl Connection for CascadeProbe {
    type Tx<'conn>
        = <SqliteConnection as Connection>::Tx<'conn>
    where
        Self: 'conn;

    fn dialect(&self) -> sqlmodel_core::Dialect {
        self.inner.dialect()
    }

    async fn query(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<Vec<Row>, Error> {
        self.before(cx);
        self.inner.query(cx, sql, params).await
    }

    async fn query_one(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<Option<Row>, Error> {
        self.before(cx);
        if sql.starts_with("SELECT 1 FROM \"main\".\"text_bases\" WHERE (")
            && self
                .cancel_text_identity_probe
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            cx.set_cancel_requested(true);
        }
        self.inner.query_one(cx, sql, params).await
    }

    async fn execute(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<u64, Error> {
        use std::sync::atomic::Ordering::SeqCst;
        self.before(cx);
        let result = self.inner.execute(cx, sql, params).await;
        if matches!(&result, Outcome::Ok(_))
            && sql.starts_with("DELETE FROM \"main\".\"cascade_staff\"")
            && self.hold_child_ack.swap(false, SeqCst)
        {
            self.child_ack_held.store(true, SeqCst);
            std::future::pending::<()>().await;
        }
        result
    }

    async fn insert(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<i64, Error> {
        self.before(cx);
        self.inner.insert(cx, sql, params).await
    }

    async fn batch(
        &self,
        cx: &Cx,
        statements: &[(String, Vec<Value>)],
    ) -> Outcome<Vec<u64>, Error> {
        self.before(cx);
        self.inner.batch(cx, statements).await
    }

    async fn begin(&self, cx: &Cx) -> Outcome<Self::Tx<'_>, Error> {
        self.before(cx);
        self.inner.begin(cx).await
    }

    async fn begin_with(
        &self,
        cx: &Cx,
        isolation: sqlmodel_core::IsolationLevel,
    ) -> Outcome<Self::Tx<'_>, Error> {
        self.before(cx);
        self.inner.begin_with(cx, isolation).await
    }

    async fn commit_transaction(&self, cx: &Cx) -> Outcome<(), Error> {
        self.before(cx);
        self.inner.commit_transaction(cx).await
    }

    async fn rollback_transaction(&self, cx: &Cx) -> Outcome<(), Error> {
        self.before(cx);
        self.inner.rollback_transaction(cx).await
    }

    async fn prepare(
        &self,
        cx: &Cx,
        sql: &str,
    ) -> Outcome<sqlmodel_core::PreparedStatement, Error> {
        self.before(cx);
        self.inner.prepare(cx, sql).await
    }

    async fn query_prepared(
        &self,
        cx: &Cx,
        stmt: &sqlmodel_core::PreparedStatement,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        self.before(cx);
        self.inner.query_prepared(cx, stmt, params).await
    }

    async fn execute_prepared(
        &self,
        cx: &Cx,
        stmt: &sqlmodel_core::PreparedStatement,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        self.before(cx);
        self.inner.execute_prepared(cx, stmt, params).await
    }

    async fn ping(&self, cx: &Cx) -> Outcome<(), Error> {
        self.before(cx);
        self.inner.ping(cx).await
    }

    async fn close(self, cx: &Cx) -> sqlmodel_core::Result<()> {
        self.inner.close(cx).await
    }
}

async fn loaded_cascade(
    cx: &Cx,
) -> (
    Session<CascadeProbe>,
    CascadeOwner,
    CascadeStaff,
    CascadeBase,
) {
    loaded_cascade_with_owner::<CascadeOwner>(cx, false).await
}

async fn loaded_cascade_with_owner<
    M: Model + Clone + std::fmt::Debug + Serialize + serde::de::DeserializeOwned + 'static,
>(
    cx: &Cx,
    passive: bool,
) -> (Session<CascadeProbe>, M, CascadeStaff, CascadeBase) {
    let mut session = Session::new(CascadeProbe::new(cascade_fixture(cx, passive).await));
    let owner = ok(session
        .get_by_pk::<M>(cx, &[Value::BigInt(1), Value::BigInt(1)])
        .await)
    .unwrap();
    let child = ok(session
        .get_by_pk::<CascadeStaff>(cx, &[Value::BigInt(10), Value::BigInt(1)])
        .await)
    .unwrap();
    let base = ok(session
        .get_by_pk::<CascadeBase>(cx, &[Value::BigInt(1), Value::BigInt(10)])
        .await)
    .unwrap();
    ok(session.begin(cx).await);
    session.connection().arm(0);
    (session, owner, child, base)
}

async fn assert_cascade_rollback_restored<C: Connection>(
    cx: &Cx,
    session: &mut Session<C>,
    child: &CascadeStaff,
    base: &CascadeBase,
) {
    assert!(session.is_expired(child));
    assert!(session.is_expired(base));
    assert_eq!(session.pending_delete_count(), 0);
    let restored_child = ok(session
        .get_by_pk::<CascadeStaff>(cx, &[Value::BigInt(10), Value::BigInt(1)])
        .await)
    .unwrap();
    assert_eq!(restored_child.role, "first");
    assert_eq!(restored_child.base.label, "delete");
    assert_eq!(
        (
            restored_child.base.owner_tenant,
            restored_child.base.owner_id
        ),
        (Some(1), Some(1))
    );
    let restored_base = ok(session
        .get_by_pk::<CascadeBase>(cx, &[Value::BigInt(1), Value::BigInt(10)])
        .await)
    .unwrap();
    assert_eq!(restored_base.label, "delete");
    assert_eq!(
        (restored_base.owner_tenant, restored_base.owner_id),
        (Some(1), Some(1))
    );
    assert_eq!(
        session.object_state(&restored_child),
        Some(ObjectState::Persistent)
    );
    assert_eq!(
        session.object_state(&restored_base),
        Some(ObjectState::Persistent)
    );
}

#[test]
fn joined_cascades_match_inherited_owner_collation_in_active_and_passive_modes() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for passive in [false, true] {
            let action = if passive { "CASCADE" } else { "NO ACTION" };
            let mut session = Session::new(native_cascade_fixture(&cx, false, action).await);
            let child = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
            let base = ok(session.get::<NativeCascadeBase>(&cx, 10_i64).await).unwrap();
            let unrelated = ok(session.get::<NativeCascadeStaff>(&cx, 20_i64).await).unwrap();
            if passive {
                let owner = ok(session.get::<NativePassiveCascadeOwner>(&cx, 1_i64).await).unwrap();
                assert_eq!(owner.base.code, "Alpha");
                session.delete(&owner);
            } else {
                let owner = ok(session.get::<NativeCascadeOwner>(&cx, 1_i64).await).unwrap();
                assert_eq!(owner.base.code, "Alpha");
                session.delete(&owner);
            }
            assert_eq!(child.base.owner_code.as_deref(), Some("ALPHA"));
            ok(session.flush(&cx).await);
            assert!(!session.contains(&child));
            assert!(!session.contains(&base));
            assert!(session.contains(&unrelated));
            for table in [
                "main.native_owners",
                "main.native_owner_bases",
                "main.native_staff",
                "main.native_bases",
            ] {
                assert_eq!(table_count(&cx, session.connection(), table).await, 1);
            }
            assert_eq!(
                table_count(&cx, session.connection(), "temp.native_owner_bases").await,
                1
            );
            assert!(
                ok(session
                    .connection()
                    .query(&cx, "PRAGMA foreign_key_check", &[])
                    .await)
                .is_empty()
            );
            ok(session.rollback(&cx).await);
            assert!(session.is_expired(&child));
            assert!(session.is_expired(&base));
            let restored = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
            assert_eq!(restored.base.owner_code.as_deref(), Some("ALPHA"));
        }
    });
}

#[test]
fn joined_cascades_apply_numeric_owner_affinity_to_text_foreign_keys() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let mut session = Session::new(native_cascade_fixture(&cx, true, "NO ACTION").await);
        let owner = ok(session.get::<NumericNativeCascadeOwner>(&cx, 1_i64).await).unwrap();
        let child = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
        let unrelated = ok(session.get::<NativeCascadeStaff>(&cx, 20_i64).await).unwrap();
        assert_eq!(child.base.owner_code.as_deref(), Some("01"));
        session.delete(&owner);
        ok(session.flush(&cx).await);
        assert!(!session.contains(&child));
        assert!(session.contains(&unrelated));
        assert_eq!(
            table_count(&cx, session.connection(), "main.native_staff").await,
            1
        );
        assert_eq!(
            table_count(&cx, session.connection(), "main.native_bases").await,
            1
        );
        assert!(
            ok(session
                .connection()
                .query(&cx, "PRAGMA foreign_key_check", &[])
                .await)
            .is_empty()
        );
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
        assert_eq!(restored.base.owner_code.as_deref(), Some("01"));
    });
}

#[test]
fn passive_joined_set_null_preserves_queued_edits_and_rollback() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for base_view in [false, true] {
            let mut session = Session::new(native_cascade_fixture(&cx, false, "SET NULL").await);
            let owner = ok(session.get::<NativePassiveCascadeOwner>(&cx, 1_i64).await).unwrap();
            let mut child = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
            let mut base = ok(session.get::<NativeCascadeBase>(&cx, 10_i64).await).unwrap();
            if base_view {
                base.label = "edited".into();
                session.mark_dirty(&base);
            } else {
                child.base.label = "edited".into();
                session.mark_dirty(&child);
            }
            session.delete(&owner);
            ok(session.flush(&cx).await);
            assert!(session.contains(&child));
            assert!(session.contains(&base));
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(
                table_count(&cx, session.connection(), "main.native_staff").await,
                2
            );
            let stored = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
            assert_eq!(stored.base.owner_code, None);
            assert_eq!(stored.base.label, "edited");
            assert!(
                ok(session
                    .connection()
                    .query(&cx, "PRAGMA foreign_key_check", &[])
                    .await)
                .is_empty()
            );
            ok(session.rollback(&cx).await);
            assert!(session.is_expired(&child));
            assert!(session.is_expired(&base));
            assert_eq!(session.pending_delete_count(), 0);
            let restored = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
            assert_eq!(restored.base.owner_code.as_deref(), Some("ALPHA"));
            assert_eq!(restored.base.label, "original");
        }
    });
}

#[test]
fn joined_cascades_reread_alternate_owner_keys_after_predelete_saves() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = native_cascade_fixture(&cx, false, "NO ACTION").await;
        for sql in [
            "INSERT INTO main.native_bases VALUES (11,'ALPHA','remaining')",
            "INSERT INTO main.native_staff VALUES (11,'remaining')",
            "CREATE TRIGGER main.rename_owner AFTER UPDATE OF owner_code ON native_bases WHEN OLD.id = 10 AND NEW.owner_code = 'BETA' BEGIN UPDATE native_owner_bases SET code = 'Renamed' WHERE id = 1; END",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let owner = ok(session.get::<NativeCascadeOwner>(&cx, 1_i64).await).unwrap();
        let mut moving = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
        let remaining = ok(session.get::<NativeCascadeStaff>(&cx, 11_i64).await).unwrap();
        moving.base.owner_code = Some("BETA".into());
        session.mark_dirty(&moving);
        session.delete(&owner);
        ok(session.flush(&cx).await);
        assert!(session.contains(&moving));
        assert!(!session.contains(&remaining));
        assert_eq!(table_count(&cx, session.connection(), "main.native_staff").await, 2);
        let rows = ok(session.connection().query(&cx, "SELECT owner_code FROM main.native_bases WHERE id = 10", &[]).await);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "BETA");
        assert!(ok(session.connection().query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<NativeCascadeStaff>(&cx, 10_i64).await).unwrap();
        assert_eq!(restored.base.owner_code.as_deref(), Some("ALPHA"));
        assert!(ok(session.get::<NativeCascadeStaff>(&cx, 11_i64).await).is_some());
    });
}

#[test]
fn joined_cascades_keep_native_child_base_and_sibling_identity_spellings() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.text_owners (id INTEGER PRIMARY KEY)",
            "CREATE TABLE main.text_bases (id TEXT COLLATE NOCASE PRIMARY KEY,owner_id INTEGER REFERENCES text_owners(id))",
            "CREATE TABLE main.text_staff (id TEXT COLLATE NOCASE PRIMARY KEY REFERENCES text_bases(id))",
            "CREATE TABLE main.text_siblings (id TEXT COLLATE NOCASE PRIMARY KEY REFERENCES text_bases(id) ON DELETE CASCADE)",
            "INSERT INTO main.text_owners VALUES (1),(2)",
            "INSERT INTO main.text_bases VALUES ('ALPHA',1),('BETA',2)",
            "INSERT INTO main.text_staff VALUES ('alpha'),('beta')",
            "INSERT INTO main.text_siblings VALUES ('AlPhA'),('bEtA')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(CascadeProbe::new(conn));
        let owner = ok(session.get::<TextCascadeOwner>(&cx, 1_i64).await).unwrap();
        let base = ok(session.get::<TextCascadeBase>(&cx, "ALPHA").await).unwrap();
        let child = ok(session.get::<TextCascadeStaff>(&cx, "alpha").await).unwrap();
        let sibling = ok(session.get::<TextCascadeSibling>(&cx, "AlPhA").await).unwrap();
        let unrelated = ok(session.get::<TextCascadeBase>(&cx, "BETA").await).unwrap();
        let normalized = ok(session.get::<NormalizedTextBase>(&cx, "ALPHA").await).unwrap();
        let unrelated_normalized = ok(session.get::<NormalizedTextBase>(&cx, "BETA").await).unwrap();
        assert_eq!(normalized.id, "alpha");
        assert_eq!(unrelated_normalized.id, "beta");
        assert_eq!(child.id, "alpha");
        assert_eq!(child.base.id, "ALPHA");
        assert_eq!(sibling.id, "AlPhA");
        assert_eq!(sibling.base.id, "ALPHA");
        session.delete(&owner);
        ok(session.flush(&cx).await);
        assert!(!session.contains(&base));
        assert!(!session.contains(&child));
        assert!(!session.contains(&sibling));
        assert!(session.contains(&unrelated));
        assert!(!session.contains(&normalized));
        assert!(ok(session.get::<NormalizedTextBase>(&cx, "alpha").await).is_none());
        assert_eq!(session.object_state(&unrelated_normalized), Some(ObjectState::Persistent));
        assert_eq!(ok(session.get::<NormalizedTextBase>(&cx, "beta").await).unwrap().id, "beta");
        for table in ["main.text_bases", "main.text_staff", "main.text_siblings"] {
            assert_eq!(table_count(&cx, session.connection(), table).await, 1);
        }
        ok(session.rollback(&cx).await);
        assert!(session.contains(&base));
        assert!(session.contains(&child));
        assert!(session.contains(&sibling));
        assert!(session.is_expired(&normalized));
        assert_eq!(session.pending_delete_count(), 0);
        let restored = ok(session.get::<NormalizedTextBase>(&cx, "alpha").await).unwrap();
        assert_eq!(restored.id, "alpha");
        assert_eq!(session.object_state(&restored), Some(ObjectState::Persistent));
        assert_eq!(table_count(&cx, session.connection(), "main.text_bases").await, 2);

        // Interrupt the new native identity probe before any physical DELETE.
        // A cancelled comparison must retain every view and require rollback.
        session.connection().cancel_text_identity_probe.store(true, std::sync::atomic::Ordering::SeqCst);
        session.delete(&owner);
        let cancellation = Cx::for_testing();
        let outcome = session.flush(&cancellation).await;
        assert!(matches!(outcome, Outcome::Cancelled(_)), "{outcome:?}");
        assert!(!session.connection().cancel_text_identity_probe.load(std::sync::atomic::Ordering::SeqCst));
        for table in ["main.text_bases", "main.text_staff", "main.text_siblings"] {
            assert_eq!(table_count(&cx, session.connection(), table).await, 2);
        }
        assert_eq!(session.object_state(&restored), Some(ObjectState::Persistent));
        let commit = session.commit(&cx).await;
        assert!(matches!(commit, Outcome::Err(Error::Transaction(ref error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired), "{commit:?}");
        ok(session.rollback(&cx).await);
        assert!(session.is_expired(&normalized));
        assert_eq!(session.pending_delete_count(), 0);
        let restored = ok(session.get::<NormalizedTextBase>(&cx, "alpha").await).unwrap();
        assert_eq!(restored.id, "alpha");
        assert_eq!(session.object_state(&restored), Some(ObjectState::Persistent));
    });
}

#[test]
fn joined_cascades_decode_uuid_keys_and_keep_unrelated_manual_models() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.uuid_owners (id INTEGER PRIMARY KEY)",
            "CREATE TABLE main.uuid_bases (id BLOB PRIMARY KEY,owner_id INTEGER REFERENCES uuid_owners(id))",
            "CREATE TABLE main.uuid_staff (id BLOB PRIMARY KEY REFERENCES uuid_bases(id))",
            "INSERT INTO main.uuid_owners VALUES (1),(2)",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let first = [0x11_u8; 16];
        let second = [0x22_u8; 16];
        for (id, owner) in [(first, 1_i64), (second, 2_i64)] {
            ok(conn.execute(&cx, "INSERT INTO main.uuid_bases VALUES (?1,?2)", &[Value::Uuid(id), Value::BigInt(owner)]).await);
            ok(conn.execute(&cx, "INSERT INTO main.uuid_staff VALUES (?1)", &[Value::Uuid(id)]).await);
        }
        let mut session = Session::new(conn);
        let owner = ok(session.get::<UuidCascadeOwner>(&cx, 1_i64).await).unwrap();
        let base = ok(session.get::<UuidCascadeBase>(&cx, first).await).unwrap();
        let child = ok(session.get::<UuidCascadeStaff>(&cx, first).await).unwrap();
        let manual = ok(session.get::<ManualUuidBase>(&cx, first).await).unwrap();
        let unrelated = ok(session.get::<ManualUuidBase>(&cx, second).await).unwrap();
        session.delete(&owner);
        ok(session.flush(&cx).await);
        assert!(!session.contains(&base));
        assert!(!session.contains(&child));
        assert!(!session.contains(&manual));
        assert!(session.contains(&unrelated));
        assert_eq!(table_count(&cx, session.connection(), "main.uuid_bases").await, 1);
        assert_eq!(table_count(&cx, session.connection(), "main.uuid_staff").await, 1);
        ok(session.rollback(&cx).await);
        assert!(session.contains(&base));
        assert!(session.contains(&child));
        assert!(session.contains(&manual));
        assert!(session.contains(&unrelated));
        assert_eq!(table_count(&cx, session.connection(), "main.uuid_bases").await, 2);
    });
}

#[test]
fn joined_cascade_cancellation_sweep_rolls_back_both_tables_and_identities() {
    use std::sync::atomic::Ordering::SeqCst;
    async fn sweep<
        M: Model + Clone + std::fmt::Debug + Serialize + serde::de::DeserializeOwned + 'static,
    >(
        passive: bool,
    ) {
        let cx = Cx::for_testing();
        let (mut session, owner, _, _) = loaded_cascade_with_owner::<M>(&cx, passive).await;
        session.delete(&owner);
        ok(session.flush(&cx).await);
        let checkpoints = session.connection().calls.load(SeqCst);
        assert!(checkpoints >= 4, "capture, child, base and owner must run");
        ok(session.rollback(&cx).await);

        for checkpoint in 1..=checkpoints {
            let cx = Cx::for_testing();
            let (mut session, owner, child, base) =
                loaded_cascade_with_owner::<M>(&cx, passive).await;
            session.delete(&owner);
            session.connection().arm(checkpoint);
            let result = session.flush(&cx).await;
            assert!(
                matches!(result, Outcome::Cancelled(_)),
                "checkpoint {checkpoint}: {result:?}"
            );
            let recovery = Cx::for_testing();
            session.connection().arm(0);
            let commit = session.commit(&recovery).await;
            assert!(
                matches!(commit, Outcome::Err(Error::Transaction(ref error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired),
                "{commit:?}"
            );
            ok(session.rollback(&recovery).await);
            assert!(session.contains(&child), "child at checkpoint {checkpoint}");
            assert!(session.contains(&base), "base at checkpoint {checkpoint}");
            assert_cascade_rollback_restored(&recovery, &mut session, &child, &base).await;
            assert_eq!(
                table_count(&recovery, session.connection(), "main.cascade_staff").await,
                3
            );
            assert_eq!(
                table_count(&recovery, session.connection(), "main.cascade_bases").await,
                5
            );
            assert_eq!(
                table_count(&recovery, session.connection(), "main.cascade_owners").await,
                3
            );
            assert!(
                ok(session
                    .connection()
                    .query(&recovery, "PRAGMA foreign_key_check", &[])
                    .await)
                .is_empty()
            );
        }
    }
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    rt.block_on(async {
        sweep::<CascadeOwner>(false).await;
        sweep::<PassiveCascadeOwner>(true).await;
    });
}

#[test]
fn dropped_joined_cascade_acknowledgement_keeps_recovery_and_cached_objects() {
    use std::sync::atomic::Ordering::SeqCst;
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let (mut session, owner, child, base) = loaded_cascade(&cx).await;
        session.connection().hold_child_ack.store(true, SeqCst);
        session.delete(&owner);
        let mut flush = Box::pin(session.flush(&cx));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(flush.as_mut(), &mut context).is_pending());
        drop(flush);
        assert!(session.connection().child_ack_held.load(SeqCst));
        assert!(session.contains(&child));
        assert!(session.contains(&base));
        assert_eq!(session.object_state(&child), Some(ObjectState::Persistent));
        assert_eq!(session.object_state(&base), Some(ObjectState::Persistent));
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_staff").await, 1);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_bases").await, 5);
        let commit = session.commit(&cx).await;
        assert!(matches!(commit, Outcome::Err(Error::Transaction(ref error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired), "{commit:?}");
        ok(session.rollback(&cx).await);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_staff").await, 3);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_bases").await, 5);
        assert!(session.contains(&child));
        assert!(session.contains(&base));
        assert_cascade_rollback_restored(&cx, &mut session, &child, &base).await;
    });
}

#[test]
fn joined_cascade_rejects_resurrected_dependents_before_retiring_cached_aliases() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for (table, restore_child) in [("main.cascade_bases", false), ("main.cascade_staff", true)] {
            let (mut session, owner, child, base) = loaded_cascade(&cx).await;
            let child_sql = if restore_child {
                "INSERT INTO cascade_staff VALUES (OLD.id,OLD.tenant,'replacement',1);"
            } else {
                ""
            };
            // Detach the replacement from its former owner so even an enforcing
            // database would let the owner's subsequent DELETE commit.
            let trigger = format!("CREATE TRIGGER main.restore_dependent AFTER DELETE ON cascade_bases WHEN OLD.tenant=1 AND OLD.id=10 BEGIN INSERT INTO cascade_bases VALUES (OLD.tenant,OLD.id,NULL,NULL,'replacement'); {child_sql} END");
            ok(session.connection().execute(&cx, &trigger, &[]).await);
            session.delete(&owner);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains("left a captured primary key") && message.contains(table)));
            assert!(session.contains(&child));
            assert!(session.contains(&base));
            assert_eq!(session.pending_delete_count(), 1);
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback(&cx).await);
            assert_cascade_rollback_restored(&cx, &mut session, &child, &base).await;
        }
    });
}

#[test]
fn rejected_joined_base_delete_cannot_commit_the_child_delete() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let (mut session, owner, child, base) = loaded_cascade(&cx).await;
        ok(session.connection().execute(&cx,
            "CREATE TRIGGER main.reject_base BEFORE DELETE ON cascade_bases WHEN OLD.tenant = 1 BEGIN SELECT RAISE(ABORT,'base rejected'); END", &[],
        ).await);
        session.delete(&owner);
        let failure = session.flush(&cx).await;
        assert!(matches!(failure, Outcome::Err(ref error) if error.to_string().contains("base rejected")), "{failure:?}");
        assert!(session.contains(&child));
        assert!(session.contains(&base));
        assert_eq!(session.object_state(&child), Some(ObjectState::Persistent));
        assert_eq!(session.object_state(&base), Some(ObjectState::Persistent));
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_staff").await, 1);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_bases").await, 5);
        assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(ref error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
        ok(session.rollback(&cx).await);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_staff").await, 3);
        assert!(session.contains(&child));
        assert!(session.contains(&base));
        assert_cascade_rollback_restored(&cx, &mut session, &child, &base).await;
    });
}

#[test]
fn joined_cascades_use_inherited_composite_keys_and_preserve_pending_moves_and_rollback() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for base_view in [false, true] {
            let mut session = Session::new(cascade_fixture(&cx, false).await);
            let owner_key = [Value::BigInt(1), Value::BigInt(1)];
            let child_key = [Value::BigInt(10), Value::BigInt(1)];
            let base_key = [Value::BigInt(1), Value::BigInt(10)];
            let owner = ok(session.get_by_pk::<CascadeOwner>(&cx, &owner_key).await).unwrap();
            let child = ok(session.get_by_pk::<CascadeStaff>(&cx, &child_key).await).unwrap();
            let base = ok(session.get_by_pk::<CascadeBase>(&cx, &base_key).await).unwrap();
            let mut moving = ok(session
                .get_by_pk::<CascadeStaff>(&cx, &[Value::BigInt(11), Value::BigInt(1)])
                .await)
            .unwrap();
            if base_view {
                let mut moving_base = ok(session
                    .get_by_pk::<CascadeBase>(&cx, &[Value::BigInt(1), Value::BigInt(11)])
                    .await)
                .unwrap();
                moving_base.owner_id = Some(2);
                session.mark_dirty(&moving_base);
            } else {
                moving.base.owner_id = Some(2);
                session.mark_dirty(&moving);
            }
            session.delete(&owner);
            ok(session.flush(&cx).await);
            assert!(!session.contains(&child));
            assert!(!session.contains(&base));
            assert!(session.contains(&moving));
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_staff").await,
                2
            );
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_bases").await,
                4
            );
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_owners").await,
                2
            );
            let rows = ok(session
                .connection()
                .query(
                    &cx,
                    "SELECT owner_id FROM main.cascade_bases WHERE tenant = 1 AND id = 11",
                    &[],
                )
                .await);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 2);

            ok(session.rollback(&cx).await);
            assert!(
                session.contains(&child),
                "rollback restores cascaded child identity"
            );
            assert!(
                session.contains(&base),
                "rollback restores the separate base identity"
            );
            assert!(ok(session.get_by_pk::<CascadeStaff>(&cx, &child_key).await).is_some());
            let restored = ok(session
                .get_by_pk::<CascadeStaff>(&cx, &[Value::BigInt(11), Value::BigInt(1)])
                .await)
            .unwrap();
            assert_eq!(restored.base.owner_id, Some(1));
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_bases").await,
                5
            );

            let owner = ok(session.get_by_pk::<CascadeOwner>(&cx, &owner_key).await).unwrap();
            session.delete(&owner);
            ok(session.commit(&cx).await);
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_staff").await,
                1
            );
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_bases").await,
                3
            );
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_siblings").await,
                1
            );
            assert_eq!(
                table_count(&cx, session.connection(), "temp.cascade_staff").await,
                1
            );
            assert_eq!(
                table_count(&cx, session.connection(), "temp.cascade_bases").await,
                1
            );
            assert!(
                ok(session
                    .connection()
                    .query(&cx, "PRAGMA foreign_key_check", &[])
                    .await)
                .is_empty()
            );
            // Unequal tuple components make the declared source-key order observable.
            let other_owner = ok(session
                .get_by_pk::<CascadeOwner>(&cx, &[Value::BigInt(2), Value::BigInt(1)])
                .await)
            .unwrap();
            session.delete(&other_owner);
            ok(session.commit(&cx).await);
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_staff").await,
                0
            );
            assert_eq!(
                table_count(&cx, session.connection(), "main.cascade_bases").await,
                2
            );
        }
    });
}

#[test]
fn shared_primary_key_components_preserve_base_only_relationship_moves() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let mut session = Session::new(cascade_fixture(&cx, false).await);
        let owner = ok(session
            .get_by_pk::<SharedPkCascadeOwner>(&cx, &[Value::BigInt(1), Value::BigInt(1)])
            .await)
        .unwrap();
        let mut base = ok(session
            .get_by_pk::<CascadeBase>(&cx, &[Value::BigInt(1), Value::BigInt(10)])
            .await)
        .unwrap();
        base.owner_id = Some(2);
        session.mark_dirty(&base);
        session.delete(&owner);
        ok(session.flush(&cx).await);
        assert!(session.contains(&base));
        assert_eq!(
            table_count(&cx, session.connection(), "main.cascade_staff").await,
            2
        );
        let rows = ok(session
            .connection()
            .query(
                &cx,
                "SELECT owner_id FROM main.cascade_bases WHERE tenant = 1 AND id = 10",
                &[],
            )
            .await);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 2);
        ok(session.rollback(&cx).await);
        assert_eq!(
            table_count(&cx, session.connection(), "main.cascade_staff").await,
            3
        );
    });
}

#[test]
fn mixed_physical_cascade_keys_refuse_before_consuming_a_base_view_move() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let mut session = Session::new(cascade_fixture(&cx, false).await);
        let owner = ok(session.get_by_pk::<MixedCascadeOwner>(
            &cx, &[Value::BigInt(1), Value::BigInt(1)],
        ).await).unwrap();
        let mut base = ok(session.get_by_pk::<CascadeBase>(
            &cx, &[Value::BigInt(1), Value::BigInt(10)],
        ).await).unwrap();
        base.owner_id = Some(2);
        session.mark_dirty(&base);
        session.delete(&owner);
        let failure = session.flush(&cx).await;
        assert!(matches!(failure, Outcome::Err(ref error) if error.to_string().contains("remote key spans child and parent")), "{failure:?}");
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_staff").await, 3);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_bases").await, 5);
        let rows = ok(session.connection().query(
            &cx, "SELECT owner_id FROM main.cascade_bases WHERE tenant = 1 AND id = 10", &[],
        ).await);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
        ok(session.rollback(&cx).await);
    });
}

#[test]
fn passive_joined_cascades_remain_database_owned_and_reconcile_both_identities() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = cascade_fixture(&cx, true).await;
        // If the ORM deletes either physical table first, this trigger proves
        // the violation. A native cascade runs after the parent is gone.
        ok(conn.execute(&cx,
            "CREATE TRIGGER main.passive_only BEFORE DELETE ON cascade_staff WHEN EXISTS (SELECT 1 FROM cascade_owners WHERE tenant = 1 AND id = 1) AND OLD.tenant = 1 BEGIN SELECT RAISE(ABORT,'ORM deleted a passive child'); END", &[],
        ).await);
        let mut session = Session::new(conn);
        let owner = ok(session.get_by_pk::<PassiveCascadeOwner>(
            &cx, &[Value::BigInt(1), Value::BigInt(1)],
        ).await).unwrap();
        let child = ok(session.get_by_pk::<CascadeStaff>(
            &cx, &[Value::BigInt(10), Value::BigInt(1)],
        ).await).unwrap();
        let base = ok(session.get_by_pk::<CascadeBase>(
            &cx, &[Value::BigInt(1), Value::BigInt(10)],
        ).await).unwrap();
        session.delete(&owner);
        ok(session.flush(&cx).await);
        assert!(!session.contains(&child));
        assert!(!session.contains(&base));
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_staff").await, 1);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_bases").await, 3);
        ok(session.rollback(&cx).await);
        assert!(session.contains(&child));
        assert!(session.contains(&base));
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_staff").await, 3);
    });
}

#[test]
fn joined_cascades_delete_child_local_foreign_keys_without_orphan_bases() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.local_owners (id INTEGER PRIMARY KEY)",
            "CREATE TABLE main.local_bases (id INTEGER PRIMARY KEY,label TEXT NOT NULL)",
            "CREATE TABLE main.local_staff (id INTEGER PRIMARY KEY REFERENCES local_bases(id),owner_id INTEGER NOT NULL REFERENCES local_owners(id))",
            "CREATE TABLE main.cascade_leaves (id INTEGER PRIMARY KEY,staff_id INTEGER REFERENCES local_staff(id))",
            "INSERT INTO main.local_owners VALUES (1),(2)",
            "INSERT INTO main.local_bases VALUES (10,'delete'),(11,'keep')",
            "INSERT INTO main.local_staff VALUES (10,1),(11,2)",
            "INSERT INTO main.cascade_leaves VALUES (100,10)",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let owner = ok(session.get::<NestedCascadeOwner>(&cx, 1_i64).await).unwrap();
        session.delete(&owner);
        let failure = session.flush(&cx).await;
        assert!(matches!(failure, Outcome::Err(ref error) if error.to_string().contains("transitive active cascade")), "{failure:?}");
        assert_eq!(table_count(&cx, session.connection(), "main.local_staff").await, 2);
        assert_eq!(table_count(&cx, session.connection(), "main.local_bases").await, 2);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_leaves").await, 1);
        ok(session.rollback(&cx).await);

        // Explicit deletion of the joined child plans its direct descendant
        // cascade through the existing Session path before removing its base.
        let child = ok(session.get::<NestedCascadeStaff>(&cx, 10_i64).await).unwrap();
        session.delete(&child);
        ok(session.flush(&cx).await);
        assert_eq!(table_count(&cx, session.connection(), "main.cascade_leaves").await, 0);
        ok(session.rollback(&cx).await);
        ok(session.connection().execute(&cx, "DELETE FROM main.cascade_leaves", &[]).await);
        session.expunge_all();
        let owner = ok(session.get::<LocalCascadeOwner>(&cx, 1_i64).await).unwrap();
        let base = ok(session.get::<LocalCascadeBase>(&cx, 10_i64).await).unwrap();
        let child = ok(session.get::<LocalCascadeStaff>(&cx, 10_i64).await).unwrap();
        session.delete(&owner);
        ok(session.commit(&cx).await);
        assert!(!session.contains(&base));
        assert!(!session.contains(&child));
        assert_eq!(table_count(&cx, session.connection(), "main.local_bases").await, 1);
        assert_eq!(table_count(&cx, session.connection(), "main.local_staff").await, 1);
    });
}

#[test]
fn primary_key_assignment_keeps_joined_models_consistent() {
    let mut staff = Staff {
        id: 2,
        member: Member {
            id: 2,
            badge: "caller badge".into(),
            office_id: 1,
        },
    };
    staff.set_primary_key("id", Value::BigInt(3)).unwrap();
    assert_eq!(staff.id, 3);
    assert_eq!(staff.member.id, 3);
    assert_eq!(staff.member.badge, "caller badge");
    assert_eq!(staff.member.office_id, 1);

    assert!(
        staff
            .set_primary_key("id", Value::from("invalid integer"))
            .is_err()
    );
    assert_eq!(staff.id, 3);
    assert_eq!(staff.member.id, 3);
    assert!(
        staff
            .set_primary_key("office_id", Value::BigInt(4))
            .is_err()
    );
    assert_eq!(staff.member.office_id, 1);
}

#[test]
fn joined_delete_checks_both_physical_identities_after_the_last_trigger() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for (surviving_table, trigger) in [
            ("members", "CREATE TRIGGER restore_base AFTER DELETE ON members BEGIN INSERT INTO members VALUES (OLD.id, 'replacement', OLD.office_id); END"),
            ("staff", "CREATE TRIGGER restore_child AFTER DELETE ON members BEGIN INSERT INTO staff VALUES (OLD.id); END"),
        ] {
            let conn = SqliteConnection::open_memory().unwrap();
            // The two legacy tables have no physical FK. Either half of an
            // entity can survive even when its joined projection is empty.
            for sql in [
                "CREATE TABLE members (id INTEGER PRIMARY KEY, badge TEXT, office_id INTEGER)",
                "CREATE TABLE staff (id INTEGER PRIMARY KEY)",
                "INSERT INTO members VALUES (2, 'original', 1)",
                "INSERT INTO staff VALUES (2)",
                trigger,
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(conn);
            let staff = ok(session.get::<Staff>(&cx, 2_i64).await).unwrap();
            let member = ok(session.get::<Member>(&cx, 2_i64).await).unwrap();
            session.delete(&staff);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains("left the tracked primary key") && message.contains(surviving_table)));
            assert_eq!(session.pending_delete_count(), 1);
            assert!(session.contains(&member));
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback(&cx).await);
            let restored = ok(session.get::<Staff>(&cx, 2_i64).await).unwrap();
            assert_eq!(restored.member.badge, "original");
        }
    });
}

#[test]
fn joined_base_columns_order_pending_inserts_and_deletes() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE offices (id INTEGER PRIMARY KEY)",
            "CREATE TABLE members (id INTEGER PRIMARY KEY, badge TEXT UNIQUE, office_id INTEGER NOT NULL REFERENCES offices(id))",
            "CREATE TABLE staff (id INTEGER PRIMARY KEY REFERENCES members(id))",
            "CREATE TABLE seats (id INTEGER PRIMARY KEY, badge TEXT NOT NULL REFERENCES members(badge))",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let office = Office { id: 1 };
        let mut staff = Staff {
            id: 2,
            member: Member {
                id: 2,
                badge: "A12".into(),
                office_id: 1,
            },
        };
        let seat = Seat {
            id: 3,
            badge: "A12".into(),
        };
        session.add(&seat);
        session.add(&staff);
        session.add(&office);
        ok(session.commit(&cx).await);
        let rows = ok(session.connection().query(&cx,
            "SELECT seats.id FROM seats JOIN members USING (badge) JOIN staff ON staff.id = members.id JOIN offices ON offices.id = members.office_id",
            &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), seat.id);

        // DELETE must order both external edges using stored base columns.
        // Neither of these local edits has been flushed.
        staff.member.office_id = 999;
        staff.member.badge = "unwritten".into();
        session.mark_dirty(&staff);
        session.delete(&office);
        session.delete(&staff);
        session.delete(&seat);
        ok(session.flush(&cx).await);
        for table in ["offices", "members", "staff", "seats"] {
            let rows = ok(session.connection().query(&cx, &format!("SELECT id FROM {table}"), &[]).await);
            assert!(rows.is_empty(), "{table}");
        }
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<Staff>(&cx, 2_i64).await).unwrap();
        assert_eq!(restored.member.badge, seat.badge);
        assert_eq!(restored.member.office_id, office.id);
        assert!(ok(session.get::<Seat>(&cx, 3_i64).await).is_some());

        let second_office = Office { id: 4 };
        session.add(&second_office);
        ok(session.commit(&cx).await);
        for raw_update in [false, true] {
            // The committed row belongs to office 1. Change its parent FK in
            // this transaction without editing the tracked Staff itself.
            let staff = ok(session.get::<Staff>(&cx, 2_i64).await).unwrap();
            ok(session.begin(&cx).await);
            if raw_update {
                ok(session.connection().execute(&cx,
                    "UPDATE members SET office_id = 4 WHERE id = 2", &[]
                ).await);
            } else {
                let mut member = ok(session.get::<Member>(&cx, 2_i64).await).unwrap();
                member.office_id = second_office.id;
                session.mark_dirty(&member);
                ok(session.flush(&cx).await);
            }
            session.delete(&second_office);
            session.delete(&seat);
            session.delete(&staff);
            ok(session.flush(&cx).await);
            ok(session.rollback(&cx).await);
            let restored = ok(session.get::<Staff>(&cx, 2_i64).await).unwrap();
            assert_eq!(restored.member.office_id, office.id);
            assert!(ok(session.get::<Office>(&cx, 4_i64).await).is_some());
        }
    });
}

#[test]
fn namespaced_joined_session_reads_and_rollback_snapshots_keep_the_physical_tables() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.scoped_offices (id INTEGER PRIMARY KEY)",
            "CREATE TABLE main.scoped_members (id INTEGER PRIMARY KEY, badge TEXT NOT NULL, office_id INTEGER NOT NULL REFERENCES scoped_offices(id))",
            "CREATE TABLE main.scoped_staff (id INTEGER PRIMARY KEY REFERENCES scoped_members(id), role TEXT NOT NULL)",
            "INSERT INTO main.scoped_offices VALUES (1),(2)",
            "INSERT INTO main.scoped_members VALUES (7,'stored badge',1),(8,'base only',2)",
            "INSERT INTO main.scoped_staff VALUES (7,'analyst')",
            // Unqualified lookups must not accidentally select these shadows.
            "CREATE TEMP TABLE scoped_members (id INTEGER PRIMARY KEY, badge TEXT, office_id INTEGER)",
            "CREATE TEMP TABLE scoped_staff (id INTEGER PRIMARY KEY, role TEXT)",
            "INSERT INTO temp.scoped_members VALUES (7,'temporary badge',2)",
            "INSERT INTO temp.scoped_staff VALUES (7,'temporary role')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let staff = ok(session.get::<ScopedStaff>(&cx, 7_i64).await).unwrap();
        assert_eq!(staff.member.badge, "stored badge");
        assert_eq!(staff.member.office_id, 1);
        assert_eq!(staff.role, "analyst");
        assert!(ok(session.get::<ScopedStaff>(&cx, 8_i64).await).is_none());

        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx,
            "UPDATE main.scoped_members SET badge = 'new badge', office_id = 2 WHERE id = 7",
            &[],
        ).await);
        ok(session.connection().execute(
            &cx, "UPDATE main.scoped_staff SET role = 'lead' WHERE id = 7", &[],
        ).await);
        let refreshed = ok(session.refresh(&cx, &staff).await).unwrap();
        assert_eq!(refreshed.member.badge, "new badge");
        assert_eq!(refreshed.member.office_id, 2);
        assert_eq!(refreshed.role, "lead");
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<ScopedStaff>(&cx, 7_i64).await).unwrap();
        assert_eq!(restored.member.badge, "stored badge");
        assert_eq!(restored.member.office_id, 1);
        assert_eq!(restored.role, "analyst");

        // First observe the model after an uncommitted FK move. Its retained
        // clone cannot supply the transaction-start row after rollback, so the
        // next flush must run the inherited snapshot SELECT before ordering.
        session.expunge(&restored);
        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx, "UPDATE main.scoped_members SET office_id = 2 WHERE id = 7", &[],
        ).await);
        let stale = ok(session.get::<ScopedStaff>(&cx, 7_i64).await).unwrap();
        assert_eq!(stale.member.office_id, 2);
        ok(session.rollback(&cx).await);
        let office = ok(session.get::<ScopedOffice>(&cx, 1_i64).await).unwrap();
        session.delete(&office);
        session.delete(&stale);
        ok(session.flush(&cx).await);
        for table in ["scoped_offices", "scoped_members", "scoped_staff"] {
            let id = if table == "scoped_offices" { 1_i64 } else { 7 };
            let rows = ok(session.connection().query(
                &cx, &format!("SELECT id FROM main.{table} WHERE id = ?1"), &[id.into()],
            ).await);
            assert!(rows.is_empty(), "{table}");
        }
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<ScopedStaff>(&cx, 7_i64).await).unwrap();
        assert_eq!(restored.member.office_id, 1);
        assert_eq!(restored.member.badge, "stored badge");
        assert_eq!(restored.role, "analyst");
        let rows = ok(session.connection().query(
            &cx, "SELECT role FROM temp.scoped_staff WHERE id = 7", &[],
        ).await);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "temporary role");
    });
}

#[test]
fn namespaced_subtype_session_reads_keep_composite_keys_and_rollback_dependencies() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.scoped_offices (id INTEGER PRIMARY KEY)",
            "CREATE TABLE main.scoped_records (tenant INTEGER NOT NULL, id INTEGER NOT NULL, kind TEXT NOT NULL, office_id INTEGER NOT NULL REFERENCES scoped_offices(id), label TEXT NOT NULL, PRIMARY KEY(tenant,id))",
            "INSERT INTO main.scoped_offices VALUES (1),(2)",
            "INSERT INTO main.scoped_records VALUES (7,3,'note',1,'stored'),(8,3,'note',2,'other tenant'),(7,4,'other',2,'sibling')",
            "CREATE TEMP TABLE scoped_records (tenant INTEGER, id INTEGER, kind TEXT, office_id INTEGER, label TEXT)",
            "INSERT INTO temp.scoped_records VALUES (7,3,'note',2,'temporary')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let key = [7_i64.into(), 3_i64.into()];
        let sibling_key = [7_i64.into(), 4_i64.into()];
        let mut session = Session::new(conn);
        let note = ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).unwrap();
        assert_eq!((note.tenant, note.id, note.office_id), (7, 3, 1));
        assert_eq!(note.label, "stored");
        assert!(ok(session.get_by_pk::<ScopedNote>(&cx, &sibling_key).await).is_none());
        assert_eq!(
            ok(session.get_by_pk::<ScopedRecord>(&cx, &sibling_key).await).unwrap().label,
            "sibling",
        );

        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx,
            "UPDATE main.scoped_records SET label = 'refreshed', office_id = 2 WHERE tenant = 7 AND id = 3",
            &[],
        ).await);
        let refreshed = ok(session.refresh(&cx, &note).await).unwrap();
        assert_eq!(refreshed.label, "refreshed");
        assert_eq!(refreshed.office_id, 2);
        ok(session.rollback(&cx).await);
        let restored = ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).unwrap();
        assert_eq!(restored.label, "stored");
        assert_eq!(restored.office_id, 1);

        session.expunge(&restored);
        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx,
            "UPDATE main.scoped_records SET office_id = 2 WHERE tenant = 7 AND id = 3",
            &[],
        ).await);
        let stale = ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).unwrap();
        assert_eq!(stale.office_id, 2);
        ok(session.rollback(&cx).await);
        let office = ok(session.get::<ScopedOffice>(&cx, 1_i64).await).unwrap();
        session.delete(&office);
        session.delete(&stale);
        ok(session.flush(&cx).await);
        let rows = ok(session.connection().query(
            &cx, "SELECT tenant,id,label FROM main.scoped_records ORDER BY tenant,id", &[],
        ).await);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get_named::<String>("label").unwrap(), "sibling");
        assert_eq!(rows[1].get_named::<String>("label").unwrap(), "other tenant");
        ok(session.rollback(&cx).await);
        let restored = ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).unwrap();
        assert_eq!(restored.label, "stored");
        assert_eq!(restored.office_id, 1);

        // A refresh that no longer matches the subtype must not return a
        // sibling. Rolling back restores the original tracked identity.
        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx, "UPDATE main.scoped_records SET kind = 'other' WHERE tenant = 7 AND id = 3", &[],
        ).await);
        assert!(ok(session.refresh(&cx, &restored).await).is_none());
        ok(session.rollback(&cx).await);
        assert!(ok(session.get_by_pk::<ScopedNote>(&cx, &key).await).is_some());
        let rows = ok(session.connection().query(
            &cx, "SELECT label FROM temp.scoped_records", &[],
        ).await);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "temporary");
    });
}

#[test]
fn native_parent_equality_rescues_reparented_children_and_invalidates_cascaded_aliases() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_parents (code TEXT COLLATE NOCASE PRIMARY KEY, ancestor_code TEXT COLLATE BINARY REFERENCES native_parents(code))",
            "CREATE TABLE native_children (id INTEGER PRIMARY KEY, parent_code TEXT COLLATE BINARY NOT NULL REFERENCES native_parents(code) ON DELETE CASCADE, label TEXT NOT NULL)",
            "INSERT INTO native_parents VALUES ('Alpha',NULL),('Beta',NULL)",
            "INSERT INTO native_children VALUES (1,'ALPHA','move'),(2,'ALPHA','remove'),(3,'BETA','unrelated'),(4,'ALPHA','same parent'),(5,'ALPHA','explicit delete')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::with_config(conn, sqlmodel::SessionConfig {
            expire_on_commit: false,
            ..Default::default()
        });
        for rollback in [true, false] {
            let parent = ok(session.get::<NativeParent>(&cx, "Alpha").await).unwrap();
            let mut moved = ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap();
            let _doomed = ok(session.get::<NativeChild>(&cx, 2_i64).await).unwrap();
            let unrelated = ok(session.get::<NativeChild>(&cx, 3_i64).await).unwrap();
            let mut same_parent = ok(session.get::<NativeChild>(&cx, 4_i64).await).unwrap();
            let explicitly_deleted = ok(session.get::<NativeChild>(&cx, 5_i64).await).unwrap();
            moved.parent_code = "bEtA".into();
            same_parent.parent_code = "alpha".into();
            session.mark_dirty(&moved);
            session.mark_dirty(&same_parent);
            session.delete(&parent);
            session.delete(&explicitly_deleted);
            ok(session.flush(&cx).await);

            let rows = ok(session.connection().query(&cx,
                "SELECT id,parent_code FROM native_children ORDER BY id", &[],
            ).await);
            assert_eq!(rows.len(), 2, "only the rescued child and the unrelated child survive");
            assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 1);
            assert_eq!(rows[0].get_named::<String>("parent_code").unwrap(), "bEtA");
            assert_eq!(rows[1].get_named::<i64>("id").unwrap(), unrelated.id);
            assert!(ok(session.get::<NativeChild>(&cx, 2_i64).await).is_none());
            assert!(ok(session.get::<NativeChild>(&cx, 4_i64).await).is_none());
            assert!(ok(session.get::<NativeChild>(&cx, 5_i64).await).is_none());
            assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "bEtA");
            if rollback {
                ok(session.rollback(&cx).await);
                assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "ALPHA");
                assert!(ok(session.get::<NativeChild>(&cx, 2_i64).await).is_some());
                assert!(ok(session.get::<NativeChild>(&cx, 4_i64).await).is_some());
                assert!(ok(session.get::<NativeChild>(&cx, 5_i64).await).is_some());
            } else {
                ok(session.commit(&cx).await);
                assert!(ok(session.get::<NativeParent>(&cx, "Alpha").await).is_none());
                assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "bEtA");
            }
        }
    });
}

#[test]
fn native_parent_equality_orders_unflushed_destination_chains_before_reparenting() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_parents (code TEXT COLLATE NOCASE PRIMARY KEY, ancestor_code TEXT COLLATE BINARY REFERENCES native_parents(code))",
            "CREATE TABLE native_children (id INTEGER PRIMARY KEY, parent_code TEXT COLLATE BINARY NOT NULL REFERENCES native_parents(code) ON DELETE CASCADE, label TEXT NOT NULL)",
            "INSERT INTO native_parents VALUES ('Alpha',NULL)",
            "INSERT INTO native_children VALUES (1,'ALPHA','move')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let parent = ok(session.get::<NativeParent>(&cx, "Alpha").await).unwrap();
        let mut child = ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap();
        child.parent_code = "bEtA".into();
        session.mark_dirty(&child);
        session.delete(&parent);
        // Caller order opposes the required insert order, and every FK uses
        // an alias that differs from the referenced parent's stored spelling.
        session.add(&NativeParent {
            code: "Beta".into(),
            ancestor_code: Some("gAmMa".into()),
            children: RelatedMany::new("parent_code"),
        });
        session.add(&NativeParent {
            code: "Gamma".into(),
            ancestor_code: None,
            children: RelatedMany::new("parent_code"),
        });
        ok(session.flush(&cx).await);
        assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "bEtA");
        assert_eq!(ok(session.get::<NativeParent>(&cx, "Beta").await).unwrap().ancestor_code.as_deref(), Some("gAmMa"));
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<NativeChild>(&cx, 1_i64).await).unwrap().parent_code, "ALPHA");
        assert!(ok(session.get::<NativeParent>(&cx, "Beta").await).is_none());
        assert!(ok(session.get::<NativeParent>(&cx, "Gamma").await).is_none());
        assert!(ok(session.get::<NativeParent>(&cx, "Alpha").await).is_some());
    });
}

#[test]
fn native_parent_equality_keeps_composite_relationships_and_child_identities_complete() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_composite_parents (tenant TEXT COLLATE NOCASE NOT NULL, code TEXT COLLATE RTRIM NOT NULL, PRIMARY KEY(tenant,code))",
            "CREATE TABLE native_composite_children (scope INTEGER NOT NULL, id INTEGER NOT NULL, owner_tenant TEXT COLLATE BINARY, owner_code TEXT COLLATE BINARY, label TEXT NOT NULL, PRIMARY KEY(scope,id), FOREIGN KEY(owner_tenant,owner_code) REFERENCES native_composite_parents(tenant,code) ON DELETE CASCADE)",
            "INSERT INTO native_composite_parents VALUES ('Tenant','Alpha'),('Tenant','Beta'),('Other','Alpha')",
            "INSERT INTO native_composite_children VALUES (1,7,'TENANT','Alpha  ','move'),(2,7,'OTHER','Alpha  ','unrelated'),(3,7,'TENANT','Alpha  ','clear'),(4,7,'TENANT','Alpha  ','remove')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let parent = ok(session.get_by_pk::<NativeCompositeParent>(&cx,
            &[Value::from("Tenant"), Value::from("Alpha")],
        ).await).unwrap();
        let mut moved = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(1), Value::BigInt(7)],
        ).await).unwrap();
        let unrelated = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(2), Value::BigInt(7)],
        ).await).unwrap();
        let mut cleared = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(3), Value::BigInt(7)],
        ).await).unwrap();
        let _doomed = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(4), Value::BigInt(7)],
        ).await).unwrap();
        moved.owner_tenant = Some("tenant".into());
        moved.owner_code = Some("Beta ".into());
        cleared.owner_tenant = None;
        session.mark_dirty(&moved);
        session.mark_dirty(&cleared);
        session.delete(&parent);
        ok(session.flush(&cx).await);
        let rows = ok(session.connection().query(&cx,
            "SELECT scope,owner_tenant,owner_code FROM native_composite_children ORDER BY scope", &[],
        ).await);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].get_named::<String>("owner_code").unwrap(), "Beta ");
        assert_eq!(rows[1].get_named::<i64>("scope").unwrap(), unrelated.scope);
        assert_eq!(rows[1].get_named::<String>("owner_tenant").unwrap(), "OTHER");
        assert!(rows[2].get_named::<Option<String>>("owner_tenant").unwrap().is_none());
        assert!(ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(4), Value::BigInt(7)],
        ).await).is_none());
        ok(session.rollback(&cx).await);
        let restored = ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(1), Value::BigInt(7)],
        ).await).unwrap();
        assert_eq!(restored.owner_tenant.as_deref(), Some("TENANT"));
        assert_eq!(restored.owner_code.as_deref(), Some("Alpha  "));
        assert!(ok(session.get_by_pk::<NativeCompositeChild>(&cx,
            &[Value::BigInt(4), Value::BigInt(7)],
        ).await).is_some());
    });
}

#[test]
fn native_reference_planning_resolves_stale_null_alternate_keys_by_stored_identity() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE native_alternate_parents (id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE)",
            "CREATE TABLE native_alternate_children (id INTEGER PRIMARY KEY, owner_code TEXT COLLATE BINARY REFERENCES native_alternate_parents(code) ON DELETE CASCADE, label TEXT NOT NULL)",
            "INSERT INTO native_alternate_parents VALUES (1,NULL),(2,'Beta')",
            "INSERT INTO native_alternate_children VALUES (7,NULL,'stored')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let stale_parent = ok(session.get::<NativeAlternateParent>(&cx, 1_i64).await).unwrap();
        assert!(stale_parent.code.is_none());
        ok(session.begin(&cx).await);
        ok(session.connection().execute(&cx,
            "UPDATE native_alternate_parents SET code = 'Alpha' WHERE id = 1", &[],
        ).await);
        ok(session.connection().execute(&cx,
            "UPDATE native_alternate_children SET owner_code = 'alpha' WHERE id = 7", &[],
        ).await);
        let mut child = ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap();
        child.owner_code = Some("BETA".into());
        session.mark_dirty(&child);
        session.delete(&stale_parent);
        ok(session.flush(&cx).await);
        assert_eq!(ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap().owner_code.as_deref(), Some("BETA"));
        ok(session.rollback(&cx).await);
        assert!(ok(session.get::<NativeAlternateParent>(&cx, 1_i64).await).unwrap().code.is_none());
        assert!(ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap().owner_code.is_none());
    });
}

#[test]
fn unrelated_pending_custom_domain_inserts_do_not_block_a_unit_of_work() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE offices (id INTEGER PRIMARY KEY)",
            "INSERT INTO offices VALUES (1),(2)",
            "CREATE TABLE native_custom_parents (code TEXT PRIMARY KEY)",
            "CREATE TABLE native_custom_children (id INTEGER PRIMARY KEY, owner_code TEXT REFERENCES native_custom_parents(code))",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let removed = ok(session.get::<Office>(&cx, 1_i64).await).unwrap();
        let unchanged = ok(session.get::<Office>(&cx, 2_i64).await).unwrap();
        session.delete(&removed);
        session.mark_dirty(&unchanged);
        session.add(&NativeCustomChild { id: 7, owner_code: "custom".into() });
        session.add(&NativeCustomParent { code: "custom".into() });
        ok(session.commit(&cx).await);
        assert!(ok(session.get::<Office>(&cx, 1_i64).await).is_none());
        assert!(ok(session.get::<Office>(&cx, 2_i64).await).is_some());
        assert_eq!(ok(session.get::<NativeCustomChild>(&cx, 7_i64).await).unwrap().owner_code, "custom");
    });
}

#[test]
fn post_cascade_readback_preserves_pending_edits_to_set_null_survivors() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for spelling in ["Alpha", "ALPHA"] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE native_alternate_parents (id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE)",
                "CREATE TABLE native_alternate_children (id INTEGER PRIMARY KEY, owner_code TEXT COLLATE BINARY REFERENCES native_alternate_parents(code) ON DELETE SET NULL, label TEXT NOT NULL)",
                "INSERT INTO native_alternate_parents VALUES (1,'Alpha')",
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            ok(conn.execute(&cx,
                "INSERT INTO native_alternate_children VALUES (7,?1,'before'),(8,?1,'clean')", &[spelling.into()],
            ).await);
            let mut session = Session::new(conn);
            let parent = ok(session.get::<NativeAlternateParent>(&cx, 1_i64).await).unwrap();
            let mut child = ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap();
            let _clean = ok(session.get::<NativeAlternateChild>(&cx, 8_i64).await).unwrap();
            child.label = "after".into();
            session.mark_dirty(&child);
            session.delete(&parent);
            ok(session.flush(&cx).await);
            let survivor = ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap();
            assert!(survivor.owner_code.is_none(), "{spelling}: preserve the actual SET NULL result");
            assert_eq!(survivor.label, "after", "{spelling}: retain its pending non-FK edit");
            let clean = ok(session.get::<NativeAlternateChild>(&cx, 8_i64).await).unwrap();
            assert!(clean.owner_code.is_none(), "{spelling}: reload clean tracked survivors too");
            assert_eq!(clean.label, "clean");
            ok(session.rollback(&cx).await);
            let restored = ok(session.get::<NativeAlternateChild>(&cx, 7_i64).await).unwrap();
            assert_eq!(restored.owner_code.as_deref(), Some(spelling));
            assert_eq!(restored.label, "before");
            assert_eq!(ok(session.get::<NativeAlternateChild>(&cx, 8_i64).await).unwrap().owner_code.as_deref(), Some(spelling));
            assert!(ok(session.get::<NativeAlternateParent>(&cx, 1_i64).await).is_some());
        }
    });
}
