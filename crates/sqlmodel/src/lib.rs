//! SQLModel Rust - SQL databases in Rust, designed to be intuitive and type-safe.
//!
//! `sqlmodel` is the **facade crate** for the entire SQLModel Rust ecosystem. It re-exports
//! the core traits, macros, query builders, schema/migration tooling, session layer, pooling,
//! and optional console integration so most applications only need a single dependency.
//!
//! # Role In The Architecture
//!
//! - **One-stop import**: `use sqlmodel::prelude::*;` gives you `Model`, `Connection`,
//!   `Expr`, and the query macros.
//! - **Facade over sub-crates**: wraps `sqlmodel-core`, `sqlmodel-macros`, `sqlmodel-query`,
//!   `sqlmodel-schema`, `sqlmodel-session`, and `sqlmodel-pool`.
//! - **Optional console**: feature-gated integration with `sqlmodel-console` for rich output.
//!
//! # When To Use This Crate
//!
//! Use `sqlmodel` for nearly all application code. Reach for the sub-crates directly only
//! if you're extending internals or building an alternative facade.
//!
//! # Quick Start
//!
//! ```ignore
//! use sqlmodel::prelude::*;
//!
//! #[derive(Model, Debug)]
//! #[sqlmodel(table = "heroes")]
//! struct Hero {
//!     #[sqlmodel(primary_key, auto_increment)]
//!     id: Option<i64>,
//!     name: String,
//!     secret_name: String,
//!     age: Option<i32>,
//! }
//!
//! async fn main_example(cx: &Cx, conn: &impl Connection) -> Outcome<(), Error> {
//!     let hero = Hero {
//!         id: None,
//!         name: "Spider-Man".to_string(),
//!         secret_name: "Peter Parker".to_string(),
//!         age: Some(25),
//!     };
//!
//!     let _id = match insert!(hero).execute(cx, conn).await {
//!         Outcome::Ok(v) => v,
//!         Outcome::Err(e) => return Outcome::Err(e),
//!         Outcome::Cancelled(r) => return Outcome::Cancelled(r),
//!         Outcome::Panicked(p) => return Outcome::Panicked(p),
//!     };
//!
//!     let heroes = match select!(Hero)
//!         .filter(Expr::col("age").gt(18))
//!         .all(cx, conn)
//!         .await
//!     {
//!         Outcome::Ok(v) => v,
//!         Outcome::Err(e) => return Outcome::Err(e),
//!         Outcome::Cancelled(r) => return Outcome::Cancelled(r),
//!         Outcome::Panicked(p) => return Outcome::Panicked(p),
//!     };
//!
//!     let Some(mut hero) = heroes.into_iter().next() else {
//!         return Outcome::Ok(());
//!     };
//!     hero.age = Some(26);
//!
//!     match update!(hero).execute(cx, conn).await {
//!         Outcome::Ok(_) => {}
//!         Outcome::Err(e) => return Outcome::Err(e),
//!         Outcome::Cancelled(r) => return Outcome::Cancelled(r),
//!         Outcome::Panicked(p) => return Outcome::Panicked(p),
//!     };
//!
//!     match delete!(Hero)
//!         .filter(Expr::col("name").eq("Spider-Man"))
//!         .execute(cx, conn)
//!         .await
//!
//!     {
//!         Outcome::Ok(_) => Outcome::Ok(()),
//!         Outcome::Err(e) => Outcome::Err(e),
//!         Outcome::Cancelled(r) => Outcome::Cancelled(r),
//!         Outcome::Panicked(p) => Outcome::Panicked(p),
//!     }
//! }
//! ```
//!
//! # Features
//!
//! - **Zero-cost abstractions**: Compile-time code generation, no runtime reflection
//! - **Structured concurrency**: Built on asupersync for cancel-correct operations
//! - **Type safety**: SQL types mapped to Rust types with compile-time checks
//! - **Fluent API**: Chainable query builder methods
//! - **Connection pooling**: Efficient connection reuse
//! - **Migrations**: Version-controlled schema changes
//! - **`c-sqlite` feature**: Bundled native SQLite driver with bounded typed query cursors
//! - **`console` feature**: Enable rich terminal output via `sqlmodel-console`

// Re-export all public types from sub-crates
pub use sqlmodel_core::connection::{
    ConnectionConfig, IsolationLevel, MigrationLease, SslMode, Transaction, TransactionMode,
    TransactionOps, TransactionOptions,
};
pub use sqlmodel_core::{
    AttributeChange,
    // asupersync re-exports
    Budget,
    // Core types
    Connection,
    Cx,
    Dialect,
    DumpMode,
    DumpOptions,
    DumpResult,
    EagerRelation,
    Error,
    Field,
    FieldInfo,
    FieldsSet,
    ForeignKeyDeferrability,
    GeneratedColumn,
    Hybrid,
    // Inheritance types
    InheritanceInfo,
    InheritanceStrategy,
    Lazy,
    LazyLoader,
    LinkTableInfo,
    Model,
    ModelDump,
    ModelEvents,
    Outcome,
    RegionId,
    // Relationship field types
    Related,
    RelatedMany,
    RelationshipInfo,
    RelationshipKind,
    RelationshipLookup,
    Result,
    Row,
    SqlEnum,
    SqlModelDump,
    // Partial updates (sqlmodel_update family)
    SqlModelUpdate,
    SqlModelValidate,
    SqlType,
    TaskId,
    TrackedModel,
    TypeInfo,
    UpdateInput,
    UpdateOptions,
    ValidateInput,
    ValidateOptions,
    ValidateResult,
    Value,
    hydrate_eager_rows,
};
pub use sqlmodel_core::{RetryDecision, RetryPolicy, retry_transaction};

#[cfg(feature = "c-sqlite")]
pub use sqlmodel_sqlite::{SqliteConfig, SqliteConnection, SqliteTransaction, SqliteTypedCursor};

pub use sqlmodel_macros::{Model, SqlEnum, Validate};

/// Private re-exports used by `#[derive(Model)]`, `#[derive(Validate)]`, and
/// `#[derive(SqlEnum)]` so applications that depend only on the `sqlmodel`
/// facade do not need undeclared direct dependencies on `sqlmodel-core` or
/// `sqlmodel-query`.
#[doc(hidden)]
pub mod __private {
    pub use sqlmodel_core as core;
    pub use sqlmodel_query as query;
}

/// Compiles every Rust code block in the repository README as a doctest, so
/// the documented API cannot drift from the real one (blocks that are not
/// runnable programs are marked `ignore` in the README itself). The README
/// examples use `?` on `Outcome`, which needs the `nightly-try` feature, so the
/// doctests exist only when it is enabled:
/// `cargo test -p sqlmodel --doc --features nightly-try`.
#[cfg(all(doctest, feature = "nightly-try"))]
#[doc = include_str!("../../../README.md")]
pub struct ReadmeDoctests;

/// ORM User Guide.
pub mod guide;

pub use sqlmodel_query::{
    Aggregate, BinaryOp, CompoundSelect, Cte, CteDefinition, CteRef, DeleteBuilder, DerivedSelect,
    EagerLoader, Expr, IncludePath, InsertBuilder, InsertManyBuilder, InsertSelect, Join, JoinType,
    JoinedSelect, JsonPath, KeysetPage, Limit, Offset, OnConflict, OrderBy, OrderDirection,
    PolymorphicConcrete, PolymorphicConcrete2, PolymorphicConcrete3, PolymorphicConcreteSelect,
    PolymorphicConcreteSelect2, PolymorphicConcreteSelect3, PolymorphicJoined, PolymorphicJoined2,
    PolymorphicJoined3, PolymorphicJoined4, PolymorphicJoined5, PolymorphicJoined6,
    PolymorphicJoined7, PolymorphicJoined8, PolymorphicJoinedSelect, PolymorphicJoinedSelect2,
    PolymorphicJoinedSelect3, PolymorphicJoinedSelect4, PolymorphicJoinedSelect5,
    PolymorphicJoinedSelect6, PolymorphicJoinedSelect7, PolymorphicJoinedSelect8,
    ProjectedDerivedSelect, ProjectedSelect, QueryBuilder, RowLock, Select, SelectExecutor,
    SelectQuery, SetOpType, SetOperation, SetQuery, TransactionReader, TypedCte, UnaryOp,
    UpdateBuilder, Where, WithQuery, delete, insert, insert_many, raw_execute, raw_query, select,
    update,
};

pub use sqlmodel_schema::{
    CreateTable, Migration, MigrationRunner, MigrationStatus, SchemaBuilder, create_all,
    create_table, drop_table,
};

pub use sqlmodel_pool::{
    ModuloShardChooser, Pool, PoolConfig, PoolStats, PooledConnection, QueryHints, ReplicaPool,
    ReplicaStrategy, ReplicaTarget, ShardChooser, ShardedPool, ShardedPoolStats,
};

pub use sqlmodel_session::{
    GetOptions, ObjectKey, ObjectState, Session, SessionConfig, SessionDebugInfo,
};

/// Wrap a model struct literal and track which fields were explicitly provided.
///
/// This is the Rust equivalent of Pydantic's "fields_set" tracking and enables
/// correct `exclude_unset` behavior for dumps via `TrackedModel::sql_model_dump()`.
///
/// Examples:
/// ```ignore
/// use sqlmodel::tracked;
///
/// let user = tracked!(User {
///     id: 1,
///     name: "Alice".to_string(),
///     ..Default::default()
/// });
///
/// // Omits fields that came from defaults, keeps explicitly provided fields.
/// let json = user.sql_model_dump(DumpOptions::default().exclude_unset())?;
/// ```
#[macro_export]
macro_rules! tracked {
    ($ty:ident { $($field:ident : $value:expr),* $(,)? }) => {{
        let inner = $ty { $($field: $value),* };
        $crate::TrackedModel::from_explicit_field_names(inner, &[$(stringify!($field)),*])
    }};
    ($ty:ident { $($field:ident : $value:expr),* , .. $rest:expr $(,)? }) => {{
        let inner = $ty { $($field: $value),*, .. $rest };
        $crate::TrackedModel::from_explicit_field_names(inner, &[$(stringify!($field)),*])
    }};
}

// Session management
pub mod connection_session;
pub mod session;
pub use connection_session::{ConnectionSession, ConnectionSessionBuilder};

// Console-enabled session extension trait
#[cfg(feature = "console")]
pub use connection_session::ConnectionBuilderExt;

// Global console support (feature-gated)
#[cfg(feature = "console")]
mod global_console;
#[cfg(feature = "console")]
pub use global_console::{
    global_console, has_global_console, init_auto_console, set_global_console,
    set_global_shared_console,
};

// Console integration (feature-gated)
#[cfg(feature = "console")]
pub use sqlmodel_console::{
    // Core console types
    ConsoleAware,
    OutputMode,
    SqlModelConsole,
    Theme,
    // Renderables
    renderables::{ErrorPanel, ErrorSeverity, PoolHealth, PoolStatsProvider, PoolStatusDisplay},
};

// ============================================================================
// Generic Model Support Tests
// ============================================================================
//
// These compile-time tests verify that the Model derive macro correctly handles
// generic type parameters at the parsing and code generation level.
//
// IMPORTANT CONSTRAINTS for Generic Models:
// When using generic type parameters in Model fields, the type must satisfy:
// - Send + Sync (Model trait bounds)
// - Into<Value> / From<Value> conversions (for to_row/from_row)
//
// The easiest patterns for generic models are:
// 1. Use generics only for non-database fields (with #[sqlmodel(skip)])
// 2. Use concrete types for database fields, generics for metadata
// 3. Use PhantomData for type markers

#[cfg(test)]
mod generic_model_tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::marker::PhantomData;

    // Pattern 1: Generic with skipped field
    // The generic type is not stored in the database
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    struct TaggedModel<T: Clone + std::fmt::Debug + Send + Sync + Default> {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        #[sqlmodel(skip)]
        _marker: PhantomData<T>,
    }

    // Pattern 2: Concrete model with generic metadata
    // Database fields are concrete, generic is for compile-time type safety
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    struct TypedResponse<T: Send + Sync> {
        #[sqlmodel(primary_key)]
        id: i64,
        status_code: i32,
        body: String,
        #[sqlmodel(skip)]
        _type: PhantomData<T>,
    }

    // Test marker types for TypedResponse
    #[derive(Debug, Clone, Default)]
    struct UserData;

    #[derive(Debug, Clone, Default)]
    struct OrderData;

    #[test]
    fn test_generic_model_with_phantom_data() {
        // TaggedModel compiles and works with any marker type
        let model: TaggedModel<UserData> = TaggedModel {
            id: 1,
            name: "test".to_string(),
            _marker: PhantomData,
        };
        assert_eq!(model.id, 1);
        assert_eq!(model.name, "test");
    }

    #[test]
    fn test_generic_model_fields() {
        // Verify TaggedModel has correct fields (skip fields are excluded from to_row)
        let fields = <TaggedModel<UserData> as Model>::fields();
        // _marker is skipped, so only id and name
        assert_eq!(fields.len(), 2);
        assert!(fields.iter().any(|f| f.name == "id"));
        assert!(fields.iter().any(|f| f.name == "name"));
    }

    #[test]
    fn test_generic_model_table_name() {
        // Table name should be derived from struct name (pluralized by default)
        assert_eq!(
            <TaggedModel<UserData> as Model>::TABLE_NAME,
            "tagged_models"
        );
        assert_eq!(
            <TypedResponse<UserData> as Model>::TABLE_NAME,
            "typed_responses"
        );
    }

    #[test]
    fn test_generic_model_primary_key() {
        assert_eq!(<TaggedModel<UserData> as Model>::PRIMARY_KEY, &["id"]);
    }

    #[test]
    fn test_generic_model_type_safety() {
        // Different type parameters create distinct types at compile time
        let user_response: TypedResponse<UserData> = TypedResponse {
            id: 1,
            status_code: 200,
            body: r#"{"name": "Alice"}"#.to_string(),
            _type: PhantomData,
        };

        let order_response: TypedResponse<OrderData> = TypedResponse {
            id: 2,
            status_code: 201,
            body: r#"{"order_id": 123}"#.to_string(),
            _type: PhantomData,
        };

        // These are different types - can't accidentally mix them
        assert_eq!(user_response.id, 1);
        assert_eq!(order_response.id, 2);
    }

    #[test]
    fn test_generic_model_to_row() {
        let model: TaggedModel<UserData> = TaggedModel {
            id: 1,
            name: "test".to_string(),
            _marker: PhantomData,
        };
        let row = model.to_row();
        // Only non-skipped fields
        assert_eq!(row.len(), 2);
        assert!(row.iter().any(|(name, _)| *name == "id"));
        assert!(row.iter().any(|(name, _)| *name == "name"));
    }

    #[test]
    fn test_generic_model_primary_key_value() {
        let model: TaggedModel<UserData> = TaggedModel {
            id: 42,
            name: "test".to_string(),
            _marker: PhantomData,
        };
        let pk = model.primary_key_value();
        assert_eq!(pk.len(), 1);
        assert_eq!(pk[0], Value::BigInt(42));
    }

    #[test]
    fn test_generic_model_is_new() {
        let new_model: TaggedModel<UserData> = TaggedModel {
            id: 0,
            name: "new".to_string(),
            _marker: PhantomData,
        };
        // Note: is_new() depends on the implementation - typically checks if pk is default
        let _ = new_model.is_new(); // Just verify it compiles
    }
}

// ============================================================================
// Table Inheritance Integration Tests
// ============================================================================
//
// These tests verify that the Model derive macro correctly handles table
// inheritance attributes and generates the appropriate inheritance() method.

#[cfg(test)]
mod inheritance_tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    // InheritanceStrategy is re-exported from crate root
    use crate::InheritanceStrategy;
    use sqlmodel_core::Value;

    // Single table inheritance base model with discriminator column
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table, inheritance = "single", discriminator = "type_")]
    struct Employee {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        type_: String,
    }

    // Single table inheritance child model
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(inherits = "Employee", discriminator_value = "manager")]
    struct Manager {
        #[sqlmodel(primary_key)]
        id: i64,
        department: String,
    }

    // Joined table inheritance base model
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table, inheritance = "joined")]
    struct Person {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
    }

    // Joined table inheritance child model
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table, inherits = "Person")]
    struct Student {
        #[sqlmodel(parent)]
        person: Person,
        #[sqlmodel(primary_key)]
        id: i64,
        grade: String,
    }

    // Concrete table inheritance base model
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table, inheritance = "concrete")]
    struct BaseEntity {
        #[sqlmodel(primary_key)]
        id: i64,
        created_at: i64,
    }

    // Normal model without inheritance
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table)]
    struct NormalModel {
        #[sqlmodel(primary_key)]
        id: i64,
        data: String,
    }

    #[test]
    fn test_single_table_inheritance_base() {
        let info = <Employee as Model>::inheritance();
        assert_eq!(info.strategy, InheritanceStrategy::Single);
        assert!(info.parent.is_none());
        assert_eq!(info.discriminator_column, Some("type_"));
        assert!(info.discriminator_value.is_none());
        assert!(info.is_base());
        assert!(!info.is_child());
    }

    #[test]
    fn test_single_table_inheritance_child() {
        let info = <Manager as Model>::inheritance();
        assert_eq!(info.parent, Some(<Employee as Model>::TABLE_NAME));
        assert_eq!(info.discriminator_column, Some("type_"));
        assert_eq!(info.discriminator_value, Some("manager"));
        assert!(info.is_child());
        assert!(!info.is_base());
    }

    #[test]
    fn test_single_table_inheritance_child_to_row_includes_discriminator() {
        let m = Manager {
            id: 1,
            department: "ops".to_string(),
        };
        let row = m.to_row();

        assert!(
            row.iter()
                .any(|(k, v)| *k == "type_" && *v == Value::Text("manager".to_string())),
            "STI child to_row() must include discriminator value"
        );
    }

    #[test]
    fn test_joined_table_inheritance_base() {
        let info = <Person as Model>::inheritance();
        assert_eq!(info.strategy, InheritanceStrategy::Joined);
        assert!(info.parent.is_none());
        assert!(info.is_base());
    }

    #[test]
    fn test_joined_table_inheritance_child() {
        let info = <Student as Model>::inheritance();
        assert_eq!(info.strategy, InheritanceStrategy::Joined);
        assert_eq!(info.parent, Some(<Person as Model>::TABLE_NAME));
        assert!(info.is_child());
    }

    #[test]
    fn test_concrete_table_inheritance_base() {
        let info = <BaseEntity as Model>::inheritance();
        assert_eq!(info.strategy, InheritanceStrategy::Concrete);
        assert!(info.parent.is_none());
        assert!(info.is_base());
    }

    #[test]
    fn test_no_inheritance() {
        let info = <NormalModel as Model>::inheritance();
        assert_eq!(info.strategy, InheritanceStrategy::None);
        assert!(info.parent.is_none());
        assert!(info.discriminator_value.is_none());
        assert!(!info.is_base());
        assert!(!info.is_child());
    }

    #[test]
    fn test_inheritance_strategy_methods() {
        // Single table uses discriminator
        let single = <Employee as Model>::inheritance();
        assert!(single.strategy.uses_discriminator());
        assert!(!single.strategy.requires_join());

        // Joined table requires join
        let joined = <Person as Model>::inheritance();
        assert!(!joined.strategy.uses_discriminator());
        assert!(joined.strategy.requires_join());

        // Concrete table neither
        let concrete = <BaseEntity as Model>::inheritance();
        assert!(!concrete.strategy.uses_discriminator());
        assert!(!concrete.strategy.requires_join());
    }
}

// ============================================================================
// Horizontal Sharding Tests
// ============================================================================
//
// These tests verify that the Model derive macro correctly handles shard_key
// attributes and generates the appropriate SHARD_KEY constant and shard_key_value() method.

#[cfg(test)]
mod shard_key_tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    // Model with shard_key on tenant_id
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table, shard_key = "tenant_id")]
    struct TenantData {
        #[sqlmodel(primary_key)]
        id: i64,
        tenant_id: i64,
        data: String,
    }

    // Model with shard_key on an optional field
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table, shard_key = "region")]
    struct RegionalData {
        #[sqlmodel(primary_key)]
        id: i64,
        region: Option<String>,
        value: i32,
    }

    // Model without shard_key (default)
    #[derive(Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table)]
    struct UnshardedData {
        #[sqlmodel(primary_key)]
        id: i64,
        data: String,
    }

    #[test]
    fn test_shard_key_constant() {
        assert_eq!(<TenantData as Model>::SHARD_KEY, Some("tenant_id"));
        assert_eq!(<RegionalData as Model>::SHARD_KEY, Some("region"));
        assert_eq!(<UnshardedData as Model>::SHARD_KEY, None);
    }

    #[test]
    fn test_shard_key_value_non_optional() {
        let data = TenantData {
            id: 1,
            tenant_id: 42,
            data: "test".to_string(),
        };
        let shard_value = data.shard_key_value();
        assert!(shard_value.is_some());
        assert_eq!(shard_value.unwrap(), Value::BigInt(42));
    }

    #[test]
    fn test_shard_key_value_optional_some() {
        let data = RegionalData {
            id: 1,
            region: Some("us-west".to_string()),
            value: 100,
        };
        let shard_value = data.shard_key_value();
        assert!(shard_value.is_some());
        assert_eq!(shard_value.unwrap(), Value::Text("us-west".to_string()));
    }

    #[test]
    fn test_shard_key_value_optional_none() {
        let data = RegionalData {
            id: 1,
            region: None,
            value: 100,
        };
        let shard_value = data.shard_key_value();
        assert!(shard_value.is_none());
    }

    #[test]
    fn test_shard_key_value_unsharded() {
        let data = UnshardedData {
            id: 1,
            data: "test".to_string(),
        };
        let shard_value = data.shard_key_value();
        assert!(shard_value.is_none());
    }
}

/// Prelude module for convenient imports.
///
/// ```ignore
/// use sqlmodel::prelude::*;
/// ```
pub mod prelude {
    pub use crate::{
        Aggregate,
        AttributeChange,
        // asupersync
        Budget,
        CompoundSelect,
        // Core traits and types (Model is the trait)
        Connection,
        // Connection session (connection + optional console)
        ConnectionSession,
        ConnectionSessionBuilder,
        Cx,
        DerivedSelect,
        Dialect,
        DumpMode,
        DumpOptions,
        EagerLoader,
        Error,
        // Query building
        Expr,
        FieldsSet,
        GetOptions,
        Hybrid,
        InsertSelect,
        IsolationLevel,
        Join,
        JoinType,
        JoinedSelect,
        JsonPath,
        KeysetPage,
        Lazy,
        Migration,
        MigrationRunner,
        Model,
        ModelDump,
        ModelEvents,
        ObjectKey,
        ObjectState,
        OrderBy,
        OrderDirection,
        Outcome,
        PolymorphicConcrete,
        PolymorphicConcrete2,
        PolymorphicConcrete3,
        PolymorphicConcreteSelect,
        PolymorphicConcreteSelect2,
        PolymorphicConcreteSelect3,
        PolymorphicJoined,
        PolymorphicJoined2,
        PolymorphicJoined3,
        PolymorphicJoined4,
        PolymorphicJoined5,
        PolymorphicJoined6,
        PolymorphicJoined7,
        PolymorphicJoined8,
        PolymorphicJoinedSelect,
        PolymorphicJoinedSelect2,
        PolymorphicJoinedSelect3,
        PolymorphicJoinedSelect4,
        PolymorphicJoinedSelect5,
        PolymorphicJoinedSelect6,
        PolymorphicJoinedSelect7,
        PolymorphicJoinedSelect8,
        // Pool
        Pool,
        PoolConfig,
        ProjectedDerivedSelect,
        ProjectedSelect,
        RegionId,
        Related,
        RelatedMany,
        Result,
        // Retry-on-conflict for MVCC transactions
        RetryPolicy,
        Row,
        RowLock,
        Select,
        // ORM Session (unit of work / identity map)
        Session,
        SessionConfig,
        SetQuery,
        SqlModelDump,
        // Partial updates (sqlmodel_update family)
        SqlModelUpdate,
        SqlModelValidate,
        TaskId,
        TrackedModel,
        // Transaction start options (BEGIN CONCURRENT etc.)
        TransactionMode,
        // Transaction handles (`tx.execute(..)`, `tx.commit(..)`)
        TransactionOps,
        TransactionOptions,
        TransactionReader,
        TypedCte,
        UpdateInput,
        UpdateOptions,
        ValidateInput,
        ValidateOptions,
        ValidateResult,
        Value,
        // Schema
        create_table,
        // Macros
        delete,
        insert,
        insert_many,
        retry_transaction,
        select,
        update,
    };
    // Derive macros (re-export only Validate/SqlEnum since Model trait conflicts)
    pub use sqlmodel_macros::{SqlEnum, Validate};

    // Console types when feature enabled
    #[cfg(feature = "console")]
    pub use crate::{
        // Types and traits
        ConnectionBuilderExt,
        ConsoleAware,
        ErrorPanel,
        ErrorSeverity,
        OutputMode,
        PoolHealth,
        PoolStatsProvider,
        PoolStatusDisplay,
        SqlModelConsole,
        Theme,
        // Global console functions
        global_console,
        has_global_console,
        init_auto_console,
        set_global_console,
        set_global_shared_console,
    };
}
