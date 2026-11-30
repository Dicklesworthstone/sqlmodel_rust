//! Identity Map pattern for tracking unique object instances per primary key.
//!
//! The Identity Map ensures that each database row corresponds to exactly one
//! object instance within a session. This provides:
//!
//! - **Uniqueness**: Same PK always returns the same object reference
//! - **Cache**: Avoids redundant queries for the same object
//! - **Consistency**: Changes to an object are visible everywhere it's used
//!
//! # Design
//!
//! Unlike the simple clone-based approach, this implementation uses `Arc<RwLock<T>>`
//! to provide true shared references. When you get an object twice with the same PK,
//! you get references to the same underlying object.
//!
//! These maps require complete, persistent primary keys. Use [`crate::Session`]
//! to track unsaved objects and receive generated keys after insertion.
//!
//! # Example
//!
//! ```ignore
//! let mut map = IdentityMap::new();
//!
//! // Insert a new object
//! let user_ref = map.insert(user)?;
//!
//! // Get the same object by PK
//! let user_ref2 = map.get::<User>(&pk_values).unwrap();
//!
//! // Both references point to the same object
//! assert!(Arc::ptr_eq(&user_ref, &user_ref2));
//!
//! // Modifications are visible through both references
//! user_ref.write().unwrap().name = "Changed".to_string();
//! assert_eq!(user_ref2.read().unwrap().name, "Changed");
//! ```

use crate::ObjectKey;
use sqlmodel_core::{Error, Model, Result, Value};
use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, RwLock, Weak};

/// A type-erased entry in the identity map.
///
/// This wrapper holds a type-erased `Arc<RwLock<M>>` which can be downcast
/// to recover the concrete model type.
struct IdentityEntry {
    /// Type-erased Arc. Actually stores `Arc<RwLock<M>>` for some M.
    /// We type-erase the Arc itself so we can return clones of the same Arc.
    arc: Box<dyn Any + Send + Sync>,
    /// The primary key values for this entry (stored for debugging/introspection).
    #[allow(dead_code)]
    pk_values: Vec<Value>,
}

/// Identity Map for tracking unique object instances.
///
/// The map uses [`ObjectKey`] to ensure each model type has its own
/// namespace, and objects with the same PK return the same reference.
#[derive(Default)]
pub struct IdentityMap {
    /// Map from persistent identity to the entry.
    entries: HashMap<ObjectKey, IdentityEntry>,
}

#[allow(clippy::result_large_err)] // Identity validation uses the public unboxed Error type.
impl IdentityMap {
    /// Create a new empty identity map.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    /// Insert a model into the identity map.
    ///
    /// If an object with the same PK already exists, returns the existing reference
    /// (the new object is ignored). Otherwise, inserts the new object and returns
    /// a reference to it.
    ///
    /// # Returns
    ///
    /// An `Arc<RwLock<M>>` pointing to the object in the map, or an error if the
    /// primary key is incomplete. Rejection leaves the map unchanged.
    pub fn insert<M: Model + Send + Sync + 'static>(&mut self, model: M) -> Result<Arc<RwLock<M>>> {
        let pk_values = model.primary_key_value();
        let key = ObjectKey::try_from_pk::<M>(&pk_values)?;

        // Check if already exists - return clone of the existing Arc
        if let Some(entry) = self.entries.get(&key)
            && let Some(existing_arc) = entry.arc.downcast_ref::<Arc<RwLock<M>>>()
        {
            // Return clone of the same Arc (not a new Arc with cloned value)
            return Ok(Arc::clone(existing_arc));
        }

        // Insert new entry - store the Arc itself in type-erased form
        let arc: Arc<RwLock<M>> = Arc::new(RwLock::new(model));
        let type_erased: Box<dyn Any + Send + Sync> = Box::new(Arc::clone(&arc));

        self.entries.insert(
            key,
            IdentityEntry {
                arc: type_erased,
                pk_values,
            },
        );

        Ok(arc)
    }

    /// Get an object from the identity map by primary key.
    ///
    /// # Returns
    ///
    /// `Some(Arc<RwLock<M>>)` if found, `None` otherwise.
    /// The returned Arc is a clone of the stored Arc, so modifications are shared.
    /// Incomplete primary keys never match an entry.
    pub fn get<M: Model + Send + Sync + 'static>(
        &self,
        pk_values: &[Value],
    ) -> Option<Arc<RwLock<M>>> {
        let key = ObjectKey::try_from_pk::<M>(pk_values).ok()?;

        let entry = self.entries.get(&key)?;

        // Downcast the type-erased Arc to the concrete type and clone it
        let arc = entry.arc.downcast_ref::<Arc<RwLock<M>>>()?;
        Some(Arc::clone(arc))
    }

    /// Check if an object with the given PK exists in the map.
    pub fn contains<M: Model + 'static>(&self, pk_values: &[Value]) -> bool {
        ObjectKey::try_from_pk::<M>(pk_values).is_ok_and(|key| self.entries.contains_key(&key))
    }

    /// Check if a model instance exists in the map.
    pub fn contains_model<M: Model + 'static>(&self, model: &M) -> bool {
        let pk_values = model.primary_key_value();
        self.contains::<M>(&pk_values)
    }

    /// Remove an object from the identity map.
    ///
    /// # Returns
    ///
    /// `true` if the object was removed, `false` if it wasn't in the map.
    pub fn remove<M: Model + 'static>(&mut self, pk_values: &[Value]) -> bool {
        ObjectKey::try_from_pk::<M>(pk_values).is_ok_and(|key| self.entries.remove(&key).is_some())
    }

    /// Remove a model instance from the identity map.
    pub fn remove_model<M: Model + 'static>(&mut self, model: &M) -> bool {
        let pk_values = model.primary_key_value();
        self.remove::<M>(&pk_values)
    }

    /// Clear all entries from the identity map.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Get the number of entries in the map.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if the map is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Get or insert a model into the identity map.
    ///
    /// If an object with the same PK already exists, returns a reference to it.
    /// Otherwise, inserts the new object and returns a reference.
    ///
    /// This is useful when you want to either get an existing object or insert
    /// a new one atomically.
    pub fn get_or_insert<M: Model + Clone + Send + Sync + 'static>(
        &mut self,
        model: M,
    ) -> Result<Arc<RwLock<M>>> {
        self.insert(model)
    }

    /// Update an object in the identity map.
    ///
    /// If the object exists, updates it with the new values and returns true.
    /// If it doesn't exist, returns false.
    /// Incomplete keys and poisoned object locks return an error.
    pub fn update<M: Model + Clone + Send + Sync + 'static>(&mut self, model: &M) -> Result<bool> {
        let key = ObjectKey::try_from_model(model)?;

        if let Some(entry) = self.entries.get(&key) {
            // Downcast the Box to get the Arc<RwLock<M>>, then write to the RwLock
            if let Some(arc) = entry.arc.downcast_ref::<Arc<RwLock<M>>>() {
                let mut guard = arc
                    .write()
                    .map_err(|_| Error::Custom("identity map object lock poisoned".to_string()))?;
                *guard = model.clone();
                return Ok(true);
            }
        }

        Ok(false)
    }
}

/// Type alias for the boxed type-erased value used in weak identity maps.
type WeakEntryValue = Weak<RwLock<Box<dyn Any + Send + Sync>>>;

/// A weak-reference based identity map that allows objects to be garbage collected.
///
/// This variant uses `Weak<RwLock<>>` instead of `Arc<RwLock<>>`, allowing
/// objects to be dropped when no external references remain. The map
/// returns no object for stale entries; call [`Self::prune`] to remove them.
#[derive(Default)]
pub struct WeakIdentityMap {
    /// Map from persistent identity to weak reference.
    entries: HashMap<ObjectKey, WeakEntryValue>,
}

#[allow(clippy::result_large_err)] // Identity validation uses the public unboxed Error type.
impl WeakIdentityMap {
    /// Create a new empty weak identity map.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }

    /// Register an object in the weak identity map.
    ///
    /// The map holds a weak reference; when all strong references are dropped,
    /// the object can be garbage collected.
    ///
    /// The boxed model must match `M` and the supplied complete primary key.
    /// Registering a different live object for an existing identity is an error.
    pub fn register<M: Model + 'static>(
        &mut self,
        arc: &Arc<RwLock<Box<dyn Any + Send + Sync>>>,
        pk_values: &[Value],
    ) -> Result<()> {
        let key = ObjectKey::try_from_pk::<M>(pk_values)?;
        {
            let guard = arc
                .read()
                .map_err(|_| Error::Custom("weak identity map object lock poisoned".to_string()))?;
            let model = guard.downcast_ref::<M>().ok_or_else(|| {
                Error::Custom(
                    "weak identity map model type does not match registration".to_string(),
                )
            })?;
            key.validate_model(model)?;
        }
        if let Some(existing) = self.entries.get(&key).and_then(Weak::upgrade)
            && !Arc::ptr_eq(&existing, arc)
        {
            return Err(Error::Custom(
                "another live object is already registered for this identity".to_string(),
            ));
        }
        self.entries.insert(key, Arc::downgrade(arc));
        Ok(())
    }

    /// Try to get an object from the weak map.
    ///
    /// Returns `None` if the object was never registered or has been dropped.
    pub fn get<M: Model + Clone + Send + Sync + 'static>(
        &self,
        pk_values: &[Value],
    ) -> Option<Arc<RwLock<Box<dyn Any + Send + Sync>>>> {
        let key = ObjectKey::try_from_pk::<M>(pk_values).ok()?;

        self.entries.get(&key)?.upgrade()
    }

    /// Remove stale (dropped) entries from the map.
    ///
    /// Call this periodically to clean up memory.
    pub fn prune(&mut self) {
        self.entries.retain(|_, weak| weak.strong_count() > 0);
    }

    /// Clear all entries.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Get the number of entries (including potentially stale ones).
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if the map is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

// ============================================================================
// Convenience type aliases
// ============================================================================

/// A reference to an object in the identity map.
pub type ModelRef<M> = Arc<RwLock<M>>;

/// A guard for reading an object from the identity map.
pub type ModelReadGuard<'a, M> = std::sync::RwLockReadGuard<'a, M>;

/// A guard for writing to an object in the identity map.
pub type ModelWriteGuard<'a, M> = std::sync::RwLockWriteGuard<'a, M>;

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use sqlmodel_core::{FieldInfo, Row, SqlType};

    #[derive(Debug, Clone, PartialEq)]
    struct TestUser {
        id: Option<i64>,
        name: String,
    }

    impl Model for TestUser {
        const TABLE_NAME: &'static str = "users";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("name", Value::Text(self.name.clone())),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: row.get_named("id").ok(),
                name: row.get_named("name")?,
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
    fn test_identity_map_insert_and_get() {
        let mut map = IdentityMap::new();

        let user = TestUser {
            id: Some(1),
            name: "Alice".to_string(),
        };

        let ref1 = map.insert(user.clone()).unwrap();
        assert_eq!(ref1.read().unwrap().name, "Alice");

        // Getting by PK should return the same data
        let ref2 = map.get::<TestUser>(&[Value::BigInt(1)]);
        assert!(ref2.is_some());
        assert_eq!(ref2.unwrap().read().unwrap().name, "Alice");
    }

    #[test]
    fn test_identity_map_modifications_visible() {
        let mut map = IdentityMap::new();

        let user = TestUser {
            id: Some(1),
            name: "Alice".to_string(),
        };

        let ref1 = map.insert(user).unwrap();

        // Modify through ref1
        ref1.write().unwrap().name = "Bob".to_string();

        // The modification should be visible via update
        assert!(
            map.update(&TestUser {
                id: Some(1),
                name: "Charlie".to_string(),
            })
            .unwrap()
        );

        // Get again and verify
        let ref2 = map.get::<TestUser>(&[Value::BigInt(1)]).unwrap();
        assert_eq!(ref2.read().unwrap().name, "Charlie");
    }

    #[test]
    fn test_identity_map_contains() {
        let mut map = IdentityMap::new();

        let user = TestUser {
            id: Some(1),
            name: "Alice".to_string(),
        };

        assert!(!map.contains::<TestUser>(&[Value::BigInt(1)]));

        map.insert(user.clone()).unwrap();

        assert!(map.contains::<TestUser>(&[Value::BigInt(1)]));
        assert!(map.contains_model(&user));
        assert!(!map.contains::<TestUser>(&[Value::BigInt(2)]));
    }

    #[test]
    fn test_identity_map_remove() {
        let mut map = IdentityMap::new();

        let user = TestUser {
            id: Some(1),
            name: "Alice".to_string(),
        };

        map.insert(user.clone()).unwrap();
        assert!(map.contains::<TestUser>(&[Value::BigInt(1)]));

        assert!(map.remove::<TestUser>(&[Value::BigInt(1)]));
        assert!(!map.contains::<TestUser>(&[Value::BigInt(1)]));

        // Removing again returns false
        assert!(!map.remove::<TestUser>(&[Value::BigInt(1)]));
    }

    #[test]
    fn test_identity_map_clear() {
        let mut map = IdentityMap::new();

        map.insert(TestUser {
            id: Some(1),
            name: "Alice".to_string(),
        })
        .unwrap();
        map.insert(TestUser {
            id: Some(2),
            name: "Bob".to_string(),
        })
        .unwrap();

        assert_eq!(map.len(), 2);

        map.clear();

        assert!(map.is_empty());
        assert_eq!(map.len(), 0);
    }

    #[test]
    fn test_identity_map_get_or_insert() {
        let mut map = IdentityMap::new();

        let user1 = TestUser {
            id: Some(1),
            name: "Alice".to_string(),
        };

        // First call inserts
        let ref1 = map.get_or_insert(user1.clone()).unwrap();
        assert_eq!(ref1.read().unwrap().name, "Alice");

        // Second call with same PK returns existing (doesn't update)
        let user2 = TestUser {
            id: Some(1),
            name: "Bob".to_string(),
        };
        let ref2 = map.get_or_insert(user2).unwrap();
        // Should still be Alice since it was already inserted
        assert_eq!(ref2.read().unwrap().name, "Alice");
    }

    #[test]
    fn test_composite_pk_hashing() {
        // Test that composite PKs hash correctly
        let pk1 = vec![Value::BigInt(1), Value::Text("a".to_string())];
        let pk2 = vec![Value::BigInt(1), Value::Text("a".to_string())];
        let pk3 = vec![Value::BigInt(1), Value::Text("b".to_string())];

        assert_eq!(crate::hash_values(&pk1), crate::hash_values(&pk2));
        assert_ne!(crate::hash_values(&pk1), crate::hash_values(&pk3));
    }

    #[test]
    fn incomplete_keys_are_rejected_without_aliasing_unsaved_models() {
        let mut map = IdentityMap::new();
        let user = TestUser {
            id: None,
            name: "Anonymous".to_string(),
        };
        let other = TestUser {
            id: None,
            name: "Someone else".to_string(),
        };
        let first = ObjectKey::from_model(&user);
        let second = ObjectKey::from_model(&other);
        assert!(first.is_transient());
        assert_ne!(first, second);
        assert!(ObjectKey::try_from_model(&user).is_err());
        assert!(map.insert(user.clone()).is_err());
        assert!(map.insert(other).is_err());
        assert!(map.get_or_insert(user.clone()).is_err());
        assert!(map.update(&user).is_err());
        for values in [
            vec![],
            vec![Value::Null],
            vec![Value::Default],
            vec![Value::Int(1), Value::Int(2)],
        ] {
            assert!(ObjectKey::try_from_pk::<TestUser>(&values).is_err());
            assert!(map.get::<TestUser>(&values).is_none());
            assert!(!map.contains::<TestUser>(&values));
            assert!(!map.remove::<TestUser>(&values));
        }
        assert!(map.is_empty());
    }

    #[test]
    fn integer_widths_share_persistent_identity() {
        let mut map = IdentityMap::new();
        let user = TestUser {
            id: Some(7),
            name: "Alice".to_string(),
        };
        let original = map.insert(user.clone()).unwrap();
        let key = ObjectKey::try_from_model(&user).unwrap();
        for value in [
            Value::TinyInt(7),
            Value::SmallInt(7),
            Value::Int(7),
            Value::BigInt(7),
        ] {
            assert_eq!(
                key,
                ObjectKey::try_from_pk::<TestUser>(&[value.clone()]).unwrap()
            );
            let found = map.get::<TestUser>(&[value.clone()]).unwrap();
            assert!(Arc::ptr_eq(&original, &found));
            assert!(map.contains::<TestUser>(&[value]));
        }
        assert_eq!(
            crate::hash_values(&[Value::Array(vec![Value::Int(7)])]),
            crate::hash_values(&[Value::Array(vec![Value::BigInt(7)])]),
        );
        assert!(map.remove::<TestUser>(&[Value::SmallInt(7)]));
        assert!(map.is_empty());
    }

    #[test]
    fn weak_map_validates_identity_and_preserves_live_reference() {
        let mut map = WeakIdentityMap::new();
        let original: Arc<RwLock<Box<dyn Any + Send + Sync>>> =
            Arc::new(RwLock::new(Box::new(TestUser {
                id: Some(7),
                name: "Alice".to_string(),
            })));
        map.register::<TestUser>(&original, &[Value::Int(7)])
            .unwrap();
        let found = map.get::<TestUser>(&[Value::BigInt(7)]).unwrap();
        assert!(Arc::ptr_eq(&original, &found));
        map.register::<TestUser>(&original, &[Value::TinyInt(7)])
            .unwrap();
        let duplicate: Arc<RwLock<Box<dyn Any + Send + Sync>>> =
            Arc::new(RwLock::new(Box::new(TestUser {
                id: Some(7),
                name: "Replacement".to_string(),
            })));
        assert!(
            map.register::<TestUser>(&duplicate, &[Value::BigInt(7)])
                .is_err()
        );
        assert!(map.register::<TestUser>(&original, &[Value::Null]).is_err());
        assert!(
            map.register::<TestUser>(&original, &[Value::Int(8)])
                .is_err()
        );
        assert_eq!(map.len(), 1);
        drop(found);
        drop(original);
        assert!(map.get::<TestUser>(&[Value::Int(7)]).is_none());
        map.prune();
        assert!(map.is_empty());
        map.register::<TestUser>(&duplicate, &[Value::Int(7)])
            .unwrap();
        assert!(Arc::ptr_eq(
            &duplicate,
            &map.get::<TestUser>(&[Value::Int(7)]).unwrap()
        ));
    }

    #[derive(Clone)]
    struct Membership {
        tenant: i64,
        user: Option<i64>,
    }

    impl Model for Membership {
        const TABLE_NAME: &'static str = "memberships";
        const PRIMARY_KEY: &'static [&'static str] = &["tenant", "user"];
        fn fields() -> &'static [FieldInfo] {
            &[]
        }
        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("tenant", Value::BigInt(self.tenant)),
                ("user", self.user.map_or(Value::Null, Value::BigInt)),
            ]
        }
        fn from_row(row: &Row) -> Result<Self> {
            Ok(Self {
                tenant: row.get_named("tenant")?,
                user: row.get_named("user")?,
            })
        }
        fn primary_key_value(&self) -> Vec<Value> {
            vec![
                Value::BigInt(self.tenant),
                self.user.map_or(Value::Null, Value::BigInt),
            ]
        }
        fn is_new(&self) -> bool {
            self.user.is_none()
        }
    }

    #[test]
    fn every_composite_key_component_is_required() {
        let mut map = IdentityMap::new();
        assert!(
            map.insert(Membership {
                tenant: 1,
                user: None
            })
            .is_err()
        );
        let member = map
            .insert(Membership {
                tenant: 1,
                user: Some(2),
            })
            .unwrap();
        let found = map
            .get::<Membership>(&[Value::TinyInt(1), Value::Int(2)])
            .unwrap();
        assert!(Arc::ptr_eq(&member, &found));
        for values in [
            vec![Value::Int(1)],
            vec![Value::Int(1), Value::Null],
            vec![Value::Default, Value::Int(2)],
        ] {
            assert!(ObjectKey::try_from_pk::<Membership>(&values).is_err());
            assert!(map.get::<Membership>(&values).is_none());
            assert!(!map.remove::<Membership>(&values));
        }
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn test_different_types_same_pk() {
        // Define a second model type with same PK structure
        #[derive(Debug, Clone)]
        struct TestTeam {
            id: Option<i64>,
            name: String,
        }

        impl Model for TestTeam {
            const TABLE_NAME: &'static str = "teams";
            const PRIMARY_KEY: &'static [&'static str] = &["id"];

            fn fields() -> &'static [FieldInfo] {
                &[]
            }

            fn to_row(&self) -> Vec<(&'static str, Value)> {
                vec![]
            }

            fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
                Ok(Self {
                    id: None,
                    name: String::new(),
                })
            }

            fn primary_key_value(&self) -> Vec<Value> {
                vec![self.id.map_or(Value::Null, Value::BigInt)]
            }

            fn is_new(&self) -> bool {
                self.id.is_none()
            }
        }

        let mut map = IdentityMap::new();

        // Insert user with id=1
        map.insert(TestUser {
            id: Some(1),
            name: "Alice".to_string(),
        })
        .unwrap();

        // Insert team with id=1 (same PK value, different type)
        map.insert(TestTeam {
            id: Some(1),
            name: "Engineering".to_string(),
        })
        .unwrap();

        // Both should exist independently
        assert!(map.contains::<TestUser>(&[Value::BigInt(1)]));
        assert!(map.contains::<TestTeam>(&[Value::BigInt(1)]));

        // Getting each returns the correct type
        let user = map.get::<TestUser>(&[Value::BigInt(1)]).unwrap();
        assert_eq!(user.read().unwrap().name, "Alice");

        let team = map.get::<TestTeam>(&[Value::BigInt(1)]).unwrap();
        assert_eq!(team.read().unwrap().name, "Engineering");
    }
}
