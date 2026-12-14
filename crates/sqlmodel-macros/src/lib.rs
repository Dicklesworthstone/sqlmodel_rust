//! Procedural macros for SQLModel Rust.
//!
//! `sqlmodel-macros` is the **compile-time codegen layer**. It turns Rust structs into
//! fully described SQL models by generating static metadata and trait implementations.
//!
//! # Role In The Architecture
//!
//! - **Model metadata**: `#[derive(Model)]` produces a `Model` implementation with
//!   table/column metadata consumed by query, schema, and session layers.
//! - **Validation**: `#[derive(Validate)]` generates field validation glue.
//! - **Schema export**: `#[derive(JsonSchema)]` enables JSON schema generation for
//!   API documentation or tooling.
//!
//! These macros are used by application crates via the `sqlmodel` facade.

use proc_macro::TokenStream;
use syn::ext::IdentExt;

mod infer;
mod parse;
mod validate;
mod validate_derive;

use parse::{InheritanceStrategy, ModelDef, RelationshipKindAttr, parse_model};

/// Resolve the path to `sqlmodel-core` (directly or through the `sqlmodel` facade).
///
/// Resolution order:
/// 1. Explicit `#[sqlmodel(crate = "...")]` / `#[validate(crate = "...")]` path
///    (works whether pointed at `sqlmodel`, a renamed facade, or `sqlmodel_core`,
///    because both crates expose `#[doc(hidden)] pub mod __private { pub use ... as core; }`).
/// 2. Direct `sqlmodel-core` dependency in the invoking crate's `Cargo.toml`
///    (including renamed dependencies via `package = "sqlmodel-core"`).
/// 3. `sqlmodel` facade dependency in the invoking crate's `Cargo.toml`
///    (including renamed dependencies via `package = "sqlmodel"`).
/// 4. Fallback to `::sqlmodel_core` when invoked outside Cargo.
pub(crate) fn resolve_core_crate(explicit: Option<&syn::Path>) -> proc_macro2::TokenStream {
    if let Some(path) = explicit {
        return quote::quote! { #path::__private::core };
    }
    match proc_macro_crate::crate_name("sqlmodel-core") {
        Ok(proc_macro_crate::FoundCrate::Itself) => {
            if std::env::var("CARGO_CRATE_NAME").as_deref() == Ok("sqlmodel_core") {
                return quote::quote! { crate };
            }
            return quote::quote! { ::sqlmodel_core };
        }
        Ok(proc_macro_crate::FoundCrate::Name(name)) => {
            let ident = syn::Ident::new(&name, proc_macro2::Span::call_site());
            return quote::quote! { ::#ident };
        }
        Err(_) => {}
    }
    match proc_macro_crate::crate_name("sqlmodel") {
        Ok(proc_macro_crate::FoundCrate::Itself) => {
            if std::env::var("CARGO_CRATE_NAME").as_deref() == Ok("sqlmodel") {
                return quote::quote! { crate::__private::core };
            }
            return quote::quote! { ::sqlmodel::__private::core };
        }
        Ok(proc_macro_crate::FoundCrate::Name(name)) => {
            let ident = syn::Ident::new(&name, proc_macro2::Span::call_site());
            return quote::quote! { ::#ident::__private::core };
        }
        Err(_) => {}
    }
    quote::quote! { ::sqlmodel_core }
}

/// Resolve the path to `sqlmodel-query` (directly or through the `sqlmodel` facade).
pub(crate) fn resolve_query_crate(explicit: Option<&syn::Path>) -> proc_macro2::TokenStream {
    if let Some(path) = explicit {
        return quote::quote! { #path::__private::query };
    }
    match proc_macro_crate::crate_name("sqlmodel-query") {
        Ok(proc_macro_crate::FoundCrate::Itself) => {
            if std::env::var("CARGO_CRATE_NAME").as_deref() == Ok("sqlmodel_query") {
                return quote::quote! { crate };
            }
            return quote::quote! { ::sqlmodel_query };
        }
        Ok(proc_macro_crate::FoundCrate::Name(name)) => {
            let ident = syn::Ident::new(&name, proc_macro2::Span::call_site());
            return quote::quote! { ::#ident };
        }
        Err(_) => {}
    }
    match proc_macro_crate::crate_name("sqlmodel") {
        Ok(proc_macro_crate::FoundCrate::Itself) => {
            if std::env::var("CARGO_CRATE_NAME").as_deref() == Ok("sqlmodel") {
                return quote::quote! { crate::__private::query };
            }
            return quote::quote! { ::sqlmodel::__private::query };
        }
        Ok(proc_macro_crate::FoundCrate::Name(name)) => {
            let ident = syn::Ident::new(&name, proc_macro2::Span::call_site());
            return quote::quote! { ::#ident::__private::query };
        }
        Err(_) => {}
    }
    quote::quote! { ::sqlmodel_query }
}

/// Derive macro for the `Model` trait.
///
/// This macro generates implementations for:
/// - Table name and primary key metadata
/// - Field information
/// - Row conversion (to_row, from_row)
/// - Primary key access
///
/// When no field declares `primary_key`, a stored field named `id` is the
/// primary key, using its configured database column name. Skipped, computed,
/// relationship and embedded parent fields do not supply an implicit key.
///
/// # Attributes
///
/// - `#[sqlmodel(table = "name")]` - Override table name (defaults to snake_case struct name)
/// - `#[sqlmodel(primary_key)]` - Mark field as primary key
/// - `#[sqlmodel(auto_increment)]` - Mark field as auto-incrementing
/// - `#[sqlmodel(column = "name")]` - Override column name
/// - `#[sqlmodel(nullable)]` - Mark field as nullable
/// - `#[sqlmodel(unique)]` - Add unique constraint
/// - `#[sqlmodel(unique_group = "uq_name")]` - Group stored columns into one named
///   unique constraint, ordered by field declaration. Scalar `unique` remains
///   independent, including when supplied through `sa_column`.
/// - `#[sqlmodel(default = "expr")]` - Set default SQL expression
/// - `#[sqlmodel(generated = "units * price")]` - Declare a readable database
///   generated column. The expression uses physical database column names;
///   inserts, updates, and upserts omit this field automatically.
/// - `#[sqlmodel(generated_storage = "virtual")]` - Choose virtual storage for
///   a generated column. The default is `"stored"`. PostgreSQL virtual columns
///   require PostgreSQL 18 or later; stored columns also support PostgreSQL 16.
/// - `#[sqlmodel(foreign_key = "table.column")]` - Add foreign key reference
/// - `#[sqlmodel(foreign_key_group = "fk_name")]` - Group annotated column pairs
///   into one named composite foreign key, ordered by field declaration. All
///   members must use the same target table, actions, and checking policy.
/// - `#[sqlmodel(foreign_key_deferrability = "initially_deferred")]` - Check that
///   foreign key at commit; also accepts `initially_immediate` or `not_deferrable`
/// - `#[sqlmodel(index = "name")]` - Add this stored column to the named index.
///   Fields sharing a name form a composite index in declaration order.
/// - `#[sqlmodel(skip)]` - Skip this field in database operations
///
/// Database-generated expressions follow the target database's expression
/// restrictions. A generated field cannot also be a primary key, SQL default,
/// auto-incrementing field, Rust computed field, or relationship. Unlike
/// `computed`, it remains part of row decoding and ordinary SELECT projections.
/// Executing a write does not mutate the input Rust value: use `RETURNING` or a
/// subsequent SELECT to read the generated result. A Session retains its cached
/// field values until `refresh`, just as it does for database defaults.
///
/// # Example
///
/// ```ignore
/// use sqlmodel::Model;
///
/// #[derive(Model)]
/// #[sqlmodel(table = "heroes")]
/// struct Hero {
///     #[sqlmodel(primary_key, auto_increment)]
///     id: Option<i64>,
///
///     #[sqlmodel(unique)]
///     name: String,
///
///     secret_name: String,
///
///     #[sqlmodel(nullable)]
///     age: Option<i32>,
///
///     #[sqlmodel(foreign_key = "teams.id")]
///     team_id: Option<i64>,
/// }
/// ```
#[proc_macro_derive(Model, attributes(sqlmodel))]
pub fn derive_model(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);

    // Parse the struct and its attributes
    let model = match parse_model(&input) {
        Ok(m) => m,
        Err(e) => return e.to_compile_error().into(),
    };

    // Validate the parsed model
    if let Err(e) = validate::validate_model(&model) {
        return e.to_compile_error().into();
    }

    // Generate the Model implementation
    generate_model_impl(&model).into()
}

/// Generate the Model trait implementation from parsed model definition.
fn generate_model_impl(model: &ModelDef) -> proc_macro2::TokenStream {
    let core = resolve_core_crate(model.crate_path.as_ref());
    let query = resolve_query_crate(model.crate_path.as_ref());
    let name = &model.name;
    let table_name_lit = &model.table_name;
    let (impl_generics, ty_generics, where_clause) = model.generics.split_for_impl();

    // If this is a single-table-inheritance child (inherits + discriminator_value),
    // its effective table is the parent table.
    let table_name_ts =
        if model.config.inherits.is_some() && model.config.discriminator_value.is_some() {
            let parent = model
                .config
                .inherits
                .as_deref()
                .expect("inherits checked above");
            let parent_ty_ts: proc_macro2::TokenStream =
                if let Ok(path) = syn::parse_str::<syn::Path>(parent) {
                    quote::quote! { #path }
                } else {
                    let ident = syn::Ident::new(parent, proc_macro2::Span::call_site());
                    quote::quote! { #ident }
                };
            quote::quote! { <#parent_ty_ts as #core::Model>::TABLE_NAME }
        } else {
            quote::quote! { #table_name_lit }
        };

    // Collect primary key field names
    let pk_fields: Vec<&str> = model
        .primary_key_fields()
        .iter()
        .map(|f| f.column_name.as_str())
        .collect();
    let pk_slice = quote::quote! { &[#(#pk_fields),*] };

    // Generate static FieldInfo array for fields()
    let field_infos = generate_field_infos(model, &core);
    let data_fields = model.data_fields();
    let field_storage = if data_fields
        .iter()
        .any(|field| infer::array_element_type(&field.ty).is_some())
    {
        // Array descriptors own a boxed element type. Initialize once per model.
        let count = data_fields.len();
        quote::quote! {
            static FIELDS: ::std::sync::LazyLock<[#core::FieldInfo; #count]> =
                ::std::sync::LazyLock::new(|| [#field_infos]);
            &FIELDS[..]
        }
    } else {
        quote::quote! {
            static FIELDS: &[#core::FieldInfo] = &[#field_infos];
            FIELDS
        }
    };

    // Generate RELATIONSHIPS constant
    let relationships = generate_relationships(model, &core);
    let inherited_relationship_name_check =
        generate_inherited_relationship_name_check(model, &core);
    let inherited_relationship_key_check =
        generate_inherited_relationship_key_check(model, &core, &pk_slice);

    // Generate to_row implementation
    let to_row_body = generate_to_row(model, &core);

    // Generate from_row implementation
    let from_row_body = generate_from_row(model, &core);
    let assign_pk_body = generate_set_primary_key(model, &core, false);
    let generated_pk_body = generate_set_primary_key(model, &core, true);
    // Generate hydrate_relationship implementation (eager loading)
    let hydrate_body = generate_hydrate_relationship(model, &core, false);
    let eager_hydrate_body = generate_hydrate_relationship(model, &core, true);

    // Generate primary_key_value implementation
    let pk_value_body = generate_primary_key_value(model, &core);

    // Generate is_new implementation
    let is_new_body = generate_is_new(model);

    // Generate model_config implementation
    let model_config_body = generate_model_config(model, &core);

    // Helper: interpret `inherits = "..."` as a Rust type path in the current scope.
    let parent_ty_ts: Option<proc_macro2::TokenStream> =
        model.config.inherits.as_deref().map(|p| {
            if let Ok(path) = syn::parse_str::<syn::Path>(p) {
                quote::quote! { #path }
            } else {
                let ident = syn::Ident::new(p, proc_macro2::Span::call_site());
                quote::quote! { #ident }
            }
        });

    // Multi-level joined inheritance compile-time rejection (bd-kzp1.5):
    // If this is a joined-table inheritance child, verify that the parent model is NOT
    // already a child in an inheritance hierarchy.
    let is_joined_child = model.config.inheritance == InheritanceStrategy::Joined
        && model.config.inherits.is_some()
        && model.config.discriminator_value.is_none();
    let joined_inheritance_check = if is_joined_child {
        let parent_ty = parent_ty_ts
            .as_ref()
            .expect("parent_ty exists for joined child");
        quote::quote! {
            const _: () = {
                if <#parent_ty as #core::Model>::INHERITANCE.has_parent() {
                    panic!(concat!(
                        "multi-level joined inheritance is not supported; flatten <",
                        stringify!(#parent_ty),
                        "> into <",
                        stringify!(#name),
                        "> or use single-table inheritance"
                    ));
                }
            };
        }
    } else {
        quote::quote! {}
    };

    // Generate inheritance implementation
    let inheritance_body = generate_inheritance(model, parent_ty_ts.as_ref(), &core);

    // Generate shard_key implementation
    let (shard_key_const, shard_key_value_body) = generate_shard_key(model, &core);

    // Generate joined-parent extraction for joined-table inheritance child models.
    let joined_parent_row_body = generate_joined_parent_row(model, &core);

    // Generate Debug impl only if any field has repr=false
    let debug_impl = generate_debug_impl(model);

    // Generate hybrid property expr methods
    let hybrid_impl = generate_hybrid_methods(model, &query);

    quote::quote! {
        impl #impl_generics #core::Model for #name #ty_generics #where_clause {
            const TABLE_NAME: &'static str = #table_name_ts;
            const PRIMARY_KEY: &'static [&'static str] = #pk_slice;
            const RELATIONSHIPS: &'static [#core::RelationshipInfo] = #relationships;
            const SHARD_KEY: Option<&'static str> = #shard_key_const;
            const INHERITANCE: #core::InheritanceInfo = #inheritance_body;

            fn fields() -> &'static [#core::FieldInfo] {
                #field_storage
            }

            fn to_row(&self) -> Vec<(&'static str, #core::Value)> {
                #to_row_body
            }

            fn from_row(row: &#core::Row) -> #core::Result<Self> {
                #from_row_body
            }

            fn set_primary_key(
                &mut self,
                column: &str,
                value: #core::Value,
            ) -> #core::Result<()> {
                #assign_pk_body
            }

            fn set_generated_primary_key(
                &mut self,
                column: &str,
                value: #core::Value,
            ) -> #core::Result<()> {
                #generated_pk_body
            }

            fn hydrate_relationship(
                &mut self,
                relationship: &str,
                rows: &[#core::Row],
            ) -> #core::Result<()> {
                #hydrate_body
            }

            fn hydrate_eager_relationship(
                &mut self,
                relationship: &str,
                rows: &[&#core::Row],
                prefix: &str,
                nested: &[#core::EagerRelation],
            ) -> #core::Result<()> {
                #eager_hydrate_body
            }

            fn primary_key_value(&self) -> Vec<#core::Value> {
                #pk_value_body
            }

            fn is_new(&self) -> bool {
                #is_new_body
            }

            fn model_config() -> #core::ModelConfig {
                #model_config_body
            }

            fn inheritance() -> #core::InheritanceInfo {
                Self::INHERITANCE
            }

            fn shard_key_value(&self) -> Option<#core::Value> {
                #shard_key_value_body
            }

            #joined_parent_row_body
        }

        #debug_impl

        #hybrid_impl

        #joined_inheritance_check

        #inherited_relationship_name_check
        #inherited_relationship_key_check
    }
}

/// Assign only a key column, preserving every other field and relationship.
fn generate_set_primary_key(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
    generated: bool,
) -> proc_macro2::TokenStream {
    let parent = model.fields.iter().find(|field| field.parent).filter(|_| {
        model.config.inheritance == InheritanceStrategy::Joined && model.config.inherits.is_some()
    });
    let arms = model.fields.iter().filter_map(|field| {
        if !field.primary_key
            || field.skip
            || (generated && !field.auto_increment && parent.is_none())
        {
            return None;
        }
        let column = &field.column_name;
        let name = &field.name;
        let assign = if let Some(parent) = parent {
            let parent_name = &parent.name;
            // Preserve a hand-written parent's generated-key hook while
            // natural-key normalization uses the general assignment hook.
            let setter = if generated {
                quote::quote! { set_generated_primary_key }
            } else {
                quote::quote! { set_primary_key }
            };
            quote::quote! {
                let assigned = ::std::convert::TryFrom::try_from(value.clone())?;
                #core::Model::#setter(&mut self.#parent_name, column, value)?;
                self.#name = assigned;
            }
        } else {
            quote::quote! { self.#name = ::std::convert::TryFrom::try_from(value)?; }
        };
        Some(quote::quote! {
            #column => {
                #assign
                Ok(())
            }
        })
    });
    quote::quote! {
        match column {
            #(#arms,)*
            _ => {
                let _ = value;
                Err(#core::Error::Custom(::std::format!(
                    "model `{}` cannot assign primary key `{}`",
                    <Self as #core::Model>::TABLE_NAME,
                    column,
                )))
            }
        }
    }
}

/// Generate associated functions for hybrid properties.
///
/// For each field with `#[sqlmodel(hybrid, sql = "...")]`, generates
/// a `pub fn {field}_expr() -> sqlmodel_query::Expr` method that returns
/// `Expr::raw(sql)`.
fn generate_hybrid_methods(
    model: &ModelDef,
    query: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let hybrid_fields: Vec<_> = model
        .fields
        .iter()
        .filter_map(|f| {
            if !f.hybrid {
                return None;
            }
            let sql = f.hybrid_sql.as_deref()?;
            Some((f, sql))
        })
        .collect();

    if hybrid_fields.is_empty() {
        return quote::quote! {};
    }

    let name = &model.name;
    let (impl_generics, ty_generics, where_clause) = model.generics.split_for_impl();

    let methods: Vec<_> = hybrid_fields
        .iter()
        .map(|(field, sql)| {
            let method_name = quote::format_ident!("{}_expr", field.name);
            let doc = format!(
                "SQL expression for the `{}` hybrid property.\n\nGenerates: `{}`",
                field.name, sql
            );
            quote::quote! {
                #[doc = #doc]
                pub fn #method_name() -> #query::Expr {
                    #query::Expr::raw(#sql)
                }
            }
        })
        .collect();

    quote::quote! {
        impl #impl_generics #name #ty_generics #where_clause {
            #(#methods)*
        }
    }
}

fn generate_joined_parent_row(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let is_joined_child =
        model.config.inheritance == InheritanceStrategy::Joined && model.config.inherits.is_some();
    if !is_joined_child {
        return quote::quote! {};
    }

    let Some(parent_field) = model.fields.iter().find(|f| f.parent) else {
        return quote::quote! {};
    };
    let parent_ident = &parent_field.name;

    quote::quote! {
        fn joined_parent_row(&self) -> Option<Vec<(&'static str, #core::Value)>> {
            Some(self.#parent_ident.to_row())
        }
    }
}

/// Convert a referential action string to the corresponding token.
fn referential_action_ts(
    action: &str,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    match action.to_uppercase().as_str() {
        "NO ACTION" | "NOACTION" | "NO_ACTION" => {
            quote::quote! { #core::ReferentialAction::NoAction }
        }
        "RESTRICT" => quote::quote! { #core::ReferentialAction::Restrict },
        "CASCADE" => quote::quote! { #core::ReferentialAction::Cascade },
        "SET NULL" | "SETNULL" | "SET_NULL" => {
            quote::quote! { #core::ReferentialAction::SetNull }
        }
        "SET DEFAULT" | "SETDEFAULT" | "SET_DEFAULT" => {
            quote::quote! { #core::ReferentialAction::SetDefault }
        }
        _ => quote::quote! { #core::ReferentialAction::NoAction },
    }
}

/// Generate the static FieldInfo array contents.
fn generate_field_infos(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let mut field_ts = Vec::new();

    // Use data_fields() to include computed fields in metadata (needed for serialization)
    for field in model.data_fields() {
        let field_ident = field.name.unraw();
        let column_name = &field.column_name;
        let primary_key = field.primary_key;
        let auto_increment = field.auto_increment;

        // Check if sa_column override is present
        let sa_col = field.sa_column.as_ref();

        // Nullable: sa_column.nullable takes precedence over field.nullable
        let nullable = sa_col.and_then(|sc| sc.nullable).unwrap_or(field.nullable);

        // Unique: sa_column.unique takes precedence over field.unique
        let unique = sa_col.and_then(|sc| sc.unique).unwrap_or(field.unique);
        let unique_group_ts = if let Some(group) = &field.unique_group {
            quote::quote! { Some(#group) }
        } else {
            quote::quote! { None }
        };

        // Determine SQL type: sa_column.sql_type > field.sql_type > inferred
        let effective_sql_type = sa_col
            .and_then(|sc| sc.sql_type.as_ref())
            .or(field.sql_type.as_ref());
        let sql_type_ts = if let Some(sql_type_str) = effective_sql_type {
            // Parse the explicit SQL type attribute string
            infer::parse_sql_type_attr(sql_type_str, core)
        } else {
            // Infer from Rust type (handles primitives, Option<T>, common library types)
            infer::infer_sql_type(&field.ty, core)
        };

        // If sql_type attribute was provided, also store the raw string as an override for DDL.
        let sql_type_override_ts = if let Some(sql_type_str) = effective_sql_type {
            quote::quote! { Some(#sql_type_str) }
        } else {
            quote::quote! { None }
        };

        // Default value: sa_column.server_default takes precedence over field.default
        let effective_default = sa_col
            .and_then(|sc| sc.server_default.as_ref())
            .or(field.default.as_ref());
        let default_ts = if let Some(d) = effective_default {
            quote::quote! { Some(#d) }
        } else {
            quote::quote! { None }
        };
        let generated_ts = if let Some(expression) = &field.generated {
            let stored = field.generated_stored;
            quote::quote! { Some(#core::GeneratedColumn { expression: #expression, stored: #stored }) }
        } else {
            quote::quote! { None }
        };

        // Foreign key (validation prevents use with sa_column, so field value is always used)
        let fk_ts = if let Some(fk) = &field.foreign_key {
            quote::quote! { Some(#fk) }
        } else {
            quote::quote! { None }
        };
        let fk_group_ts = if let Some(group) = &field.foreign_key_group {
            quote::quote! { Some(#group) }
        } else {
            quote::quote! { None }
        };
        let fk_deferrability_ts = match field.foreign_key_deferrability {
            None => quote::quote! { None },
            Some(parse::ForeignKeyDeferrabilityAttr::NotDeferrable) => {
                quote::quote! { Some(#core::ForeignKeyDeferrability::NotDeferrable) }
            }
            Some(parse::ForeignKeyDeferrabilityAttr::InitiallyImmediate) => {
                quote::quote! { Some(#core::ForeignKeyDeferrability::InitiallyImmediate) }
            }
            Some(parse::ForeignKeyDeferrabilityAttr::InitiallyDeferred) => {
                quote::quote! { Some(#core::ForeignKeyDeferrability::InitiallyDeferred) }
            }
        };

        // Index: sa_column.index takes precedence over field.index
        let effective_index = sa_col
            .and_then(|sc| sc.index.as_ref())
            .or(field.index.as_ref());
        let index_ts = if let Some(idx) = effective_index {
            quote::quote! { Some(#idx) }
        } else {
            quote::quote! { None }
        };

        // ON DELETE action
        let on_delete_ts = if let Some(ref action) = field.on_delete {
            let action_ts = referential_action_ts(action, core);
            quote::quote! { Some(#action_ts) }
        } else {
            quote::quote! { None }
        };

        // ON UPDATE action
        let on_update_ts = if let Some(ref action) = field.on_update {
            let action_ts = referential_action_ts(action, core);
            quote::quote! { Some(#action_ts) }
        } else {
            quote::quote! { None }
        };

        // Alias tokens
        let alias_ts = if let Some(ref alias) = field.alias {
            quote::quote! { Some(#alias) }
        } else {
            quote::quote! { None }
        };

        let validation_alias_ts = if let Some(ref val_alias) = field.validation_alias {
            quote::quote! { Some(#val_alias) }
        } else {
            quote::quote! { None }
        };

        let serialization_alias_ts = if let Some(ref ser_alias) = field.serialization_alias {
            quote::quote! { Some(#ser_alias) }
        } else {
            quote::quote! { None }
        };

        let computed = field.computed;
        let exclude = field.exclude;

        // Schema metadata tokens
        let title_ts = if let Some(ref title) = field.title {
            quote::quote! { Some(#title) }
        } else {
            quote::quote! { None }
        };

        let description_ts = if let Some(ref desc) = field.description {
            quote::quote! { Some(#desc) }
        } else {
            quote::quote! { None }
        };

        let schema_extra_ts = if let Some(ref extra) = field.schema_extra {
            quote::quote! { Some(#extra) }
        } else {
            quote::quote! { None }
        };

        // Default JSON for exclude_defaults support
        let default_json_ts = if let Some(ref dj) = field.default_json {
            quote::quote! { Some(#dj) }
        } else {
            quote::quote! { None }
        };

        // Const field
        let const_field = field.const_field;
        let skip_insert = field.skip_insert;
        let skip_update = field.skip_update;

        // Column constraints: sa_column.check is used if sa_column is present,
        // otherwise field.column_constraints (validation prevents both being set)
        let effective_constraints: Vec<&String> = if let Some(sc) = sa_col {
            sc.check.iter().collect()
        } else {
            field.column_constraints.iter().collect()
        };
        let column_constraints_ts = if effective_constraints.is_empty() {
            quote::quote! { &[] }
        } else {
            quote::quote! { &[#(#effective_constraints),*] }
        };

        // Column comment: sa_column.comment is used if sa_column is present,
        // otherwise field.column_comment (validation prevents both being set)
        let effective_comment = sa_col
            .and_then(|sc| sc.comment.as_ref())
            .or(field.column_comment.as_ref());
        let column_comment_ts = if let Some(comment) = effective_comment {
            quote::quote! { Some(#comment) }
        } else {
            quote::quote! { None }
        };

        // Column info
        let column_info_ts = if let Some(ref info) = field.column_info {
            quote::quote! { Some(#info) }
        } else {
            quote::quote! { None }
        };

        // Hybrid SQL expression
        let hybrid_sql_ts = if let Some(ref sql) = field.hybrid_sql {
            quote::quote! { Some(#sql) }
        } else {
            quote::quote! { None }
        };

        // Discriminator for union types
        let discriminator_ts = if let Some(ref disc) = field.discriminator {
            quote::quote! { Some(#disc) }
        } else {
            quote::quote! { None }
        };

        // Decimal precision (max_digits -> precision, decimal_places -> scale)
        let precision_ts = if let Some(p) = field.max_digits {
            quote::quote! { Some(#p) }
        } else {
            quote::quote! { None }
        };

        let scale_ts = if let Some(s) = field.decimal_places {
            quote::quote! { Some(#s) }
        } else {
            quote::quote! { None }
        };

        field_ts.push(quote::quote! {
            #core::FieldInfo::new(stringify!(#field_ident), #column_name, #sql_type_ts)
                .sql_type_override_opt(#sql_type_override_ts)
                .precision_opt(#precision_ts)
                .scale_opt(#scale_ts)
                .nullable(#nullable)
                .primary_key(#primary_key)
                .auto_increment(#auto_increment)
                .unique(#unique)
                .unique_group_opt(#unique_group_ts)
                .default_opt(#default_ts)
                .generated_opt(#generated_ts)
                .foreign_key_opt(#fk_ts)
                .foreign_key_group_opt(#fk_group_ts)
                .foreign_key_deferrability_opt(#fk_deferrability_ts)
                .on_delete_opt(#on_delete_ts)
                .on_update_opt(#on_update_ts)
                .index_opt(#index_ts)
                .alias_opt(#alias_ts)
                .validation_alias_opt(#validation_alias_ts)
                .serialization_alias_opt(#serialization_alias_ts)
                .computed(#computed)
                .exclude(#exclude)
                .title_opt(#title_ts)
                .description_opt(#description_ts)
                .schema_extra_opt(#schema_extra_ts)
                .default_json_opt(#default_json_ts)
                .const_field(#const_field)
                .skip_insert(#skip_insert)
                .skip_update(#skip_update)
                .column_constraints(#column_constraints_ts)
                .column_comment_opt(#column_comment_ts)
                .column_info_opt(#column_info_ts)
                .hybrid_sql_opt(#hybrid_sql_ts)
                .discriminator_opt(#discriminator_ts)
        });
    }

    quote::quote! { #(#field_ts),* }
}

/// Generate the to_row method body.
fn generate_to_row(model: &ModelDef, core: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
    let mut conversions = Vec::new();

    for field in model.select_fields() {
        let field_name = &field.name;
        let column_name = &field.column_name;

        // Convert field to Value
        if parse::is_option_type(&field.ty) {
            conversions.push(quote::quote! {
                (#column_name, match &self.#field_name {
                    Some(v) => #core::Value::from(v.clone()),
                    None => #core::Value::Null,
                })
            });
        } else {
            conversions.push(quote::quote! {
                (#column_name, #core::Value::from(self.#field_name.clone()))
            });
        }
    }

    quote::quote! {
        let mut out = vec![#(#conversions),*];

        // Single-table inheritance child models should always emit their discriminator
        // so inserts/updates can round-trip correctly even if the struct doesn't have a
        // dedicated discriminator field.
        let inh = <Self as #core::Model>::inheritance();
        if let (Some(col), Some(val)) = (inh.discriminator_column, inh.discriminator_value) {
            if !out.iter().any(|(c, _)| *c == col) {
                out.push((col, #core::Value::from(val)));
            }
        }

        out
    }
}

/// Generate the from_row method body.
fn generate_from_row(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let name = &model.name;
    let row_ident = quote::format_ident!("local_row");
    let joined_parent_type = model
        .fields
        .iter()
        .find(|field| field.parent)
        .map(|field| &field.ty);

    // Support both "plain" rows (SELECT *) and prefixed/aliased rows (eager
    // loading, joined inheritance) by looking for `table__col` prefixes.
    //
    // Hydration resolves every column index in ONE pass (`Row::locate_columns`)
    // instead of a linear `get_named` scan per field, and the unconditional
    // `Row::clone` of the plain path is gone: the prefixed subset Row is
    // materialized only when a prefix is actually present (bd-n5q4).
    let plain_columns: Vec<proc_macro2::Literal> = model
        .select_fields()
        .iter()
        .map(|f| proc_macro2::Literal::string(&f.column_name))
        .collect();
    // Static &'static str literals: `locate_columns` takes &[&str] with no
    // runtime construction.
    let columns_list = quote::quote! { &[#(#plain_columns),*] };

    let mut field_extractions = Vec::new();
    for (field_index, field) in model.select_fields().iter().enumerate() {
        let field_name = &field.name;
        let column_name = &field.column_name;
        let field_ty = &field.ty;
        // Each field's resolved column index lives in its own local
        // (`__sm_slot_N`), assigned by the single-pass scan below.
        let slot = quote::format_ident!("__sm_slot_{}", syn::Index::from(field_index));

        // For Option<T> fields: an absent column (partial projections) or a
        // NULL hydrates as None, but a value of the wrong type is a real
        // error and must not be silently turned into None.
        if parse::is_option_type(&field.ty) {
            field_extractions.push(quote::quote! {
                #field_name: match #slot {
                    Some(__sm_idx) => #row_ident.get_as(__sm_idx)?,
                    None => None,
                }
            });
        } else {
            field_extractions.push(quote::quote! {
                #field_name: match #slot {
                    Some(__sm_idx) => #row_ident.get_as(__sm_idx)?,
                    None => {
                        return Err(#core::Error::Type(
                            #core::error::TypeError {
                                expected: std::any::type_name::<#field_ty>(),
                                actual: ::std::format!("column '{}' not found", #column_name),
                                column: Some(#column_name.to_string()),
                                rust_type: None,
                            },
                        ));
                    }
                }
            });
        }
    }

    // Handle skipped fields with Default
    let skipped_fields: Vec<_> = model
        .fields
        .iter()
        .filter(|f| f.skip)
        .map(|f| {
            let field_name = &f.name;
            quote::quote! { #field_name: Default::default() }
        })
        .collect();

    // Relationship objects are not stored in the row, but their local foreign
    // key columns are. Seed to-one wrappers with the complete typed tuple so a
    // later lazy load (or reset after eager loading) can resolve the same object.
    let mut needs_parent_values = false;
    let relationship_fields: Vec<_> = model
        .fields
        .iter()
        .filter(|f| f.relationship.is_some())
        .map(|f| {
            let field_name = &f.name;
            let field_ty = &f.ty;
            let default = quote::quote! { #field_name: Default::default() };
            let Some((container, _)) = relationship_container(field_ty) else {
                return default;
            };
            let rel = f.relationship.as_ref().expect("filtered relationship");
            if container == "RelatedMany" {
                let fresh = generate_collection_constructor(field_ty, rel, core);
                return quote::quote! { #field_name: #fresh };
            }
            let local_columns: Vec<&str> = if let Some(keys) = &rel.local_keys {
                keys.iter().map(String::as_str).collect()
            } else if let Some(key) = &rel.foreign_key {
                vec![key.as_str()]
            } else {
                model.primary_key_fields()
                    .iter()
                    .map(|field| field.column_name.as_str())
                    .collect()
            };
            if local_columns.is_empty() {
                return default;
            }
            let values: Vec<_> = local_columns.iter().map(|column| {
                if let Some(mapped) = model.select_fields().iter()
                    .find(|field| field.column_name == *column)
                {
                    let ty = &mapped.ty;
                    let reject_ambiguous = joined_parent_type.map(|parent_ty| quote::quote! {
                        if <#parent_ty as #core::Model>::fields().iter()
                            .any(|field| field.column_name == #column)
                            && !<Self as #core::Model>::PRIMARY_KEY.contains(&#column)
                        {
                            return Err(#core::Error::Custom(format!(
                                "ambiguous joined relationship key column '{}' for '{}.{}'",
                                #column, <Self as #core::Model>::TABLE_NAME, stringify!(#field_name),
                            )));
                        }
                    });
                    quote::quote! {
                        {
                        #reject_ambiguous
                        match #row_ident.get_by_name(#column) {
                            Some(value) if !matches!(value, #core::Value::Null | #core::Value::Default) => {
                                #core::Value::from(#row_ident.get_named::<#ty>(#column)?)
                            }
                            _ => #core::Value::Null,
                        }
                        }
                    }
                } else if joined_parent_type.is_some() {
                    needs_parent_values = true;
                    quote::quote! {
                        __sm_parent_values.iter()
                            .find(|(name, _)| *name == #column)
                            .map(|(_, value)| value.clone())
                            .ok_or_else(|| #core::Error::Custom(format!(
                                "unknown joined relationship key column '{}' for '{}.{}'",
                                #column, <Self as #core::Model>::TABLE_NAME, stringify!(#field_name),
                            )))?
                    }
                } else {
                    quote::quote! {
                        #row_ident.get_by_name(#column).cloned().unwrap_or(#core::Value::Null)
                    }
                }
            }).collect();
            let construct = if let Some(columns) = &rel.remote_keys {
                quote::quote! { <#field_ty>::from_fk_columns(__sm_fk, &[#(#columns),*]) }
            } else if let Some(column) = &rel.remote_key {
                quote::quote! { <#field_ty>::from_fk_columns(__sm_fk, &[#column]) }
            } else {
                quote::quote! { <#field_ty>::from_fk(__sm_fk) }
            };
            let empty = if let Some(columns) = &rel.remote_keys {
                quote::quote! { <#field_ty>::empty_with_columns(&[#(#columns),*]) }
            } else if let Some(column) = &rel.remote_key {
                quote::quote! { <#field_ty>::empty_with_columns(&[#column]) }
            } else {
                quote::quote! { <#field_ty>::empty() }
            };
            let key = if values.len() == 1 {
                let value = &values[0];
                quote::quote! {
                    let __sm_fk = #value;
                    if matches!(__sm_fk, #core::Value::Null | #core::Value::Default) {
                        #empty
                    } else {
                        #construct
                    }
                }
            } else {
                quote::quote! {
                    let __sm_values = vec![#(#values),*];
                    if __sm_values.iter().any(|value| matches!(value, #core::Value::Null | #core::Value::Default)) {
                        #empty
                    } else {
                        let __sm_fk = #core::Value::Array(__sm_values);
                        #construct
                    }
                }
            };
            quote::quote! { #field_name: { #key } }
        })
        .collect();

    // Hydrate a joined parent once before constructing relationship wrappers.
    // Its typed row preserves inherited key widths and NULLs, even when the
    // child and parent projections have independent eager aliases.
    let parent_setup = joined_parent_type.map(|parent_ty| {
        let parent_values = needs_parent_values.then(|| quote::quote! {
            let __sm_parent_values = <#parent_ty as #core::Model>::to_row(&__sm_parent_model);
        });
        quote::quote! {
            let __sm_parent_table = <Self as #core::Model>::inheritance().parent.ok_or_else(|| {
                #core::Error::Custom(
                    "joined inheritance parent_table missing in inheritance metadata".to_string(),
                )
            })?;
            if !row.has_prefix(__sm_parent_table) {
                return Err(#core::Error::Custom(format!(
                    "expected prefixed parent columns for joined inheritance: {}__*",
                    __sm_parent_table
                )));
            }
            let __sm_parent_row = row.subset_by_prefix(__sm_parent_table);
            let __sm_parent_model = <#parent_ty as #core::Model>::from_row(&__sm_parent_row).map_err(|e| {
                #core::Error::Type(#core::TypeError {
                    expected: "valid parent model row",
                    actual: format!(
                        "failed to hydrate joined inheritance parent table '{}' with prefix '{}__': {e}",
                        __sm_parent_table, __sm_parent_table
                    ),
                    column: Some(format!("{}__*", __sm_parent_table)),
                    rust_type: Some(stringify!(#parent_ty)),
                })
            })?;
            #parent_values
        }
    });
    let parent_fields: Vec<_> = model
        .fields
        .iter()
        .filter(|f| f.parent)
        .map(|f| {
            let field_name = &f.name;
            quote::quote! {
                #field_name: __sm_parent_model
            }
        })
        .collect();

    // Handle computed fields with Default (they're not in the DB row)
    let computed_fields: Vec<_> = model
        .computed_fields()
        .iter()
        .map(|f| {
            let field_name = &f.name;
            quote::quote! { #field_name: Default::default() }
        })
        .collect();

    // The slot locals + single-pass scan that feed the field extractions.
    let slot_decls: Vec<_> = (0..plain_columns.len())
        .map(|i| {
            let slot = quote::format_ident!("__sm_slot_{}", syn::Index::from(i));
            quote::quote! { let #slot: Option<usize> = __sm_slots[#i]; }
        })
        .collect();

    let collection_fields: Vec<_> = model
        .relationship_fields()
        .into_iter()
        .filter(|field| {
            relationship_container(&field.ty).is_some_and(|(name, _)| name == "RelatedMany")
        })
        .map(|field| &field.name)
        .collect();
    let construct = quote::quote! {
        #name {
            #(#field_extractions,)*
            #(#skipped_fields,)*
            #(#relationship_fields,)*
            #(#parent_fields,)*
            #(#computed_fields,)*
        }
    };
    let result = if collection_fields.is_empty() {
        quote::quote! { Ok(#construct) }
    } else {
        quote::quote! {
            let mut __sm_model = #construct;
            let mut __sm_pk = <Self as #core::Model>::primary_key_value(&__sm_model);
            let __sm_parent = match __sm_pk.len() {
                0 => None,
                1 => __sm_pk.pop(),
                _ => Some(#core::Value::Array(__sm_pk)),
            };
            if let Some(__sm_parent) = __sm_parent {
                #(__sm_model.#collection_fields.set_parent_pk(__sm_parent.clone());)*
            }
            Ok(__sm_model)
        }
    };
    quote::quote! {
        let __sm_row_owned;
        let #row_ident: &#core::Row = if row
            .has_prefix(<Self as #core::Model>::TABLE_NAME)
        {
            __sm_row_owned = row.subset_by_prefix(<Self as #core::Model>::TABLE_NAME);
            &__sm_row_owned
        } else {
            row
        };
        let __sm_slots = #row_ident.locate_columns(#columns_list);
        #(#slot_decls)*
        #parent_setup

        #result
    }
}

/// Generate the primary_key_value method body.
fn generate_primary_key_value(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let pk_fields = model.primary_key_fields();

    let mut value_exprs = Vec::new();
    for field in pk_fields {
        let field_name = &field.name;
        if parse::is_option_type(&field.ty) {
            value_exprs.push(quote::quote! {
                match &self.#field_name {
                    Some(v) => #core::Value::from(v.clone()),
                    None => #core::Value::Null,
                }
            });
        } else {
            value_exprs.push(quote::quote! {
                #core::Value::from(self.#field_name.clone())
            });
        }
    }

    quote::quote! {
        vec![#(#value_exprs),*]
    }
}

/// Generate the is_new method body.
fn generate_is_new(model: &ModelDef) -> proc_macro2::TokenStream {
    let optional_keys: Vec<_> = model
        .primary_key_fields()
        .into_iter()
        .filter(|field| parse::is_option_type(&field.ty))
        .map(|field| &field.name)
        .collect();
    if !optional_keys.is_empty() {
        // Every component must be present; an unrelated Rust `id` field does
        // not determine the identity of an explicitly keyed model.
        return quote::quote! { #(self.#optional_keys.is_none())||* };
    }

    // Default: cannot determine, always return true
    quote::quote! { true }
}

/// Generate the model_config method body.
fn generate_model_config(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let config = &model.config;

    let table = config.table;
    let from_attributes = config.from_attributes;
    let validate_assignment = config.validate_assignment;
    let strict = config.strict;
    let populate_by_name = config.populate_by_name;
    let use_enum_values = config.use_enum_values;
    let arbitrary_types_allowed = config.arbitrary_types_allowed;
    let defer_build = config.defer_build;
    let revalidate_instances = config.revalidate_instances;

    // Handle extra field behavior
    let extra_ts = match config.extra.as_str() {
        "forbid" => quote::quote! { #core::ExtraFieldsBehavior::Forbid },
        "allow" => quote::quote! { #core::ExtraFieldsBehavior::Allow },
        _ => quote::quote! { #core::ExtraFieldsBehavior::Ignore },
    };

    // Handle optional string fields
    let json_schema_extra_ts = if let Some(ref extra) = config.json_schema_extra {
        quote::quote! { Some(#extra) }
    } else {
        quote::quote! { None }
    };

    let title_ts = if let Some(ref title) = config.title {
        quote::quote! { Some(#title) }
    } else {
        quote::quote! { None }
    };

    quote::quote! {
        #core::ModelConfig {
            table: #table,
            from_attributes: #from_attributes,
            validate_assignment: #validate_assignment,
            extra: #extra_ts,
            strict: #strict,
            populate_by_name: #populate_by_name,
            use_enum_values: #use_enum_values,
            arbitrary_types_allowed: #arbitrary_types_allowed,
            defer_build: #defer_build,
            revalidate_instances: #revalidate_instances,
            json_schema_extra: #json_schema_extra_ts,
            title: #title_ts,
        }
    }
}

/// Generate the inheritance method body.
fn generate_inheritance(
    model: &ModelDef,
    parent_ty_ts: Option<&proc_macro2::TokenStream>,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    use crate::parse::InheritanceStrategy;

    let config = &model.config;

    // Determine the inheritance strategy token
    let strategy_ts = match config.inheritance {
        InheritanceStrategy::None => {
            quote::quote! { #core::InheritanceStrategy::None }
        }
        InheritanceStrategy::Single => {
            quote::quote! { #core::InheritanceStrategy::Single }
        }
        InheritanceStrategy::Joined => {
            quote::quote! { #core::InheritanceStrategy::Joined }
        }
        InheritanceStrategy::Concrete => {
            quote::quote! { #core::InheritanceStrategy::Concrete }
        }
    };

    // Store parent table name (not parent Rust type name) in metadata so schema/DDL can be correct.
    let parent_table_ts = if let Some(parent_ty) = parent_ty_ts {
        quote::quote! { Some(<#parent_ty as #core::Model>::TABLE_NAME) }
    } else {
        quote::quote! { None }
    };

    let parent_fields_fn_ts = if let Some(parent_ty) = parent_ty_ts {
        quote::quote! { Some(<#parent_ty as #core::Model>::fields) }
    } else {
        quote::quote! { None }
    };

    // Handle discriminator column.
    //
    // - Base STI models specify it explicitly: `#[sqlmodel(inheritance="single", discriminator="...")]`
    // - Child STI models inherit it from the parent so query/schema tooling has the column name
    //   available without requiring duplicate annotation.
    let discriminator_column_ts = if let Some(ref column) = config.discriminator_column {
        quote::quote! { Some(#column) }
    } else if config.discriminator_value.is_some() {
        if let Some(parent_ty) = parent_ty_ts {
            quote::quote! { <#parent_ty as #core::Model>::INHERITANCE.discriminator_column }
        } else {
            quote::quote! { None }
        }
    } else {
        quote::quote! { None }
    };

    // Handle discriminator value (for child models)
    let discriminator_value_ts = if let Some(ref value) = config.discriminator_value {
        quote::quote! { Some(#value) }
    } else {
        quote::quote! { None }
    };

    quote::quote! {
        #core::InheritanceInfo {
            strategy: #strategy_ts,
            parent: #parent_table_ts,
            parent_fields_fn: #parent_fields_fn_ts,
            discriminator_column: #discriminator_column_ts,
            discriminator_value: #discriminator_value_ts,
        }
    }
}

/// Generate the shard_key constant and shard_key_value method body.
///
/// Returns a tuple of (const token, method body token) for:
/// - `const SHARD_KEY: Option<&'static str>`
/// - `fn shard_key_value(&self) -> Option<Value>`
fn generate_shard_key(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
    let config = &model.config;

    if let Some(ref shard_key_name) = config.shard_key {
        // Find the shard key field to get its type info
        let shard_field = model.fields.iter().find(|f| f.name == shard_key_name);

        let const_ts = quote::quote! { Some(#shard_key_name) };

        // Generate the method body based on whether the field exists and its type
        let value_body = if let Some(field) = shard_field {
            let field_ident = &field.name;
            if parse::is_option_type(&field.ty) {
                // Option<T> field: return Some(value) if Some, None if None
                quote::quote! {
                    match &self.#field_ident {
                        Some(v) => Some(#core::Value::from(v.clone())),
                        None => None,
                    }
                }
            } else {
                // Non-optional field: always has a value
                quote::quote! {
                    Some(#core::Value::from(self.#field_ident.clone()))
                }
            }
        } else {
            // Field not found - this is a compile error in validation,
            // but generate safe fallback code
            quote::quote! { None }
        };

        (const_ts, value_body)
    } else {
        // No shard key configured
        let const_ts = quote::quote! { None };
        let value_body = quote::quote! { None };
        (const_ts, value_body)
    }
}

/// Generate a custom Debug implementation if any field has repr=false.
///
/// This generates a Debug impl that excludes fields marked with `repr = false`,
/// which is useful for hiding sensitive data like passwords from debug output.
fn generate_debug_impl(model: &ModelDef) -> proc_macro2::TokenStream {
    // Check if any field has repr=false
    let has_hidden_fields = model.fields.iter().any(|f| !f.repr);

    // Only generate custom Debug if there are hidden fields
    if !has_hidden_fields {
        return quote::quote! {};
    }

    let name = &model.name;
    let (impl_generics, ty_generics, where_clause) = model.generics.split_for_impl();

    // Generate field entries for Debug, excluding fields with repr=false
    let debug_fields: Vec<_> = model
        .fields
        .iter()
        .filter(|f| f.repr) // Only include fields with repr=true
        .map(|f| {
            let field_name = &f.name;
            let field_name_str = field_name.to_string();
            quote::quote! {
                .field(#field_name_str, &self.#field_name)
            }
        })
        .collect();

    let struct_name_str = name.to_string();

    quote::quote! {
        impl #impl_generics ::core::fmt::Debug for #name #ty_generics #where_clause {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.debug_struct(#struct_name_str)
                    #(#debug_fields)*
                    .finish()
            }
        }
    }
}

/// Split a relationship field type into its container (`Related`,
/// `RelatedMany`, or `Lazy`) and the related model type.
fn relationship_container(ty: &syn::Type) -> Option<(String, syn::Type)> {
    let syn::Type::Path(tp) = ty else {
        return None;
    };

    let last = tp.path.segments.last()?;
    let ident = last.ident.to_string();
    if ident != "Related" && ident != "RelatedMany" && ident != "Lazy" {
        return None;
    }

    let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };

    let inner = args.args.iter().find_map(|arg| match arg {
        syn::GenericArgument::Type(t) => Some(t.clone()),
        _ => None,
    })?;
    Some((ident, inner))
}

/// Use identical link metadata in the model constant and hydrated collections.
fn generate_link_table(
    link: &parse::LinkTableAttr,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let table = &link.table;
    if link.local_columns.is_none() && link.remote_columns.is_none() {
        let local = &link.local_column;
        let remote = &link.remote_column;
        quote::quote! { #core::LinkTableInfo::new(#table, #local, #remote) }
    } else {
        let local = link.local_cols();
        let remote = link.remote_cols();
        quote::quote! { #core::LinkTableInfo::composite(#table, &[#(#local),*], &[#(#remote),*]) }
    }
}

/// Construct an unloaded collection with the same mapping for plain and eager rows.
fn generate_collection_constructor(
    field_ty: &syn::Type,
    rel: &parse::RelationshipAttr,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    if let Some(link) = &rel.link_table {
        let link = generate_link_table(link, core);
        let local: Vec<_> = match &rel.local_keys {
            Some(columns) => columns.iter().map(String::as_str).collect(),
            None => rel.foreign_key.as_deref().into_iter().collect(),
        };
        let remote: Vec<_> = match &rel.remote_keys {
            Some(columns) => columns.iter().map(String::as_str).collect(),
            None => rel.remote_key.as_deref().into_iter().collect(),
        };
        if !local.is_empty() || !remote.is_empty() {
            return quote::quote! {
                <#field_ty>::with_link_table_keys(#link, &[#(#local),*], &[#(#remote),*])
            };
        }
        return quote::quote! { <#field_ty>::with_link_table(#link) };
    }
    let scalar_fk = rel.remote_key.as_deref().or(rel.foreign_key.as_deref());
    if rel.remote_keys.is_some() || rel.local_keys.is_some() {
        let local = rel.local_keys.as_deref().unwrap_or_default();
        let remote: Vec<_> = match &rel.remote_keys {
            Some(columns) => columns.iter().map(String::as_str).collect(),
            None => scalar_fk.into_iter().collect(),
        };
        return quote::quote! { <#field_ty>::with_key_columns(&[#(#local),*], &[#(#remote),*]) };
    }
    let fk = scalar_fk.unwrap_or_default();
    quote::quote! { <#field_ty>::new(#fk) }
}

/// Only joined children store a distinct parent object with its own relationships.
fn embedded_joined_parent(model: &ModelDef) -> Option<&parse::FieldDef> {
    if model.config.inheritance == InheritanceStrategy::Joined
        && model.config.inherits.is_some()
        && model.config.discriminator_value.is_none()
    {
        model.fields.iter().find(|field| field.parent)
    } else {
        None
    }
}

/// Reject inherited keys that could select a child's unrelated physical column.
fn generate_inherited_relationship_key_check(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
    child_primary_key: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let Some(parent) = embedded_joined_parent(model) else {
        return quote::quote! {};
    };
    let parent_ty = &parent.ty;
    let child_name = &model.name;
    let fields = model.data_fields();
    let columns: Vec<&str> = fields
        .iter()
        .map(|field| field.column_name.as_str())
        .collect();

    quote::quote! {
        const _: () = {
            const fn same_name(left: &str, right: &str) -> bool {
                let left = left.as_bytes();
                let right = right.as_bytes();
                if left.len() != right.len() {
                    return false;
                }
                let mut index = 0;
                while index < left.len() {
                    if left[index] != right[index] {
                        return false;
                    }
                    index += 1;
                }
                true
            }

            const fn contains_name(names: &[&str], value: &str) -> bool {
                let mut index = 0;
                while index < names.len() {
                    if same_name(names[index], value) {
                        return true;
                    }
                    index += 1;
                }
                false
            }

            const fn validate_key(
                key: &str,
                columns: &[&str],
                child_primary_key: &[&str],
                parent_primary_key: &[&str],
            ) {
                if contains_name(columns, key)
                    && (!contains_name(child_primary_key, key)
                        || !contains_name(parent_primary_key, key))
                {
                    panic!(concat!(
                        "joined child `",
                        stringify!(#child_name),
                        "` shadows an inherited relationship's non-primary local key; ",
                        "rename the child column to keep relationship loading and cascades unambiguous"
                    ));
                }
            }

            let columns: &[&str] = &[#(#columns),*];
            let child_primary_key: &[&str] = #child_primary_key;
            let parent_primary_key = <#parent_ty as #core::Model>::PRIMARY_KEY;
            let inherited = <#parent_ty as #core::Model>::RELATIONSHIPS;
            let mut index = 0;
            while index < inherited.len() {
                let relationship = inherited[index];
                let keys: &[&str] = if let Some(keys) = relationship.local_keys {
                    keys
                } else if let Some(key) = relationship.local_key {
                    validate_key(key, columns, child_primary_key, parent_primary_key);
                    &[]
                } else {
                    parent_primary_key
                };
                let mut key_index = 0;
                while key_index < keys.len() {
                    validate_key(keys[key_index], columns, child_primary_key, parent_primary_key);
                    key_index += 1;
                }
                index += 1;
            }
        };
    }
}

/// Reject shadowed relationship paths even if no query reads their metadata yet.
fn generate_inherited_relationship_name_check(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let Some(parent) = embedded_joined_parent(model) else {
        return quote::quote! {};
    };
    let parent_ty = &parent.ty;
    let child_name = &model.name;
    let names: Vec<_> = model
        .relationship_fields()
        .iter()
        .map(|field| field.name.to_string())
        .collect();
    if names.is_empty() {
        return quote::quote! {};
    }
    quote::quote! {
        const _: () = {
            const fn same_name(left: &str, right: &str) -> bool {
                let left = left.as_bytes();
                let right = right.as_bytes();
                if left.len() != right.len() {
                    return false;
                }
                let mut index = 0;
                while index < left.len() {
                    if left[index] != right[index] {
                        return false;
                    }
                    index += 1;
                }
                true
            }

            let inherited = <#parent_ty as #core::Model>::RELATIONSHIPS;
            let names = [#(#names),*];
            let mut local = 0;
            while local < names.len() {
                let mut base = 0;
                while base < inherited.len() {
                    if same_name(names[local], inherited[base].name) {
                        panic!(concat!(
                            "joined child `", stringify!(#child_name),
                            "` declares a relationship with the same name as its embedded parent; rename one relationship"
                        ));
                    }
                    base += 1;
                }
                local += 1;
            }
        };
    }
}

/// Generate leaf or recursive relationship hydration with identical wrapper
/// metadata. Recursive hydration keeps full joined rows until descendants have
/// been decoded; the legacy leaf hook receives already projected related rows.
fn generate_hydrate_relationship(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
    eager: bool,
) -> proc_macro2::TokenStream {
    let relationship_fields = model.relationship_fields();
    let fallback = if let Some(parent) = embedded_joined_parent(model) {
        let field = &parent.name;
        let ty = &parent.ty;
        if eager {
            quote::quote! {
                <#ty as #core::Model>::hydrate_eager_relationship(
                    &mut self.#field, relationship, rows, prefix, nested,
                )
            }
        } else {
            quote::quote! {
                <#ty as #core::Model>::hydrate_relationship(
                    &mut self.#field, relationship, rows,
                )
            }
        }
    } else {
        let unused = if eager {
            quote::quote! { let _ = (rows, prefix, nested); }
        } else {
            quote::quote! { let _ = rows; }
        };
        quote::quote! {{
            #unused
            Err(#core::Error::Custom(format!(
                "model `{}` has no relationship `{relationship}`",
                <Self as #core::Model>::TABLE_NAME
            )))
        }}
    };
    if relationship_fields.is_empty() {
        return fallback;
    }

    let mut arms = Vec::new();
    for field in relationship_fields {
        let Some(rel) = field.relationship.as_ref() else {
            continue;
        };
        let Some((container, related_ty)) = relationship_container(&field.ty) else {
            continue;
        };
        let field_name = &field.name;
        let field_ty = &field.ty;
        let name_str = field_name.to_string();
        let body = if container == "RelatedMany" {
            let fresh = generate_collection_constructor(field_ty, rel, core);
            let decode = if eager {
                quote::quote! {
                    let objects = #core::hydrate_eager_rows::<#related_ty>(rows, prefix, nested)?;
                }
            } else {
                quote::quote! {
                    let mut objects = Vec::with_capacity(rows.len());
                    for row in rows {
                        objects.push(<#related_ty as #core::Model>::from_row(row)?);
                    }
                }
            };
            quote::quote! {
                #decode
                let mut loaded = #fresh;
                let parent_pk = self.primary_key_value();
                if parent_pk.len() == 1 {
                    loaded.set_parent_pk(parent_pk[0].clone());
                } else if !parent_pk.is_empty() {
                    loaded.set_parent_pk(#core::Value::Array(parent_pk));
                }
                let _ = loaded.set_loaded(objects);
                self.#field_name = loaded;
            }
        } else {
            let decode = if eager {
                quote::quote! {
                    let object = #core::hydrate_eager_rows::<#related_ty>(rows, prefix, nested)?
                        .into_iter().next();
                }
            } else {
                quote::quote! {
                    let object = match rows.first() {
                        Some(row) => Some(<#related_ty as #core::Model>::from_row(row)?),
                        None => None,
                    };
                }
            };
            quote::quote! {
                #decode
                let loaded = match (self.#field_name.fk().cloned(), self.#field_name.fk_columns()) {
                    (Some(fk), Some(columns)) => <#field_ty>::from_fk_columns(fk, columns),
                    (Some(fk), None) => <#field_ty>::from_fk(fk),
                    (None, Some(columns)) => <#field_ty>::empty_with_columns(columns),
                    (None, None) => <#field_ty>::empty(),
                };
                let _ = loaded.set_loaded(object);
                self.#field_name = loaded;
            }
        };
        arms.push(quote::quote! {
            #name_str => {
                #body
                Ok(())
            }
        });
    }

    quote::quote! {
        match relationship {
            #(#arms)*
            _ => #fallback,
        }
    }
}

/// Generate the RELATIONSHIPS constant from relationship fields.
fn generate_relationships(
    model: &ModelDef,
    core: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    let relationship_fields = model.relationship_fields();

    let mut relationship_ts = Vec::new();

    for field in relationship_fields {
        let Some(rel) = field.relationship.as_ref() else {
            relationship_ts.push(quote::quote! {
                ::core::compile_error!(
                    "sqlmodel: internal error: relationship field missing parsed relationship metadata"
                )
            });
            continue;
        };
        let field_name = &field.name;

        let Some((_, related_ty)) = relationship_container(&field.ty) else {
            relationship_ts.push(quote::quote! {
                ::core::compile_error!(
                    "sqlmodel: relationship field type must be Related<T>, RelatedMany<T>, or Lazy<T>"
                )
            });
            continue;
        };

        // Determine RelationshipKind token
        let kind_ts = match rel.kind {
            RelationshipKindAttr::OneToOne => {
                quote::quote! { #core::RelationshipKind::OneToOne }
            }
            RelationshipKindAttr::ManyToOne => {
                quote::quote! { #core::RelationshipKind::ManyToOne }
            }
            RelationshipKindAttr::OneToMany => {
                quote::quote! { #core::RelationshipKind::OneToMany }
            }
            RelationshipKindAttr::ManyToMany => {
                quote::quote! { #core::RelationshipKind::ManyToMany }
            }
        };

        // Build optional method calls
        // Which side the `foreign_key` column lives on: this model for to-one
        // relationships (`local_key`), the related model for one-to-many
        // (`remote_key`, which cascades and eager JOINs read). Emitting it as
        // `local_key` for every kind made a one-to-many JOIN look for the
        // child's column on the parent table.
        let fk_is_remote = matches!(rel.kind, RelationshipKindAttr::OneToMany);
        let local_key_call = if let Some(keys) = &rel.local_keys {
            quote::quote! { .local_keys(&[#(#keys),*]) }
        } else {
            match &rel.foreign_key {
                Some(fk) if !fk_is_remote => quote::quote! { .local_key(#fk) },
                _ => quote::quote! {},
            }
        };

        let remote_key_call = if let Some(keys) = &rel.remote_keys {
            quote::quote! { .remote_keys(&[#(#keys),*]) }
        } else {
            match (&rel.remote_key, &rel.foreign_key) {
                (Some(rk), _) => quote::quote! { .remote_key(#rk) },
                (None, Some(fk)) if fk_is_remote => quote::quote! { .remote_key(#fk) },
                _ => quote::quote! {},
            }
        };

        let back_populates_call = if let Some(ref bp) = rel.back_populates {
            quote::quote! { .back_populates(#bp) }
        } else {
            quote::quote! {}
        };

        let link_table_call = if let Some(ref lt) = rel.link_table {
            let link = generate_link_table(lt, core);
            quote::quote! { .link_table(#link) }
        } else {
            quote::quote! {}
        };

        let lazy_val = rel.lazy;
        let cascade_val = rel.cascade_delete;
        let passive_deletes_ts = match rel.passive_deletes {
            crate::parse::PassiveDeletesAttr::Active => {
                quote::quote! { #core::PassiveDeletes::Active }
            }
            crate::parse::PassiveDeletesAttr::Passive => {
                quote::quote! { #core::PassiveDeletes::Passive }
            }
            crate::parse::PassiveDeletesAttr::All => {
                quote::quote! { #core::PassiveDeletes::All }
            }
        };

        // New sa_relationship fields
        let order_by_call = if let Some(ref ob) = rel.order_by {
            quote::quote! { .order_by(#ob) }
        } else {
            quote::quote! {}
        };

        let lazy_strategy_call = if let Some(ref strategy) = rel.lazy_strategy {
            let strategy_ts = match strategy {
                crate::parse::LazyLoadStrategyAttr::Select => {
                    quote::quote! { #core::LazyLoadStrategy::Select }
                }
                crate::parse::LazyLoadStrategyAttr::Joined => {
                    quote::quote! { #core::LazyLoadStrategy::Joined }
                }
                crate::parse::LazyLoadStrategyAttr::Subquery => {
                    quote::quote! { #core::LazyLoadStrategy::Subquery }
                }
                crate::parse::LazyLoadStrategyAttr::Selectin => {
                    quote::quote! { #core::LazyLoadStrategy::Selectin }
                }
                crate::parse::LazyLoadStrategyAttr::Dynamic => {
                    quote::quote! { #core::LazyLoadStrategy::Dynamic }
                }
                crate::parse::LazyLoadStrategyAttr::NoLoad => {
                    quote::quote! { #core::LazyLoadStrategy::NoLoad }
                }
                crate::parse::LazyLoadStrategyAttr::RaiseOnSql => {
                    quote::quote! { #core::LazyLoadStrategy::RaiseOnSql }
                }
                crate::parse::LazyLoadStrategyAttr::WriteOnly => {
                    quote::quote! { #core::LazyLoadStrategy::WriteOnly }
                }
            };
            quote::quote! { .lazy_strategy(#strategy_ts) }
        } else {
            quote::quote! {}
        };

        let cascade_call = if let Some(ref c) = rel.cascade {
            quote::quote! { .cascade(#c) }
        } else {
            quote::quote! {}
        };

        let uselist_call = if let Some(ul) = rel.uselist {
            quote::quote! { .uselist(#ul) }
        } else {
            quote::quote! {}
        };

        relationship_ts.push(quote::quote! {
            // The related *table* comes from the related model's own metadata;
            // `model = "..."` names the type. Emitting that name here made every
            // eager JOIN target a table called `Team`.
            #core::RelationshipInfo::new(
                stringify!(#field_name),
                <#related_ty as #core::Model>::TABLE_NAME,
                #kind_ts
            )
            .related_model::<#related_ty>()
            #local_key_call
            #remote_key_call
            #back_populates_call
            #link_table_call
            .lazy(#lazy_val)
            .cascade_delete(#cascade_val)
            .passive_deletes(#passive_deletes_ts)
            #order_by_call
            #lazy_strategy_call
            #cascade_call
            #uselist_call
        });
    }

    if let Some(parent) = embedded_joined_parent(model) {
        let parent_ty = &parent.ty;
        let count = relationship_ts.len();
        // Keep the combined metadata a true associated constant. Related-model
        // metadata remains behind function pointers, so recursive relationships
        // do not recursively evaluate their target's RELATIONSHIPS here.
        quote::quote! {
            &{
                let inherited = <#parent_ty as #core::Model>::RELATIONSHIPS;
                let declared: [#core::RelationshipInfo; #count] = [#(#relationship_ts),*];
                let mut combined = [
                    #core::RelationshipInfo::new("", "", #core::RelationshipKind::ManyToOne);
                    <#parent_ty as #core::Model>::RELATIONSHIPS.len() + #count
                ];
                let mut index = 0;
                while index < inherited.len() {
                    combined[index] = inherited[index];
                    // Defaults belong to the declaring model. Child and base
                    // may declare the same composite columns in different order.
                    if combined[index].local_key.is_none()
                        && combined[index].local_keys.is_none()
                    {
                        combined[index].local_keys =
                            Some(<#parent_ty as #core::Model>::PRIMARY_KEY);
                    }
                    index += 1;
                }
                let mut local = 0;
                while local < declared.len() {
                    combined[index] = declared[local];
                    index += 1;
                    local += 1;
                }
                combined
            }
        }
    } else {
        quote::quote! {
            &[#(#relationship_ts),*]
        }
    }
}

/// Derive macro for field validation.
///
/// Generates a `validate()` method that checks field constraints at runtime.
///
/// # Attributes
///
/// - `#[validate(min = N)]` - Minimum value for numbers
/// - `#[validate(max = N)]` - Maximum value for numbers
/// - `#[validate(min_length = N)]` - Minimum length for strings
/// - `#[validate(max_length = N)]` - Maximum length for strings
/// - `#[validate(pattern = "regex")]` - Regex pattern for strings
/// - `#[validate(email)]` - Email format validation
/// - `#[validate(url)]` - URL format validation
/// - `#[validate(required)]` - Mark an `Option<T>` field as required
/// - `#[validate(custom = "fn_name")]` - Custom validation function
///
/// # Example
///
/// ```ignore
/// use sqlmodel::Validate;
///
/// #[derive(Validate)]
/// struct User {
///     #[validate(min_length = 1, max_length = 100)]
///     name: String,
///
///     #[validate(min = 0, max = 150)]
///     age: i32,
///
///     #[validate(email)]
///     email: String,
///
///     #[validate(required)]
///     team_id: Option<i64>,
/// }
///
/// let user = User {
///     name: "".to_string(),
///     age: 200,
///     email: "invalid".to_string(),
///     team_id: None,
/// };
///
/// // Returns Err with all validation failures
/// let result = user.validate();
/// assert!(result.is_err());
/// ```
#[proc_macro_derive(Validate, attributes(validate))]
pub fn derive_validate(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);

    // Parse the struct and its validation attributes
    let def = match validate_derive::parse_validate(&input) {
        Ok(d) => d,
        Err(e) => return e.to_compile_error().into(),
    };

    // Generate the validation implementation
    validate_derive::generate_validate_impl(&def).into()
}

/// Derive macro for SQL enum types.
///
/// Generates `SqlEnum` trait implementation, `From<EnumType> for Value`,
/// `TryFrom<Value> for EnumType`, and `Display`/`FromStr` implementations.
///
/// Enum variants are mapped to their snake_case string representations by default.
/// Use `#[sqlmodel(rename = "custom_name")]` on variants to override.
///
/// # Example
///
/// ```ignore
/// #[derive(SqlEnum, Debug, Clone, PartialEq)]
/// enum Status {
///     Active,
///     Inactive,
///     #[sqlmodel(rename = "on_hold")]
///     OnHold,
/// }
/// ```
#[proc_macro_derive(SqlEnum, attributes(sqlmodel))]
pub fn derive_sql_enum(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    match generate_sql_enum_impl(&input) {
        Ok(tokens) => tokens.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

fn generate_sql_enum_impl(input: &syn::DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    let mut crate_path: Option<syn::Path> = None;
    for attr in &input.attrs {
        if attr.path().is_ident("sqlmodel") {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("crate") {
                    let value = meta.value()?;
                    let lit: syn::LitStr = value.parse()?;
                    crate_path = Some(lit.parse()?);
                }
                Ok(())
            })?;
        }
    }
    let core = resolve_core_crate(crate_path.as_ref());

    let syn::Data::Enum(data) = &input.data else {
        return Err(syn::Error::new_spanned(
            input,
            "SqlEnum can only be derived for enums",
        ));
    };

    // Collect variant info
    let mut variant_names = Vec::new();
    let mut variant_strings = Vec::new();

    for variant in &data.variants {
        if !variant.fields.is_empty() {
            return Err(syn::Error::new_spanned(
                variant,
                "SqlEnum variants must be unit variants (no fields)",
            ));
        }

        let ident = &variant.ident;
        variant_names.push(ident.clone());

        // Check for #[sqlmodel(rename = "...")] attribute
        let mut custom_name = None;
        for attr in &variant.attrs {
            if attr.path().is_ident("sqlmodel") {
                attr.parse_nested_meta(|meta| {
                    if meta.path.is_ident("rename") {
                        let value = meta.value()?;
                        let s: syn::LitStr = value.parse()?;
                        custom_name = Some(s.value());
                    }
                    Ok(())
                })?;
            }
        }

        let sql_str = custom_name.unwrap_or_else(|| to_snake_case(&ident.to_string()));
        variant_strings.push(sql_str);
    }

    let type_name = to_snake_case(&name.to_string());

    // Generate static VARIANTS array
    let variant_str_refs: Vec<_> = variant_strings.iter().map(|s| s.as_str()).collect();

    let to_sql_arms: Vec<_> = variant_names
        .iter()
        .zip(variant_strings.iter())
        .map(|(ident, s)| {
            quote::quote! { #name::#ident => #s }
        })
        .collect();

    let from_sql_arms: Vec<_> = variant_names
        .iter()
        .zip(variant_strings.iter())
        .map(|(ident, s)| {
            quote::quote! { #s => Ok(#name::#ident) }
        })
        .collect();

    // Build the error message listing valid values
    let valid_values: String = variant_strings
        .iter()
        .map(|s| format!("'{}'", s))
        .collect::<Vec<_>>()
        .join(", ");
    let error_msg = format!(
        "invalid value for {}: expected one of {}",
        name, valid_values
    );

    Ok(quote::quote! {
        impl #impl_generics #core::SqlEnum for #name #ty_generics #where_clause {
            const VARIANTS: &'static [&'static str] = &[#(#variant_str_refs),*];
            const TYPE_NAME: &'static str = #type_name;

            fn to_sql_str(&self) -> &'static str {
                match self {
                    #(#to_sql_arms,)*
                }
            }

            fn from_sql_str(s: &str) -> ::core::result::Result<Self, String> {
                match s {
                    #(#from_sql_arms,)*
                    _ => Err(format!("{}, got '{}'", #error_msg, s)),
                }
            }
        }

        impl #impl_generics From<#name #ty_generics> for #core::Value #where_clause {
            fn from(v: #name #ty_generics) -> Self {
                #core::Value::Text(
                    #core::SqlEnum::to_sql_str(&v).to_string()
                )
            }
        }

        impl #impl_generics From<&#name #ty_generics> for #core::Value #where_clause {
            fn from(v: &#name #ty_generics) -> Self {
                #core::Value::Text(
                    #core::SqlEnum::to_sql_str(v).to_string()
                )
            }
        }

        impl #impl_generics TryFrom<#core::Value> for #name #ty_generics #where_clause {
            type Error = #core::Error;

            fn try_from(value: #core::Value) -> ::core::result::Result<Self, Self::Error> {
                match value {
                    #core::Value::Text(ref s) => {
                        #core::SqlEnum::from_sql_str(s.as_str()).map_err(|e| {
                            #core::Error::Type(#core::error::TypeError {
                                expected: <#name as #core::SqlEnum>::TYPE_NAME,
                                actual: e,
                                column: None,
                                rust_type: None,
                            })
                        })
                    }
                    other => Err(#core::Error::Type(#core::error::TypeError {
                        expected: <#name as #core::SqlEnum>::TYPE_NAME,
                        actual: other.type_name().to_string(),
                        column: None,
                        rust_type: None,
                    })),
                }
            }
        }

        impl #impl_generics ::core::fmt::Display for #name #ty_generics #where_clause {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.write_str(#core::SqlEnum::to_sql_str(self))
            }
        }

        impl #impl_generics ::core::str::FromStr for #name #ty_generics #where_clause {
            type Err = String;

            fn from_str(s: &str) -> ::core::result::Result<Self, Self::Err> {
                #core::SqlEnum::from_sql_str(s)
            }
        }
    })
}

fn to_snake_case(s: &str) -> String {
    let mut result = String::with_capacity(s.len() + 4);
    let chars: Vec<char> = s.chars().collect();
    for (i, &ch) in chars.iter().enumerate() {
        if ch.is_uppercase() {
            if i > 0 {
                let prev_lower = chars[i - 1].is_lowercase();
                let next_lower = chars.get(i + 1).is_some_and(|c| c.is_lowercase());
                // "FooBar" -> "foo_bar": insert _ when prev is lowercase
                // "HTTPStatus" -> "http_status": insert _ when next is lowercase (acronym boundary)
                if prev_lower || (next_lower && chars[i - 1].is_uppercase()) {
                    result.push('_');
                }
            }
            result.push(ch.to_ascii_lowercase());
        } else {
            result.push(ch);
        }
    }
    result
}

/// Attribute macro for defining SQL functions in handlers.
///
/// # Example
///
/// ```ignore
/// #[sqlmodel::query]
/// async fn get_heroes(cx: &Cx, conn: &impl Connection) -> Vec<Hero> {
///     sqlmodel::select!(Hero).all(cx, conn).await
/// }
/// ```
#[proc_macro_attribute]
pub fn query(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let original = item.clone();

    let func: syn::ItemFn = match syn::parse(item) {
        Ok(f) => f,
        Err(e) => return e.to_compile_error().into(),
    };

    if func.sig.asyncness.is_none() {
        return syn::Error::new_spanned(
            func.sig.fn_token,
            "#[sqlmodel::query] requires an async fn",
        )
        .to_compile_error()
        .into();
    }

    let Some(first_arg) = func.sig.inputs.first() else {
        return syn::Error::new_spanned(
            &func.sig.ident,
            "#[sqlmodel::query] requires the first parameter to be `cx: &Cx`",
        )
        .to_compile_error()
        .into();
    };

    let first_ty = match first_arg {
        syn::FnArg::Typed(pat_ty) => &*pat_ty.ty,
        syn::FnArg::Receiver(recv) => {
            return syn::Error::new_spanned(
                recv,
                "#[sqlmodel::query] does not support methods; use a free function",
            )
            .to_compile_error()
            .into();
        }
    };

    if !is_ref_to_cx(first_ty) {
        return syn::Error::new_spanned(
            first_ty,
            "#[sqlmodel::query] requires the first parameter to be `cx: &Cx`",
        )
        .to_compile_error()
        .into();
    }

    original
}

fn is_ref_to_cx(ty: &syn::Type) -> bool {
    let syn::Type::Reference(r) = ty else {
        return false;
    };
    is_cx_path(&r.elem)
}

fn is_cx_path(ty: &syn::Type) -> bool {
    let syn::Type::Path(p) = ty else {
        return false;
    };
    p.path.segments.last().is_some_and(|seg| seg.ident == "Cx")
}

#[cfg(test)]
mod crate_path_tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn unique_group_codegen_preserves_ordered_columns_and_scalar_overrides() {
        let input = parse_quote! {
            #[sqlmodel(crate = "custom_facade")]
            struct Account {
                id: i64,
                #[sqlmodel(column = "tenant_id", unique_group = "uq_tenant_email")]
                tenant: i64,
                #[sqlmodel(unique)] external_id: String,
                #[sqlmodel(column = "email_address", unique_group = "uq_tenant_email",
                    sa_column(sql_type = "VARCHAR(120)", unique = false))]
                email: String,
                #[sqlmodel(unique_group = "uq_contact", sa_column(unique = true))]
                contact: String,
            }
        };
        let model = parse_model(&input).unwrap();
        validate::validate_model(&model).unwrap();
        let core = quote::quote!(custom_facade::__private::core);
        let fields = generate_field_infos(&model, &core).to_string();
        assert_eq!(
            fields
                .matches(&quote::quote!(.unique_group_opt(Some("uq_tenant_email"))).to_string())
                .count(),
            2
        );
        assert_eq!(
            fields
                .matches(&quote::quote!(.unique(true)).to_string())
                .count(),
            2
        );
        assert_eq!(
            fields
                .matches(&quote::quote!(.unique(false)).to_string())
                .count(),
            3
        );
        let tenant = fields.find("\"tenant_id\"").unwrap();
        let email = fields.find("\"email_address\"").unwrap();
        assert!(tenant < email, "group members retain declaration order");
        assert!(fields.contains(&quote::quote!(.unique_group_opt(Some("uq_contact"))).to_string()));
        assert!(
            fields
                .contains(&quote::quote!(.sql_type_override_opt(Some("VARCHAR(120)"))).to_string())
        );
        syn::parse2::<syn::File>(generate_model_impl(&model))
            .expect("named UNIQUE derive is valid Rust syntax");
    }

    #[test]
    fn composite_foreign_key_codegen_retains_names_pairs_and_policy() {
        let input = parse_quote! {
            #[sqlmodel(crate = "custom_facade")]
            struct Child {
                id: i64,
                #[sqlmodel(column = "account_id", foreign_key = "accounts.id", foreign_key_group = "fk_account", on_delete = "CASCADE", foreign_key_deferrability = "initially_deferred")]
                account: i64,
                #[sqlmodel(foreign_key = "accounts.tenant", foreign_key_group = "fk_account", on_delete = "CASCADE", foreign_key_deferrability = "initially_deferred")]
                tenant: i64,
            }
        };
        let model = parse_model(&input).unwrap();
        validate::validate_model(&model).unwrap();
        let core = quote::quote!(custom_facade::__private::core);
        let fields = generate_field_infos(&model, &core).to_string();
        assert_eq!(
            fields
                .matches(&quote::quote!(.foreign_key_group_opt(Some("fk_account"))).to_string())
                .count(),
            2
        );
        assert!(fields.contains(&quote::quote!(.foreign_key_opt(Some("accounts.id"))).to_string()));
        assert!(
            fields.contains(&quote::quote!(.foreign_key_opt(Some("accounts.tenant"))).to_string())
        );
        assert_eq!(
            fields
                .matches(
                    &quote::quote!(.on_delete_opt(Some(#core::ReferentialAction::Cascade)))
                        .to_string()
                )
                .count(),
            2
        );
        assert_eq!(fields.matches(&quote::quote!(.foreign_key_deferrability_opt(Some(#core::ForeignKeyDeferrability::InitiallyDeferred))).to_string()).count(), 2);
        syn::parse2::<syn::File>(generate_model_impl(&model))
            .expect("composite FK derive is valid Rust syntax");
    }

    #[test]
    fn implicit_key_codegen_agrees_on_renamed_metadata_values_and_setters() {
        let input: syn::DeriveInput = parse_quote! {
            #[sqlmodel(crate = "custom_facade")]
            struct RenamedIdentity {
                #[sqlmodel(column = "public_id", auto_increment)]
                id: Option<i64>,
                #[sqlmodel(column = "id")]
                legacy_id: i64,
            }
        };
        let model = parse_model(&input).unwrap();
        validate::validate_model(&model).unwrap();
        let core = quote::quote!(custom_facade::__private::core);
        let generated = generate_model_impl(&model);
        let output = generated.to_string();
        assert!(
            output.contains(
                &quote::quote! {
                    const PRIMARY_KEY: &'static [&'static str] = &["public_id"];
                }
                .to_string()
            ),
            "{output}"
        );
        let fields = generate_field_infos(&model, &core).to_string();
        assert_eq!(
            fields
                .matches(&quote::quote!(.primary_key(true)).to_string())
                .count(),
            1
        );
        for generated_only in [false, true] {
            let setter = generate_set_primary_key(&model, &core, generated_only).to_string();
            assert!(setter.contains("\"public_id\" =>"), "{setter}");
            assert!(setter.contains("self . id ="), "{setter}");
            assert!(!setter.contains("self . legacy_id ="), "{setter}");
        }
        let values = generate_primary_key_value(&model, &core).to_string();
        assert!(values.contains("self . id"), "{values}");
        assert!(!values.contains("self . legacy_id"), "{values}");
        syn::parse2::<syn::File>(generated).expect("implicit-key derive is valid Rust syntax");
    }

    #[test]
    fn primary_key_readiness_uses_only_the_complete_declared_key() {
        let input: syn::DeriveInput = parse_quote! {
            struct CompositeIdentity {
                id: Option<i64>,
                #[sqlmodel(primary_key)] tenant: Option<i64>,
                #[sqlmodel(primary_key)] record: Option<i64>,
            }
        };
        let model = parse_model(&input).unwrap();
        assert_eq!(
            generate_is_new(&model).to_string(),
            quote::quote! {
                self.tenant.is_none() || self.record.is_none()
            }
            .to_string()
        );

        let keyless: syn::DeriveInput = parse_quote! {
            struct Keyless {
                #[sqlmodel(skip)] id: Option<i64>,
                value: i64,
            }
        };
        let model = parse_model(&keyless).unwrap();
        let core = quote::quote!(custom_facade::__private::core);
        assert_eq!(
            generate_primary_key_value(&model, &core).to_string(),
            quote::quote!(vec![]).to_string()
        );
        assert_eq!(
            generate_is_new(&model).to_string(),
            quote::quote!(true).to_string()
        );
    }

    #[test]
    fn composite_relationship_codegen_preserves_keys_in_metadata_and_hydration() {
        let input: syn::DeriveInput = parse_quote! {
            #[sqlmodel(table = "parents", crate = "custom_facade")]
            struct Parent {
                #[sqlmodel(primary_key)] tenant: i64,
                #[sqlmodel(primary_key)] number: i64,
                owner_tenant: i64,
                owner_number: i64,
                #[sqlmodel(relationship(model = "Owner", local_keys = ["owner_tenant", "owner_number"]))]
                owner: Lazy<Owner>,
                #[sqlmodel(relationship(model = "Child", remote_keys = ["parent_tenant", "parent_number"]))]
                children: RelatedMany<Child>,
                #[sqlmodel(relationship(
                    model = "Tag",
                    link_table(table = "parent_tags", local_columns = ["parent_tenant", "parent_number"],
                        remote_columns = ["tag_tenant", "tag_number", "version"])
                ))]
                tags: RelatedMany<Tag>,
            }
        };
        let model = parse_model(&input).expect("composite relationships");
        let core = quote::quote!(custom_facade::__private::core);
        let metadata = generate_relationships(&model, &core).to_string();
        let hydration = generate_hydrate_relationship(&model, &core, false).to_string();
        let local = quote::quote!(.local_keys(&["owner_tenant", "owner_number"])).to_string();
        let remote = quote::quote!(.remote_keys(&["parent_tenant", "parent_number"])).to_string();
        assert!(metadata.contains(&local), "{metadata}");
        assert!(metadata.contains(&remote), "{metadata}");
        let link = quote::quote!(custom_facade::__private::core::LinkTableInfo::composite(
            "parent_tags",
            &["parent_tenant", "parent_number"],
            &["tag_tenant", "tag_number", "version"]
        ))
        .to_string();
        assert!(
            metadata.contains(&link),
            "relationship metadata: {metadata}"
        );
        assert!(
            hydration.contains(&link),
            "hydrated collection metadata: {hydration}"
        );
        let parent_tuple =
            quote::quote!(custom_facade::__private::core::Value::Array(parent_pk)).to_string();
        assert!(hydration.contains(&parent_tuple), "{hydration}");
        syn::parse2::<syn::File>(generate_model_impl(&model))
            .expect("complete composite derive expansion is valid Rust syntax");
    }

    #[test]
    fn scalar_relationship_codegen_retains_link_layout_and_explicit_remote_column() {
        let input: syn::DeriveInput = parse_quote! {
            #[sqlmodel(crate = "custom_facade")]
            struct Parent {
                #[sqlmodel(primary_key)] id: i64,
                #[sqlmodel(relationship(model = "Child", remote_key = "parent_id"))]
                children: RelatedMany<Child>,
                #[sqlmodel(relationship(
                    model = "Tag",
                    link_table(table = "parent_tags", local_column = "parent_id", remote_column = "tag_id")
                ))]
                tags: RelatedMany<Tag>,
            }
        };
        let model = parse_model(&input).expect("existing scalar relationships");
        let core = quote::quote!(custom_facade::__private::core);
        let metadata = generate_relationships(&model, &core).to_string();
        let hydration = generate_hydrate_relationship(&model, &core, false).to_string();
        let link = quote::quote!(custom_facade::__private::core::LinkTableInfo::new(
            "parent_tags",
            "parent_id",
            "tag_id"
        ))
        .to_string();
        assert!(metadata.contains(&link), "{metadata}");
        assert!(hydration.contains(&link), "{hydration}");
        let related_many: syn::Type = parse_quote!(RelatedMany<Child>);
        let remote_column = quote::quote!(<#related_many>::new("parent_id")).to_string();
        assert!(hydration.contains(&remote_column), "{hydration}");
        let plain = generate_from_row(&model, &core).to_string();
        assert!(plain.contains(&remote_column), "{plain}");
        assert!(plain.contains(&link), "{plain}");
        syn::parse2::<syn::File>(generate_model_impl(&model))
            .expect("existing scalar derive expansion is valid Rust syntax");
    }

    #[test]
    fn association_codegen_retains_model_key_columns_in_every_hydration_path() {
        let input: syn::DeriveInput = parse_quote! {
            #[sqlmodel(crate = "custom_facade")]
            struct Owner {
                #[sqlmodel(primary_key)] id: i64,
                tenant: i64,
                code: String,
                #[sqlmodel(relationship(
                    model = "Tag", many_to_many,
                    local_keys = ["code", "tenant"], remote_keys = ["slug", "tenant"],
                    link_table(table = "links", local_columns = ["owner", "tenant"], remote_columns = ["tag", "tenant"])
                ))]
                tags: RelatedMany<Tag>,
            }
        };
        let model = parse_model(&input).unwrap();
        let core = quote::quote!(custom_facade::__private::core);
        let mapping = quote::quote!(with_link_table_keys(
            custom_facade::__private::core::LinkTableInfo::composite(
                "links",
                &["owner", "tenant"],
                &["tag", "tenant"]
            ),
            &["code", "tenant"],
            &["slug", "tenant"]
        ))
        .to_string();
        for expansion in [
            generate_from_row(&model, &core),
            generate_hydrate_relationship(&model, &core, false),
            generate_hydrate_relationship(&model, &core, true),
        ] {
            assert!(expansion.to_string().contains(&mapping), "{expansion}");
        }
        syn::parse2::<syn::File>(generate_model_impl(&model)).unwrap();
    }

    #[test]
    fn recursive_relationship_codegen_uses_deferred_metadata_and_full_joined_rows() {
        let input: syn::DeriveInput = parse_quote! {
            #[sqlmodel(table = "employees", crate = "custom_facade")]
            struct Employee {
                #[sqlmodel(primary_key)] id: i64,
                manager_id: Option<i64>,
                mentor_id: Option<i64>,
                #[sqlmodel(relationship(model = "Employee", foreign_key = "manager_id"))]
                manager: Lazy<Employee>,
                #[sqlmodel(relationship(model = "Employee", foreign_key = "mentor_id"))]
                mentor: Related<Employee>,
                #[sqlmodel(relationship(model = "Employee", remote_key = "manager_id"))]
                reports: RelatedMany<Employee>,
            }
        };
        let model = parse_model(&input).expect("self-referential relationship model");
        let core = quote::quote!(custom_facade::__private::core);
        let metadata = generate_relationships(&model, &core).to_string();
        let callback = quote::quote!(.related_model::<Employee>()).to_string();
        assert_eq!(metadata.matches(&callback).count(), 3, "{metadata}");
        assert!(!metadata.contains(":: RELATIONSHIPS"), "{metadata}");

        let hydration = generate_hydrate_relationship(&model, &core, true).to_string();
        let employee_ty: syn::Type = parse_quote!(Employee);
        let recurse =
            quote::quote!(#core::hydrate_eager_rows::<#employee_ty>(rows, prefix, nested)?)
                .to_string();
        assert_eq!(hydration.matches(&recurse).count(), 3, "{hydration}");
        syn::parse2::<syn::File>(generate_model_impl(&model))
            .expect("complete recursive derive expansion is valid Rust syntax");
    }

    #[test]
    fn joined_relationship_codegen_inherits_metadata_and_delegates_to_the_parent_field() {
        for child_has_relationship in [false, true] {
            let mut input: syn::DeriveInput = parse_quote! {
                #[sqlmodel(table = "staff", inherits = "Person", crate = "custom_facade")]
                struct Staff {
                    #[sqlmodel(parent)] person: Person,
                    #[sqlmodel(primary_key)] id: i64,
                    #[sqlmodel(column = "staff_code")] code: String,
                }
            };
            if child_has_relationship {
                let syn::Data::Struct(data) = &mut input.data else {
                    unreachable!()
                };
                let syn::Fields::Named(fields) = &mut data.fields else {
                    unreachable!()
                };
                fields.named.push(parse_quote! {
                    #[sqlmodel(relationship(model = "Staff", foreign_key = "id"))]
                    buddy: Lazy<Staff>
                });
            }
            let model = parse_model(&input).expect("joined child with embedded relationships");
            let core = quote::quote!(custom_facade::__private::core);
            let metadata = generate_relationships(&model, &core).to_string();
            assert!(
                metadata
                    .contains(&quote::quote!(<Person as #core::Model>::RELATIONSHIPS).to_string())
            );
            assert!(
                metadata.contains(
                    &quote::quote!(Some(<Person as #core::Model>::PRIMARY_KEY)).to_string()
                )
            );
            let check = generate_inherited_relationship_name_check(&model, &core).to_string();
            assert_eq!(
                check.contains("same name as its embedded parent"),
                child_has_relationship
            );
            let key_check = generate_inherited_relationship_key_check(
                &model,
                &core,
                &quote::quote! { &["id"] },
            )
            .to_string();
            assert!(
                key_check.contains("shadows an inherited relationship's non-primary local key")
            );
            assert!(key_check.contains(
                &quote::quote! { let child_primary_key: &[&str] = &["id"]; }.to_string()
            ));
            assert!(key_check.contains(
                &quote::quote! { let columns: &[&str] = &["id", "staff_code"]; }.to_string()
            ));
            for eager in [false, true] {
                let hydration = generate_hydrate_relationship(&model, &core, eager).to_string();
                let delegate = if eager {
                    quote::quote! {
                        <Person as #core::Model>::hydrate_eager_relationship(
                            &mut self.person, relationship, rows, prefix, nested,
                        )
                    }
                } else {
                    quote::quote! {
                        <Person as #core::Model>::hydrate_relationship(
                            &mut self.person, relationship, rows,
                        )
                    }
                };
                assert!(hydration.contains(&delegate.to_string()), "{hydration}");
            }
            syn::parse2::<syn::File>(generate_model_impl(&model))
                .expect("merged metadata and parent delegation are valid Rust syntax");
        }
    }

    #[test]
    fn to_one_row_hydration_seeds_typed_tuples_and_preserves_lookup_columns() {
        let input: syn::DeriveInput = parse_quote! {
            #[sqlmodel(crate = "custom_facade")]
            struct Child {
                #[sqlmodel(primary_key)] id: i64,
                #[sqlmodel(column = "owner_number")] owner_id: Option<i32>,
                owner_tenant: Option<i64>,
                owner_name: Option<String>,
                #[sqlmodel(relationship(model = "Parent",
                    local_keys = ["owner_number", "owner_tenant"],
                    remote_keys = ["number", "tenant"]))]
                owner: Lazy<Parent>,
                #[sqlmodel(relationship(model = "Person", foreign_key = "owner_name", remote_key = "name"))]
                named_owner: Related<Person>,
            }
        };
        let model = parse_model(&input).expect("typed and alternate-key relationships");
        let core = quote::quote!(custom_facade::__private::core);
        let hydration = generate_from_row(&model, &core).to_string();
        let owner_id_ty: syn::Type = parse_quote!(Option<i32>);
        assert!(
            hydration
                .contains(&quote::quote!(get_named::<#owner_id_ty>("owner_number")).to_string()),
            "{hydration}"
        );
        assert!(
            hydration.contains(
                &quote::quote!(from_fk_columns(__sm_fk, &["number", "tenant"])).to_string()
            ),
            "{hydration}"
        );
        assert!(
            hydration.contains(&quote::quote!(from_fk_columns(__sm_fk, &["name"])).to_string()),
            "{hydration}"
        );
        for columns in [
            quote::quote!(&["number", "tenant"]),
            quote::quote!(&["name"]),
        ] {
            assert!(
                hydration.contains(&quote::quote!(empty_with_columns(#columns)).to_string()),
                "NULL hydration must retain its declared mapping: {hydration}"
            );
        }
        assert!(
            hydration.contains(
                &quote::quote!(custom_facade::__private::core::Value::Array(__sm_values))
                    .to_string()
            ),
            "{hydration}"
        );
        for eager in [false, true] {
            let replacement = generate_hydrate_relationship(&model, &core, eager).to_string();
            assert!(
                replacement.contains(&quote::quote!(self.owner.fk_columns()).to_string()),
                "{replacement}"
            );
            assert!(
                replacement.contains(&quote::quote!(from_fk_columns(fk, columns)).to_string()),
                "{replacement}"
            );
            assert!(
                replacement.contains(&quote::quote!(empty_with_columns(columns)).to_string()),
                "loaded-null replacement must retain its mapping: {replacement}"
            );
        }
        syn::parse2::<syn::File>(generate_model_impl(&model))
            .expect("complete foreign-key seeding expansion is valid Rust syntax");
    }

    #[test]
    fn explicit_crate_path_eliminates_hardcoded_sqlmodel_core_in_model_codegen() {
        let input: syn::DeriveInput = parse_quote! {
            #[sqlmodel(table = "notes", crate = "custom_facade")]
            struct Note {
                #[sqlmodel(primary_key, auto_increment)]
                id: Option<i64>,
                title: String,
                #[sqlmodel(hybrid, sql = "UPPER(title)")]
                upper_title: String,
            }
        };
        let model = parse_model(&input).expect("parse model with explicit crate");
        let generated = generate_model_impl(&model).to_string();
        assert!(
            generated.contains("custom_facade :: __private :: core :: Model"),
            "expected resolved core path in generated impl: {generated}"
        );
        assert!(
            generated.contains("custom_facade :: __private :: query :: Expr"),
            "expected resolved query path in hybrid method: {generated}"
        );
        assert!(
            !generated.contains("sqlmodel_core"),
            "generated code must not hardcode sqlmodel_core: {generated}"
        );
        assert!(
            !generated.contains("sqlmodel_query"),
            "generated code must not hardcode sqlmodel_query: {generated}"
        );
    }

    #[test]
    fn explicit_crate_path_eliminates_hardcoded_sqlmodel_core_in_sql_enum_and_validate() {
        let enum_input: syn::DeriveInput = parse_quote! {
            #[sqlmodel(crate = "custom_facade")]
            enum Status {
                Active,
                #[sqlmodel(rename = "on_hold")]
                OnHold,
            }
        };
        let enum_ts = generate_sql_enum_impl(&enum_input)
            .expect("generate sql enum")
            .to_string();
        assert!(enum_ts.contains("custom_facade :: __private :: core :: SqlEnum"));
        assert!(
            !enum_ts.contains("sqlmodel_core"),
            "SqlEnum must not hardcode sqlmodel_core: {enum_ts}"
        );

        let val_input: syn::DeriveInput = parse_quote! {
            #[validate(crate = "custom_facade")]
            struct Account {
                #[validate(email)]
                email: String,
                #[validate(credit_card)]
                card: String,
            }
        };
        let val_def = validate_derive::parse_validate(&val_input).expect("parse validate");
        let val_ts = validate_derive::generate_validate_impl(&val_def).to_string();
        assert!(val_ts.contains("custom_facade :: __private :: core :: ValidationError"));
        assert!(
            val_ts.contains("custom_facade :: __private :: core :: validate :: matches_pattern")
        );
        assert!(
            !val_ts.contains("sqlmodel_core"),
            "Validate must not hardcode sqlmodel_core: {val_ts}"
        );
    }
}
