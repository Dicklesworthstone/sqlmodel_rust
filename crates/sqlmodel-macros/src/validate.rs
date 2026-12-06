//! Compile-time validation for Model derive macro.
//!
//! This module provides comprehensive validation with clear, actionable
//! error messages that point to the correct source locations.

use std::collections::{BTreeMap, HashSet};

use proc_macro2::Span;
use quote::ToTokens;
use syn::{Error, GenericArgument, PathArguments, Type};

use crate::parse::{FieldDef, ModelDef};

/// Validate a parsed model definition.
///
/// Performs all validations and returns combined errors if any issues are found.
/// This allows reporting multiple problems at once rather than failing on the first.
pub fn validate_model(model: &ModelDef) -> Result<(), Error> {
    let mut errors = Vec::new();

    // Struct-level validations
    validate_has_fields(model, &mut errors);
    validate_table_name(&model.table_name, model.name.span(), &mut errors);
    validate_no_duplicate_columns(model, &mut errors);

    // Field-level validations
    for field in &model.fields {
        validate_field(field, &mut errors);
    }

    // Cross-field validations
    validate_auto_increment_has_pk(model, &mut errors);
    validate_joined_inheritance_parent_field(model, &mut errors);
    validate_joined_identity_checking_policy(model, &mut errors);
    validate_foreign_key_groups(model, &mut errors);
    validate_unique_groups(model, &mut errors);

    // Combine all errors
    if errors.is_empty() {
        Ok(())
    } else {
        let mut combined = errors.remove(0);
        for err in errors {
            combined.combine(err);
        }
        Err(combined)
    }
}

/// Named table constraints share a namespace even when their column tuples do not.
fn validate_unique_groups(model: &ModelDef, errors: &mut Vec<Error>) {
    let fields = model.select_fields();
    let groups: BTreeMap<_, _> = fields
        .iter()
        .filter_map(|field| field.unique_group.as_deref().map(|group| (group, *field)))
        .collect();
    for (group, member) in groups {
        let collides_with_unique = fields.iter().any(|field| {
            !field.primary_key
                && field
                    .sa_column
                    .as_ref()
                    .and_then(|column| column.unique)
                    .unwrap_or(field.unique)
                && group == format!("uk_{}_{}", model.table_name, field.column_name)
        });
        let collides_with_foreign_key = fields.iter().any(|field| {
            field.foreign_key_group.as_deref() == Some(group)
                || (field.foreign_key.is_some()
                    && field.foreign_key_group.is_none()
                    && group == format!("fk_{}_{}", model.table_name, field.column_name))
        });
        let collides_with_index = fields.iter().any(|field| {
            field
                .sa_column
                .as_ref()
                .and_then(|column| column.index.as_deref())
                .or(field.index.as_deref())
                == Some(group)
        });
        let collides_with_parent = model.config.inheritance
            == crate::parse::InheritanceStrategy::Joined
            && model.config.inherits.is_some()
            && group == format!("fk_{}_parent", model.table_name);
        if collides_with_unique
            || collides_with_foreign_key
            || collides_with_index
            || collides_with_parent
        {
            errors.push(Error::new(
                member.name.span(),
                format!("unique group `{group}` collides with another constraint name; choose a distinct group name"),
            ));
        }
    }
}

/// A table constraint is one tuple, not independent column references.
fn validate_foreign_key_groups(model: &ModelDef, errors: &mut Vec<Error>) {
    struct Group<'a> {
        first: &'a FieldDef,
        table: &'a str,
        columns: HashSet<&'a str>,
    }
    let mut groups = BTreeMap::<&str, Group<'_>>::new();
    for field in &model.fields {
        let Some(group) = field.foreign_key_group.as_deref() else {
            continue;
        };
        let reference = field.foreign_key.as_deref().unwrap_or_default();
        let parts: Vec<_> = reference.split('.').collect();
        let valid_identifier = |name: &str| {
            let mut chars = name.chars();
            chars
                .next()
                .is_some_and(|first| first == '_' || first.is_alphabetic())
                && chars.all(|character| character == '_' || character.is_alphanumeric())
        };
        if !(2..=3).contains(&parts.len()) || !parts.iter().all(|part| valid_identifier(part)) {
            errors.push(Error::new(
                field.name.span(),
                "grouped foreign keys require unquoted `table.column` or `schema.table.column` identifiers",
            ));
            continue;
        }
        let (table, column) = reference
            .rsplit_once('.')
            .expect("validated reference parts");
        if let Some(existing) = groups.get_mut(group) {
            let first = existing.first;
            if existing.table != table {
                errors.push(Error::new(
                    field.name.span(),
                    format!("foreign-key group `{group}` references different tables"),
                ));
            }
            if !existing.columns.insert(column) {
                errors.push(Error::new(
                    field.name.span(),
                    format!("foreign-key group `{group}` repeats referenced column `{column}`"),
                ));
            }
            if effective_action(first.on_delete.as_deref())
                != effective_action(field.on_delete.as_deref())
                || effective_action(first.on_update.as_deref())
                    != effective_action(field.on_update.as_deref())
                || first
                    .foreign_key_deferrability
                    .unwrap_or(crate::parse::ForeignKeyDeferrabilityAttr::NotDeferrable)
                    != field
                        .foreign_key_deferrability
                        .unwrap_or(crate::parse::ForeignKeyDeferrabilityAttr::NotDeferrable)
            {
                errors.push(Error::new(
                    field.name.span(),
                    format!("foreign-key group `{group}` has inconsistent referential actions or checking policies; declare the same policy on every member"),
                ));
            }
        } else {
            groups.insert(
                group,
                Group {
                    first: field,
                    table,
                    columns: HashSet::from([column]),
                },
            );
        }
    }
    for (group, members) in groups {
        let collides_with_scalar = model.fields.iter().any(|field| {
            !field.skip
                && !field.computed
                && !field.parent
                && field.relationship.is_none()
                && field.foreign_key.is_some()
                && field.foreign_key_group.is_none()
                && group == format!("fk_{}_{}", model.table_name, field.column_name)
        });
        let collides_with_parent = model.config.inheritance
            == crate::parse::InheritanceStrategy::Joined
            && model.config.inherits.is_some()
            && group == format!("fk_{}_parent", model.table_name);
        if collides_with_scalar || collides_with_parent {
            errors.push(Error::new(
                members.first.name.span(),
                format!("foreign-key group `{group}` collides with an automatically generated constraint name; choose a distinct group name"),
            ));
        }
    }
}

fn effective_action(action: Option<&str>) -> &str {
    match action.unwrap_or("NO ACTION") {
        "NOACTION" | "NO_ACTION" => "NO ACTION",
        "SETNULL" | "SET_NULL" => "SET NULL",
        "SETDEFAULT" | "SET_DEFAULT" => "SET DEFAULT",
        action => action,
    }
}

fn validate_joined_identity_checking_policy(model: &ModelDef, errors: &mut Vec<Error>) {
    if model.config.inheritance != crate::parse::InheritanceStrategy::Joined
        || model.config.inherits.is_none()
    {
        return;
    }
    for field in model.primary_key_fields() {
        if field.foreign_key_deferrability.is_some_and(|policy| {
            policy != crate::parse::ForeignKeyDeferrabilityAttr::NotDeferrable
        }) {
            errors.push(Error::new(
                field.name.span(),
                "nondefault `foreign_key_deferrability` on a joined-inheritance identity is unsupported: the implicit parent foreign key remains immediate; use an explicit schema migration",
            ));
        }
    }
}

fn validate_joined_inheritance_parent_field(model: &ModelDef, errors: &mut Vec<Error>) {
    // Joined inheritance child: `#[sqlmodel(table, inherits = "...")]` (inferred as joined)
    if !model.config.table {
        return;
    }
    if model.config.inherits.is_none() {
        return;
    }
    if model.config.discriminator_value.is_some() {
        // STI child: not a joined-table inheritance child.
        return;
    }
    if model.config.inheritance != crate::parse::InheritanceStrategy::Joined {
        return;
    }

    let parent_fields: Vec<_> = model.fields.iter().filter(|f| f.parent).collect();
    if parent_fields.len() != 1 {
        errors.push(Error::new(
            model.name.span(),
            "joined-table inheritance child models must include exactly one `#[sqlmodel(parent)]` field to embed the parent model",
        ));
    }
}

/// Validate that the struct has at least one field.
fn validate_has_fields(model: &ModelDef, errors: &mut Vec<Error>) {
    if model.fields.is_empty() {
        errors.push(Error::new(
            model.name.span(),
            "Model struct must have at least one field",
        ));
    }
}

/// Validate that the table name doesn't contain SQL injection characters.
fn validate_table_name(table_name: &str, span: Span, errors: &mut Vec<Error>) {
    // Characters that could be problematic in SQL identifiers
    const DANGEROUS_CHARS: &[char] = &[';', '\'', '"', '`', '-', '/', '*', '\\', '\0', '\n', '\r'];

    for ch in table_name.chars() {
        if DANGEROUS_CHARS.contains(&ch) {
            errors.push(Error::new(
                span,
                format!(
                    "table name contains invalid character '{ch}'; \
                     table names should only contain alphanumeric characters and underscores"
                ),
            ));
            return;
        }
    }

    // Also check for empty or whitespace-only
    if table_name.trim().is_empty() {
        errors.push(Error::new(span, "table name cannot be empty or whitespace"));
    }

    // Check it starts with a letter or underscore
    if let Some(first) = table_name.chars().next()
        && !first.is_alphabetic()
        && first != '_'
    {
        errors.push(Error::new(
            span,
            format!("table name must start with a letter or underscore, got '{first}'"),
        ));
    }
}

/// Validate that no two non-skipped fields map to the same column name.
fn validate_no_duplicate_columns(model: &ModelDef, errors: &mut Vec<Error>) {
    let mut seen_columns: HashSet<&str> = HashSet::new();

    for field in &model.fields {
        if field.skip {
            continue;
        }

        if !seen_columns.insert(&field.column_name) {
            errors.push(Error::new(
                field.name.span(),
                format!(
                    "duplicate column name '{}'; another field already maps to this column",
                    field.column_name
                ),
            ));
        }
    }
}

/// Validate that auto_increment fields are also primary_key.
fn validate_auto_increment_has_pk(model: &ModelDef, errors: &mut Vec<Error>) {
    for field in &model.fields {
        if field.auto_increment && !field.primary_key {
            errors.push(Error::new(
                field.name.span(),
                "auto_increment requires primary_key; add #[sqlmodel(primary_key)] to this field",
            ));
        }
    }
}

/// Validate a single field.
fn validate_field(field: &FieldDef, errors: &mut Vec<Error>) {
    validate_type(&field.ty, field.name.span(), errors);
    validate_skip_conflicts(field, errors);
}

/// Validate that a type is supported.
fn validate_type(ty: &Type, span: Span, errors: &mut Vec<Error>) {
    // Check for nested Option<Option<T>>
    if is_nested_option(ty) {
        errors.push(Error::new(
            span,
            "nested Option<Option<T>> is ambiguous and not supported; \
             use a single Option<T> or a custom type",
        ));
    }

    // Check for reference types
    if is_reference_type(ty) {
        errors.push(Error::new(
            span,
            "reference types (&T) are not supported; use owned types instead",
        ));
    }

    // Check for raw pointers
    if is_raw_pointer(ty) {
        errors.push(Error::new(
            span,
            "raw pointer types (*const T, *mut T) are not supported; use owned types instead",
        ));
    }
}

/// Validate that skip doesn't conflict with other attributes.
fn validate_skip_conflicts(field: &FieldDef, errors: &mut Vec<Error>) {
    // These are already checked in parse.rs, but we do a final check here
    // for any that might have slipped through or been added later

    if field.skip && field.unique {
        errors.push(Error::new(
            field.name.span(),
            "cannot use both #[sqlmodel(skip)] and #[sqlmodel(unique)] on the same field; \
             skipped fields are excluded from database operations",
        ));
    }

    if field.skip && field.foreign_key.is_some() {
        errors.push(Error::new(
            field.name.span(),
            "cannot use both #[sqlmodel(skip)] and #[sqlmodel(foreign_key)] on the same field; \
             skipped fields are excluded from database operations",
        ));
    }

    if field.skip && field.index.is_some() {
        errors.push(Error::new(
            field.name.span(),
            "cannot use both #[sqlmodel(skip)] and #[sqlmodel(index)] on the same field; \
             skipped fields are excluded from database operations",
        ));
    }
}

/// Check if a type is `Option<Option<T>>` (nested Option).
fn is_nested_option(ty: &Type) -> bool {
    if let Type::Path(type_path) = ty
        && let Some(segment) = type_path.path.segments.last()
        && segment.ident == "Option"
        && let PathArguments::AngleBracketed(args) = &segment.arguments
        && let Some(GenericArgument::Type(Type::Path(inner_path))) = args.args.first()
        && let Some(inner_seg) = inner_path.path.segments.last()
    {
        return inner_seg.ident == "Option";
    }
    false
}

/// Check if a type is a reference (&T or &mut T).
fn is_reference_type(ty: &Type) -> bool {
    matches!(ty, Type::Reference(_))
}

/// Check if a type is a raw pointer (*const T or *mut T).
fn is_raw_pointer(ty: &Type) -> bool {
    matches!(ty, Type::Ptr(_))
}

/// Format a type for error messages.
#[allow(dead_code)]
fn type_to_string(ty: &Type) -> String {
    ty.to_token_stream().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn unique_groups_validate_independent_scalar_and_foreign_constraints() {
        let input = parse_quote! {
            #[sqlmodel(table = "accounts")]
            struct Account {
                id: i64,
                #[sqlmodel(foreign_key = "tenants.id", unique_group = "uq_tenant_email")]
                tenant: i64,
                #[sqlmodel(unique, unique_group = "uq_tenant_email")]
                email: String,
                #[sqlmodel(unique_group = "uq_external_id", sa_column(unique = false))]
                external_id: String,
            }
        };
        let model = crate::parse::parse_model(&input).unwrap();
        validate_model(&model).unwrap();
    }

    #[test]
    fn unique_groups_cannot_reuse_other_constraint_names() {
        for name in [
            "uk_accounts_email",
            "fk_accounts_tenant",
            "fk_owner",
            "idx_email",
            "idx_external",
        ] {
            let input = parse_quote! {
                #[sqlmodel(table = "accounts")]
                struct Account {
                    id: i64,
                    #[sqlmodel(unique, index = "idx_email")] email: String,
                    #[sqlmodel(sa_column(index = "idx_external"))] external_id: String,
                    #[sqlmodel(foreign_key = "tenants.id")] tenant: i64,
                    #[sqlmodel(foreign_key = "owners.id", foreign_key_group = "fk_owner")]
                    owner: i64,
                    #[sqlmodel(unique_group = #name)] code: String,
                }
            };
            let model = crate::parse::parse_model(&input).unwrap();
            let error = validate_model(&model).unwrap_err().to_string();
            assert!(
                error.contains("collides with another constraint name"),
                "{name}: {error}"
            );
        }

        let input = parse_quote! {
            #[sqlmodel(table = "children", inherits = "Parent")]
            struct Child {
                #[sqlmodel(parent)] parent: Parent,
                id: i64,
                #[sqlmodel(unique_group = "fk_children_parent")] code: String,
            }
        };
        let model = crate::parse::parse_model(&input).unwrap();
        let error = validate_model(&model).unwrap_err().to_string();
        assert!(
            error.contains("collides with another constraint name"),
            "{error}"
        );
    }

    #[test]
    fn unique_group_names_use_effective_scalar_column_metadata() {
        for scalar_unique in [false, true] {
            let input = parse_quote! {
                #[sqlmodel(table = "accounts")]
                struct Account {
                    id: i64,
                    #[sqlmodel(column = "email_address", sa_column(unique = #scalar_unique))]
                    email: String,
                    #[sqlmodel(unique_group = "uk_accounts_email_address")]
                    tenant: i64,
                }
            };
            let model = crate::parse::parse_model(&input).unwrap();
            let result = validate_model(&model);
            if scalar_unique {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("collides with another constraint name")
                );
            } else {
                result.unwrap();
            }
        }
    }

    #[test]
    fn unique_group_members_cannot_alias_the_same_physical_column() {
        let input = parse_quote! {
            struct Account {
                id: i64,
                #[sqlmodel(column = "account_key", unique_group = "uq_key")]
                tenant: i64,
                #[sqlmodel(column = "account_key", unique_group = "uq_key")]
                external_id: i64,
            }
        };
        let model = crate::parse::parse_model(&input).unwrap();
        let error = validate_model(&model).unwrap_err().to_string();
        assert!(
            error.contains("duplicate column name 'account_key'"),
            "{error}"
        );
    }

    #[test]
    fn composite_foreign_keys_validate_the_complete_constraint() {
        let input = parse_quote! {
            #[sqlmodel(table = "children")]
            struct Child {
                id: i64,
                #[sqlmodel(foreign_key = "public.parents.id", foreign_key_group = "fk_parent")]
                parent_id: i64,
                #[sqlmodel(foreign_key = "public.parents.tenant", foreign_key_group = "fk_parent", on_delete = "NO_ACTION", on_update = "NOACTION", foreign_key_deferrability = "not_deferrable")]
                tenant: Option<i64>,
            }
        };
        let model = crate::parse::parse_model(&input).unwrap();
        validate_model(&model).unwrap();

        for (reference, extra, message) in [
            ("others.id", quote::quote!(), "different tables"),
            (
                "parents.tenant",
                quote::quote!(),
                "repeats referenced column",
            ),
            (
                "parents.id",
                quote::quote!(on_delete = "CASCADE",),
                "inconsistent referential actions",
            ),
            (
                "parents.id",
                quote::quote!(on_update = "SET NULL",),
                "inconsistent referential actions",
            ),
            (
                "parents.id",
                quote::quote!(foreign_key_deferrability = "initially_deferred",),
                "checking policies",
            ),
            ("parents.", quote::quote!(), "require unquoted"),
            ("a.b.c.d", quote::quote!(), "require unquoted"),
            ("\"parents\".id", quote::quote!(), "require unquoted"),
        ] {
            let input = parse_quote! {
                struct Child {
                    id: i64,
                    #[sqlmodel(foreign_key = "parents.tenant", foreign_key_group = "fk_parent")]
                    tenant: i64,
                    #[sqlmodel(foreign_key = #reference, foreign_key_group = "fk_parent", #extra)]
                    parent_id: i64,
                }
            };
            let model = crate::parse::parse_model(&input).unwrap();
            let error = validate_model(&model).unwrap_err().to_string();
            assert!(error.contains(message), "{reference}: {error}");
        }
    }

    #[test]
    fn named_foreign_keys_cannot_merge_with_generated_scalar_or_parent_constraints() {
        for name in ["fk_children_owner", "fk_children_parent"] {
            let input = parse_quote! {
                #[sqlmodel(table = "children", inherits = "Parent")]
                struct Child {
                    #[sqlmodel(parent)] parent: Parent,
                    id: i64,
                    #[sqlmodel(foreign_key = "owners.id")] owner: i64,
                    #[sqlmodel(foreign_key = "accounts.id", foreign_key_group = #name)] account_id: i64,
                }
            };
            let model = crate::parse::parse_model(&input).unwrap();
            let error = validate_model(&model).unwrap_err().to_string();
            assert!(
                error.contains("collides with an automatically generated constraint"),
                "{error}"
            );
        }
    }

    #[test]
    fn joined_identity_cannot_silently_keep_an_immediate_parent_link() {
        for policy in [
            "initially_immediate",
            "initially_deferred",
            "not_deferrable",
        ] {
            for explicit_primary_key in [false, true] {
                let key = if explicit_primary_key {
                    quote::quote!(primary_key,)
                } else {
                    quote::quote!()
                };
                let input = parse_quote! {
                    #[sqlmodel(table = "children", inherits = "Parent")]
                    struct Child {
                        #[sqlmodel(parent)]
                        parent: Parent,
                        #[sqlmodel(#key foreign_key = "parents.id", foreign_key_deferrability = #policy)]
                        id: i64,
                    }
                };
                let model = crate::parse::parse_model(&input).unwrap();
                let result = validate_model(&model);
                if policy == "not_deferrable" {
                    assert!(result.is_ok(), "{result:?}");
                } else {
                    let error = result.unwrap_err().to_string();
                    assert!(error.contains("joined-inheritance identity"), "{error}");
                }
            }
        }
        let input = parse_quote! {
            #[sqlmodel(table = "children", inherits = "Parent")]
            struct Child {
                #[sqlmodel(parent)]
                parent: Parent,
                id: i64,
                #[sqlmodel(foreign_key = "teams.id", foreign_key_deferrability = "initially_deferred")]
                team_id: i64,
            }
        };
        assert!(validate_model(&crate::parse::parse_model(&input).unwrap()).is_ok());
    }

    #[test]
    fn test_is_nested_option() {
        let ty: Type = parse_quote!(Option<Option<i32>>);
        assert!(is_nested_option(&ty));

        let ty: Type = parse_quote!(Option<i32>);
        assert!(!is_nested_option(&ty));

        let ty: Type = parse_quote!(i32);
        assert!(!is_nested_option(&ty));
    }

    #[test]
    fn test_is_reference_type() {
        let ty: Type = parse_quote!(&str);
        assert!(is_reference_type(&ty));

        let ty: Type = parse_quote!(&'static str);
        assert!(is_reference_type(&ty));

        let ty: Type = parse_quote!(&mut String);
        assert!(is_reference_type(&ty));

        let ty: Type = parse_quote!(String);
        assert!(!is_reference_type(&ty));
    }

    #[test]
    fn test_is_raw_pointer() {
        let ty: Type = parse_quote!(*const i32);
        assert!(is_raw_pointer(&ty));

        let ty: Type = parse_quote!(*mut u8);
        assert!(is_raw_pointer(&ty));

        let ty: Type = parse_quote!(Box<i32>);
        assert!(!is_raw_pointer(&ty));
    }

    #[test]
    fn test_validate_table_name_valid() {
        let mut errors = Vec::new();
        validate_table_name("users", Span::call_site(), &mut errors);
        assert!(errors.is_empty());

        validate_table_name("user_accounts", Span::call_site(), &mut errors);
        assert!(errors.is_empty());

        validate_table_name("_internal", Span::call_site(), &mut errors);
        assert!(errors.is_empty());
    }

    #[test]
    fn test_validate_table_name_invalid() {
        let mut errors = Vec::new();
        validate_table_name("users; DROP TABLE users", Span::call_site(), &mut errors);
        assert!(!errors.is_empty());

        let mut errors = Vec::new();
        validate_table_name("user's", Span::call_site(), &mut errors);
        assert!(!errors.is_empty());

        let mut errors = Vec::new();
        validate_table_name("123users", Span::call_site(), &mut errors);
        assert!(!errors.is_empty());
    }
}
