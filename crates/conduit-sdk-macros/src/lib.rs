//! Derive macros for the Conduit Rust SDK.
//!
//! Use them through `conduit-connector-sdk`, which re-exports
//! [`macro@Config`]; the generated code refers to that crate by name.

use proc_macro::TokenStream;
use proc_macro2::Span;
use quote::quote;
use syn::{
    Data, DeriveInput, Expr, ExprLit, Fields, Lit, LitStr, parse_macro_input, spanned::Spanned,
};

/// Derives `conduit_connector_sdk::Config` for a struct with named fields.
///
/// Every field is one connector parameter. Its type must implement
/// `conduit_connector_sdk::config::FromConfigValue` (strings, integers,
/// floats, `bool`, `std::time::Duration`, and `Option` of any of them); the
/// type decides the parameter type in the specification.
///
/// Field attributes, all inside `#[config(...)]`:
///
/// - `name = "..."`: the parameter key (default: the field name).
/// - `description = "..."`: shown in the specification (default: the field's
///   doc comment).
/// - `default = "..."`: applied when the key is missing or empty.
/// - `required`: the key must be present and not empty.
/// - `greater_than = N`, `less_than = N`: numeric bounds.
/// - `inclusion = "a,b"`, `exclusion = "a,b"`: allowed or refused values.
///
/// A missing, empty optional key gives `None` for an `Option` field and the
/// type's zero value otherwise, as the Go SDK does.
#[proc_macro_derive(Config, attributes(config))]
pub fn derive_config(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    match expand(input) {
        Ok(ts) => ts.into(),
        Err(e) => e.to_compile_error().into(),
    }
}

struct FieldSpec {
    ident: syn::Ident,
    ty: syn::Type,
    name: String,
    description: String,
    default: Option<String>,
    required: bool,
    greater_than: Option<f64>,
    less_than: Option<f64>,
    inclusion: Option<String>,
    exclusion: Option<String>,
}

fn expand(input: DeriveInput) -> syn::Result<proc_macro2::TokenStream> {
    let ident = &input.ident;
    let Data::Struct(data) = &input.data else {
        return Err(syn::Error::new(
            input.span(),
            "Config can only be derived for structs",
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new(
            input.span(),
            "Config needs a struct with named fields",
        ));
    };
    if !input.generics.params.is_empty() {
        return Err(syn::Error::new(
            input.generics.span(),
            "Config cannot be derived for generic structs",
        ));
    }

    let mut specs = Vec::new();
    for f in &fields.named {
        specs.push(field_spec(f)?);
    }

    let params = specs.iter().map(|s| {
        let name = &s.name;
        let description = &s.description;
        let ty = &s.ty;
        let default = match &s.default {
            Some(d) => quote! { ::core::option::Option::Some(#d) },
            None => quote! { ::core::option::Option::None },
        };
        let mut validations = Vec::new();
        if s.required {
            validations.push(quote! { ::conduit_connector_sdk::config::Validation::Required });
        }
        if let Some(v) = s.greater_than {
            validations
                .push(quote! { ::conduit_connector_sdk::config::Validation::GreaterThan(#v) });
        }
        if let Some(v) = s.less_than {
            validations.push(quote! { ::conduit_connector_sdk::config::Validation::LessThan(#v) });
        }
        if let Some(v) = &s.inclusion {
            validations.push(quote! { ::conduit_connector_sdk::config::Validation::Inclusion(#v) });
        }
        if let Some(v) = &s.exclusion {
            validations.push(quote! { ::conduit_connector_sdk::config::Validation::Exclusion(#v) });
        }
        quote! {
            ::conduit_connector_sdk::config::Parameter {
                name: #name,
                description: #description,
                default: #default,
                kind: <#ty as ::conduit_connector_sdk::config::FromConfigValue>::KIND,
                validations: ::std::vec![#(#validations),*],
            }
        }
    });

    let inits = specs.iter().map(|s| {
        let field = &s.ident;
        let name = &s.name;
        let ty = &s.ty;
        quote! { #field: values.take::<#ty>(#name)? }
    });

    Ok(quote! {
        impl ::conduit_connector_sdk::config::Config for #ident {
            fn parameters() -> ::std::vec::Vec<::conduit_connector_sdk::config::Parameter> {
                ::std::vec![#(#params),*]
            }

            fn from_values(
                values: &mut ::conduit_connector_sdk::config::Values,
            ) -> ::core::result::Result<Self, ::conduit_connector_sdk::config::ConfigError> {
                ::core::result::Result::Ok(Self { #(#inits),* })
            }
        }
    })
}

fn field_spec(f: &syn::Field) -> syn::Result<FieldSpec> {
    let ident = f
        .ident
        .clone()
        .ok_or_else(|| syn::Error::new(f.span(), "field needs a name"))?;
    let mut spec = FieldSpec {
        name: ident.to_string(),
        ident,
        ty: f.ty.clone(),
        description: doc_comment(&f.attrs),
        default: None,
        required: false,
        greater_than: None,
        less_than: None,
        inclusion: None,
        exclusion: None,
    };
    for attr in f.attrs.iter().filter(|a| a.path().is_ident("config")) {
        attr.parse_nested_meta(|meta| {
            let key = meta
                .path
                .get_ident()
                .map(ToString::to_string)
                .unwrap_or_default();
            match key.as_str() {
                "required" => spec.required = true,
                "name" => spec.name = meta.value()?.parse::<LitStr>()?.value(),
                "description" => spec.description = meta.value()?.parse::<LitStr>()?.value(),
                "default" => spec.default = Some(meta.value()?.parse::<LitStr>()?.value()),
                "inclusion" => spec.inclusion = Some(meta.value()?.parse::<LitStr>()?.value()),
                "exclusion" => spec.exclusion = Some(meta.value()?.parse::<LitStr>()?.value()),
                "greater_than" => spec.greater_than = Some(number(&meta.value()?.parse::<Expr>()?)?),
                "less_than" => spec.less_than = Some(number(&meta.value()?.parse::<Expr>()?)?),
                "regex" => {
                    return Err(meta.error(
                        "regex validation is not supported in the preview; validate the value in `new` instead",
                    ));
                }
                _ => return Err(meta.error("unknown config attribute")),
            }
            Ok(())
        })?;
    }
    if spec.name.is_empty() {
        return Err(syn::Error::new(
            Span::call_site(),
            "parameter name cannot be empty",
        ));
    }
    Ok(spec)
}

fn number(e: &Expr) -> syn::Result<f64> {
    let (neg, lit) = match e {
        Expr::Unary(u) if matches!(u.op, syn::UnOp::Neg(_)) => (true, &*u.expr),
        other => (false, other),
    };
    let v = match lit {
        Expr::Lit(ExprLit {
            lit: Lit::Int(i), ..
        }) => i.base10_parse::<f64>()?,
        Expr::Lit(ExprLit {
            lit: Lit::Float(f), ..
        }) => f.base10_parse::<f64>()?,
        _ => return Err(syn::Error::new(e.span(), "expected a number")),
    };
    Ok(if neg { -v } else { v })
}

fn doc_comment(attrs: &[syn::Attribute]) -> String {
    let lines: Vec<String> = attrs
        .iter()
        .filter(|a| a.path().is_ident("doc"))
        .filter_map(|a| match &a.meta {
            syn::Meta::NameValue(nv) => match &nv.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(s), ..
                }) => Some(s.value().trim().to_string()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    lines.join(" ").trim().to_string()
}
