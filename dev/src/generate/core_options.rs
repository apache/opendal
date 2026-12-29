// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Parser for `rust/core/src/types/options.rs`.
//!
//! Reads the public `*Options` structs from opendal core and classifies each
//! field type into the handful of shapes binding generators know how to
//! carry, so bindings can mirror the operation options from the single source
//! of truth instead of hand-maintaining copies.

use anyhow::{Context, Result, bail};
use serde::Serialize;
use std::fs;
use std::path::Path;
use syn::{
    Expr, ExprLit, GenericArgument, Item, ItemStruct, Lit, Meta, PathArguments, Type, TypePath,
    Visibility,
};

/// The shape of one option field.
///
/// Only the shapes that actually occur in core are supported. Anything else
/// fails parsing so that a new field shape upstream breaks the generator
/// loudly instead of producing a silently wrong mirror.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OptionKind {
    /// `bool`
    Bool,
    /// `usize`
    Usize,
    /// `Option<usize>`
    OptionUsize,
    /// `Option<u64>`
    OptionU64,
    /// `Option<String>`
    OptionString,
    /// `Option<Timestamp>`
    OptionTimestamp,
    /// `Option<Duration>`
    OptionDuration,
    /// `Option<HashMap<String, String>>`
    OptionStringMap,
    /// `Option<Metadata>`
    OptionMetadata,
    /// `BytesRange`
    BytesRange,
}

/// One field of a core options struct.
#[derive(Debug, Clone)]
pub struct OptionField {
    /// Field name in snake_case, exactly as written in core.
    pub name: String,
    /// The shape of the field type.
    pub kind: OptionKind,
    /// Doc comment of the field, one entry per line (see [`doc_lines`]).
    pub doc: Vec<String>,
}

/// One public `*Options` struct of core.
#[derive(Debug, Clone)]
pub struct OptionsStruct {
    /// The struct name, e.g. `ReadOptions`.
    pub name: String,
    /// Doc comment of the struct, one entry per line (see [`doc_lines`]).
    pub doc: Vec<String>,
    /// The fields in declaration order.
    pub fields: Vec<OptionField>,
    /// Whether parsing skipped a field that bindings do not mirror yet.
    pub has_unmirrored_fields: bool,
    /// The skipped fields, in declaration order. A binding can expose one
    /// with its own conversion.
    pub unmirrored: Vec<UnmirroredField>,
}

/// A field of a core options struct whose type bindings do not mirror.
#[derive(Debug, Clone)]
pub struct UnmirroredField {
    /// Field name in snake_case, exactly as written in core.
    pub name: String,
    /// Doc comment of the field, one entry per line (see [`doc_lines`]).
    pub doc: Vec<String>,
}

/// Parse every public `*Options` struct out of the given core source file.
pub fn parse(path: &Path) -> Result<Vec<OptionsStruct>> {
    let content =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let ast = syn::parse_file(&content)?;

    let mut structs = Vec::new();
    for item in ast.items {
        if let Item::Struct(struct_) = item
            && matches!(struct_.vis, Visibility::Public(_))
            && struct_.ident.to_string().ends_with("Options")
        {
            structs.push(parse_struct(&struct_)?);
        }
    }
    Ok(structs)
}

/// Option fields whose types bindings do not mirror yet, as `(struct, field)`.
pub const NOT_MIRRORED: &[(&str, &str)] = &[("WriteOptions", "checksum")];

fn parse_struct(struct_: &ItemStruct) -> Result<OptionsStruct> {
    let name = struct_.ident.to_string();
    let syn::Fields::Named(named) = &struct_.fields else {
        bail!("options struct {name} must have named fields");
    };

    let mut fields = Vec::with_capacity(named.named.len());
    let mut unmirrored = Vec::new();
    for field in &named.named {
        let field_name = field
            .ident
            .as_ref()
            .expect("named field always has an ident")
            .to_string();
        // Keep checkpoints Rust-only until binding handles can return them.
        if matches!(name.as_str(), "ListOptions" | "WriteOptions") && field_name == "resume_token" {
            continue;
        }
        if NOT_MIRRORED.contains(&(name.as_str(), field_name.as_str())) {
            unmirrored.push(UnmirroredField {
                name: field_name,
                doc: doc_lines(&field.attrs),
            });
            continue;
        }
        let Some(kind) = classify(&field.ty) else {
            bail!(
                "option field `{name}::{field_name}` has an unsupported type; \
                 teach dev/src/generate/core_options.rs about it before regenerating"
            );
        };
        let mut doc = doc_lines(&field.attrs);
        // Bindings cannot resume writes, so these defaults always apply.
        if name == "WriteOptions" && matches!(field_name.as_str(), "concurrent" | "chunk") {
            let qualifier = "Without [`Self::resume_token`], ";
            let line = doc
                .iter_mut()
                .find(|line| line.contains(qualifier))
                .with_context(|| format!("expected `{qualifier}` in {name}::{field_name} docs"))?;
            *line = line.replacen(qualifier, "", 1);
        }
        fields.push(OptionField {
            name: field_name,
            kind,
            doc,
        });
    }

    Ok(OptionsStruct {
        doc: doc_lines(&struct_.attrs),
        name,
        fields,
        has_unmirrored_fields: !unmirrored.is_empty(),
        unmirrored,
    })
}

/// Collect a doc comment as trimmed lines, except that a nested list item
/// keeps its indentation, so a binding can render core's nested lists.
///
/// Rustdoc reads `///   - item` as `   - item`; the first space belongs to the
/// comment marker. Other lines, including the continuation lines of a list
/// item, lose their indentation, which Markdown reads the same way.
fn doc_lines(attrs: &[syn::Attribute]) -> Vec<String> {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("doc"))
        .filter_map(|attr| {
            let Meta::NameValue(meta) = &attr.meta else {
                return None;
            };
            let Expr::Lit(ExprLit {
                lit: Lit::Str(s), ..
            }) = &meta.value
            else {
                return None;
            };
            let line = s.value();
            let text = line.trim();
            let indent = line.len() - line.trim_start().len();
            if indent > 1 && (text.starts_with("- ") || text.starts_with("* ")) {
                Some(format!("{}{text}", " ".repeat(indent - 1)))
            } else {
                Some(text.to_string())
            }
        })
        .collect()
}

fn classify(ty: &Type) -> Option<OptionKind> {
    let segment = last_segment(ty)?;
    match segment.ident.to_string().as_str() {
        "bool" => Some(OptionKind::Bool),
        "usize" => Some(OptionKind::Usize),
        "BytesRange" => Some(OptionKind::BytesRange),
        "Option" => {
            let PathArguments::AngleBracketed(args) = &segment.arguments else {
                return None;
            };
            let Some(GenericArgument::Type(inner)) = args.args.first() else {
                return None;
            };
            match last_segment(inner)?.ident.to_string().as_str() {
                "usize" => Some(OptionKind::OptionUsize),
                "u64" => Some(OptionKind::OptionU64),
                "String" => Some(OptionKind::OptionString),
                "Timestamp" => Some(OptionKind::OptionTimestamp),
                "Duration" => Some(OptionKind::OptionDuration),
                "HashMap" => Some(OptionKind::OptionStringMap),
                "Metadata" => Some(OptionKind::OptionMetadata),
                _ => None,
            }
        }
        _ => None,
    }
}

fn last_segment(ty: &Type) -> Option<&syn::PathSegment> {
    let Type::Path(TypePath { path, .. }) = ty else {
        return None;
    };
    path.segments.last()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_core_options() {
        let path = crate::workspace_dir().join("rust/core/src/types/options.rs");
        let structs = parse(&path).expect("core options must parse");

        let names: Vec<&str> = structs.iter().map(|s| s.name.as_str()).collect();
        for expected in [
            "ReadOptions",
            "WriteOptions",
            "StatOptions",
            "ListOptions",
            "DeleteOptions",
            "CopyOptions",
            "RenameOptions",
        ] {
            assert!(names.contains(&expected), "missing {expected}");
        }

        let read = structs.iter().find(|s| s.name == "ReadOptions").unwrap();
        let kind = |name: &str| read.fields.iter().find(|f| f.name == name).unwrap().kind;
        assert_eq!(kind("range"), OptionKind::BytesRange);
        assert_eq!(kind("version"), OptionKind::OptionString);
        assert_eq!(kind("if_modified_since"), OptionKind::OptionTimestamp);
        assert_eq!(kind("content_length_hint"), OptionKind::OptionU64);
        assert_eq!(kind("concurrent"), OptionKind::Usize);
        assert_eq!(kind("chunk"), OptionKind::OptionUsize);

        let fetch = structs.iter().find(|s| s.name == "FetchOptions").unwrap();
        let gap = fetch.fields.iter().find(|f| f.name == "gap").unwrap();
        assert_eq!(gap.kind, OptionKind::Usize);

        let write = structs.iter().find(|s| s.name == "WriteOptions").unwrap();
        let kind = |name: &str| write.fields.iter().find(|f| f.name == name).unwrap().kind;
        assert_eq!(kind("append"), OptionKind::Bool);
        assert_eq!(kind("expires"), OptionKind::OptionDuration);
        assert_eq!(kind("user_metadata"), OptionKind::OptionStringMap);
        assert_eq!(kind("if_not_changed"), OptionKind::OptionMetadata);
        assert!(!write.fields[0].doc.is_empty());
    }

    #[test]
    fn test_doc_lines_keep_nested_list_items() {
        let struct_: ItemStruct = syn::parse_quote! {
            /// Struct doc.
            ///
            /// - Top item
            ///   continues here.
            ///   - Nested item
            ///     continues here.
            ///     * Deeper item
            ///   Indented prose.
            pub struct FakeOptions {
                /// - Field item
                ///   - Nested field item
                pub flag: bool,
            }
        };
        let parsed = parse_struct(&struct_).unwrap();
        assert_eq!(
            parsed.doc,
            [
                "Struct doc.",
                "",
                "- Top item",
                "continues here.",
                "  - Nested item",
                "continues here.",
                "    * Deeper item",
                "Indented prose.",
            ]
        );
        assert_eq!(
            parsed.fields[0].doc,
            ["- Field item", "  - Nested field item"]
        );
    }

    #[test]
    fn test_unmirrored_fields() {
        let path = crate::workspace_dir().join("rust/core/src/types/options.rs");
        let structs = parse(&path).expect("core options must parse");
        for (name, expected) in [
            ("DeleteOptions", false),
            ("ListOptions", false),
            ("ReadOptions", false),
            ("ReaderOptions", false),
            ("StatOptions", false),
            ("WriteOptions", true),
        ] {
            let options = structs.iter().find(|options| options.name == name).unwrap();
            assert_eq!(options.has_unmirrored_fields, expected, "{name}");
        }
        let write = structs.iter().find(|o| o.name == "WriteOptions").unwrap();
        let unmirrored: Vec<&str> = write.unmirrored.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(unmirrored, ["checksum"]);
        assert!(!write.unmirrored[0].doc.is_empty());
        assert!(!write.fields.iter().any(|f| f.name == "checksum"));

        let without_checksum = syn::parse_quote! { pub struct WriteOptions { pub append: bool } };
        assert!(
            !parse_struct(&without_checksum)
                .unwrap()
                .has_unmirrored_fields
        );
    }
}
