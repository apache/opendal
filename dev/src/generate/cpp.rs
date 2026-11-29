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

//! Generator for the C++ binding.
//!
//! Capability crosses three layers in C++: the cxx shared struct, the Rust
//! conversion from core, and the public `opendal::Capability` class plus the
//! copy between them. All three are rendered from the same field list.
//! `opendal::Metadata` crosses the same three layers and is rendered from the
//! core accessor list.
//!
//! Operation options cross four layers: the public struct, the cxx shared
//! struct, the C++ `ToFfiOptions` conversion, and the Rust conversion into
//! core. All four are rendered from `OPTIONS`.

use super::capability;
use super::core_options::{self, OptionKind};
use super::metadata::{self, MetadataKind};
use super::rustdoc::rewrite_code_spans;
use anyhow::{Context, Result, bail};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::Serialize;
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

/// Render model handed to the C++ capability templates.
#[derive(Serialize)]
struct CapabilityField {
    /// snake_case field name in core `opendal::Capability`.
    name: String,
    /// Field name on the C++ side, escaped when it is a C++ keyword.
    cpp_name: String,
    /// Plain `bool` flag when true, `Option<usize>` limit when false.
    is_bool: bool,
    /// Single-line doc text from core.
    doc: String,
    /// `doc` split into lines that fit the header's `///` comments within
    /// clang-format's column limit, so the generated header is format-stable.
    hpp_doc_lines: Vec<String>,
}

/// clang-format `ColumnLimit` for the Google style used by `bindings/cpp`.
const HPP_COLUMN_LIMIT: usize = 80;
/// Prefix of a member doc comment in the generated header.
const HPP_DOC_PREFIX: &str = "  /// ";
/// Prefix of a struct doc comment in the generated options header.
const HPP_STRUCT_DOC_PREFIX: &str = "/// ";

/// Greedily wrap `text` at word boundaries so each line fits after `prefix`
/// within `limit` columns, matching clang-format's comment reflow.
///
/// A `//` comment line that ends with a backslash continues on the next
/// source line, so a word that ends with a backslash stays on one line with
/// the word after it, as clang-format keeps them.
fn wrap_doc(text: &str, prefix: &str, limit: usize) -> Vec<String> {
    let width = limit - prefix.len();
    let mut units: Vec<String> = Vec::new();
    for word in text.split_whitespace() {
        match units.last_mut() {
            Some(unit) if unit.ends_with('\\') => {
                unit.push(' ');
                unit.push_str(word);
            }
            _ => units.push(word.to_string()),
        }
    }
    let mut lines = Vec::new();
    let mut line = String::new();
    for unit in units {
        if !line.is_empty() && line.len() + 1 + unit.len() > width {
            lines.push(std::mem::take(&mut line));
        }
        if !line.is_empty() {
            line.push(' ');
        }
        line.push_str(&unit);
    }
    if !line.is_empty() {
        lines.push(line);
    }
    lines
}

/// Core names of the public `opendal::Capability` members, in their released
/// declaration order.
///
/// The public class is an aggregate, so callers may brace-initialize it by
/// position. This order is append-only: generation fails until every core
/// field is listed, so append each new core field to the end of this list.
const FROZEN_PUBLIC_ORDER: &[&str] = &[
    "stat",
    "stat_with_if_match",
    "stat_with_if_none_match",
    "read",
    "read_with_if_match",
    "read_with_if_none_match",
    "read_with_override_cache_control",
    "read_with_override_content_disposition",
    "read_with_override_content_type",
    "write",
    "write_can_multi",
    "write_can_empty",
    "write_can_append",
    "write_with_content_type",
    "write_with_content_disposition",
    "write_with_cache_control",
    "write_multi_max_size",
    "write_multi_min_size",
    "write_total_max_size",
    "create_dir",
    "delete",
    "copy",
    "rename",
    "list",
    "list_with_limit",
    "list_with_start_after",
    "list_with_recursive",
    "presign",
    "presign_read",
    "presign_stat",
    "presign_write",
    "shared",
    "stat_with_if_version_match",
    "stat_with_if_version_not_match",
    "stat_with_if_modified_since",
    "stat_with_if_unmodified_since",
    "stat_with_override_cache_control",
    "stat_with_override_content_disposition",
    "stat_with_override_content_type",
    "stat_with_version",
    "read_with_if_version_match",
    "read_with_if_version_not_match",
    "read_with_if_modified_since",
    "read_with_if_unmodified_since",
    "read_with_version",
    "read_with_suffix",
    "read_with_checksum",
    "write_can_copy_from",
    "write_with_content_encoding",
    "write_with_content_language",
    "write_with_if_match",
    "write_with_if_none_match",
    "write_with_if_version_match",
    "write_with_if_version_not_match",
    "write_with_if_not_exists",
    "write_with_user_metadata",
    "write_with_expires",
    "write_with_checksum",
    "delete_with_version",
    "delete_with_recursive",
    "delete_with_if_match",
    "delete_with_if_none_match",
    "delete_with_if_version_match",
    "delete_with_if_version_not_match",
    "delete_max_size",
    "copy_with_if_not_exists",
    "copy_with_if_match",
    "copy_with_if_none_match",
    "copy_with_if_version_match",
    "copy_with_if_version_not_match",
    "copy_with_source_version",
    "copy_with_user_metadata",
    "copy_with_content_type",
    "copy_with_content_language",
    "copy_can_multi",
    "copy_multi_max_size",
    "copy_multi_min_size",
    "compose",
    "compose_with_content_type",
    "compose_with_content_disposition",
    "compose_with_content_encoding",
    "compose_with_cache_control",
    "compose_with_user_metadata",
    "compose_with_if_match",
    "compose_with_if_none_match",
    "compose_with_if_version_match",
    "compose_with_if_version_not_match",
    "compose_with_if_not_exists",
    "compose_with_source_version",
    "compose_with_source_if_match",
    "restore",
    "restore_with_version",
    "restore_with_if_not_exists",
    "rename_with_if_not_exists",
    "list_with_versions",
    "list_with_deleted",
    "list_with_glob",
    "presign_delete",
];

pub fn generate(workspace_dir: &Path) -> Result<()> {
    generate_capability(workspace_dir)?;
    generate_metadata(workspace_dir)?;
    generate_options(workspace_dir)
}

/// Order core names for a public C++ class by its append-only `frozen` list,
/// named `list` in errors.
///
/// Fails if a core name is not listed, so a new member cannot take an
/// unreviewed position, and if a listed member no longer exists in core,
/// because dropping it would silently break source compatibility.
fn public_order<T>(
    frozen: &[&str],
    list: &str,
    fields: &[T],
    name_of: impl Fn(&T) -> &str,
) -> Result<Vec<usize>> {
    if let Some(field) = fields.iter().find(|f| !frozen.contains(&name_of(f))) {
        bail!(
            "new core member `{}` must be appended to {list} in dev/src/generate/cpp.rs",
            name_of(field)
        );
    }
    frozen
        .iter()
        .map(|member| {
            fields
                .iter()
                .position(|f| name_of(f) == *member)
                .with_context(|| format!("{list} member `{member}` is missing from core"))
        })
        .collect()
}

fn generate_capability(workspace_dir: &Path) -> Result<()> {
    for (relative, rendered) in render_capability(workspace_dir)? {
        fs::write(workspace_dir.join(relative), format!("{rendered}\n"))?;
    }
    Ok(())
}

/// Render every capability output as `(path relative to workspace, content)`.
fn render_capability(workspace_dir: &Path) -> Result<Vec<(&'static str, String)>> {
    let source = workspace_dir.join("core/core/src/types/capability.rs");
    // Core order. The cxx bridge and the Rust conversion use this order; the
    // converter copies by name, so it does not need to match the public class.
    let fields: Vec<CapabilityField> = capability::parse(&source)?
        .into_iter()
        .map(|f| CapabilityField {
            cpp_name: cpp_name(&f.name),
            name: f.name,
            is_bool: f.is_bool,
            hpp_doc_lines: wrap_doc(&f.doc, HPP_DOC_PREFIX, HPP_COLUMN_LIMIT),
            doc: f.doc,
        })
        .collect();
    let public_fields: Vec<&CapabilityField> =
        public_order(FROZEN_PUBLIC_ORDER, "FROZEN_PUBLIC_ORDER", &fields, |f| {
            f.name.as_str()
        })?
        .into_iter()
        .map(|i| &fields[i])
        .collect();

    let mut env = Environment::new();
    env.add_template("capability_rs", include_str!("cpp/capability_rs.j2"))?;
    env.add_template("capability_hpp", include_str!("cpp/capability_hpp.j2"))?;
    env.add_template("capability_cpp", include_str!("cpp/capability_cpp.j2"))?;

    let outputs = [
        ("capability_rs", "bindings/cpp/src/capability.rs"),
        ("capability_hpp", "bindings/cpp/include/capability.hpp"),
        (
            "capability_cpp",
            "bindings/cpp/src/utils/capability_converter.cpp",
        ),
    ];
    let mut rendered = Vec::with_capacity(outputs.len());
    for (template, relative) in outputs {
        let content = env.get_template(template)?.render(
            context! { fields => Serde(&fields), public_fields => Serde(&public_fields) },
        )?;
        rendered.push((relative, content));
    }
    Ok(rendered)
}

/// Map a core field name to a valid C++ member name.
///
/// `delete` is a C++ keyword; the binding has always exposed it as
/// `delete_feature`, so keep that spelling for compatibility.
fn cpp_name(name: &str) -> String {
    match name {
        "delete" => "delete_feature".to_string(),
        _ => name.to_string(),
    }
}

/// Core accessor names of the public `opendal::Metadata` members, in their
/// released declaration order.
///
/// Before C++20 the public class is an aggregate, so callers may
/// brace-initialize it by position. This order is append-only: generation
/// fails until every core accessor is listed, so append each new core accessor
/// to the end of this list.
const METADATA_FROZEN_PUBLIC_ORDER: &[&str] = &[
    "mode",
    "content_length",
    "cache_control",
    "content_disposition",
    "content_md5",
    "content_type",
    "content_encoding",
    "etag",
    "last_modified",
    "version",
    "is_current",
    "is_deleted",
    "content_language",
    "user_metadata",
];

/// Number of leading `METADATA_FROZEN_PUBLIC_ORDER` members that the
/// hand-written class declared. Every later member gets a default member
/// initializer, so a positional initializer of the hand-written members alone
/// stays complete under `-Wmissing-field-initializers`.
const METADATA_HAND_WRITTEN_MEMBERS: usize = 12;

/// Render model handed to the C++ metadata templates. Every per-kind decision
/// is made in `metadata_field`, so the templates stay structural.
#[derive(Serialize)]
struct MetadataField {
    /// Accessor name in core `opendal::Metadata`, also the cxx bridge field.
    name: String,
    /// Single-line doc text from core.
    doc: String,
    /// `doc` wrapped for the header's `///` comments.
    hpp_doc_lines: Vec<String>,
    /// Field type in the cxx bridge struct.
    bridge_type: &'static str,
    /// Expression converting the core accessor into the bridge field.
    rust_value: String,
    /// Declaration of the public C++ member.
    hpp_member: String,
    /// Doc comment and definition of the public C++ accessor, laid out as
    /// clang-format does.
    hpp_accessor: String,
    /// Statement copying the bridge field into the public C++ member.
    cpp_copy: String,
}

/// Map one core accessor to its bridge field, conversions, and public C++
/// member and accessor.
///
/// A new return type in core fails parsing in `metadata::parse`, and a new
/// `MetadataKind` fails this exhaustive match, so an unsupported accessor
/// cannot be rendered silently.
fn metadata_field(f: metadata::MetadataField) -> MetadataField {
    let name = f.name;
    let mut doc = f.doc;
    // The binding has always exposed `mode` as the `type` member.
    let member = if name == "mode" {
        "type".to_string()
    } else {
        name.clone()
    };
    let plain = format!("meta.{name}()");
    let into = format!("meta.{name}().into()");
    let copy = format!("metadata.{member} = meta.{name};");
    let parse = format!("metadata.{member} = parse_optional(meta.{name});");
    // (bridge type, public type, member initializer, returned by reference,
    // Rust conversion, C++ copy)
    let (bridge_type, cpp_type, cpp_init, by_ref, rust_value, cpp_copy) = match f.kind {
        MetadataKind::Mode => (
            "EntryMode",
            "EntryMode",
            "{EntryMode::UNKNOWN}",
            false,
            into,
            format!("metadata.{member} = static_cast<EntryMode>(meta.{name});"),
        ),
        MetadataKind::Bool => ("bool", "bool", "{false}", false, plain, copy),
        MetadataKind::U64 => ("u64", "std::uint64_t", "{0}", false, plain, copy),
        MetadataKind::OptionBool => ("OptionalBool", "std::optional<bool>", "", true, into, parse),
        MetadataKind::OptionStr => (
            "OptionalString",
            "std::optional<std::string>",
            "",
            true,
            into,
            parse,
        ),
        MetadataKind::OptionTimestamp => (
            "OptionalTimestamp",
            "std::optional<std::chrono::system_clock::time_point>",
            "",
            true,
            into,
            parse,
        ),
        MetadataKind::OptionUserMetadata => {
            // Core returns a borrowed view, while C++ receives an owned copy,
            // so the core doc would be misleading here.
            doc = format!("Return this entry's {}.", name.replace('_', " "));
            (
                "OptionalUserMetadata",
                "std::optional<std::unordered_map<std::string, std::string>>",
                "",
                true,
                into,
                parse,
            )
        }
    };
    let hand_written =
        METADATA_FROZEN_PUBLIC_ORDER[..METADATA_HAND_WRITTEN_MEMBERS].contains(&name.as_str());
    let cpp_init = if cpp_init.is_empty() && !hand_written {
        "{}"
    } else {
        cpp_init
    };
    let accessor_type = if by_ref {
        format!("const {cpp_type}&")
    } else {
        cpp_type.to_string()
    };
    let hpp_doc_lines = wrap_doc(&doc, HPP_DOC_PREFIX, HPP_COLUMN_LIMIT);
    let hpp_accessor = hpp_doc_lines
        .iter()
        .map(|line| format!("{HPP_DOC_PREFIX}{line}"))
        .chain(accessor_lines(&accessor_type, &to_pascal(&name), &member))
        .collect::<Vec<_>>()
        .join("\n");
    MetadataField {
        hpp_member: format!("{cpp_type} {member}{cpp_init};"),
        hpp_accessor,
        hpp_doc_lines,
        doc,
        bridge_type,
        rust_value,
        cpp_copy,
        name,
    }
}

/// Lay out an inline accessor the way clang-format does for the header's
/// Google style, so the generated header is format-stable.
fn accessor_lines(ty: &str, method: &str, member: &str) -> Vec<String> {
    let one_line = format!("  {ty} {method}() const {{ return {member}; }}");
    if one_line.len() <= HPP_COLUMN_LIMIT {
        return vec![one_line];
    }
    let opening = format!("  {ty} {method}() const {{");
    let signature = format!("  {ty} {method}()");
    let mut lines = if opening.len() <= HPP_COLUMN_LIMIT {
        vec![opening]
    } else if signature.len() <= HPP_COLUMN_LIMIT {
        vec![signature, "      const {".to_string()]
    } else {
        vec![format!("  {ty}"), format!("  {method}() const {{")]
    };
    lines.push(format!("    return {member};"));
    lines.push("  }".to_string());
    lines
}

fn to_pascal(snake: &str) -> String {
    snake
        .split('_')
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => first.to_ascii_uppercase().to_string() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

fn generate_metadata(workspace_dir: &Path) -> Result<()> {
    for (relative, rendered) in render_metadata(workspace_dir)? {
        fs::write(workspace_dir.join(relative), format!("{rendered}\n"))?;
    }
    Ok(())
}

/// Render every metadata output as `(path relative to workspace, content)`.
fn render_metadata(workspace_dir: &Path) -> Result<Vec<(&'static str, String)>> {
    let source = workspace_dir.join("core/core/src/types/metadata.rs");
    // Core order. The cxx bridge and the Rust conversion use this order; the
    // converter copies by name, so it does not need to match the public class.
    let fields: Vec<MetadataField> = metadata::parse(&source)?
        .into_iter()
        .map(metadata_field)
        .collect();
    let public_fields: Vec<&MetadataField> = public_order(
        METADATA_FROZEN_PUBLIC_ORDER,
        "METADATA_FROZEN_PUBLIC_ORDER",
        &fields,
        |f| f.name.as_str(),
    )?
    .into_iter()
    .map(|i| &fields[i])
    .collect();

    let mut env = Environment::new();
    env.add_template("metadata_rs", include_str!("cpp/metadata_rs.j2"))?;
    env.add_template("metadata_hpp", include_str!("cpp/metadata_hpp.j2"))?;
    env.add_template("metadata_cpp", include_str!("cpp/metadata_cpp.j2"))?;

    let outputs = [
        ("metadata_rs", "bindings/cpp/src/metadata.rs"),
        ("metadata_hpp", "bindings/cpp/include/metadata.hpp"),
        (
            "metadata_cpp",
            "bindings/cpp/src/utils/metadata_converter.cpp",
        ),
    ];
    let mut rendered = Vec::with_capacity(outputs.len());
    for (template, relative) in outputs {
        let content = env.get_template(template)?.render(
            context! { fields => Serde(&fields), public_fields => Serde(&public_fields) },
        )?;
        rendered.push((relative, content));
    }
    Ok(rendered)
}

/// One core options struct that crosses into C++, and the fields it carries.
struct OptionsSpec {
    /// Core struct name, also the name of the public C++ struct.
    name: &'static str,
    /// `@brief` of the public C++ struct.
    brief: &'static str,
    /// Carried core fields and their kinds, in the declaration order of the
    /// public C++ struct.
    ///
    /// Callers may brace-initialize the public struct by position or with
    /// designated initializers, so this order is append-only. A core field
    /// that is not listed is not exposed in C++ and keeps its core default.
    fields: &'static [(&'static str, OptionKind)],
    /// C++-specific paragraphs, in core's doc syntax, that open the struct
    /// doc before core's details. They tell C++ callers when core's struct
    /// doc describes options that C++ does not expose, and name every member
    /// in `fields`.
    cpp_doc: &'static [&'static str],
}

/// Options structs generated into `include/options.hpp`. The other options
/// structs are still hand-written in `include/data_structure.hpp`.
const OPTIONS: &[OptionsSpec] = {
    use OptionKind::*;

    &[
        OptionsSpec {
            name: "ListOptions",
            brief: "Options for list and lister operations.",
            fields: &[
                ("limit", OptionUsize),
                ("start_after", OptionString),
                ("recursive", Bool),
                ("versions", Bool),
                ("deleted", Bool),
            ],
            cpp_doc: &[],
        },
        OptionsSpec {
            name: "StatOptions",
            brief: "Options for stat operations.",
            fields: &[
                ("version", OptionString),
                ("if_match", OptionString),
                ("if_none_match", OptionString),
                ("if_modified_since", OptionTimestamp),
                ("if_unmodified_since", OptionTimestamp),
                ("override_content_type", OptionString),
                ("override_cache_control", OptionString),
                ("override_content_disposition", OptionString),
            ],
            cpp_doc: &[],
        },
        OptionsSpec {
            name: "DeleteOptions",
            brief: "Options for delete operations.",
            fields: &[("version", OptionString), ("recursive", Bool)],
            // Core's struct doc is about delete conditions, which C++ does not
            // expose yet. Opening with an error that C++ callers can observe
            // also makes it the example of the error paragraph.
            cpp_doc: &[
                "C++ exposes only `version` and `recursive`. Neither is a condition, so the",
                "conditions below cannot be set from C++ yet. Setting `version` fails with",
                "[`ErrorKind::Unsupported`] when the operator's",
                "[`Capability::delete_with_version`] is false, even if the path is missing.",
            ],
        },
    ]
};

/// Render model of one options struct. Every per-kind decision is made in
/// `option_member`, so the templates stay structural.
#[derive(Debug, Serialize)]
struct OptionsModel {
    /// Core struct name, also the public C++ struct name.
    name: &'static str,
    /// Name of the cxx bridge struct.
    bridge_name: String,
    /// `@brief` of the public C++ struct.
    brief: &'static str,
    /// Carried fields, in `OptionsSpec::fields` order.
    members: Vec<OptionMember>,
    /// Core fields that C++ does not expose, in core order.
    unexposed: Vec<String>,
    /// Whether the Rust conversion leaves core fields to `Default::default()`.
    fills_defaults: bool,
    /// Whether a member conversion can fail, so the Rust conversion into core
    /// is a `TryFrom` instead of a `From`.
    fallible: bool,
    /// Struct doc after the `@brief` block, as `struct_doc_lines` renders it
    /// for `///` comments. An empty line separates paragraphs.
    hpp_doc_lines: Vec<String>,
}

#[derive(Debug, PartialEq, Serialize)]
struct OptionMember {
    /// Field name in core, the bridge struct, and the public C++ struct.
    name: String,
    /// Core field doc as `option_doc_lines` renders it for the header's `///`
    /// comments. An empty line separates paragraphs.
    hpp_doc_lines: Vec<String>,
    /// Declaration of the public C++ member.
    hpp_member: String,
    /// Field type in the cxx bridge struct.
    bridge_type: &'static str,
    /// Expression converting the public C++ member into the bridge field.
    cpp_value: String,
    /// Expression converting the bridge field into the core field.
    rust_value: String,
    /// Whether `rust_value` can fail and ends with `?`.
    fallible: bool,
}

/// Core names that option docs refer to, with their C++ spellings.
struct CppNames {
    /// Core capabilities; each is a member of the generated
    /// `opendal::Capability`.
    capabilities: Vec<capability::CapabilityField>,
    /// Each core `ErrorKind` variant and its name in an error message, which
    /// begins the `what()` of the exception that C++ callers catch.
    error_kinds: BTreeMap<String, String>,
}

impl CppNames {
    fn parse(workspace_dir: &Path) -> Result<Self> {
        let capabilities =
            capability::parse(&workspace_dir.join("core/core/src/types/capability.rs"))?;
        let errors = workspace_dir.join("core/core/src/types/error.rs");
        // `From<ErrorKind> for &'static str`, which `Display` uses, names each
        // kind with a line such as `ErrorKind::NotFound => "NotFound",`.
        let error_kinds: BTreeMap<String, String> = fs::read_to_string(&errors)
            .with_context(|| format!("failed to read {}", errors.display()))?
            .lines()
            .filter_map(|line| {
                let (kind, name) = line
                    .trim()
                    .strip_prefix("ErrorKind::")?
                    .split_once(" => \"")?;
                Some((kind.to_string(), name.strip_suffix("\",")?.to_string()))
            })
            .collect();
        if error_kinds.get("Unsupported").map(String::as_str) != Some("Unsupported") {
            bail!("no ErrorKind names parsed from {}", errors.display());
        }
        Ok(Self {
            capabilities,
            error_kinds,
        })
    }
}

/// Map one core option field to its public C++ member, bridge field, and
/// conversions.
///
/// Fails for a kind the bridge cannot carry yet, so such a field cannot be
/// listed in `OPTIONS` by mistake.
fn option_member(
    options: &str,
    field: &core_options::OptionField,
    kind: OptionKind,
    names: &CppNames,
) -> Result<OptionMember> {
    let name = field.name.as_str();
    let member = format!("options.{name}");
    let bridge_field = format!("opts.{name}");
    // (public type, member initializer, bridge type, C++ conversion, Rust
    // conversion)
    let (cpp_type, cpp_init, bridge_type, cpp_value, rust_value) = match kind {
        OptionKind::Bool => ("bool", "{false}", "bool", member, bridge_field),
        OptionKind::OptionUsize => (
            "std::optional<std::size_t>",
            "",
            "OptionalUsize",
            format!("ToFfiOptionalUsize({member})"),
            format!("optional_usize({bridge_field})"),
        ),
        OptionKind::OptionString => (
            "std::optional<std::string>",
            "",
            "OptionalString",
            format!("ToFfiOptionalString({member})"),
            format!("optional_string({bridge_field})"),
        ),
        // Core rejects a time outside its range.
        OptionKind::OptionTimestamp => (
            "std::optional<std::chrono::system_clock::time_point>",
            "",
            "OptionalTimestamp",
            format!("ToFfiOptionalTimestamp({member})"),
            format!("optional_timestamp({bridge_field})?"),
        ),
        _ => bail!("the C++ bridge cannot carry `{options}::{name}` of kind {kind:?} yet"),
    };
    Ok(OptionMember {
        name: name.to_string(),
        hpp_doc_lines: option_doc_lines(&field.doc, HPP_DOC_PREFIX, names),
        hpp_member: format!("{cpp_type} {name}{cpp_init};"),
        bridge_type,
        fallible: rust_value.ends_with('?'),
        cpp_value,
        rust_value,
    })
}

/// A core doc comment as it reads in `///` comments that start with
/// `prefix` in the C++ header.
///
/// - Each paragraph, heading, and list item is wrapped to fit the comment
///   lines. An empty line separates paragraphs, as in core.
/// - Rustdoc links become plain code spans, and reference-style links to
///   crate items keep their text, because Doxygen cannot resolve Rust paths:
///   ``[`Capability::list_with_limit`](crate::Capability::list_with_limit)``
///   and ``[`crate::layers::SimulateLayer`]`` keep only their code span, and
///   `[the specification][crate::docs::specs::checksum]` reads
///   `the specification`.
/// - Code spans that name a core capability or error kind use their C++
///   spelling (see `cpp_code_span`); other code spans stay as written.
/// - Outside code spans, `\` becomes `\\` and `@` becomes `\@`, so Doxygen
///   shows them instead of reading a command. Code spans stay verbatim.
/// - A paragraph that ends with a backslash gets an empty HTML comment,
///   which Doxygen drops, so the comment line does not end with a backslash
///   and continue onto the next source line.
fn option_doc_lines(doc: &[String], prefix: &str, names: &CppNames) -> Vec<String> {
    // Markdown blocks, each with whether a blank line precedes it in core.
    let mut blocks: Vec<(bool, String)> = Vec::new();
    let mut after_blank = false;
    let mut continues = false;
    for line in doc {
        let line = line.trim();
        if line.is_empty() {
            after_blank = !blocks.is_empty();
            continues = false;
            continue;
        }
        let heading = line.starts_with('#');
        match blocks.last_mut() {
            Some((_, text)) if continues && !heading && !line.starts_with("- ") => {
                text.push(' ');
                text.push_str(line);
            }
            _ => blocks.push((after_blank, line.to_string())),
        }
        after_blank = false;
        continues = !heading;
    }
    let mut lines = Vec::new();
    for (after_blank, text) in blocks {
        if after_blank {
            lines.push(String::new());
        }
        let text = rewrite_code_spans(&strip_crate_reference_links(&text), |code| {
            cpp_code_span(code, names)
        });
        let mut text = doxygen_text(&text);
        if text.ends_with('\\') {
            text.push_str("<!---->");
        }
        lines.extend(wrap_doc(&text, prefix, HPP_COLUMN_LIMIT));
    }
    lines
}

/// The doc of a public options struct after its `@brief` block.
///
/// The released `@brief` replaces core's summary paragraph, so the doc is
/// `cpp_doc` followed by the rest of core's struct doc, both rendered by
/// `option_doc_lines`. When that doc or a member doc names an error kind, a
/// last paragraph tells C++ callers how such an error reaches them, with the
/// first kind named as its example.
fn struct_doc_lines(
    cpp_doc: &[&str],
    core_doc: &[String],
    member_docs: &[&[String]],
    names: &CppNames,
) -> Vec<String> {
    let core_details = core_doc.iter().skip_while(|line| !line.trim().is_empty());
    let details: Vec<String> = cpp_doc
        .iter()
        .map(|line| line.to_string())
        .chain(core_details.cloned())
        .collect();
    let mut lines = option_doc_lines(&details, HPP_STRUCT_DOC_PREFIX, names);
    let docs = std::iter::once(details.as_slice()).chain(member_docs.iter().copied());
    if let Some(kind) = first_error_kind(docs.flatten(), names) {
        if !lines.is_empty() {
            lines.push(String::new());
        }
        let note = format!(
            "When the operation fails with an error kind that these docs name, such as \
             `{kind}`, it throws a `std::exception` whose `what()` starts with that kind."
        );
        lines.extend(wrap_doc(&note, HPP_STRUCT_DOC_PREFIX, HPP_COLUMN_LIMIT));
    }
    lines
}

/// The C++ spelling of the first error kind that a code span in `doc` names.
fn first_error_kind<'a>(
    doc: impl IntoIterator<Item = &'a String>,
    names: &CppNames,
) -> Option<String> {
    let first = OnceCell::new();
    for line in doc {
        rewrite_code_spans(line, |code| {
            if let Some(kind) = error_kind_name(code, names) {
                let _ = first.set(kind.to_string());
            }
            None
        });
    }
    first.into_inner()
}

/// Replace each reference-style rustdoc link to a crate item,
/// `[text][crate::path]`, with its text.
fn strip_crate_reference_links(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(pos) = rest.find("][crate::") {
        let target = &rest[pos + 2..];
        let (Some(open), Some(close)) = (rest[..pos].rfind('['), target.find(']')) else {
            break;
        };
        out.push_str(&rest[..open]);
        out.push_str(&rest[open + 1..pos]);
        rest = &target[close + 1..];
    }
    out.push_str(rest);
    out
}

/// The C++ spelling of a code span that names a core capability or error
/// kind, or `None` to keep the code span as written.
///
/// - A core capability such as `Capability::list_with_start_after` reads
///   `opendal::Capability::list_with_start_after`, the member of the
///   `opendal::Capability` that `Operator::Info()` returns, spelled by
///   `cpp_name`.
/// - A core error kind such as `ErrorKind::NotFound` reads `NotFound`, the
///   name that begins the `what()` of the exception that C++ callers catch.
///
/// Option members keep their core names in C++, so a span such as
/// `start_after` stays as written.
fn cpp_code_span(code: &str, names: &CppNames) -> Option<String> {
    if let Some(kind) = error_kind_name(code, names) {
        return Some(kind.to_string());
    }
    let name = code
        .strip_prefix("crate::")
        .unwrap_or(code)
        .strip_prefix("Capability::")?;
    names
        .capabilities
        .iter()
        .any(|f| f.name == name)
        .then(|| format!("opendal::Capability::{}", cpp_name(name)))
}

/// The error message name of a code span that names a core error kind, such
/// as `crate::ErrorKind::NotFound`.
fn error_kind_name<'a>(code: &str, names: &'a CppNames) -> Option<&'a str> {
    let kind = code
        .strip_prefix("crate::")
        .unwrap_or(code)
        .strip_prefix("ErrorKind::")?;
    names.error_kinds.get(kind).map(String::as_str)
}

/// Escape `text` for a Doxygen comment: outside code spans, `\` becomes `\\`
/// and `@` becomes `\@`, so Doxygen shows them instead of reading a command.
/// Code spans, which Doxygen shows verbatim, stay as written.
fn doxygen_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let span = rest
            .find('`')
            .and_then(|start| Some(start..start + 2 + rest[start + 1..].find('`')?));
        let plain = span.as_ref().map_or(rest, |span| &rest[..span.start]);
        for c in plain.chars() {
            if matches!(c, '\\' | '@') {
                out.push('\\');
            }
            out.push(c);
        }
        let Some(span) = span else {
            return out;
        };
        out.push_str(&rest[span.clone()]);
        rest = &rest[span.end..];
    }
}

/// Check `specs` against the parsed core structs and build their render
/// models.
///
/// Fails if a listed struct or field is missing from core, because dropping it
/// would silently break source compatibility, if a field is listed twice, if
/// a field's kind in core differs from its listed kind, because that would
/// change the public C++ member type, or if a spec's `cpp_doc` does not name
/// one of its fields, because the doc would then list stale members.
fn options_models(
    parsed: &[core_options::OptionsStruct],
    specs: &[OptionsSpec],
    names: &CppNames,
) -> Result<Vec<OptionsModel>> {
    let mut models = Vec::with_capacity(specs.len());
    for spec in specs {
        let core = parsed
            .iter()
            .find(|s| s.name == spec.name)
            .with_context(|| format!("OPTIONS struct `{}` is missing from core", spec.name))?;
        let mut members = Vec::with_capacity(spec.fields.len());
        let mut member_docs = Vec::with_capacity(spec.fields.len());
        for (i, &(name, kind)) in spec.fields.iter().enumerate() {
            if spec.fields[..i].iter().any(|(listed, _)| *listed == name) {
                bail!("OPTIONS lists `{}::{name}` twice", spec.name);
            }
            let field = core
                .fields
                .iter()
                .find(|f| f.name == name)
                .with_context(|| {
                    format!(
                        "OPTIONS member `{}::{name}` is missing from core",
                        spec.name
                    )
                })?;
            if field.kind != kind {
                bail!(
                    "core `{}::{name}` has kind {:?}, but OPTIONS lists {kind:?}",
                    spec.name,
                    field.kind
                );
            }
            members.push(option_member(spec.name, field, kind, names)?);
            member_docs.push(field.doc.as_slice());
        }
        if !spec.cpp_doc.is_empty() {
            let cpp_doc = spec.cpp_doc.join(" ");
            if let Some((name, _)) = spec
                .fields
                .iter()
                .find(|(name, _)| !cpp_doc.contains(&format!("`{name}`")))
            {
                bail!(
                    "the C++ doc of `{}` does not name its member `{name}`",
                    spec.name
                );
            }
        }
        let unexposed: Vec<String> = core
            .fields
            .iter()
            .filter(|f| !spec.fields.iter().any(|(listed, _)| *listed == f.name))
            .map(|f| f.name.clone())
            .collect();
        models.push(OptionsModel {
            name: spec.name,
            bridge_name: format!("Ffi{}", spec.name),
            brief: spec.brief,
            fills_defaults: !unexposed.is_empty() || core.has_unmirrored_fields,
            fallible: members.iter().any(|m| m.fallible),
            hpp_doc_lines: struct_doc_lines(spec.cpp_doc, &core.doc, &member_docs, names),
            members,
            unexposed,
        });
    }
    Ok(models)
}

fn generate_options(workspace_dir: &Path) -> Result<()> {
    for (relative, rendered) in render_options(workspace_dir)? {
        let path = workspace_dir.join(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, format!("{rendered}\n"))?;
    }
    Ok(())
}

/// Render every options output as `(path relative to workspace, content)`.
fn render_options(workspace_dir: &Path) -> Result<Vec<(&'static str, String)>> {
    let parsed = core_options::parse(&workspace_dir.join("core/core/src/types/options.rs"))?;
    let names = CppNames::parse(workspace_dir)?;
    let options = options_models(&parsed, OPTIONS, &names)?;

    let mut env = Environment::new();
    env.add_template("options_hpp", include_str!("cpp/options_hpp.j2"))?;
    env.add_template("options_rs", include_str!("cpp/options_rs.j2"))?;
    env.add_template(
        "options_converter_hpp",
        include_str!("cpp/options_converter_hpp.j2"),
    )?;
    env.add_template(
        "options_converter_cpp",
        include_str!("cpp/options_converter_cpp.j2"),
    )?;

    let outputs = [
        ("options_hpp", "bindings/cpp/include/options.hpp"),
        ("options_rs", "bindings/cpp/src/options.rs"),
        (
            "options_converter_hpp",
            "bindings/cpp/src/utils/options_converter.hpp",
        ),
        (
            "options_converter_cpp",
            "bindings/cpp/src/utils/options_converter.cpp",
        ),
    ];
    let mut rendered = Vec::with_capacity(outputs.len());
    for (template, relative) in outputs {
        let content = env
            .get_template(template)?
            .render(context! { options => Serde(&options) })?;
        rendered.push((relative, content));
    }
    Ok(rendered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use regex::Regex;

    fn core_fields() -> Vec<capability::CapabilityField> {
        capability::parse(&workspace_dir().join("core/core/src/types/capability.rs"))
            .expect("parse core capability")
    }

    fn workspace_dir() -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
    }

    fn rendered(path: &str) -> String {
        render_capability(&workspace_dir())
            .unwrap()
            .into_iter()
            .find(|(relative, _)| *relative == path)
            .map(|(_, content)| content)
            .expect("rendered output")
    }

    #[test]
    fn test_rendered_header_declares_frozen_order() {
        let header = rendered("bindings/cpp/include/capability.hpp");
        let mut last = 0;
        for name in FROZEN_PUBLIC_ORDER {
            let decl = format!(" {}{{", cpp_name(name));
            let pos = header
                .find(&decl)
                .unwrap_or_else(|| panic!("header lacks `{decl}`"));
            assert!(pos > last, "`{decl}` is out of order in the header");
            last = pos;
        }
    }

    #[test]
    fn test_rendered_bridge_maps_every_core_field() {
        let bridge = rendered("bindings/cpp/src/capability.rs");
        let converter = rendered("bindings/cpp/src/utils/capability_converter.cpp");
        for f in core_fields() {
            let cpp = cpp_name(&f.name);
            assert!(
                bridge.contains(&format!("        {cpp}: ")),
                "bridge lacks `{cpp}`"
            );
            assert!(
                bridge.contains(&format!("{cpp}: cap.{},", f.name))
                    || bridge.contains(&format!("{cpp}: cap.{}.unwrap_or(0),", f.name)),
                "From<opendal::Capability> does not map `{}`",
                f.name
            );
            assert!(
                converter.contains(&format!("capability.{cpp} = cap.{cpp};")),
                "converter does not copy `{cpp}`"
            );
        }
    }

    #[test]
    fn test_public_order_rejects_unlisted_core_field() {
        let mut fields = FROZEN_PUBLIC_ORDER.to_vec();
        fields.insert(fields.len() / 2, "new_mid");
        let err = public_order(FROZEN_PUBLIC_ORDER, "FROZEN_PUBLIC_ORDER", &fields, |f| f)
            .unwrap_err()
            .to_string();
        assert!(err.contains("`new_mid` must be appended to FROZEN_PUBLIC_ORDER"));
    }

    #[test]
    fn test_public_order_covers_every_core_field_once() {
        let fields = core_fields();
        let mut order = public_order(FROZEN_PUBLIC_ORDER, "FROZEN_PUBLIC_ORDER", &fields, |f| {
            f.name.as_str()
        })
        .unwrap();
        order.sort_unstable();
        assert_eq!(order, (0..fields.len()).collect::<Vec<_>>());
    }

    #[test]
    fn test_public_order_rejects_missing_frozen_member() {
        let fields = ["stat", "read"];
        assert!(public_order(FROZEN_PUBLIC_ORDER, "FROZEN_PUBLIC_ORDER", &fields, |f| f).is_err());
    }

    #[test]
    fn test_wrap_doc_fits_column_limit() {
        let lines = wrap_doc("aaa bbb ccc ddd", "// ", 10);
        assert_eq!(lines, ["aaa bbb", "ccc ddd"]);
        assert_eq!(wrap_doc("short", "// ", 10), ["short"]);
    }

    #[test]
    fn test_cpp_name_escapes_keywords() {
        assert_eq!(cpp_name("delete"), "delete_feature");
        assert_eq!(cpp_name("delete_with_version"), "delete_with_version");
    }

    #[test]
    fn test_metadata_public_order_rejects_unlisted_core_accessor() {
        let mut fields = METADATA_FROZEN_PUBLIC_ORDER.to_vec();
        fields.insert(fields.len() / 2, "new_mid");
        let err = public_order(
            METADATA_FROZEN_PUBLIC_ORDER,
            "METADATA_FROZEN_PUBLIC_ORDER",
            &fields,
            |f| f,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("`new_mid` must be appended to METADATA_FROZEN_PUBLIC_ORDER"));
    }

    #[test]
    fn test_metadata_public_order_rejects_missing_frozen_member() {
        let fields = ["mode", "content_length"];
        let err = public_order(
            METADATA_FROZEN_PUBLIC_ORDER,
            "METADATA_FROZEN_PUBLIC_ORDER",
            &fields,
            |f| f,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("`cache_control` is missing from core"));
    }

    /// `ListOptions`, `StatOptions`, and `DeleteOptions` as
    /// `bindings/cpp/include/data_structure.hpp` declared them on `main` before
    /// they were generated, copied verbatim.
    /// Callers depend on each member's name, type, default member initializer,
    /// and position. The generated header adds doc comments, which these texts
    /// omit.
    const MAIN_LIST_OPTIONS: &str = r#"/**
 * @struct ListOptions
 * @brief Options for list and lister operations.
 */
struct ListOptions {
  std::optional<std::size_t> limit;
  std::optional<std::string> start_after;
  bool recursive{false};
  bool versions{false};
  bool deleted{false};
};"#;

    const MAIN_STAT_OPTIONS: &str = r#"/**
 * @struct StatOptions
 * @brief Options for stat operations.
 */
struct StatOptions {
  std::optional<std::string> version;
  std::optional<std::string> if_match;
  std::optional<std::string> if_none_match;
  std::optional<std::chrono::system_clock::time_point> if_modified_since;
  std::optional<std::chrono::system_clock::time_point> if_unmodified_since;
  std::optional<std::string> override_content_type;
  std::optional<std::string> override_cache_control;
  std::optional<std::string> override_content_disposition;
};"#;

    const MAIN_DELETE_OPTIONS: &str = r#"/**
 * @struct DeleteOptions
 * @brief Options for delete operations.
 */
struct DeleteOptions {
  std::optional<std::string> version;
  bool recursive{false};
};"#;

    fn core_names() -> CppNames {
        CppNames::parse(&workspace_dir()).expect("parse core names")
    }

    fn parsed_options() -> Vec<core_options::OptionsStruct> {
        core_options::parse(&workspace_dir().join("core/core/src/types/options.rs"))
            .expect("parse core options")
    }

    fn rendered_options(path: &str) -> String {
        render_options(&workspace_dir())
            .unwrap()
            .into_iter()
            .find(|(relative, _)| *relative == path)
            .map(|(_, content)| content)
            .expect("rendered output")
    }

    /// `text` without its comment lines.
    fn code_lines(text: &str) -> String {
        text.lines()
            .filter(|line| {
                let line = line.trim_start();
                !["///", "/**", "*"]
                    .iter()
                    .any(|start| line.starts_with(start))
            })
            .map(|line| format!("{line}\n"))
            .collect()
    }

    #[test]
    fn test_rendered_options_header_keeps_main_declarations() {
        let header = rendered_options("bindings/cpp/include/options.hpp");
        let code = code_lines(&header);
        for main in [MAIN_LIST_OPTIONS, MAIN_STAT_OPTIONS, MAIN_DELETE_OPTIONS] {
            assert!(
                code.contains(&code_lines(main)),
                "header no longer declares:\n{main}\n\nheader:\n{header}"
            );
            // The `@struct` and `@brief` lines stay too.
            let head: String = main.lines().take(3).map(|l| format!("{l}\n")).collect();
            assert!(header.contains(&head), "header lacks:\n{head}");
        }
        assert_eq!(header.matches("\nstruct ").count(), 3);
        assert!(header.contains("\n#include <chrono>\n"));
    }

    /// Split doc text into paragraphs, each joined into one line of words.
    fn paragraphs<'a>(lines: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        let mut paragraphs = vec![Vec::new()];
        for line in lines {
            match line.trim() {
                "" => paragraphs.push(Vec::new()),
                text => paragraphs.last_mut().unwrap().push(text),
            }
        }
        paragraphs
            .into_iter()
            .filter(|words| !words.is_empty())
            .map(|words| words.join(" "))
            .collect()
    }

    /// Core doc text as the C++ header must read it, one entry per paragraph.
    ///
    /// Rustdoc links to code keep their code span, and reference-style links
    /// to crate items keep their text. C++ callers read capabilities from the
    /// `opendal::Capability` that `Operator::Info()` returns, and see an error
    /// kind as the name that starts `what()`.
    fn expected_paragraphs(core_doc: &[String]) -> Vec<String> {
        let text = core_doc.join("\n");
        let text = Regex::new(r"\[(`[^`]*`)\](\([^)]*\))?")
            .unwrap()
            .replace_all(&text, "$1");
        let text = Regex::new(r"\[([^\]]*)\]\[crate::[^\]]*\]")
            .unwrap()
            .replace_all(&text, "$1");
        let text = text
            .replace("`crate::Capability::", "`Capability::")
            .replace("`Capability::", "`opendal::Capability::")
            .replace("`crate::ErrorKind::", "`")
            .replace("`ErrorKind::", "`");
        paragraphs(text.lines())
    }

    /// A rendered comment line as core wrote it: outside code spans, Doxygen
    /// escapes are undone and the empty HTML comment after a trailing
    /// backslash is dropped.
    fn doxygen_plain(line: &str) -> String {
        line.replace("<!---->", "")
            .split('`')
            .enumerate()
            .map(|(i, part)| match i % 2 {
                0 => part
                    .replace(r"\\", "\0")
                    .replace(r"\@", "@")
                    .replace('\0', r"\"),
                _ => part.to_string(),
            })
            .collect::<Vec<_>>()
            .join("`")
    }

    /// The doc comment of member `name` inside `struct struct_name { ... };`
    /// in `header`, as core wrote it.
    fn member_comment(header: &str, struct_name: &str, name: &str) -> Vec<String> {
        let start = header
            .find(&format!("\nstruct {struct_name} {{\n"))
            .unwrap_or_else(|| panic!("header lacks `struct {struct_name}`"));
        let body = &header[start + 1..];
        let lines: Vec<&str> = body[..body.find("\n};\n").unwrap()].lines().collect();
        let decl = lines
            .iter()
            .position(|line| {
                !line.starts_with("  ///")
                    && (line.ends_with(&format!(" {name};"))
                        || line.ends_with(&format!(" {name}{{false}};")))
            })
            .unwrap_or_else(|| panic!("`{struct_name}` lacks `{name}`"));
        let mut comment: Vec<String> = lines[..decl]
            .iter()
            .rev()
            .map_while(|line| line.strip_prefix("  ///"))
            .map(doxygen_plain)
            .collect();
        comment.reverse();
        comment
    }

    /// The `///` doc between the `@brief` block of `struct_name` and its
    /// declaration in `header`, as core wrote it.
    fn struct_comment(header: &str, struct_name: &str) -> Vec<String> {
        let start = header
            .find(&format!(" * @struct {struct_name}\n"))
            .unwrap_or_else(|| panic!("header lacks `@struct {struct_name}`"));
        let block = &header[start..];
        let block = &block[block.find(" */\n").unwrap() + 4..];
        block[..block.find(&format!("struct {struct_name} {{\n")).unwrap()]
            .lines()
            .map(|line| doxygen_plain(line.strip_prefix("///").expect("struct doc line")))
            .collect()
    }

    /// C++-specific paragraphs, in core's doc syntax, that must open the doc
    /// of each listed struct.
    const CPP_NOTES: &[(&str, &str)] = &[(
        "DeleteOptions",
        "C++ exposes only `version` and `recursive`. Neither is a condition, so the
conditions below cannot be set from C++ yet. Setting `version` fails with
[`ErrorKind::Unsupported`] when the operator's
[`Capability::delete_with_version`] is false, even if the path is missing.",
    )];

    #[test]
    fn test_rendered_options_header_documents_members_with_core_docs() {
        let header = rendered_options("bindings/cpp/include/options.hpp");
        let parsed = parsed_options();
        let kind = Regex::new(r"ErrorKind::(\w+)").unwrap();
        for spec in OPTIONS {
            let core = parsed.iter().find(|s| s.name == spec.name).unwrap();
            let mut docs = Vec::new();
            for (name, _) in spec.fields {
                let core_doc = &core.fields.iter().find(|f| f.name == *name).unwrap().doc;
                let expected = expected_paragraphs(core_doc);
                assert!(
                    !expected.is_empty(),
                    "core `{}::{name}` has no doc",
                    spec.name
                );
                let comment = member_comment(&header, spec.name, name);
                assert_eq!(
                    paragraphs(comment.iter().map(String::as_str)),
                    expected,
                    "doc of `{}::{name}`",
                    spec.name
                );
                docs.push(core_doc.join(" "));
            }

            // The C++ note, then core's struct doc after its summary, which
            // the released `@brief` replaces, then how C++ callers see the
            // first error kind that these docs name.
            let note: Vec<String> = CPP_NOTES
                .iter()
                .filter(|(name, _)| *name == spec.name)
                .flat_map(|(_, note)| note.lines().map(String::from))
                .collect();
            let details: Vec<String> = core
                .doc
                .iter()
                .skip_while(|line| !line.trim().is_empty())
                .cloned()
                .collect();
            let mut expected = expected_paragraphs(&note);
            expected.extend(expected_paragraphs(&details));
            docs.insert(0, details.join(" "));
            docs.insert(0, note.join(" "));
            if let Some(first) = kind.captures(&docs.join(" ")) {
                expected.push(format!(
                    "When the operation fails with an error kind that these docs name, such as \
                     `{}`, it throws a `std::exception` whose `what()` starts with that kind.",
                    &first[1]
                ));
            }
            assert!(!expected.is_empty(), "`{}` has no struct doc", spec.name);
            assert_eq!(
                paragraphs(
                    struct_comment(&header, spec.name)
                        .iter()
                        .map(String::as_str)
                ),
                expected,
                "doc of `{}`",
                spec.name
            );
        }
        // C++ cannot set a delete condition, so the example is the error that
        // `version` raises.
        assert_eq!(
            paragraphs(
                struct_comment(&header, "DeleteOptions")
                    .iter()
                    .map(String::as_str)
            )
            .last()
            .map(String::as_str),
            Some(
                "When the operation fails with an error kind that these docs name, such as \
                 `Unsupported`, it throws a `std::exception` whose `what()` starts with that kind."
            )
        );
        for rust in ["[`", "](", "crate::", "ErrorKind::", "`Capability::"] {
            assert!(!header.contains(rust), "header contains `{rust}`");
        }

        // Each referenced capability is a member of the generated C++ class.
        let capability_header = rendered("bindings/cpp/include/capability.hpp");
        for reference in header.split("`opendal::Capability::").skip(1) {
            let member = &reference[..reference.find('`').unwrap()];
            assert!(
                capability_header.contains(&format!("  bool {member}{{false}};\n")),
                "capability.hpp lacks `{member}`"
            );
        }
    }

    #[test]
    fn test_cpp_names_parse_error_kinds_as_messages_name_them() {
        let names = core_names();
        for kind in ["NotFound", "ConditionNotMatch", "Unsupported"] {
            assert_eq!(names.error_kinds.get(kind).map(String::as_str), Some(kind));
        }
    }

    #[test]
    fn test_option_doc_lines_render_rustdoc_links_as_code() {
        let doc = [
            "Requires [`Capability::list_with_limit`](crate::Capability::list_with_limit).",
            "",
            "Rely on [`crate::layers::SimulateLayer`] and [`Self::recursive`].",
            "A [plain](https://opendal.apache.org) link and `code` stay.",
        ]
        .map(String::from);
        assert_eq!(
            option_doc_lines(&doc, HPP_DOC_PREFIX, &core_names()),
            [
                "Requires `opendal::Capability::list_with_limit`.",
                "",
                "Rely on `crate::layers::SimulateLayer` and `Self::recursive`. A",
                "[plain](https://opendal.apache.org) link and `code` stay.",
            ]
        );
    }

    #[test]
    fn test_option_doc_lines_use_cpp_names() {
        let doc = [
            "- Pagination: `limit`, `start_after`.",
            "",
            "Requires [`Capability::list_with_start_after`](crate::Capability::list_with_start_after).",
            "",
            "Requires [`crate::Capability::list_with_versions`] and `Capability::delete`.",
            "",
            "Fails with [`crate::ErrorKind::Unsupported`] or `ErrorKind::ConditionNotMatch`.",
            "A missing file returns [`crate::ErrorKind::NotFound`].",
            "",
            "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `glob`, and prose Capability::list stay.",
        ]
        .map(String::from);
        assert_eq!(
            option_doc_lines(&doc, HPP_DOC_PREFIX, &core_names()),
            [
                "- Pagination: `limit`, `start_after`.",
                "",
                "Requires `opendal::Capability::list_with_start_after`.",
                "",
                "Requires `opendal::Capability::list_with_versions` and",
                "`opendal::Capability::delete_feature`.",
                "",
                "Fails with `Unsupported` or `ConditionNotMatch`. A missing file returns",
                "`NotFound`.",
                "",
                "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `glob`, and",
                "prose Capability::list stay.",
            ]
        );
    }

    #[test]
    fn test_option_doc_lines_escape_for_doxygen() {
        let doc = [
            r#"Match "quoted" text and an @tag in `C:\x` or `a@b` code, keep C:\dir\ paths together."#,
            "",
            r"Ends with C:\",
        ]
        .map(String::from);
        let lines = option_doc_lines(&doc, HPP_DOC_PREFIX, &core_names());
        assert_eq!(
            lines,
            [
                r#"Match "quoted" text and an \@tag in `C:\x` or `a@b` code, keep"#,
                r"C:\\dir\\ paths together.",
                "",
                r"Ends with C:\\<!---->",
            ]
        );
        // A comment line that ends with a backslash would continue onto the
        // next source line.
        assert!(lines.iter().all(|line| !line.ends_with('\\')));
    }

    #[test]
    fn test_struct_doc_lines_render_core_details() {
        let names = core_names();
        let doc = [
            "Summary that the `@brief` replaces.",
            "",
            "# Groups",
            "- Pagination: `limit`, `start_after`.",
            "- Versioning: `versions`,",
            "  `deleted`.",
            "",
            "A missing file returns [`crate::ErrorKind::NotFound`]. See the",
            "[specification][crate::docs::specs::conditional_operations] for more.",
        ]
        .map(String::from);
        let member: &[String] = &["Fails with `ErrorKind::Unsupported`.".to_string()];
        assert_eq!(
            struct_doc_lines(&[], &doc, &[member], &names),
            [
                "# Groups",
                "- Pagination: `limit`, `start_after`.",
                "- Versioning: `versions`, `deleted`.",
                "",
                "A missing file returns `NotFound`. See the specification for more.",
                "",
                "When the operation fails with an error kind that these docs name, such as",
                "`NotFound`, it throws a `std::exception` whose `what()` starts with that",
                "kind.",
            ]
        );

        // A member doc gives the example when the struct doc names no kind,
        // and without any kind there is no note.
        let summary_only = ["Summary only.".to_string()];
        assert_eq!(
            struct_doc_lines(&[], &summary_only, &[&[], member], &names),
            [
                "When the operation fails with an error kind that these docs name, such as",
                "`Unsupported`, it throws a `std::exception` whose `what()` starts with that",
                "kind.",
            ]
        );
        assert!(struct_doc_lines(&[], &summary_only, &[&[]], &names).is_empty());

        // A C++ note opens the doc, rendered like core's text, and the first
        // kind it names becomes the example.
        let note = [
            "C++ exposes only `limit`. Setting it fails with",
            "[`ErrorKind::Unsupported`] without [`Capability::list_with_limit`].",
        ];
        assert_eq!(
            struct_doc_lines(&note, &doc, &[member], &names),
            [
                "C++ exposes only `limit`. Setting it fails with `Unsupported` without",
                "`opendal::Capability::list_with_limit`.",
                "",
                "# Groups",
                "- Pagination: `limit`, `start_after`.",
                "- Versioning: `versions`, `deleted`.",
                "",
                "A missing file returns `NotFound`. See the specification for more.",
                "",
                "When the operation fails with an error kind that these docs name, such as",
                "`Unsupported`, it throws a `std::exception` whose `what()` starts with that",
                "kind.",
            ]
        );
        assert_eq!(
            struct_doc_lines(&note, &summary_only, &[&[]], &names),
            [
                "C++ exposes only `limit`. Setting it fails with `Unsupported` without",
                "`opendal::Capability::list_with_limit`.",
                "",
                "When the operation fails with an error kind that these docs name, such as",
                "`Unsupported`, it throws a `std::exception` whose `what()` starts with that",
                "kind.",
            ]
        );
    }

    #[test]
    fn test_wrap_doc_keeps_backslash_with_next_word() {
        assert_eq!(
            wrap_doc(r"aaa b\ ccc ddd", "// ", 10),
            ["aaa", r"b\ ccc", "ddd"]
        );
        assert_eq!(wrap_doc(r"aaa b\\ c", "// ", 10), ["aaa", r"b\\ c"]);
    }

    #[test]
    fn test_new_core_field_stays_unexposed() {
        let mut parsed = parsed_options();
        let before = options_models(&parsed, OPTIONS, &core_names()).unwrap();
        let list = parsed.iter_mut().find(|s| s.name == "ListOptions").unwrap();
        list.fields.insert(
            1,
            core_options::OptionField {
                name: "new_mid".to_string(),
                kind: OptionKind::OptionString,
                doc: Vec::new(),
            },
        );

        let after = options_models(&parsed, OPTIONS, &core_names()).unwrap();

        assert_eq!(before[0].members, after[0].members);
        assert_eq!(after[0].unexposed[0], "new_mid");
        assert_eq!(after[0].unexposed[1..], before[0].unexposed[..]);
        assert!(after[0].fills_defaults);
    }

    #[test]
    fn test_only_stat_options_convert_with_try_from() {
        let models = options_models(&parsed_options(), OPTIONS, &core_names()).unwrap();
        let fallible: Vec<(&str, bool)> = models.iter().map(|m| (m.name, m.fallible)).collect();
        assert_eq!(
            fallible,
            [
                ("ListOptions", false),
                ("StatOptions", true),
                ("DeleteOptions", false)
            ]
        );

        let rust = rendered_options("bindings/cpp/src/options.rs");
        assert!(
            rust.contains("impl From<ffi::FfiListOptions> for opendal::options::ListOptions {")
        );
        assert!(
            rust.contains("impl From<ffi::FfiDeleteOptions> for opendal::options::DeleteOptions {")
        );
        assert!(rust.contains(
            "impl TryFrom<ffi::FfiStatOptions> for opendal::options::StatOptions {\n    type Error = opendal::Error;\n"
        ));
        assert!(rust.contains(
            "            if_modified_since: optional_timestamp(opts.if_modified_since)?,\n"
        ));
    }

    #[test]
    fn test_options_models_reject_incompatible_specs() {
        use OptionKind::*;

        let parsed = parsed_options();
        let error = |name: &'static str, fields: &'static [(&'static str, OptionKind)]| {
            let spec = OptionsSpec {
                name,
                brief: "",
                fields,
                cpp_doc: &[],
            };
            options_models(&parsed, &[spec], &core_names())
                .unwrap_err()
                .to_string()
        };

        assert_eq!(
            error("MissingOptions", &[]),
            "OPTIONS struct `MissingOptions` is missing from core"
        );
        assert_eq!(
            error("ListOptions", &[("missing", OptionString)]),
            "OPTIONS member `ListOptions::missing` is missing from core"
        );
        assert_eq!(
            error(
                "ListOptions",
                &[("limit", OptionUsize), ("limit", OptionUsize)]
            ),
            "OPTIONS lists `ListOptions::limit` twice"
        );
        assert_eq!(
            error("ListOptions", &[("limit", OptionU64)]),
            "core `ListOptions::limit` has kind OptionUsize, but OPTIONS lists OptionU64"
        );
        // Core changing a listed field to another kind the bridge carries must
        // fail too, instead of silently changing the public member type.
        for (options, field, kind, expected) in [
            (
                "ListOptions",
                "start_after",
                Bool,
                "core `ListOptions::start_after` has kind Bool, but OPTIONS lists OptionString",
            ),
            (
                "StatOptions",
                "if_modified_since",
                OptionString,
                "core `StatOptions::if_modified_since` has kind OptionString, but OPTIONS lists OptionTimestamp",
            ),
            (
                "DeleteOptions",
                "recursive",
                OptionString,
                "core `DeleteOptions::recursive` has kind OptionString, but OPTIONS lists Bool",
            ),
            (
                "DeleteOptions",
                "version",
                Bool,
                "core `DeleteOptions::version` has kind Bool, but OPTIONS lists OptionString",
            ),
        ] {
            let mut changed = parsed.clone();
            changed
                .iter_mut()
                .find(|s| s.name == options)
                .unwrap()
                .fields
                .iter_mut()
                .find(|f| f.name == field)
                .unwrap()
                .kind = kind;
            assert_eq!(
                options_models(&changed, OPTIONS, &core_names())
                    .unwrap_err()
                    .to_string(),
                expected
            );
        }
        let mut without_recursive = parsed.clone();
        without_recursive
            .iter_mut()
            .find(|s| s.name == "DeleteOptions")
            .unwrap()
            .fields
            .retain(|f| f.name != "recursive");
        assert_eq!(
            options_models(&without_recursive, OPTIONS, &core_names())
                .unwrap_err()
                .to_string(),
            "OPTIONS member `DeleteOptions::recursive` is missing from core"
        );
        assert_eq!(
            error("ReadOptions", &[("range", BytesRange)]),
            "the C++ bridge cannot carry `ReadOptions::range` of kind BytesRange yet"
        );
        // A C++ note that no longer names every exposed member is stale.
        let stale = OptionsSpec {
            name: "DeleteOptions",
            brief: "",
            fields: &[("version", OptionString), ("recursive", Bool)],
            cpp_doc: &["C++ exposes only `version`; `recursively` is not a member."],
        };
        assert_eq!(
            options_models(&parsed, &[stale], &core_names())
                .unwrap_err()
                .to_string(),
            "the C++ doc of `DeleteOptions` does not name its member `recursive`"
        );
    }

    #[test]
    fn test_accessor_lines_match_clang_format() {
        // Layouts that clang-format 18 and 23 produce with bindings/cpp's
        // Google style.
        assert_eq!(
            accessor_lines("EntryMode", "Mode", "type"),
            ["  EntryMode Mode() const { return type; }"]
        );
        assert_eq!(
            accessor_lines(
                "const std::optional<std::string>&",
                "ContentDisposition",
                "content_disposition"
            ),
            [
                "  const std::optional<std::string>& ContentDisposition() const {",
                "    return content_disposition;",
                "  }",
            ]
        );
        assert_eq!(
            accessor_lines(
                "const std::optional<std::chrono::system_clock::time_point>&",
                "LastModified",
                "last_modified"
            ),
            [
                "  const std::optional<std::chrono::system_clock::time_point>& LastModified()",
                "      const {",
                "    return last_modified;",
                "  }",
            ]
        );
        assert_eq!(
            accessor_lines(
                "const std::optional<std::unordered_map<std::string, std::string>>&",
                "UserMetadata",
                "user_metadata"
            ),
            [
                "  const std::optional<std::unordered_map<std::string, std::string>>&",
                "  UserMetadata() const {",
                "    return user_metadata;",
                "  }",
            ]
        );
    }
}
