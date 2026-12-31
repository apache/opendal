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

use crate::generate::parser::{Config, ConfigType, Services, sorted_services};
use anyhow::{Result, bail};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use regex::{Captures, Regex};
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use super::capability;
use super::checksum::{self, WriteChecksumForm};
use super::core_options::{self, OptionKind, OptionsStruct};
use super::metadata::{self, MetadataKind};
use super::rustdoc::{
    ServiceDocTarget, error_kind_variants, resolve_service_code_span, rewrite_service_doc,
};

/// Fields present in the legacy 46-parameter public `Capability` constructor.
const LEGACY_46_CAPABILITY_FIELDS: &[&str] = &[
    "stat",
    "stat_with_if_match",
    "stat_with_if_none_match",
    "stat_with_if_version_match",
    "stat_with_if_version_not_match",
    "stat_with_if_modified_since",
    "stat_with_if_unmodified_since",
    "stat_with_version",
    "read",
    "read_with_if_match",
    "read_with_if_none_match",
    "read_with_override_cache_control",
    "read_with_override_content_disposition",
    "read_with_override_content_type",
    "write",
    "write_can_multi",
    "write_can_append",
    "write_with_content_type",
    "write_with_content_disposition",
    "write_with_cache_control",
    "write_with_if_match",
    "write_with_if_none_match",
    "write_with_if_not_exists",
    "write_with_user_metadata",
    "write_multi_max_size",
    "write_multi_min_size",
    "create_dir",
    "delete",
    "copy",
    "rename",
    "list",
    "list_with_limit",
    "list_with_start_after",
    "list_with_recursive",
    "list_with_versions",
    "list_with_deleted",
    "presign",
    "presign_read",
    "presign_stat",
    "presign_write",
    "shared",
    "read_with_version",
    "read_with_if_version_match",
    "read_with_if_version_not_match",
    "read_with_if_modified_since",
    "read_with_if_unmodified_since",
];

/// Order and types of the fields in the existing Java Metadata constructors.
const LEGACY_10_METADATA_FIELDS: &[(&str, MetadataKind)] = &[
    ("mode", MetadataKind::Mode),
    ("content_length", MetadataKind::U64),
    ("content_disposition", MetadataKind::OptionStr),
    ("content_md5", MetadataKind::OptionStr),
    ("content_type", MetadataKind::OptionStr),
    ("cache_control", MetadataKind::OptionStr),
    ("etag", MetadataKind::OptionStr),
    ("last_modified", MetadataKind::OptionTimestamp),
    ("version", MetadataKind::OptionStr),
    ("user_metadata", MetadataKind::OptionUserMetadata),
];

/// Render model handed to the Java capability templates.
#[derive(Serialize)]
struct CapabilityField {
    /// snake_case field name in core `opendal::Capability`.
    name: String,
    /// camelCase field name in Java `org.apache.opendal.Capability`.
    camel: String,
    /// Plain `bool` flag when true, `Option<u64>` limit when false.
    is_bool: bool,
    /// Whether the field is part of the legacy 46-parameter public constructor.
    in_legacy_46: bool,
    /// Single-line Javadoc text from core.
    doc: String,
}

#[derive(Debug, Serialize)]
struct MetadataField {
    #[serde(skip)]
    rust_name: String,
    camel: String,
    doc: String,
    java_type: &'static str,
    constructor_type: &'static str,
    constructor_value: String,
    legacy_expr: String,
    jni_type: &'static str,
    rust_binding: String,
    jni_argument: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JavaOptionKind {
    Bool,
    Usize,
    OptionUsize,
    OptionU64,
    OptionString,
    OptionTimestamp,
    OptionDuration,
    OptionStringMap,
    OptionMetadata,
    BytesRange,
    WriteChecksum,
}

impl JavaOptionKind {
    const fn core_kind(self) -> Option<OptionKind> {
        Some(match self {
            Self::Bool => OptionKind::Bool,
            Self::Usize => OptionKind::Usize,
            Self::OptionUsize => OptionKind::OptionUsize,
            Self::OptionU64 => OptionKind::OptionU64,
            Self::OptionString => OptionKind::OptionString,
            Self::OptionTimestamp => OptionKind::OptionTimestamp,
            Self::OptionDuration => OptionKind::OptionDuration,
            Self::OptionStringMap => OptionKind::OptionStringMap,
            Self::OptionMetadata => OptionKind::OptionMetadata,
            Self::BytesRange => OptionKind::BytesRange,
            Self::WriteChecksum => return None,
        })
    }
}

struct OptionsSpec {
    name: &'static str,
    fields: &'static [(&'static str, JavaOptionKind)],
}

#[derive(Debug)]
struct SelectedOptionField<'a> {
    name: &'a str,
    kind: JavaOptionKind,
    doc: &'a [String],
}

struct WriteChecksumSpec {
    write_names: Vec<(&'static str, &'static str, usize)>,
    algorithm_variant: &'static str,
    algorithm_tag: usize,
    digest_variant: &'static str,
    digest_tag: usize,
    algorithm_list: String,
}

/// Field order and kinds used by the Java constructors and builders.
const JAVA_OPTIONS_FIELDS: &[OptionsSpec] = {
    use JavaOptionKind::*;

    &[
        OptionsSpec {
            name: "ComposeOptions",
            fields: &[
                ("cache_control", OptionString),
                ("content_type", OptionString),
                ("content_disposition", OptionString),
                ("content_encoding", OptionString),
                ("user_metadata", OptionStringMap),
                ("if_match", OptionString),
                ("if_none_match", OptionString),
                ("if_version_match", OptionString),
                ("if_version_not_match", OptionString),
                ("if_not_exists", Bool),
                ("if_not_changed", OptionMetadata),
                ("concurrent", Usize),
            ],
        },
        OptionsSpec {
            name: "ComposeSourceOptions",
            fields: &[
                ("version", OptionString),
                ("if_match", OptionString),
                ("if_not_changed", OptionMetadata),
            ],
        },
        OptionsSpec {
            name: "CopyOptions",
            fields: &[
                ("if_not_exists", Bool),
                ("if_match", OptionString),
                ("if_none_match", OptionString),
                ("if_version_match", OptionString),
                ("if_version_not_match", OptionString),
                ("if_not_changed", OptionMetadata),
                ("source_version", OptionString),
                ("replace_metadata", Bool),
                ("user_metadata", OptionStringMap),
                ("content_type", OptionString),
                ("content_language", OptionString),
                ("content_disposition", OptionString),
                ("content_encoding", OptionString),
                ("cache_control", OptionString),
                ("source_content_length_hint", OptionU64),
                ("concurrent", Usize),
                ("chunk", OptionUsize),
            ],
        },
        OptionsSpec {
            name: "DeleteOptions",
            fields: &[
                ("version", OptionString),
                ("recursive", Bool),
                ("if_match", OptionString),
                ("if_none_match", OptionString),
                ("if_version_match", OptionString),
                ("if_version_not_match", OptionString),
                ("if_not_changed", OptionMetadata),
            ],
        },
        OptionsSpec {
            name: "ListOptions",
            fields: &[
                ("recursive", Bool),
                ("limit", OptionUsize),
                ("start_after", OptionString),
                ("versions", Bool),
                ("deleted", Bool),
                ("glob", OptionString),
            ],
        },
        OptionsSpec {
            name: "ReadOptions",
            fields: &[
                ("range", BytesRange),
                ("version", OptionString),
                ("if_match", OptionString),
                ("if_none_match", OptionString),
                ("if_version_match", OptionString),
                ("if_version_not_match", OptionString),
                ("if_modified_since", OptionTimestamp),
                ("if_unmodified_since", OptionTimestamp),
                ("concurrent", Usize),
                ("chunk", OptionUsize),
                ("content_length_hint", OptionU64),
                ("override_content_type", OptionString),
                ("override_cache_control", OptionString),
                ("override_content_disposition", OptionString),
                ("limit", OptionU64),
            ],
        },
        OptionsSpec {
            name: "ReaderOptions",
            fields: &[
                ("version", OptionString),
                ("if_match", OptionString),
                ("if_none_match", OptionString),
                ("if_version_match", OptionString),
                ("if_version_not_match", OptionString),
                ("if_modified_since", OptionTimestamp),
                ("if_unmodified_since", OptionTimestamp),
                ("concurrent", Usize),
                ("chunk", OptionUsize),
                ("prefetch", Usize),
                ("content_length_hint", OptionU64),
            ],
        },
        OptionsSpec {
            name: "RenameOptions",
            fields: &[("if_not_exists", Bool)],
        },
        OptionsSpec {
            name: "StatOptions",
            fields: &[
                ("if_match", OptionString),
                ("if_none_match", OptionString),
                ("if_version_match", OptionString),
                ("if_version_not_match", OptionString),
                ("if_modified_since", OptionTimestamp),
                ("if_unmodified_since", OptionTimestamp),
                ("version", OptionString),
                ("override_content_type", OptionString),
                ("override_cache_control", OptionString),
                ("override_content_disposition", OptionString),
                ("checksum", Bool),
            ],
        },
        OptionsSpec {
            name: "RestoreOptions",
            fields: &[("version", OptionString), ("if_not_exists", Bool)],
        },
        OptionsSpec {
            name: "WriteOptions",
            fields: &[
                ("content_type", OptionString),
                ("content_disposition", OptionString),
                ("cache_control", OptionString),
                ("content_encoding", OptionString),
                ("if_match", OptionString),
                ("if_none_match", OptionString),
                ("user_metadata", OptionStringMap),
                ("append", Bool),
                ("if_not_exists", Bool),
                ("concurrent", Usize),
                ("chunk", OptionUsize),
                ("content_language", OptionString),
                ("expires", OptionDuration),
                ("if_version_match", OptionString),
                ("if_version_not_match", OptionString),
                ("if_not_changed", OptionMetadata),
                ("checksum", WriteChecksum),
            ],
        },
    ]
};

#[derive(Serialize)]
struct OptionsClass<'a> {
    name: &'a str,
    summary: String,
    details: Vec<String>,
    imports: BTreeSet<&'static str>,
    properties: Vec<OptionProperty>,
    rs_name: String,
    rs_fields: Vec<OptionRsField<'a>>,
}

#[derive(Serialize)]
struct OptionRsField<'a> {
    name: &'a str,
    expr: String,
}

#[derive(Serialize)]
struct OptionProperty {
    camel: String,
    java_type: &'static str,
    default_value: Option<&'static str>,
    summary: String,
    details: Vec<String>,
    see_also: Vec<String>,
}

fn enabled_service(srv: &str) -> bool {
    match srv {
        // not enabled in bindings/java/Cargo.toml
        "foundationdb" | "ftp" | "git" | "hdfs" | "hf3fs" | "rocksdb" => false,
        _ => true,
    }
}

pub fn generate(
    out: &mut crate::generate::Output,
    workspace_dir: PathBuf,
    services: Services,
) -> Result<()> {
    generate_service_config(out, &workspace_dir, services)?;
    generate_capability(out, &workspace_dir)?;
    let metadata_fields = generate_metadata(out, &workspace_dir)?;
    generate_write_checksum(out, &workspace_dir)?;
    generate_options(out, &workspace_dir, &metadata_fields)
}

fn generate_service_config(
    out: &mut crate::generate::Output,
    workspace_dir: &Path,
    services: Services,
) -> Result<()> {
    let error_kinds = error_kind_variants(&workspace_dir.join("rust/core/src/types/error.rs"))?;
    let srvs = sorted_services(services, enabled_service);
    let mut env = Environment::new();
    env.add_template_owned("java", include_str!("java.j2").replace("\r\n", "\n"))?;
    env.add_function("make_field", move |field: Serde<Config>| {
        make_field(field, &error_kinds)
    });
    env.add_function("make_populate_map", make_populate_map);
    env.add_filter("case_java_class_name", case_java_class_name);
    let tmpl = env.get_template("java")?;

    let output =
        workspace_dir.join("bindings/java/src/main/java/org/apache/opendal/ServiceConfig.java");
    let rendered = tmpl.render(context! { srvs => Serde(&srvs) })?;
    out.write(output, format!("{rendered}\n"))?;
    Ok(())
}

fn generate_capability(out: &mut crate::generate::Output, workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("rust/core/src/types/capability.rs");
    let manifest = capability::parse_manifest(&source)?;
    let java_field = |field: capability::ManifestEntry| CapabilityField {
        camel: case_java_field_name(&field.name),
        in_legacy_46: LEGACY_46_CAPABILITY_FIELDS.contains(&field.name.as_str()),
        name: field.name,
        is_bool: !matches!(field.kind, capability::ManifestKind::Limit { .. }),
        doc: field.doc,
    };
    let fields: Vec<_> = manifest.fields.into_iter().map(java_field).collect();
    let hints: Vec<_> = manifest.hints.into_iter().map(java_field).collect();
    let hints_jni_sig = "Z".repeat(hints.len());
    let jni_sig: String = fields
        .iter()
        .map(|f| if f.is_bool { 'Z' } else { 'J' })
        .collect();

    let mut env = Environment::new();
    env.add_template_owned(
        "capability_java",
        include_str!("java/capability_java.j2").replace("\r\n", "\n"),
    )?;
    env.add_template_owned(
        "capability_rs",
        include_str!("java/capability_rs.j2").replace("\r\n", "\n"),
    )?;
    env.add_template_owned(
        "hints_java",
        include_str!("java/hints_java.j2").replace("\r\n", "\n"),
    )?;

    let outputs = [
        (
            "capability_java",
            "bindings/java/src/main/java/org/apache/opendal/Capability.java",
        ),
        ("capability_rs", "bindings/java/src/capability.rs"),
        (
            "hints_java",
            "bindings/java/src/main/java/org/apache/opendal/Hints.java",
        ),
    ];
    for (template, relative) in outputs {
        let tmpl = env.get_template(template)?;
        let rendered = tmpl.render(context! {
            fields => Serde(&fields), jni_sig => &jni_sig,
            hints => Serde(&hints), hints_jni_sig => &hints_jni_sig,
        })?;
        out.write(workspace_dir.join(relative), format!("{rendered}\n"))?;
    }

    Ok(())
}

fn build_metadata_fields(parsed: Vec<metadata::MetadataAccessor>) -> Result<Vec<MetadataField>> {
    let mut names = BTreeSet::new();
    for field in &parsed {
        if !names.insert(field.name.as_str()) {
            bail!(
                "core Metadata contains duplicate Java field `{}`",
                field.name
            );
        }
    }
    for &(name, _) in LEGACY_10_METADATA_FIELDS {
        if !names.contains(name) {
            bail!("core Metadata is missing Java field `{name}`");
        }
    }

    parsed
        .into_iter()
        .map(|accessor| {
            if accessor.name == "checksum" {
                if accessor.output != syn::parse_quote!(-> Option<Checksum>) {
                    bail!("Java requires Metadata::checksum to return Option<Checksum>");
                }
                return Ok(MetadataField {
                    rust_name: accessor.name,
                    camel: "checksum".to_owned(),
                    doc: "Full-file checksum reported by the service, or {@code null} if unavailable."
                        .to_owned(),
                    java_type: "Checksum",
                    constructor_type: "Checksum",
                    constructor_value: "checksum".to_owned(),
                    legacy_expr: "null".to_owned(),
                    jni_type: "Lorg/apache/opendal/Metadata$Checksum;",
                    rust_binding: "let checksum = make_checksum(env, metadata.checksum())?;"
                        .to_owned(),
                    jni_argument: "JValue::Object(&checksum)".to_owned(),
                });
            }
            let field = accessor.into_field()?;
            let name = field.name.as_str();
            let accessor = format!("metadata.{name}()");
            let (java_type, jni_type, rust_binding, jni_argument, default_expr) = match field.kind {
                MetadataKind::Mode => (
                    "@NonNull EntryMode",
                    "I",
                    format!("let {name} = convert::entry_mode_to_jint({accessor});"),
                    format!("JValue::Int({name})"),
                    "EntryMode.UNKNOWN",
                ),
                MetadataKind::Bool => (
                    "boolean",
                    "Z",
                    format!("let {name} = {accessor};"),
                    format!("JValue::Bool({name})"),
                    "false",
                ),
                MetadataKind::U64 => (
                    "long",
                    "J",
                    format!("let {name} = {accessor} as jlong;"),
                    format!("JValue::Long({name})"),
                    "0L",
                ),
                MetadataKind::OptionBool => (
                    "Boolean",
                    "Ljava/lang/Boolean;",
                    format!("let {name} = convert::option_bool_to_jboolean_object(env, {accessor})?;"),
                    format!("JValue::Object(&{name})"),
                    "null",
                ),
                MetadataKind::OptionStr => (
                    "String",
                    "Ljava/lang/String;",
                    format!("let {name} = convert::string_to_jstring(env, {accessor})?;"),
                    format!("JValue::Object(&{name})"),
                    "null",
                ),
                MetadataKind::OptionTimestamp => (
                    "Instant",
                    "Ljava/time/Instant;",
                    format!("let {name} = convert::timestamp_to_jinstant(env, {accessor})?;"),
                    format!("JValue::Object(&{name})"),
                    "null",
                ),
                MetadataKind::OptionUserMetadata => (
                    "Map<String, String>",
                    "Ljava/util/Map;",
                    format!(
                        "let {name} =\n        convert::hashmap_to_jmap(env, {accessor}.into_iter().flatten())?;"
                    ),
                    format!("JValue::Object(&{name})"),
                    "Collections.emptyMap()",
                ),
            };
            let camel = match name {
                "is_current" => "current".to_owned(),
                "is_deleted" => "deleted".to_owned(),
                _ => case_java_field_name(name),
            };
            let (constructor_type, constructor_value) = if field.kind == MetadataKind::Mode {
                ("int", format!("EntryMode.of({camel})"))
            } else {
                (java_type, camel.clone())
            };
            let legacy = LEGACY_10_METADATA_FIELDS.iter().find(|&&(key, _)| key == name);
            let legacy_expr = if let Some(&(_, expected)) = legacy {
                let kind = field.kind;
                if kind != expected {
                    bail!("core Metadata field `{name}` has kind {kind:?}; Java requires {expected:?}");
                }
                constructor_value.clone()
            } else {
                default_expr.to_owned()
            };
            let doc = match name {
                "is_current" => "Return whether this metadata describes the current object version. \
                    Returns {@code null} when the service did not report whether the version is current."
                    .to_owned(),
                "user_metadata" => "User-defined metadata of this entry. Empty when the service returns no user metadata."
                    .to_owned(),
                _ => {
                    let doc = markdown::to_html(&field.doc);
                    doc.strip_prefix("<p>")
                        .and_then(|doc| doc.strip_suffix("</p>"))
                        .unwrap_or(&doc)
                        .to_owned()
                }
            };

            Ok(MetadataField {
                rust_name: field.name,
                camel,
                doc,
                java_type,
                constructor_type,
                constructor_value,
                legacy_expr,
                jni_type,
                rust_binding,
                jni_argument,
            })
        })
        .collect()
}

fn generate_metadata(
    out: &mut crate::generate::Output,
    workspace_dir: &Path,
) -> Result<Vec<MetadataField>> {
    let source = workspace_dir.join("rust/core/src/types/metadata.rs");
    let fields = build_metadata_fields(metadata::parse_accessors(&source)?)?;
    checksum::check_checksum_variants(&fs::read_to_string(
        workspace_dir.join("rust/core/src/types/checksum.rs"),
    )?)?;

    let mut env = Environment::new();
    env.add_template_owned(
        "metadata_java",
        include_str!("java/metadata_java.j2").replace("\r\n", "\n"),
    )?;
    env.add_template_owned(
        "metadata_rs",
        include_str!("java/metadata_rs.j2").replace("\r\n", "\n"),
    )?;

    let outputs = [
        (
            "metadata_java",
            "bindings/java/src/main/java/org/apache/opendal/Metadata.java",
        ),
        ("metadata_rs", "bindings/java/src/metadata.rs"),
    ];
    for (template, relative) in outputs {
        let tmpl = env.get_template(template)?;
        let rendered = tmpl.render(context! {
            fields => Serde(&fields),
            algorithms => Serde(checksum::CHECKSUM_ALGORITHMS),
        })?;
        out.write(workspace_dir.join(relative), format!("{rendered}\n"))?;
    }

    Ok(fields)
}

fn write_checksum_variant<'a>(
    table: &[(&'a str, WriteChecksumForm)],
    wanted: WriteChecksumForm,
) -> Result<&'a str> {
    let variants: Vec<&str> = table
        .iter()
        .filter(|&&(_, form)| form == wanted)
        .map(|&(variant, _)| variant)
        .collect();
    match variants[..] {
        [variant] => Ok(variant),
        _ => bail!("Java needs one `WriteChecksum` variant of form {wanted:?}, not {variants:?}"),
    }
}

fn write_checksum_spec() -> Result<WriteChecksumSpec> {
    let write_names: Vec<(&'static str, &'static str, usize)> = checksum::WRITE_CHECKSUMS
        .iter()
        .filter_map(|&(variant, form)| match form {
            WriteChecksumForm::Name(name) => Some((name, variant)),
            _ => None,
        })
        .enumerate()
        .map(|(tag, (name, variant))| (name, variant, tag))
        .collect();
    let algorithm_tag = write_names.len();
    let digest_tag = algorithm_tag + 1;
    let algorithm_variant =
        write_checksum_variant(checksum::WRITE_CHECKSUMS, WriteChecksumForm::Algorithm)?;
    let digest_variant =
        write_checksum_variant(checksum::WRITE_CHECKSUMS, WriteChecksumForm::Digest)?;
    let algorithm_list = checksum::CHECKSUM_ALGORITHMS
        .iter()
        .map(|&(name, _)| name)
        .collect::<Vec<_>>()
        .join(", ");
    Ok(WriteChecksumSpec {
        write_names,
        algorithm_variant,
        algorithm_tag,
        digest_variant,
        digest_tag,
        algorithm_list,
    })
}

fn generate_write_checksum(out: &mut crate::generate::Output, workspace_dir: &Path) -> Result<()> {
    checksum::check_checksum_variants(&fs::read_to_string(
        workspace_dir.join("rust/core/src/types/checksum.rs"),
    )?)?;
    let spec = write_checksum_spec()?;
    let env = Environment::new();
    let rendered = env.render_str(
        &include_str!("java/write_checksum_java.j2").replace("\r\n", "\n"),
        context! {
            algorithms => Serde(checksum::CHECKSUM_ALGORITHMS),
            write_names => Serde(&spec.write_names),
            algorithm_tag => spec.algorithm_tag,
            digest_tag => spec.digest_tag,
        },
    )?;
    out.write(
        workspace_dir.join("bindings/java/src/main/java/org/apache/opendal/WriteChecksum.java"),
        format!("{rendered}\n"),
    )?;
    Ok(())
}

fn generate_options(
    out: &mut crate::generate::Output,
    workspace_dir: &Path,
    metadata_fields: &[MetadataField],
) -> Result<()> {
    let source = workspace_dir.join("rust/core/src/types/options.rs");
    let parsed = core_options::parse(&source)?;
    let checksum_spec = write_checksum_spec()?;
    let env = Environment::new();
    let template_src = include_str!("java/options_java.j2").replace("\r\n", "\n");
    let template = env.template_from_str(&template_src)?;
    let java_dir = workspace_dir.join("bindings/java/src/main/java/org/apache/opendal");

    let classes = options_classes(&parsed, metadata_fields)?;
    for class in &classes {
        let rendered = template.render(context! { class => Serde(class) })?;
        out.write(
            java_dir.join(format!("{}.java", class.name)),
            format!("{rendered}\n"),
        )?;
    }

    let rendered = env.render_str(
        &include_str!("java/options_rs.j2").replace("\r\n", "\n"),
        context! {
            classes => Serde(&classes),
            algorithms => Serde(checksum::CHECKSUM_ALGORITHMS),
            algorithm_list => &checksum_spec.algorithm_list,
            write_names => Serde(&checksum_spec.write_names),
            algorithm_variant => checksum_spec.algorithm_variant,
            algorithm_tag => checksum_spec.algorithm_tag,
            digest_variant => checksum_spec.digest_variant,
            digest_tag => checksum_spec.digest_tag,
        },
    )?;
    out.write(
        workspace_dir.join("bindings/java/src/options.rs"),
        format!("{rendered}\n"),
    )?;
    Ok(())
}

fn options_classes<'a>(
    parsed: &'a [OptionsStruct],
    metadata_fields: &[MetadataField],
) -> Result<Vec<OptionsClass<'a>>> {
    let mut classes = Vec::new();
    for spec in JAVA_OPTIONS_FIELDS {
        let Some(options) = parsed.iter().find(|options| options.name == spec.name) else {
            bail!("core options are missing Java struct `{}`", spec.name);
        };
        let fields = select_options_fields(options, spec)?;
        classes.push(options_class(options, spec, &fields, metadata_fields));
    }
    Ok(classes)
}

fn select_options_fields<'a>(
    options: &'a OptionsStruct,
    spec: &OptionsSpec,
) -> Result<Vec<SelectedOptionField<'a>>> {
    let mut by_name = HashMap::new();
    for field in &options.fields {
        if by_name.insert(field.name.as_str(), field).is_some() {
            bail!(
                "core {} contains duplicate field `{}`",
                options.name,
                field.name
            );
        }
    }
    let mut unmirrored_by_name = HashMap::new();
    for field in &options.unmirrored {
        if unmirrored_by_name
            .insert(field.name.as_str(), field)
            .is_some()
        {
            bail!(
                "core {} contains duplicate unmirrored field `{}`",
                options.name,
                field.name
            );
        }
    }

    spec.fields
        .iter()
        .map(|&(name, expected)| match expected.core_kind() {
            Some(core_expected) => {
                let Some(&field) = by_name.get(name) else {
                    bail!("core {} is missing Java field `{name}`", options.name);
                };
                if field.kind != core_expected {
                    bail!(
                        "core {} field `{name}` has kind {:?}; Java requires {core_expected:?}",
                        options.name,
                        field.kind
                    );
                }
                Ok(SelectedOptionField {
                    name: field.name.as_str(),
                    kind: expected,
                    doc: field.doc.as_slice(),
                })
            }
            None => {
                let Some(&field) = unmirrored_by_name.get(name) else {
                    bail!(
                        "core {} is missing Java unmirrored field `{name}`",
                        options.name
                    );
                };
                Ok(SelectedOptionField {
                    name: field.name.as_str(),
                    kind: expected,
                    doc: field.doc.as_slice(),
                })
            }
        })
        .collect()
}

const INSTANT_RANGE_JAVADOC: &str = concat!(
    "An {@link Instant} outside the Rust core timestamp range fails with ",
    "{@link OpenDALException.Code#Unexpected}."
);

fn option_class_details(name: &str) -> Vec<String> {
    let mut details = match name {
        "ComposeOptions" => vec![
            "Metadata fields apply only to the destination. Conditions check the destination object and follow the matching {@link WriteOptions} contracts.",
            concat!(
                "All supplied conditions must hold for the composition to proceed. ",
                "Unsupported conditions or {@link #userMetadata} fail with {@link OpenDALException.Code#Unsupported}. ",
                "Services can ignore presentation headers ({@link #cacheControl}, {@link #contentType}, ",
                "{@link #contentDisposition}, and {@link #contentEncoding}) on a best-effort basis. ",
                "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. ",
                "Invalid execution values or {@link #ifNotChanged} without identity fail with ",
                "{@link OpenDALException.Code#ConfigInvalid}."
            ),
        ],
        "ComposeSourceOptions" => vec![
            "These options select or constrain the source object. They do not apply to the destination object.",
            concat!(
                "All supplied conditions must hold for the source object to be composed. ",
                "Unsupported source options fail with {@link OpenDALException.Code#Unsupported}. ",
                "Failed source conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. ",
                "{@link #ifNotChanged} without identity fails with {@link OpenDALException.Code#ConfigInvalid}."
            ),
        ],
        "CopyOptions" => vec![
            concat!(
                "All supplied conditions must hold for the copy to proceed, and each checks the destination file, never the source. ",
                "Unsupported options fail with {@link OpenDALException.Code#Unsupported}. ",
                "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. ",
                "A missing source fails with {@link OpenDALException.Code#NotFound}. ",
                "Invalid execution values, {@link #ifNotChanged} without identity, or metadata fields supplied without ",
                "{@link #replaceMetadata} fail with {@link OpenDALException.Code#ConfigInvalid}."
            ),
            r#"See the <a href="https://opendal.apache.org/docs/specifications/conditional-operations/">conditional operation specification</a> for the complete cross-operation contract."#,
        ],
        "DeleteOptions" => vec![concat!(
            "All supplied conditions must hold for deletion to proceed. ",
            "Unsupported options fail with {@link OpenDALException.Code#Unsupported}. ",
            "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}."
        )],
        "ListOptions" => vec![concat!(
            "Options that require an unsupported service capability fail with ",
            "{@link OpenDALException.Code#Unsupported}. ",
            "When globbing is supported, invalid {@link #glob} patterns fail with ",
            "{@link OpenDALException.Code#ConfigInvalid}. ",
            "{@link #limit} is a pagination hint that services may ignore."
        )],
        "ReadOptions" => vec![
            "Version selection and conditions require service support and apply to every chunk.",
            concat!(
                "All supplied conditions must hold for data to be returned. ",
                "When a direct read or {@link OperatorInputStream} issues a backend read, missing files fail with ",
                "{@link OpenDALException.Code#NotFound} and failed conditions on an existing file fail with ",
                "{@link OpenDALException.Code#ConditionNotMatch}. Unsupported version selection or conditions fail with ",
                "{@link OpenDALException.Code#Unsupported}. ",
                "Presigned read requests validate options and capabilities without executing against storage."
            ),
            concat!(
                "Invalid execution values fail with {@link OpenDALException.Code#ConfigInvalid}. ",
                "Invalid ranges fail with {@link OpenDALException.Code#RangeNotSatisfied}."
            ),
            INSTANT_RANGE_JAVADOC,
        ],
        "ReaderOptions" => vec![
            concat!(
                "All supplied conditions must hold for data to be returned. ",
                "When OpenDAL issues a backend read, missing files fail with ",
                "{@link OpenDALException.Code#NotFound} and failed conditions on an existing file fail with ",
                "{@link OpenDALException.Code#ConditionNotMatch}. Unsupported version selection or conditions fail with ",
                "{@link OpenDALException.Code#Unsupported}."
            ),
            concat!(
                "Depending on the service, errors can surface when creating the reader or while reading. ",
                "Conditions apply to every request, including streams."
            ),
            concat!(
                "Execution options apply independently of each logical range. ",
                "OpenDAL uses {@link #concurrent} and {@link #prefetch} only for chunked reads enabled by ",
                "{@link #chunk}. Invalid execution values fail with ",
                "{@link OpenDALException.Code#ConfigInvalid} when OpenDAL creates the reader."
            ),
            INSTANT_RANGE_JAVADOC,
        ],
        "StatOptions" => vec![
            concat!(
                "All supplied conditions must hold for metadata to be returned. ",
                "For direct stat operations, missing files fail with ",
                "{@link OpenDALException.Code#NotFound} and failed conditions on an existing file fail with ",
                "{@link OpenDALException.Code#ConditionNotMatch}. Unsupported version selection or conditions fail with ",
                "{@link OpenDALException.Code#Unsupported}. ",
                "Presigned stat requests validate options and capabilities without executing against storage."
            ),
            INSTANT_RANGE_JAVADOC,
        ],
        "WriteOptions" => vec![concat!(
            "All supplied conditions must hold for the write to commit. ",
            "Unsupported conditions, {@link #append}, {@link #expires}, {@link #checksum}, or {@link #userMetadata} fail with {@link OpenDALException.Code#Unsupported}. ",
            "Services can ignore presentation headers. ",
            "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. ",
            "Invalid {@link #expires}, {@link #checksum}, or {@link #ifNotChanged} values fail with ",
            "{@link OpenDALException.Code#ConfigInvalid}. ",
            "Presigned write requests validate options and capabilities without executing against storage."
        )],
        _ => Vec::new(),
    };
    details.push("Optional reference fields default to {@code null}.");
    details.into_iter().map(str::to_owned).collect()
}

fn options_class<'a>(
    options: &'a OptionsStruct,
    spec: &OptionsSpec,
    fields: &[SelectedOptionField<'a>],
    metadata_fields: &[MetadataField],
) -> OptionsClass<'a> {
    let mut imports = BTreeSet::new();
    let mut properties = Vec::new();
    for field in fields {
        let name = field.name;
        let (java_type, default_value) = match field.kind {
            JavaOptionKind::Bool => ("boolean", None),
            JavaOptionKind::Usize if name == "prefetch" => ("int", Some("0")),
            JavaOptionKind::Usize => ("int", Some("1")),
            JavaOptionKind::OptionUsize | JavaOptionKind::OptionU64 => ("long", Some("-1L")),
            JavaOptionKind::OptionString => ("String", None),
            JavaOptionKind::OptionTimestamp => {
                imports.insert("java.time.Instant");
                ("Instant", None)
            }
            JavaOptionKind::OptionDuration => {
                imports.insert("java.time.Duration");
                ("Duration", None)
            }
            JavaOptionKind::OptionStringMap => {
                imports.insert("java.util.Map");
                ("Map<String, String>", None)
            }
            JavaOptionKind::OptionMetadata => ("Metadata", None),
            JavaOptionKind::WriteChecksum => ("WriteChecksum", None),
            JavaOptionKind::BytesRange => {
                properties.extend([
                    OptionProperty {
                        camel: "offset".to_owned(),
                        java_type: "long",
                        default_value: None,
                        summary: "Byte offset to start reading from.".to_owned(),
                        details: vec![concat!(
                            "Defaults to {@code 0L}. Negative values fail with ",
                            "{@link OpenDALException.Code#RangeNotSatisfied}."
                        )
                        .to_owned()],
                        see_also: Vec::new(),
                    },
                    OptionProperty {
                        camel: "length".to_owned(),
                        java_type: "long",
                        default_value: Some("-1L"),
                        summary: "Number of bytes to read from {@link #offset}.".to_owned(),
                        details: vec![
                            concat!(
                                "The default of {@code -1L} reads to the end, and {@code 0L} selects an empty range. ",
                                "For direct reads and {@link OperatorInputStream} with {@code length == 0L}, ",
                                "OpenDAL validates options and capabilities, then returns an empty result ",
                                "without accessing storage or evaluating conditions against the file. ",
                                "Presigning a read with this value still goes through request generation."
                            )
                            .to_owned(),
                            concat!(
                                "Values below {@code -1L} or an invalid {@code offset + length} range fail with ",
                                "{@link OpenDALException.Code#RangeNotSatisfied}."
                            )
                            .to_owned(),
                        ],
                        see_also: Vec::new(),
                    },
                ]);
                continue;
            }
        };
        let (summary, details) = option_field_javadoc(spec, field, metadata_fields);
        properties.push(OptionProperty {
            camel: case_java_field_name(name),
            java_type,
            default_value,
            summary,
            details,
            see_also: option_capability_refs(field.doc),
        });
    }

    let mut rs_fields: Vec<OptionRsField<'a>> = options
        .fields
        .iter()
        .map(|field| {
            let expr =
                if let Some(exposed) = fields.iter().find(|exposed| exposed.name == field.name) {
                    option_rs_expr(&options.name, exposed)
                } else {
                    match field.kind {
                        OptionKind::Bool => "false",
                        OptionKind::Usize => "0",
                        OptionKind::BytesRange => "Default::default()",
                        OptionKind::OptionUsize
                        | OptionKind::OptionU64
                        | OptionKind::OptionString
                        | OptionKind::OptionTimestamp
                        | OptionKind::OptionDuration
                        | OptionKind::OptionStringMap
                        | OptionKind::OptionMetadata => "None",
                    }
                    .to_owned()
                };
            OptionRsField {
                name: &field.name,
                expr,
            }
        })
        .collect();
    for field in &options.unmirrored {
        if let Some(exposed) = fields.iter().find(|exposed| exposed.name == field.name) {
            rs_fields.push(OptionRsField {
                name: &field.name,
                expr: option_rs_expr(&options.name, exposed),
            });
        }
    }

    OptionsClass {
        name: &options.name,
        summary: match spec.name {
            "ReadOptions" => "Options for a single read or a compatibility {@link OperatorInputStream}.".to_owned(),
            "ReaderOptions" => "Configures version selection, read conditions, and execution options for an {@link OperatorReader}.".to_owned(),
            _ => option_javadoc(&options.doc, spec, None, metadata_fields),
        },
        details: if matches!(spec.name, "RenameOptions" | "RestoreOptions") {
            options.doc.split(|line| line.is_empty()).skip(1)
                .filter(|paragraph| !paragraph.is_empty())
                .map(|paragraph| option_javadoc(paragraph, spec, None, metadata_fields))
                .collect()
        } else {
            option_class_details(spec.name)
        },
        imports,
        properties,
        rs_name: heck::AsSnakeCase(options.name.as_str()).to_string(),
        rs_fields,
    }
}

fn option_field_javadoc(
    spec: &OptionsSpec,
    field: &SelectedOptionField<'_>,
    metadata_fields: &[MetadataField],
) -> (String, Vec<String>) {
    let name = field.name;
    let render = |lines: &[String]| option_javadoc(lines, spec, Some(name), metadata_fields);
    let paragraphs = || field.doc.split(|line| line.is_empty());
    let mut summary = render(field.doc);
    let mut details = Vec::new();
    match (spec.name, name) {
        ("RenameOptions", "if_not_exists")
        | ("RestoreOptions", _)
        | ("CopyOptions", "replace_metadata" | "user_metadata" | "content_type" | "content_language"
            | "content_disposition" | "content_encoding" | "cache_control")
        | ("ComposeOptions" | "ComposeSourceOptions" | "CopyOptions" | "DeleteOptions" | "WriteOptions", "if_not_changed") => details.extend(paragraphs()
            .skip(1)
            .filter(|paragraph| !paragraph.is_empty())
            .map(render)),
        ("ComposeOptions", "user_metadata") => details.push(concat!(
            "Supplying a map, including an empty one, requires {@link Capability#composeWithUserMetadata}. ",
            "Otherwise the composition fails with {@link OpenDALException.Code#Unsupported}."
        ).to_owned()),
        ("ComposeOptions", "concurrent") => details.push(concat!(
            "Defaults to {@code 1}. Services that use one atomic request may ignore values greater than {@code 1}. ",
            "Values less than or equal to {@code 0}, or too large for the native platform's unsigned ",
            "pointer-sized integer, fail with {@link OpenDALException.Code#ConfigInvalid}."
        ).to_owned()),
        ("CopyOptions", "source_version")
        | ("StatOptions", "checksum")
        | ("DeleteOptions", "recursive")
        | ("WriteOptions", "content_language")
        | (_, "version" | "if_match" | "if_none_match" | "if_version_match" | "if_version_not_match"
            | "if_modified_since" | "if_unmodified_since" | "if_not_exists"
            | "override_content_type" | "override_cache_control" | "override_content_disposition") => {
            if let Some(paragraph) = paragraphs().nth(1) {
                details.push(render(paragraph));
            }
        }
        ("CopyOptions", "source_content_length_hint") => {
            details.push(concat!(
                "The default of {@code -1L} leaves the hint unset. Use {@code 0L} for an empty source object. ",
                "Values below {@code -1L} fail with {@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned());
            details.extend(
                paragraphs()
                    .skip(1)
                    .filter(|paragraph| !paragraph.is_empty())
                    .map(render),
            );
        }
        ("CopyOptions", "concurrent") => details.extend([
            concat!(
                "This is a best-effort execution option. Services that cannot split copy into concurrent ",
                "server-side tasks can ignore it."
            ).to_owned(),
            concat!(
                "Defaults to {@code 1}. Values less than or equal to {@code 0}, or too large for the ",
                "native platform's unsigned pointer-sized integer, fail with ",
                "{@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned(),
        ]),
        ("CopyOptions", "chunk") => details.extend([
            concat!(
                "This is a best-effort execution option. Services that support server-side segmented copy ",
                "can use it as the target size for each copy step. Services that cannot split copy ",
                "operations can ignore it."
            ).to_owned(),
            concat!(
                "The default of {@code -1L} uses the service's default chunk size. ",
                "Positive values set the chunk size in bytes and must fit the native platform's ",
                "unsigned pointer-sized integer. {@code 0L}, other negative values, and values that ",
                "do not fit fail with {@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned(),
        ]),
        ("ListOptions", "glob") => {
            details.extend(paragraphs().nth(1).map(render));
            details.push(concat!(
                "Requires {@link Capability#listWithGlob}. OpenDAL simulates glob matching client-side ",
                "when the service lacks native support. A simulated pattern spanning multiple directories ",
                "also requires {@link Capability#listWithRecursive} when combined with ",
                "{@link #startAfter}, {@link #versions}, or {@link #deleted}. ",
                "Missing required capabilities fail with {@link OpenDALException.Code#Unsupported}. ",
                "When globbing is supported, empty or malformed patterns fail with ",
                "{@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned());
        }
        ("ReadOptions", "limit") => details.extend([
            concat!(
                "The default of {@code -1L} leaves the limit unset. Without a limit, bounded forward ",
                "ranges require the full requested length. Values below {@code -1L} fail with ",
                "{@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned(),
            concat!(
                "On direct whole-buffer reads, {@code 0L} validates options and capabilities, then ",
                "returns an empty result without accessing storage or evaluating conditions against the file. ",
                "With a positive limit, a nonempty forward selection starting at or beyond EOF fails with ",
                "{@link OpenDALException.Code#RangeNotSatisfied}."
            ).to_owned(),
            concat!(
                "Setting a limit ({@code limit != -1L}) with a positive {@link #chunk}, with ",
                "{@link #concurrent} greater than {@code 1}, with {@link OperatorInputStream}, or with ",
                "presigned read requests fails with {@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned(),
        ]),
        ("WriteOptions", "user_metadata") => details.push(concat!(
            "Supplying a map, including an empty one, requires {@link Capability#writeWithUserMetadata}. ",
            "Otherwise the write fails with {@link OpenDALException.Code#Unsupported}."
        ).to_owned()),
        ("WriteOptions", "expires") => {
            details.extend(paragraphs().nth(1).map(render));
            details.push(concat!(
                "Supply a positive {@link Duration}. Zero, negative, or unrepresentable durations fail ",
                "with {@link OpenDALException.Code#ConfigInvalid}. The write fails with ",
                "{@link OpenDALException.Code#Unsupported} when the service does not advertise ",
                "{@link Capability#writeWithExpires}."
            ).to_owned());
        }
        ("WriteOptions", "checksum") => details.extend([
            concat!(
                "{@link WriteChecksum#any()} allows verification at the part or block level. ",
                "{@link WriteChecksum#algorithm(String)} and {@link WriteChecksum#expected(String, byte[])} ",
                "require full-file verification before commit."
            )
            .to_owned(),
            concat!(
                "Returns {@link OpenDALException.Code#Unsupported} before I/O if the service lacks ",
                "{@link Capability#writeWithChecksum} or cannot fulfill the requested intent, algorithm, ",
                "or write mode. Append always rejects {@link WriteChecksum#algorithm(String)} and ",
                "{@link WriteChecksum#expected(String, byte[])}. An unrecognized algorithm name or an ",
                "expected digest of the wrong length fails with {@link OpenDALException.Code#ConfigInvalid}."
            )
            .to_owned(),
            concat!(
                "A checksum rejection before commit leaves previously committed data intact, including ",
                "earlier successful append blocks. A rejected whole-file creation leaves the key absent. ",
                "OpenDAL returns {@link OpenDALException.Code#ChecksumMismatch} for a recognized ",
                "pre-commit checksum rejection. If OpenDAL cannot identify the rejection in the service ",
                "response, it propagates the service error, which may be a non-temporary ",
                "{@link OpenDALException.Code#Unexpected}."
            )
            .to_owned(),
            concat!(
                "Failure to confirm a required checksum after commit returns a non-temporary ",
                "{@link OpenDALException.Code#Unexpected} and new data may already be visible. ",
                "{@link OpenDALException.Code#Unexpected} alone leaves the commit status unknown."
            )
            .to_owned(),
            r#"See the <a href="https://opendal.apache.org/docs/specifications/checksum/">checksum specification</a>."#
                .to_owned(),
        ]),
        ("ReadOptions" | "ReaderOptions", "chunk") => {
            summary = "Target size of each internal range request in bytes.".to_owned();
            details.push(concat!(
                "The default of {@code -1L} keeps unchunked streaming. Positive values enable chunked reads ",
                "and must fit the native platform's unsigned pointer-sized integer. ",
                "{@code 0L}, other negative values, and values that do not fit fail with ",
                "{@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned());
        }
        ("ReadOptions" | "ReaderOptions", "concurrent") => {
            summary = "Maximum number of internal chunk requests executed concurrently.".to_owned();
            details.push(concat!(
                "Defaults to {@code 1}. Values less than or equal to {@code 0}, or too large for the ",
                "native platform's unsigned pointer-sized integer, fail with ",
                "{@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned());
            details.push(concat!(
                "This setting applies only to chunked reads enabled by {@link #chunk}. ",
                "Application transfer and Java thread counts are independent of this setting."
            ).to_owned());
        }
        ("ReaderOptions", "prefetch") => {
            details.extend(paragraphs().skip(1).filter(|paragraph| !paragraph.is_empty()).map(render));
            details.push(concat!(
                "This setting applies only to chunked reads enabled by {@link #chunk}. ",
                "Negative values fail with {@link OpenDALException.Code#ConfigInvalid}."
            ).to_owned());
        }
        ("ReadOptions" | "ReaderOptions", "content_length_hint") => details.extend([
            concat!(
                "Supply the full object length in bytes, regardless of the requested range. ",
                "The default of {@code -1L} means the length is unknown. ",
                "Use {@code 0L} for an empty object. Values below {@code -1L} fail with ",
                "{@link OpenDALException.Code#ConfigInvalid}."
            )
            .to_owned(),
            concat!(
                "OpenDAL uses this hint only to plan reads and can use it to avoid a metadata request. ",
                "For chunked reads ({@link #chunk} set), a {@code contentLengthHint} no greater than the ",
                "starting offset can result in no backend read requests. When the hint equals the starting offset, ",
                "including {@code 0L} at the start of a file, OpenDAL may return empty data without checking file ",
                "existence or evaluating conditions. ",
                "An incorrect hint can truncate reads or cause errors."
            )
            .to_owned(),
        ]),
        ("ListOptions", "limit") => details.push(concat!(
            "Services may ignore this pagination hint. ",
            "The default of {@code -1L} leaves the limit unset. Positive values must fit the ",
            "native platform's unsigned pointer-sized integer. {@code 0L}, other negative values, ",
            "and values that do not fit fail with {@link OpenDALException.Code#ConfigInvalid}."
        ).to_owned()),
        ("WriteOptions", "concurrent") => details.push(concat!(
            "Defaults to {@code 1}. Values less than or equal to {@code 0}, or too large for the ",
            "native platform's unsigned pointer-sized integer, fail with ",
            "{@link OpenDALException.Code#ConfigInvalid}."
        ).to_owned()),
        ("WriteOptions", "chunk") => details.push(concat!(
            "The default of {@code -1L} uses the service's default chunk size. ",
            "Positive values set the chunk size in bytes and must fit the native platform's ",
            "unsigned pointer-sized integer. {@code 0L}, other negative values, and values that ",
            "do not fit fail with {@link OpenDALException.Code#ConfigInvalid}."
        ).to_owned()),
        _ => {}
    }
    if field.kind == JavaOptionKind::OptionTimestamp {
        details.push(INSTANT_RANGE_JAVADOC.to_owned());
    }
    if name == "if_version_match"
        && matches!(spec.name, "ReadOptions" | "ReaderOptions" | "StatOptions")
    {
        let version = if spec.name == "StatOptions" {
            "{@code version}"
        } else {
            "{@link #version}"
        };
        details.push(format!(
            "This condition checks the identity of the file selected by {version}."
        ));
    }
    (summary, details)
}

fn option_rs_expr(options: &str, field: &SelectedOptionField<'_>) -> String {
    let name = field.name;
    let camel = case_java_field_name(name);
    let converter = match field.kind {
        JavaOptionKind::Bool => "read_bool_field",
        JavaOptionKind::OptionUsize if matches!(options, "ListOptions" | "WriteOptions") => {
            return format!(
                "convert::read_jlong_field_to_usize(env, options, \"{camel}\", ErrorKind::ConfigInvalid)?"
            );
        }
        JavaOptionKind::OptionMetadata if options == "WriteOptions" => {
            "read_metadata_condition_field"
        }
        JavaOptionKind::Usize
        | JavaOptionKind::OptionUsize
        | JavaOptionKind::OptionU64
        | JavaOptionKind::OptionMetadata => {
            // These fields are read before building the struct to keep validation precedence.
            return name.to_owned();
        }
        JavaOptionKind::OptionString => "read_string_field",
        JavaOptionKind::OptionTimestamp => "read_instant_field_to_timestamp",
        JavaOptionKind::OptionDuration => "read_duration_field",
        JavaOptionKind::OptionStringMap => "read_map_field",
        JavaOptionKind::BytesRange => {
            return "convert::read_range_fields(env, options)?".to_owned();
        }
        JavaOptionKind::WriteChecksum => {
            return format!("read_write_checksum(env, options, \"{camel}\")?");
        }
    };

    format!("convert::{converter}(env, options, \"{camel}\")?")
}

/// Translate inline Rustdoc links and code spans in the first paragraph.
fn option_javadoc(
    lines: &[String],
    spec: &OptionsSpec,
    current: Option<&str>,
    metadata_fields: &[MetadataField],
) -> String {
    static INLINE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\[(?P<label>[^\]]+)\](?:\((?P<url>[^)]+)\)|\[(?P<reference>[^\]]+)\])|\[`(?P<path>[^`]+)`\]|`(?P<code>[^`]+)`")
            .expect("valid inline Rustdoc regex")
    });
    let paragraph = lines
        .iter()
        .take_while(|line| !line.is_empty())
        .cloned()
        .collect::<Vec<_>>()
        .join(" ");
    let mut summary = String::new();
    let mut end = 0;
    for captures in INLINE.captures_iter(&paragraph) {
        let token = captures.get(0).expect("matched inline token");
        summary.push_str(&escape_javadoc(&paragraph[end..token.start()]));
        summary.push_str(&option_javadoc_token(
            &captures,
            spec,
            current,
            metadata_fields,
        ));
        end = token.end();
    }
    summary.push_str(&escape_javadoc(&paragraph[end..]));
    summary
}

fn option_javadoc_token(
    captures: &Captures<'_>,
    spec: &OptionsSpec,
    current: Option<&str>,
    metadata_fields: &[MetadataField],
) -> String {
    let group = |name| captures.name(name).map(|value| value.as_str());
    if let Some(url) = group("url")
        && (url.starts_with("https://") || url.starts_with("http://"))
    {
        return format!(
            "<a href=\"{}\">{}</a>",
            escape_javadoc(url).replace('"', "&quot;"),
            escape_javadoc(group("label").expect("link has a label").trim_matches('`')),
        );
    }

    let target = group("url")
        .or_else(|| group("reference"))
        .or_else(|| group("path"))
        .or_else(|| group("code"))
        .expect("inline token has a target");
    let target = target.trim_matches('`');
    let path = target.strip_prefix("crate::").unwrap_or(target);
    let sibling = path.strip_prefix("Self::").unwrap_or(path);
    if current != Some(sibling)
        && spec
            .fields
            .iter()
            .any(|&(name, kind)| name == sibling && kind != JavaOptionKind::BytesRange)
    {
        return format!("{{@link #{}}}", case_java_field_name(sibling));
    }

    let (ty, member) = path.split_once("::").unwrap_or((path, ""));
    match (ty, member) {
        ("Capability" | "Metadata", "") => format!("{{@link {ty}}}"),
        ("Capability", field) => format!("{{@link Capability#{}}}", case_java_field_name(field)),
        ("Metadata", field) => metadata_fields
            .iter()
            .find(|metadata_field| metadata_field.rust_name == field)
            .map_or_else(
                || format!("{{@code {path}}}"),
                |metadata_field| format!("{{@link Metadata#{}}}", metadata_field.camel),
            ),
        ("docs", "specs::checksum") => {
            r#"<a href="https://opendal.apache.org/docs/specifications/checksum/">checksum specification</a>"#.to_owned()
        }
        ("docs", "specs::conditional_operations") => {
            r#"<a href="https://opendal.apache.org/docs/specifications/conditional-operations/">conditional operation specification</a>"#.to_owned()
        }
        ("ErrorKind", "") => "{@link OpenDALException.Code}".to_owned(),
        ("ErrorKind", variant) => format!("{{@link OpenDALException.Code#{variant}}}"),
        (ty, "") if JAVA_OPTIONS_FIELDS.iter().any(|spec| spec.name == ty) => {
            format!("{{@link {ty}}}")
        }
        (ty, field)
            if JAVA_OPTIONS_FIELDS.iter().any(|spec| {
                spec.name == ty
                    && spec
                        .fields
                        .iter()
                        .any(|&(name, kind)| name == field && kind != JavaOptionKind::BytesRange)
            }) =>
        {
            format!("{{@link {ty}#{}}}", case_java_field_name(field))
        }
        _ => format!("{{@code {path}}}"),
    }
}

fn escape_javadoc(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn option_capability_refs(lines: &[String]) -> Vec<String> {
    static CAPABILITY: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\bCapability::([a-z][a-z0-9_]*)").expect("valid capability reference regex")
    });
    let mut refs = Vec::new();
    for captures in lines.iter().flat_map(|line| CAPABILITY.captures_iter(line)) {
        let cref = format!("Capability#{}", case_java_field_name(&captures[1]));
        if !refs.contains(&cref) {
            refs.push(cref);
        }
    }
    refs
}

fn case_java_class_name(s: &str) -> String {
    heck::AsUpperCamelCase(s).to_string()
}

fn case_java_field_name(s: &str) -> String {
    heck::AsLowerCamelCase(s).to_string()
}

fn make_field(field: Serde<Config>, error_kinds: &[String]) -> Result<String, minijinja::Error> {
    use std::fmt::Write;

    let mut result = String::new();
    let w = &mut result;

    // write comment
    let text = field
        .comments
        .replace("Builder::build", "Building the operator");
    let translated =
        rewrite_service_doc(
            &text,
            str::to_string,
            |code| match resolve_service_code_span(code, error_kinds)? {
                ServiceDocTarget::Operator => Some("{@link Operator}".to_string()),
                ServiceDocTarget::ErrorKind(kind) => {
                    Some(format!("{{@link OpenDALException.Code#{kind}}}"))
                }
            },
        );
    let html = markdown::to_html(&translated);
    writeln!(w, "/**")?;
    for line in html.lines() {
        writeln!(w, " * {line}")?;
    }
    if let Some(deprecated) = &field.deprecated {
        writeln!(w, " *")?;
        writeln!(w, " * @deprecated {}", deprecated.note)?;
    }
    writeln!(w, " */")?;

    // write field definition
    let field_type = if field.optional {
        match field.value {
            ConfigType::Bool => "Boolean",
            ConfigType::String => "String",
            ConfigType::Duration => "Duration",
            ConfigType::Usize | ConfigType::U64 | ConfigType::I64 => "Long",
            ConfigType::U32 | ConfigType::U16 => "Integer",
            ConfigType::Vec => "List<String>",
            ConfigType::HashMap => "Map<String, String>",
        }
    } else {
        match field.value {
            ConfigType::Bool => "boolean",
            ConfigType::String => "@NonNull String",
            ConfigType::Duration => "@NonNull Duration",
            ConfigType::Usize | ConfigType::U64 | ConfigType::I64 => "long",
            ConfigType::U32 | ConfigType::U16 => "int",
            ConfigType::Vec => "@NonNull List<String>",
            ConfigType::HashMap => "@NonNull Map<String, String>",
        }
    };

    writeln!(
        w,
        "public final {} {};",
        field_type,
        case_java_field_name(&field.name)
    )?;
    Ok(result)
}

fn make_populate_map(field: Serde<Config>) -> Result<String, minijinja::Error> {
    use std::fmt::Write;

    let mut result = String::new();
    let w = &mut result;

    let name = case_java_field_name(&field.name);
    let value = match field.value {
        ConfigType::Usize
        | ConfigType::U64
        | ConfigType::I64
        | ConfigType::Bool
        | ConfigType::U32
        | ConfigType::U16 => format!("String.valueOf({name})"),
        ConfigType::String => name.clone(),
        ConfigType::Duration => format!("{name}.toString()"),
        ConfigType::Vec => format!("String.join(\",\", {name})"),
        // Core reads a map-valued option from one JSON object string. The
        // option name lets the encoder report a null key as `ConfigInvalid`.
        ConfigType::HashMap => format!("ConfigJson.encodeObject(\"{}\", {name})", field.name),
    };

    let indent = if field.optional { "    " } else { "" };
    if field.optional {
        writeln!(w, "if ({name} != null) {{")?;
    }
    let populate = format!("map.put(\"{}\", {value});", field.name);
    // java.j2 adds 12 columns; keep calls within the formatter's 120-column layout.
    if 12 + indent.len() + populate.len() > 120 {
        writeln!(w, "{indent}map.put(")?;
        writeln!(w, "{indent}        \"{}\",", field.name)?;
        writeln!(w, "{indent}        {value});")?;
    } else {
        writeln!(w, "{indent}{populate}")?;
    }
    if field.optional {
        writeln!(w, "}}")?;
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core_options_structs() -> Vec<OptionsStruct> {
        let path = crate::workspace_dir().join("rust/core/src/types/options.rs");
        core_options::parse(&path).expect("core options must parse")
    }

    #[test]
    fn test_options_fields_follow_java_order() {
        let expected = [
            (
                "ComposeOptions",
                "cacheControl contentType contentDisposition contentEncoding userMetadata ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifNotExists ifNotChanged concurrent",
            ),
            ("ComposeSourceOptions", "version ifMatch ifNotChanged"),
            (
                "CopyOptions",
                "ifNotExists ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifNotChanged sourceVersion replaceMetadata userMetadata contentType contentLanguage contentDisposition contentEncoding cacheControl sourceContentLengthHint concurrent chunk",
            ),
            (
                "DeleteOptions",
                "version recursive ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifNotChanged",
            ),
            (
                "ListOptions",
                "recursive limit startAfter versions deleted glob",
            ),
            (
                "ReadOptions",
                "offset length version ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifModifiedSince ifUnmodifiedSince concurrent chunk contentLengthHint overrideContentType overrideCacheControl overrideContentDisposition limit",
            ),
            (
                "ReaderOptions",
                "version ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifModifiedSince ifUnmodifiedSince concurrent chunk prefetch contentLengthHint",
            ),
            ("RenameOptions", "ifNotExists"),
            (
                "StatOptions",
                "ifMatch ifNoneMatch ifVersionMatch ifVersionNotMatch ifModifiedSince ifUnmodifiedSince version overrideContentType overrideCacheControl overrideContentDisposition checksum",
            ),
            ("RestoreOptions", "version ifNotExists"),
            (
                "WriteOptions",
                "contentType contentDisposition cacheControl contentEncoding ifMatch ifNoneMatch userMetadata append ifNotExists concurrent chunk contentLanguage expires ifVersionMatch ifVersionNotMatch ifNotChanged checksum",
            ),
        ];
        let mut structs = core_options_structs();
        let metadata_fields = build_metadata_fields(core_metadata_fields()).unwrap();
        assert_eq!(JAVA_OPTIONS_FIELDS.len(), expected.len());
        let env = Environment::new();
        let template_src = include_str!("java/options_java.j2").replace("\r\n", "\n");
        let template = env.template_from_str(&template_src).unwrap();

        for (spec, (name, names)) in JAVA_OPTIONS_FIELDS.iter().zip(expected) {
            assert_eq!(spec.name, name);
            let options = structs
                .iter_mut()
                .find(|options| options.name == name)
                .unwrap();
            options.fields.reverse();
            let fields = select_options_fields(options, spec).unwrap();
            let class = options_class(options, spec, &fields, &metadata_fields);
            let names: Vec<_> = names.split_whitespace().collect();
            assert_eq!(
                class
                    .properties
                    .iter()
                    .map(|p| p.camel.as_str())
                    .collect::<Vec<_>>(),
                names,
                "{name}"
            );

            let rendered = template.render(context! { class => Serde(class) }).unwrap();
            let (declaration, modifiers) = match name {
                "StatOptions" => ("public class", "private"),
                "ComposeOptions"
                | "ComposeSourceOptions"
                | "CopyOptions"
                | "ReaderOptions"
                | "RenameOptions"
                | "RestoreOptions" => ("public final class", "public final"),
                _ => ("public class", "public final"),
            };
            assert!(rendered.contains(&format!("{declaration} {name} {{")));
            assert_eq!(
                rendered.matches(&format!("    {modifiers} ")).count(),
                names.len()
            );
        }
    }

    #[test]
    fn test_options_javadoc_contracts() {
        let structs = core_options_structs();
        let metadata_fields = build_metadata_fields(core_metadata_fields()).unwrap();
        let env = Environment::new();
        let template_src = include_str!("java/options_java.j2").replace("\r\n", "\n");
        let template = env.template_from_str(&template_src).unwrap();

        for class in options_classes(&structs, &metadata_fields).unwrap() {
            let rendered = template
                .render(context! { class => Serde(&class) })
                .unwrap();
            let class_doc = rendered
                .split_once("/**")
                .unwrap()
                .1
                .split_once("*/")
                .unwrap()
                .0;
            let assert_doc = |name: &str, javadoc: &str, notices: &[&str]| {
                for notice in notices {
                    assert!(
                        javadoc.contains(notice),
                        "{} {name} is missing {notice}",
                        class.name
                    );
                }
            };
            let assert_field = |field: &str, notices: &[&str]| {
                let declaration = rendered
                    .lines()
                    .find(|line| {
                        let (declaration, _) = line.split_once(['=', ';']).unwrap_or((line, ""));
                        !line.trim_start().starts_with('*')
                            && declaration.split_whitespace().last() == Some(field)
                    })
                    .unwrap();
                let (preceding, _) = rendered.split_once(declaration).unwrap();
                let (_, javadoc) = preceding.rsplit_once("/**").unwrap();
                assert_doc(field, javadoc, notices);
            };

            if class.name == "RestoreOptions" {
                let core = structs.iter().find(|s| s.name == class.name).unwrap();
                let spec = JAVA_OPTIONS_FIELDS
                    .iter()
                    .find(|s| s.name == class.name)
                    .unwrap();
                assert_eq!(core.fields.len(), 2);
                assert!(!core.has_unmirrored_fields);
                let paragraphs = |lines: &[String], field: Option<&str>| {
                    lines
                        .split(|line| line.is_empty())
                        .map(|p| option_javadoc(p, spec, field, &metadata_fields))
                        .collect::<Vec<_>>()
                };
                for paragraph in paragraphs(&core.doc, None) {
                    assert_doc("class", class_doc, &[&paragraph]);
                }
                assert_doc(
                    "class",
                    class_doc,
                    &["https://opendal.apache.org/docs/specifications/conditional-operations/"],
                );
                for field in &core.fields {
                    for paragraph in paragraphs(&field.doc, Some(&field.name)) {
                        assert_field(&case_java_field_name(&field.name), &[&paragraph]);
                    }
                }
                assert_field("version", &["@see Capability#restoreWithVersion"]);
                assert_field(
                    "ifNotExists",
                    &[
                        "{@link RestoreOptions#version}",
                        "{@link OpenDALException.Code#ConditionNotMatch}",
                        "{@link OpenDALException.Code#ConfigInvalid}",
                        "{@link OpenDALException.Code#Unsupported}",
                        "@see Capability#restoreWithIfNotExists",
                    ],
                );
                continue;
            }

            if class.name == "RenameOptions" {
                assert_doc(
                    "class",
                    class_doc,
                    &[
                        "Options for rename operations.",
                        "<p>The condition checks the destination file, never the source. A missing source fails the rename with {@link OpenDALException.Code#NotFound}; when a condition error applies at the same time, which error the rename returns is unspecified.",
                        r#"<p>See the <a href="https://opendal.apache.org/docs/specifications/conditional-operations/">conditional operation specification</a> for the complete cross-operation contract."#,
                    ],
                );
                assert_field(
                    "ifNotExists",
                    &[
                        "Rename only when no file exists at the destination path.",
                        "<p>The condition succeeds when the destination path is empty. An existing destination file fails the rename with {@link OpenDALException.Code#ConditionNotMatch}.",
                        "<p>The operation returns {@link OpenDALException.Code#Unsupported} when the service does not advertise {@link Capability#renameWithIfNotExists}.",
                        "@see Capability#renameWithIfNotExists",
                    ],
                );
                continue;
            }

            assert_doc(
                "class",
                class_doc,
                &[
                    "<p>Optional reference fields default to {@code null}.",
                    "fail with {@link OpenDALException.Code#Unsupported}",
                ],
            );
            if class.name != "ListOptions" {
                assert_doc(
                    "class",
                    class_doc,
                    &[
                        "<p>All supplied conditions must hold",
                        "fail with {@link OpenDALException.Code#ConditionNotMatch}",
                    ],
                );
            }

            match class.name {
                "ComposeOptions" => {
                    assert_doc(
                        "class",
                        class_doc,
                        &[
                            "Options for composing complete source objects into one destination object.",
                            "Metadata fields apply only to the destination. Conditions check the destination object and follow the matching {@link WriteOptions} contracts.",
                            "for the composition to proceed.",
                            "Unsupported conditions or {@link #userMetadata} fail with {@link OpenDALException.Code#Unsupported}.",
                            "Services can ignore presentation headers ({@link #cacheControl}, {@link #contentType}, {@link #contentDisposition}, and {@link #contentEncoding}) on a best-effort basis.",
                            "Invalid execution values or {@link #ifNotChanged} without identity fail with {@link OpenDALException.Code#ConfigInvalid}.",
                        ],
                    );
                    assert!(rendered.contains("import java.util.Map;"));
                    assert!(rendered.contains("public final int concurrent = 1;"));
                    assert_field(
                        "userMetadata",
                        &[
                            "Sets user metadata on the destination object.",
                            "requires {@link Capability#composeWithUserMetadata}",
                            "fails with {@link OpenDALException.Code#Unsupported}",
                        ],
                    );
                    assert_field(
                        "ifNotChanged",
                        &[
                            "OpenDAL derives a version match when the service supports version conditions and the metadata contains a version.",
                            "{@link OpenDALException.Code#Unsupported} when the service does not support the derived primitive condition",
                            "{@link OpenDALException.Code#ConfigInvalid} when the metadata contains neither a version nor a non-weak ETag.",
                        ],
                    );
                    assert_field(
                        "concurrent",
                        &[
                            "Maximum number of independent backend composition tasks.",
                            "Defaults to {@code 1}.",
                            "Services that use one atomic request may ignore values greater than {@code 1}.",
                            "fail with {@link OpenDALException.Code#ConfigInvalid}.",
                        ],
                    );
                }
                "ComposeSourceOptions" => {
                    assert_doc(
                        "class",
                        class_doc,
                        &[
                            "Options for one complete source object in a composition.",
                            "These options select or constrain the source object. They do not apply to the destination object.",
                            "for the source object to be composed.",
                            "{@link #ifNotChanged} without identity fails with {@link OpenDALException.Code#ConfigInvalid}.",
                        ],
                    );
                    assert_field(
                        "version",
                        &[
                            "Compose this version of the source object.",
                            "selects which stored version the composition reads; it is not a condition on the destination object.",
                            "@see Capability#composeWithSourceVersion",
                        ],
                    );
                    assert_field(
                        "ifMatch",
                        &[
                            "Compose only when the selected source has this exact ETag.",
                            "{@link OpenDALException.Code#Unsupported} when the service does not advertise {@link Capability#composeWithSourceIfMatch}.",
                            "@see Capability#composeWithSourceIfMatch",
                        ],
                    );
                    assert_field(
                        "ifNotChanged",
                        &[
                            "Compose only when the selected source retains this metadata identity.",
                            "OpenDAL selects the metadata version when the service supports source versions.",
                            "{@link OpenDALException.Code#Unsupported} when the service does not support the derived source option",
                            "{@link OpenDALException.Code#ConfigInvalid} when the metadata contains neither a version nor a non-weak ETag.",
                        ],
                    );
                }
                "CopyOptions" => {
                    assert_doc(
                        "class",
                        class_doc,
                        &[
                            "for the copy to proceed, and each checks the destination file, never the source.",
                            "A missing source fails with {@link OpenDALException.Code#NotFound}.",
                            "Invalid execution values, {@link #ifNotChanged} without identity, or metadata fields supplied without {@link #replaceMetadata} fail with {@link OpenDALException.Code#ConfigInvalid}.",
                            "https://opendal.apache.org/docs/specifications/conditional-operations/",
                        ],
                    );
                    assert!(rendered.contains("import java.util.Map;"));
                    assert!(rendered.contains("public final long sourceContentLengthHint = -1L;"));
                    assert!(rendered.contains("public final int concurrent = 1;"));
                    assert!(rendered.contains("public final long chunk = -1L;"));
                    assert_field(
                        "ifNotExists",
                        &[
                            "An existing destination file fails the copy with {@link OpenDALException.Code#ConditionNotMatch}.",
                            "@see Capability#copyWithIfNotExists",
                        ],
                    );
                    assert_field(
                        "ifMatch",
                        &[
                            "or a missing destination file, fails the copy with {@link OpenDALException.Code#ConditionNotMatch}.",
                            "@see Capability#copyWithIfMatch",
                        ],
                    );
                    assert_field(
                        "ifNoneMatch",
                        &[
                            "fails the copy with {@link OpenDALException.Code#ConditionNotMatch}.",
                            "@see Capability#copyWithIfNoneMatch",
                        ],
                    );
                    assert_field(
                        "ifVersionMatch",
                        &[
                            "or a missing destination file, fails the copy with {@link OpenDALException.Code#ConditionNotMatch}.",
                            "@see Capability#copyWithIfVersionMatch",
                        ],
                    );
                    assert_field(
                        "ifVersionNotMatch",
                        &[
                            "fails the copy with {@link OpenDALException.Code#ConditionNotMatch}.",
                            "When no destination file exists, no portable behavior is defined.",
                            "@see Capability#copyWithIfVersionNotMatch",
                        ],
                    );
                    assert_field(
                        "ifNotChanged",
                        &[
                            "Pass metadata previously returned by OpenDAL for the destination path.",
                            "A changed or missing destination file fails the copy with {@link OpenDALException.Code#ConditionNotMatch}, as does combining this option with a conflicting {@link #ifMatch} or {@link #ifVersionMatch} value.",
                            "{@link OpenDALException.Code#Unsupported} when the service does not support the derived primitive condition",
                            "{@link OpenDALException.Code#ConfigInvalid} when the metadata contains neither a version nor a non-weak ETag.",
                        ],
                    );
                    assert_field(
                        "sourceVersion",
                        &[
                            "selects which stored version of the source the copy reads; it is not a condition on the destination file.",
                            "@see Capability#copyWithSourceVersion",
                        ],
                    );
                    assert_field(
                        "replaceMetadata",
                        &[
                            "When enabled, the copy uses the supplied metadata and resets omitted fields to service defaults or leaves them unset.",
                            "The operation returns {@link OpenDALException.Code#Unsupported} when enabled without {@link Capability#copyWithReplaceMetadata}.",
                            "It returns {@link OpenDALException.Code#ConfigInvalid} if any metadata option is supplied while this flag is {@code false}.",
                            "@see Capability#copyWithReplaceMetadata",
                        ],
                    );
                    assert_field(
                        "userMetadata",
                        &[
                            "Requires {@link #replaceMetadata}.",
                            "{@link OpenDALException.Code#Unsupported} without {@link Capability#copyWithUserMetadata}, even for an empty map.",
                            "@see Capability#copyWithUserMetadata",
                        ],
                    );
                    for field in [
                        "contentType",
                        "contentDisposition",
                        "contentEncoding",
                        "cacheControl",
                    ] {
                        assert_field(
                            field,
                            &["Requires {@link #replaceMetadata}.", "best-effort basis"],
                        );
                    }
                    assert_field(
                        "contentLanguage",
                        &[
                            "Use a language tag or a comma-separated list of tags, such as {@code fr-CA, en}.",
                            "Requires {@link #replaceMetadata}.",
                        ],
                    );
                    assert_field(
                        "sourceContentLengthHint",
                        &[
                            "{@code -1L} leaves the hint unset",
                            "{@code 0L} for an empty source object",
                            "Values below {@code -1L} fail with {@link OpenDALException.Code#ConfigInvalid}.",
                            "{@link #sourceVersion}",
                        ],
                    );
                    assert_field(
                        "concurrent",
                        &[
                            "best-effort execution option",
                            "Defaults to {@code 1}. Values less than or equal to {@code 0}",
                            "native platform's unsigned pointer-sized integer, fail with {@link OpenDALException.Code#ConfigInvalid}.",
                        ],
                    );
                    assert_field(
                        "chunk",
                        &[
                            "best-effort execution option",
                            "{@code -1L} uses the service's default chunk size",
                            "{@code 0L}, other negative values, and values that do not fit fail with {@link OpenDALException.Code#ConfigInvalid}.",
                            "@see Capability#copyCanMulti",
                            "@see Capability#copyMultiMinSize",
                            "@see Capability#copyMultiMaxSize",
                        ],
                    );
                }
                "DeleteOptions" => {
                    assert_doc("class", class_doc, &["for deletion to proceed"]);
                    assert_field(
                        "version",
                        &["selects which stored version the delete removes"],
                    );
                    assert_field(
                        "recursive",
                        &[
                            "The default, {@code false}, deletes a single object.",
                            "With {@code true}, {@code \"a\"} removes the exact entry and the entire {@code \"a/\"} tree.",
                            "Use {@code \"a/\"} to preserve a coexisting file {@code \"a\"}.",
                            "Neither form removes siblings such as {@code \"ab/\"}.",
                            "Deleting {@code \"/\"} recursively clears the root but preserves the root itself.",
                            "Clearing the root requires list access.",
                            "Root cleanup rejects conditions and version selectors as unsupported.",
                        ],
                    );
                    assert_field(
                        "ifMatch",
                        &[
                            "or a missing file, fails the delete with {@link OpenDALException.Code#ConditionNotMatch}",
                            "a wildcard such as {@code \"*\"} has no portable meaning",
                        ],
                    );
                    assert_field(
                        "ifNoneMatch",
                        &[
                            "deleting a missing file is then a successful no-op",
                            "a wildcard such as {@code \"*\"} has no portable meaning",
                            "fails the delete with {@link OpenDALException.Code#ConditionNotMatch}",
                        ],
                    );
                    assert_field(
                        "ifVersionMatch",
                        &[
                            "or a missing file, fails the delete with {@link OpenDALException.Code#ConditionNotMatch}",
                        ],
                    );
                    assert_field(
                        "ifVersionNotMatch",
                        &[
                            "fails the delete with {@link OpenDALException.Code#ConditionNotMatch}",
                            "When no file exists at the delete path, no portable behavior is defined.",
                        ],
                    );
                    assert_field(
                        "ifNotChanged",
                        &[
                            "Pass metadata previously returned by OpenDAL for the same path.",
                            "OpenDAL derives a version match when the service supports version conditions and the metadata contains a version. Otherwise it uses a non-weak ETag if present.",
                            "A changed or missing file fails the delete with {@link OpenDALException.Code#ConditionNotMatch}, as does combining this option with a conflicting {@link #ifMatch} or {@link #ifVersionMatch} value.",
                            "{@link OpenDALException.Code#Unsupported} when the service does not support the derived primitive condition",
                            "{@link OpenDALException.Code#ConfigInvalid} when the metadata contains neither a version nor a non-weak ETag.",
                        ],
                    );
                }
                "ListOptions" => {
                    assert_doc(
                        "class",
                        class_doc,
                        &[
                            concat!(
                                "Options that require an unsupported service capability fail with {@link OpenDALException.Code#Unsupported}. ",
                                "When globbing is supported, invalid {@link #glob} patterns fail with {@link OpenDALException.Code#ConfigInvalid}."
                            ),
                            "{@link #limit} is a pagination hint that services may ignore.",
                        ],
                    );
                    assert_field(
                        "limit",
                        &[
                            "Services may ignore this pagination hint.",
                            "{@code -1L} leaves the limit unset",
                            "native platform's unsigned pointer-sized integer",
                            "{@code 0L}, other negative values, and values that do not fit fail with {@link OpenDALException.Code#ConfigInvalid}",
                        ],
                    );
                    assert_field(
                        "glob",
                        &[
                            "Filter entries with a case-sensitive Unix shell style glob pattern.",
                            "relative to the listed directory, or to the parent directory when the list path is a prefix without a trailing slash",
                            "Entries must also satisfy the list prefix.",
                            "independently of {@link #recursive}",
                            "Requires {@link Capability#listWithGlob}. OpenDAL simulates glob matching client-side when the service lacks native support.",
                            "A simulated pattern spanning multiple directories also requires {@link Capability#listWithRecursive} when combined with {@link #startAfter}, {@link #versions}, or {@link #deleted}.",
                            concat!(
                                "Missing required capabilities fail with {@link OpenDALException.Code#Unsupported}. ",
                                "When globbing is supported, empty or malformed patterns fail with {@link OpenDALException.Code#ConfigInvalid}."
                            ),
                            "@see Capability#listWithGlob",
                            "@see Capability#listWithRecursive",
                        ],
                    );
                }
                "ReadOptions" | "ReaderOptions" => {
                    assert_doc(
                        "class",
                        class_doc,
                        &[
                            "for data to be returned",
                            "Invalid execution values fail with {@link OpenDALException.Code#ConfigInvalid}",
                        ],
                    );
                    assert_field(
                        "chunk",
                        &[
                            "Target size of each internal range request in bytes.",
                            "{@code -1L} keeps unchunked streaming. Positive values enable chunked reads",
                            "native platform's unsigned pointer-sized integer",
                            "{@code 0L}, other negative values, and values that do not fit fail with {@link OpenDALException.Code#ConfigInvalid}",
                        ],
                    );
                    assert_field(
                        "concurrent",
                        &[
                            "Maximum number of internal chunk requests executed concurrently.",
                            "Defaults to {@code 1}. Values less than or equal to {@code 0}",
                            "native platform's unsigned pointer-sized integer, fail with {@link OpenDALException.Code#ConfigInvalid}",
                            "only to chunked reads enabled by {@link #chunk}",
                            "Application transfer and Java thread counts are independent",
                        ],
                    );
                    assert_field(
                        "contentLengthHint",
                        &[
                            "full object length in bytes, regardless of the requested range",
                            "{@code -1L} means the length is unknown",
                            "{@code 0L} for an empty object",
                            "Values below {@code -1L} fail with {@link OpenDALException.Code#ConfigInvalid}",
                            "OpenDAL uses this hint only to plan reads and can use it to avoid a metadata request.",
                            "For chunked reads ({@link #chunk} set), a {@code contentLengthHint} no greater than the starting offset can result in no backend read requests.",
                            "When the hint equals the starting offset, including {@code 0L} at the start of a file, OpenDAL may return empty data without checking file existence or evaluating conditions.",
                            "An incorrect hint can truncate reads or cause errors.",
                        ],
                    );
                    if class.name == "ReadOptions" {
                        assert!(rendered.contains("public final long limit = -1L;"));
                        assert_field(
                            "limit",
                            &[
                                "Return at most this many bytes from the start of the selected range, accepting EOF after a valid starting byte.",
                                "The default of {@code -1L} leaves the limit unset.",
                                "Without a limit, bounded forward ranges require the full requested length.",
                                "Values below {@code -1L} fail with {@link OpenDALException.Code#ConfigInvalid}.",
                                "On direct whole-buffer reads, {@code 0L} validates options and capabilities, then returns an empty result without accessing storage or evaluating conditions against the file.",
                                "With a positive limit, a nonempty forward selection starting at or beyond EOF fails with {@link OpenDALException.Code#RangeNotSatisfied}.",
                                "Setting a limit ({@code limit != -1L}) with a positive {@link #chunk}, with {@link #concurrent} greater than {@code 1}, with {@link OperatorInputStream}, or with presigned read requests fails with {@link OpenDALException.Code#ConfigInvalid}.",
                            ],
                        );
                        assert_doc(
                            "class",
                            class_doc,
                            &[
                                "a single read or a compatibility {@link OperatorInputStream}",
                                "Version selection and conditions require service support and apply to every chunk.",
                                "When a direct read or {@link OperatorInputStream} issues a backend read, missing files fail with {@link OpenDALException.Code#NotFound}",
                                "Presigned read requests validate options and capabilities without executing against storage.",
                                "Invalid ranges fail with {@link OpenDALException.Code#RangeNotSatisfied}",
                            ],
                        );
                        assert_field(
                            "offset",
                            &[
                                "Byte offset to start reading from.",
                                "Defaults to {@code 0L}. Negative values fail with {@link OpenDALException.Code#RangeNotSatisfied}",
                            ],
                        );
                        assert_field(
                            "length",
                            &[
                                "Number of bytes to read from {@link #offset}",
                                "{@code -1L} reads to the end",
                                "{@code 0L} selects an empty range",
                                "For direct reads and {@link OperatorInputStream} with {@code length == 0L}, OpenDAL validates options and capabilities",
                                "returns an empty result without accessing storage or evaluating conditions against the file",
                                "Presigning a read with this value still goes through request generation.",
                                "Values below {@code -1L} or an invalid {@code offset + length} range fail with {@link OpenDALException.Code#RangeNotSatisfied}.",
                            ],
                        );
                    } else {
                        assert_doc(
                            "class",
                            class_doc,
                            &[
                                "execution options for an {@link OperatorReader}",
                                "When OpenDAL issues a backend read, missing files fail with {@link OpenDALException.Code#NotFound}",
                                "errors can surface when creating the reader or while reading",
                                "Conditions apply to every request, including streams.",
                                "Execution options apply independently of each logical range.",
                                "{@link #concurrent} and {@link #prefetch} only for chunked reads enabled by {@link #chunk}",
                                "{@link OpenDALException.Code#ConfigInvalid} when OpenDAL creates the reader",
                            ],
                        );
                        assert_field(
                            "prefetch",
                            &[
                                "Up to {@code prefetch} finished reads can each free a slot for another range read before OpenDAL collects their results.",
                                "The default, {@code 0}, disables these extra slots.",
                                "Reads already submitted under {@link #concurrent} can still finish and wait to be collected.",
                                "Serial reads collect each result before starting the next read.",
                                "Higher values can increase memory use.",
                                "chunked reads enabled by {@link #chunk}",
                                "Negative values fail with {@link OpenDALException.Code#ConfigInvalid}",
                            ],
                        );
                    }
                }
                "StatOptions" => assert_doc(
                    "class",
                    class_doc,
                    &[
                        "for metadata to be returned",
                        "For direct stat operations, missing files fail with {@link OpenDALException.Code#NotFound}",
                        "Presigned stat requests validate options and capabilities without executing against storage.",
                    ],
                ),
                "WriteOptions" => {
                    assert_doc(
                        "class",
                        class_doc,
                        &[
                            "for the write to commit",
                            "Unsupported conditions, {@link #append}, {@link #expires}, {@link #checksum}, or {@link #userMetadata} fail with {@link OpenDALException.Code#Unsupported}.",
                            "Services can ignore presentation headers.",
                            concat!(
                                "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. ",
                                "Invalid {@link #expires}, {@link #checksum}, or {@link #ifNotChanged} values fail with {@link OpenDALException.Code#ConfigInvalid}. ",
                                "Presigned write requests validate options and capabilities without executing against storage."
                            ),
                        ],
                    );
                    assert_field(
                        "ifNotExists",
                        &[
                            "An existing file fails the write with {@link OpenDALException.Code#ConditionNotMatch}",
                        ],
                    );
                    assert_field(
                        "concurrent",
                        &[
                            "Defaults to {@code 1}. Values less than or equal to {@code 0}",
                            "native platform's unsigned pointer-sized integer, fail with {@link OpenDALException.Code#ConfigInvalid}",
                        ],
                    );
                    assert_field(
                        "chunk",
                        &[
                            "{@code -1L} uses the service's default chunk size",
                            "Positive values set the chunk size in bytes",
                            "unsigned pointer-sized integer",
                            "{@code 0L}, other negative values, and values that do not fit fail with {@link OpenDALException.Code#ConfigInvalid}",
                        ],
                    );
                    assert_field(
                        "contentLanguage",
                        &[
                            "Use a language tag or a comma-separated list of tags, such as {@code fr-CA, en}.",
                            "A subsequent stat can retrieve the stored value with {@link Metadata#contentLanguage}.",
                            "Services can ignore this best-effort option.",
                        ],
                    );
                    assert!(rendered.contains("import java.time.Duration;"));
                    assert!(rendered.contains("public final Duration expires;"));
                    assert_field(
                        "expires",
                        &[
                            "A supplied duration overrides the service's default TTL. When unset, the service uses its usual expiration policy.",
                            "Services round positive durations up to their supported precision.",
                            "Supply a positive {@link Duration}.",
                            "Zero, negative, or unrepresentable durations fail with {@link OpenDALException.Code#ConfigInvalid}.",
                            "The write fails with {@link OpenDALException.Code#Unsupported} when the service does not advertise {@link Capability#writeWithExpires}.",
                            "@see Capability#writeWithExpires",
                        ],
                    );
                    assert_field(
                        "ifVersionMatch",
                        &[
                            "The condition succeeds when the file exists and its version equals this value.",
                            "A file with a different version, or a missing file, fails the write with {@link OpenDALException.Code#ConditionNotMatch}.",
                            "@see Capability#writeWithIfVersionMatch",
                        ],
                    );
                    assert_field(
                        "ifVersionNotMatch",
                        &[
                            "The condition succeeds when the file exists with a different version.",
                            "A file whose version equals this value fails the write with {@link OpenDALException.Code#ConditionNotMatch}.",
                            "When no file exists at the write path, no portable behavior is defined.",
                            "@see Capability#writeWithIfVersionNotMatch",
                        ],
                    );
                    assert_field(
                        "ifNotChanged",
                        &[
                            "Pass metadata previously returned by OpenDAL for the same path.",
                            "OpenDAL derives a version match when the service supports version conditions and the metadata contains a version. Otherwise it uses a non-weak ETag if present.",
                            "A changed or missing file fails the write with {@link OpenDALException.Code#ConditionNotMatch}, as does combining this option with a conflicting {@link #ifMatch} or {@link #ifVersionMatch} value.",
                            "{@link OpenDALException.Code#Unsupported} when the service does not support the derived primitive condition",
                            "{@link OpenDALException.Code#ConfigInvalid} when the metadata contains neither a version nor a non-weak ETag.",
                        ],
                    );
                    assert!(rendered.contains("public final WriteChecksum checksum;"));
                    assert_field(
                        "checksum",
                        &[
                            "Request native checksum verification for this write.",
                            "{@link WriteChecksum#any()} allows verification at the part or block level.",
                            "{@link WriteChecksum#algorithm(String)} and {@link WriteChecksum#expected(String, byte[])} require full-file verification before commit.",
                            "{@link OpenDALException.Code#Unsupported} before I/O if the service lacks {@link Capability#writeWithChecksum}",
                            "An unrecognized algorithm name or an expected digest of the wrong length fails with {@link OpenDALException.Code#ConfigInvalid}.",
                            "{@link OpenDALException.Code#ChecksumMismatch}",
                            "https://opendal.apache.org/docs/specifications/checksum/",
                            "@see Capability#writeWithChecksum",
                        ],
                    );
                }
                name => panic!("missing Javadoc expectations for {name}"),
            }

            if matches!(class.name, "ReadOptions" | "ReaderOptions" | "StatOptions") {
                let timestamp = "An {@link Instant} outside the Rust core timestamp range fails with {@link OpenDALException.Code#Unexpected}.";
                assert_doc(
                    "class",
                    class_doc,
                    &[
                        "and failed conditions on an existing file fail with {@link OpenDALException.Code#ConditionNotMatch}",
                        "Unsupported version selection or conditions fail with {@link OpenDALException.Code#Unsupported}",
                        timestamp,
                    ],
                );
                assert_field(
                    "version",
                    &[
                        "selects which stored version",
                        "A version that does not exist returns {@link OpenDALException.Code#NotFound}",
                    ],
                );
                assert_field(
                    "ifVersionMatch",
                    &[if class.name == "StatOptions" {
                        "checks the identity of the file selected by {@code version}"
                    } else {
                        "checks the identity of the file selected by {@link #version}"
                    }],
                );
                for field in ["ifModifiedSince", "ifUnmodifiedSince"] {
                    assert_field(
                        field,
                        &[
                            "a missing file returns {@link OpenDALException.Code#NotFound}",
                            timestamp,
                        ],
                    );
                }
            }
            for field in [
                "overrideContentType",
                "overrideCacheControl",
                "overrideContentDisposition",
            ] {
                match class.name {
                    "ReadOptions" => assert_field(
                        field,
                        &[
                            "response header override from services that support it",
                            "including for presigned read requests.",
                        ],
                    ),
                    "StatOptions" => assert_field(
                        field,
                        &[
                            "response header override from services that support it",
                            "including for presigned stat requests.",
                        ],
                    ),
                    _ => {}
                }
            }
        }
    }

    #[test]
    fn test_options_fields_reject_missing_field() {
        let mut options = core_options_structs()
            .into_iter()
            .find(|options| options.name == "ListOptions")
            .unwrap();
        let spec = JAVA_OPTIONS_FIELDS
            .iter()
            .find(|spec| spec.name == options.name)
            .unwrap();
        options.fields.retain(|field| field.name != "limit");
        let err = select_options_fields(&options, spec).unwrap_err();
        assert_eq!(
            err.to_string(),
            "core ListOptions is missing Java field `limit`"
        );
    }

    #[test]
    fn test_options_fields_reject_duplicate_unexposed_field() {
        let mut options = core_options_structs()
            .into_iter()
            .find(|options| options.name == "ReadOptions")
            .unwrap();
        let spec = JAVA_OPTIONS_FIELDS
            .iter()
            .find(|spec| spec.name == options.name)
            .unwrap();
        options.fields.push(
            options
                .fields
                .iter()
                .find(|field| field.name == "checksum")
                .unwrap()
                .clone(),
        );
        let err = select_options_fields(&options, spec).unwrap_err();
        assert_eq!(
            err.to_string(),
            "core ReadOptions contains duplicate field `checksum`"
        );
    }

    #[test]
    fn test_options_fields_reject_mismatched_kind() {
        let mut options = core_options_structs()
            .into_iter()
            .find(|options| options.name == "ListOptions")
            .unwrap();
        let spec = JAVA_OPTIONS_FIELDS
            .iter()
            .find(|spec| spec.name == options.name)
            .unwrap();
        options
            .fields
            .iter_mut()
            .find(|field| field.name == "limit")
            .unwrap()
            .kind = OptionKind::OptionU64;
        let err = select_options_fields(&options, spec).unwrap_err();
        assert_eq!(
            err.to_string(),
            "core ListOptions field `limit` has kind OptionU64; Java requires OptionUsize"
        );
    }

    #[test]
    fn test_option_javadoc_translates_inline_links() {
        let metadata_fields = build_metadata_fields(core_metadata_fields()).unwrap();
        let spec = JAVA_OPTIONS_FIELDS
            .iter()
            .find(|spec| spec.name == "ListOptions")
            .unwrap();
        let lines = [
            "Use [`Self::start_after`] & [`crate::Capability::list_with_recursive`]",
            "or [the guide](https://example.com/list?a=b&c=d).",
            "See [`Self::glob`], [`ReadOptions::chunk`], [`ReadOptions::checksum`],",
            "[`CopyOptions`], [`ComposeOptions`], [`DeleterOptions`], [`crate::Reader::fetch`], and [`Metadata::checksum`].",
            "",
            "Check `Capability::list_with_recursive` and `Capability::list_with_versions`.",
        ]
        .map(str::to_owned);
        assert_eq!(
            option_javadoc(&lines, spec, None, &metadata_fields),
            concat!(
                "Use {@link #startAfter} &amp; {@link Capability#listWithRecursive} ",
                "or <a href=\"https://example.com/list?a=b&amp;c=d\">the guide</a>. ",
                "See {@link #glob}, {@link ReadOptions#chunk}, {@code ReadOptions::checksum}, ",
                "{@link CopyOptions}, {@link ComposeOptions}, {@code DeleterOptions}, {@code Reader::fetch}, and {@link Metadata#checksum}."
            )
        );
        assert_eq!(
            option_capability_refs(&lines),
            [
                "Capability#listWithRecursive",
                "Capability#listWithVersions"
            ]
        );
        for field in &metadata_fields {
            assert_eq!(
                option_javadoc(
                    &[format!("[`Metadata::{}`]", field.rust_name)],
                    spec,
                    None,
                    &metadata_fields,
                ),
                format!("{{@link Metadata#{}}}", field.camel)
            );
        }
    }

    #[test]
    fn test_options_jni_converter_contracts() {
        let parsed = core_options_structs();
        let metadata_fields = build_metadata_fields(core_metadata_fields()).unwrap();
        let classes = options_classes(&parsed, &metadata_fields).unwrap();
        let checksum_spec = write_checksum_spec().unwrap();
        let rendered = Environment::new()
            .render_str(
                &include_str!("java/options_rs.j2").replace("\r\n", "\n"),
                context! {
                    classes => Serde(&classes),
                    algorithms => Serde(checksum::CHECKSUM_ALGORITHMS),
                    algorithm_list => &checksum_spec.algorithm_list,
                    write_names => Serde(&checksum_spec.write_names),
                    algorithm_variant => checksum_spec.algorithm_variant,
                    algorithm_tag => checksum_spec.algorithm_tag,
                    digest_variant => checksum_spec.digest_variant,
                    digest_tag => checksum_spec.digest_tag,
                },
            )
            .unwrap();

        for &(name, variant) in checksum::CHECKSUM_ALGORITHMS {
            assert!(
                rendered.contains(&format!("\"{name}\" => Ok(ChecksumAlgo::{variant}),")),
                "options.rs must map checksum algorithm `{name}`"
            );
        }
        assert!(rendered.contains("0 => Ok(Some(WriteChecksum::Any)),"));
        assert!(rendered.contains("Ok(Some(WriteChecksum::Algo("));
        assert!(rendered.contains("Ok(Some(WriteChecksum::Expected(Checksum::new("));

        let expected: &[(&str, &[&str])] = &[
            ("compose", &[]),
            ("compose_source", &[]),
            ("copy", &[]),
            ("delete", &[]),
            ("list", &[]),
            ("read", &["result.checksum = false;"]),
            ("reader", &["result.checksum = false;"]),
            ("rename", &[]),
            (
                "stat",
                &["result.checksum = convert::read_bool_field(env, options, \"checksum\")?;"],
            ),
            ("restore", &[]),
            (
                "write",
                &["result.checksum = read_write_checksum(env, options, \"checksum\")?;"],
            ),
        ];
        let converters: Vec<_> = rendered.split("pub(crate) fn make_").skip(1).collect();
        assert_eq!(converters.len(), expected.len());
        for ((class, converter), &(name, defaults)) in classes.iter().zip(converters).zip(expected)
        {
            assert!(converter.starts_with(&format!("{name}_options(")));
            for default in defaults {
                assert!(
                    converter.lines().any(|line| line.trim() == *default),
                    "{name} must initialize {default}"
                );
            }
            let core = parsed.iter().find(|o| o.name == class.name).unwrap();
            assert_eq!(core.has_unmirrored_fields, name == "write");
            assert!(converter.contains(&format!(
                "let mut result = opendal::options::{}::default();",
                class.name
            )));
            for property in &class.properties {
                if property.java_type == "boolean" {
                    let field = &property.camel;
                    assert!(
                        converter.contains(&format!(
                            "convert::read_bool_field(env, options, \"{field}\")?"
                        )),
                        "{name} must propagate errors reading {field}"
                    );
                }
            }
            if name == "compose" {
                assert!(converter.contains(
                    "convert::read_positive_jint_to_usize(env, options, \"concurrent\", ErrorKind::ConfigInvalid)?;"
                ));
                assert!(converter.contains(
                    "convert::read_metadata_condition_field(env, options, \"ifNotChanged\")?;"
                ));
                assert!(converter.contains(
                    "result.user_metadata = convert::read_map_field(env, options, \"userMetadata\")?;"
                ));
                assert!(converter.contains(
                    "result.if_not_exists = convert::read_bool_field(env, options, \"ifNotExists\")?;"
                ));
            }
            if name == "compose_source" {
                assert!(converter.contains(
                    "convert::read_metadata_condition_field(env, options, \"ifNotChanged\")?;"
                ));
                assert!(converter.contains(
                    "result.version = convert::read_string_field(env, options, \"version\")?;"
                ));
                assert!(converter.contains(
                    "result.if_match = convert::read_string_field(env, options, \"ifMatch\")?;"
                ));
            }
            if name == "copy" {
                assert!(converter.contains(
                    "convert::read_positive_jint_to_usize(env, options, \"concurrent\", ErrorKind::ConfigInvalid)?;"
                ));
                assert!(converter.contains(
                    "convert::read_jlong_field_to_usize(env, options, \"chunk\", ErrorKind::ConfigInvalid)?;"
                ));
                assert!(converter.contains(
                    "convert::read_non_negative_jlong_to_u64(env, options, \"sourceContentLengthHint\")?;"
                ));
                assert!(converter.contains(
                    "convert::read_metadata_condition_field(env, options, \"ifNotChanged\")?;"
                ));
                assert!(converter.contains(
                    "result.user_metadata = convert::read_map_field(env, options, \"userMetadata\")?;"
                ));
                assert!(converter.contains(
                    "result.replace_metadata = convert::read_bool_field(env, options, \"replaceMetadata\")?;"
                ));
            }
            if name == "restore" {
                assert!(converter.contains(
                    "result.version = convert::read_string_field(env, options, \"version\")?;"
                ));
                assert!(converter.contains(
                    "result.if_not_exists = convert::read_bool_field(env, options, \"ifNotExists\")?;"
                ));
            }
            if name == "read" {
                assert!(converter.contains(concat!(
                    "let limit = convert::read_non_negative_jlong_to_u64(env, options, \"limit\")?;\n",
                    "    let mut result = opendal::options::ReadOptions::default();\n",
                    "    result.range = convert::read_range_fields(env, options)?;\n",
                    "    result.limit = limit;\n"
                )));
            }
        }
    }

    #[test]
    fn test_options_fields_reject_missing_unmirrored_field() {
        let mut options = core_options_structs()
            .into_iter()
            .find(|options| options.name == "WriteOptions")
            .unwrap();
        let spec = JAVA_OPTIONS_FIELDS
            .iter()
            .find(|spec| spec.name == options.name)
            .unwrap();
        options.unmirrored.clear();
        let err = select_options_fields(&options, spec).unwrap_err();
        assert_eq!(
            err.to_string(),
            "core WriteOptions is missing Java unmirrored field `checksum`"
        );
    }

    #[test]
    fn test_write_checksum_java_generation() {
        let spec = write_checksum_spec().unwrap();
        let rendered = Environment::new()
            .render_str(
                &include_str!("java/write_checksum_java.j2").replace("\r\n", "\n"),
                context! {
                    algorithms => Serde(checksum::CHECKSUM_ALGORITHMS),
                    write_names => Serde(&spec.write_names),
                    algorithm_tag => spec.algorithm_tag,
                    digest_tag => spec.digest_tag,
                },
            )
            .unwrap();
        assert!(rendered.contains("public final class WriteChecksum {"));
        assert!(rendered.contains("public static WriteChecksum any()"));
        assert!(rendered.contains("public static WriteChecksum algorithm(String algorithm)"));
        assert!(
            rendered
                .contains("public static WriteChecksum expected(String algorithm, byte[] digest)")
        );
        assert!(
            rendered.contains("public static WriteChecksum expected(Metadata.Checksum checksum)")
        );
        for &(name, _) in checksum::CHECKSUM_ALGORITHMS {
            assert!(rendered.contains(&format!("{{@code {name}}}")));
        }

        let duplicate = &[
            ("Algo", WriteChecksumForm::Algorithm),
            ("Other", WriteChecksumForm::Algorithm),
        ];
        assert!(
            write_checksum_variant(duplicate, WriteChecksumForm::Algorithm)
                .unwrap_err()
                .to_string()
                .contains("Java needs one `WriteChecksum` variant of form Algorithm")
        );
    }

    fn core_metadata_fields() -> Vec<metadata::MetadataAccessor> {
        let source = crate::workspace_dir().join("rust/core/src/types/metadata.rs");
        metadata::parse_accessors(&source).expect("core metadata must parse")
    }

    #[test]
    fn test_metadata_fields_follow_core_order() {
        let fields = build_metadata_fields(core_metadata_fields()).unwrap();
        let names: Vec<_> = fields.iter().map(|field| field.camel.as_str()).collect();
        assert_eq!(
            names,
            [
                "mode",
                "current",
                "deleted",
                "cacheControl",
                "contentLength",
                "contentMd5",
                "contentType",
                "contentEncoding",
                "contentLanguage",
                "lastModified",
                "etag",
                "contentDisposition",
                "version",
                "userMetadata",
                "checksum",
            ]
        );
    }

    #[test]
    fn test_metadata_fields_reject_missing_field() {
        let mut parsed = core_metadata_fields();
        parsed.retain(|field| field.name != "content_type");
        let err = build_metadata_fields(parsed).unwrap_err();
        assert_eq!(
            err.to_string(),
            "core Metadata is missing Java field `content_type`"
        );
    }

    #[test]
    fn test_metadata_fields_reject_duplicate_field() {
        let mut parsed = core_metadata_fields();
        parsed.push(metadata::MetadataAccessor {
            name: "is_deleted".to_owned(),
            output: syn::parse_quote!(-> bool),
            doc: String::new(),
        });
        let err = build_metadata_fields(parsed).unwrap_err();
        assert_eq!(
            err.to_string(),
            "core Metadata contains duplicate Java field `is_deleted`"
        );
    }

    #[test]
    fn test_metadata_fields_reject_mismatched_kind() {
        let mut parsed = core_metadata_fields();
        parsed
            .iter_mut()
            .find(|field| field.name == "mode")
            .unwrap()
            .output = syn::parse_quote!(-> u64);
        let err = build_metadata_fields(parsed).unwrap_err();
        assert_eq!(
            err.to_string(),
            "core Metadata field `mode` has kind U64; Java requires Mode"
        );
    }

    #[test]
    fn test_metadata_jni_constructor_descriptor() {
        let fields = build_metadata_fields(core_metadata_fields()).unwrap();
        let rendered = Environment::new()
            .render_str(
                &include_str!("java/metadata_rs.j2").replace("\r\n", "\n"),
                context! {
                    fields => Serde(&fields),
                    algorithms => Serde(checksum::CHECKSUM_ALGORITHMS),
                },
            )
            .unwrap();
        assert!(rendered.contains(
            "\"(ILjava/lang/Boolean;ZLjava/lang/String;JLjava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/time/Instant;Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;Ljava/util/Map;Lorg/apache/opendal/Metadata$Checksum;)V\""
        ));
    }

    #[test]
    fn test_service_config_docs_translate_core_references() {
        let service_config = fs::read_to_string(
            crate::workspace_dir()
                .join("bindings/java/src/main/java/org/apache/opendal/ServiceConfig.java"),
        )
        .unwrap();
        for forbidden in [
            "ErrorKind::",
            "Operator::new",
            "HfBuilder::",
            "Builder::build",
            "<code>ConfigInvalid</code>",
        ] {
            assert!(
                !service_config.contains(forbidden),
                "ServiceConfig.java still contains `{forbidden}`"
            );
        }
        assert!(service_config.contains("briefly return {@link OpenDALException.Code#NotFound}"));
        assert!(service_config.contains("through {@link Operator}, fails with"));
        assert!(service_config.contains("{@link OpenDALException.Code#ConfigInvalid}"));
        let field = Config {
            name: "root".to_string(),
            value: ConfigType::String,
            optional: true,
            deprecated: None,
            comments: "Builder::build will return error if not set.".to_string(),
            group: None,
            default_value: None,
            example: None,
            minimal: false,
        };
        let rendered = make_field(Serde(field), &[]).unwrap();
        assert!(rendered.contains("Building the operator will return error if not set."));
        assert!(!rendered.contains("Builder::build"));
        assert!(
            service_config.contains(
                "<a href=\"https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html#method.max_capacity\"><code>moka::future::CacheBuilder::max_capacity</code></a>"
            )
        );
    }
}
