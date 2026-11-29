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

//! Generator for the Node.js binding.

use super::capability::{self, CapabilityField};
use super::core_options::{self, OptionField, OptionKind, OptionsStruct};
use super::metadata::{self, MetadataKind};
use super::rustdoc::rewrite_code_spans;
use anyhow::{Result, bail};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::Serialize;
use std::fs;
use std::path::Path;

pub fn generate(workspace_dir: &Path) -> Result<()> {
    generate_capability(workspace_dir)?;
    generate_metadata(workspace_dir)?;
    generate_options(workspace_dir)
}

/// Render `bindings/nodejs/src/capability.rs` from
/// `core/core/src/types/capability.rs`, so that the JS `Capability` exposes
/// every core capability field with its core doc comment.
///
/// `generated.d.ts` is derived from this file by `napi build`.
fn generate_capability(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("core/core/src/types/capability.rs");
    let fields = capability::parse(&source)?;

    let mut env = Environment::new();
    env.add_template("capability_rs", include_str!("nodejs/capability_rs.j2"))?;
    let rendered = env
        .get_template("capability_rs")?
        .render(context! { fields => Serde(&fields) })?;

    let output = workspace_dir.join("bindings/nodejs/src/capability.rs");
    fs::write(output, format!("{rendered}\n"))?;
    Ok(())
}

/// Render model for one accessor of the JS `Metadata` class. Every per-kind
/// decision is precomputed in `metadata_field` so the template stays purely
/// structural.
#[derive(Serialize)]
struct MetadataField {
    /// snake_case accessor name, as in core. napi exposes it in camelCase.
    name: String,
    /// The core return shape; the template adds `isFile()` and
    /// `isDirectory()` after `mode`.
    kind: MetadataKind,
    /// First paragraph of the core accessor doc, unless it does not hold for
    /// the JS form.
    doc: String,
    /// Extra doc paragraph for shapes whose JS form needs explaining, empty
    /// when none.
    note: String,
    /// `getter` for a JS property, empty for a JS method.
    napi: String,
    /// Rust return type of the napi accessor.
    rs_type: String,
    /// Expression that converts the core value, reading from `self.0`.
    rs_expr: String,
}

/// Render `bindings/nodejs/src/metadata.rs` from the accessors of
/// `core/core/src/types/metadata.rs`, so that the JS `Metadata` exposes every
/// core accessor with its core doc comment.
///
/// `generated.d.ts` is derived from this file by `napi build`.
fn generate_metadata(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("core/core/src/types/metadata.rs");
    let fields: Vec<MetadataField> = metadata::parse(&source)?
        .into_iter()
        .map(metadata_field)
        .collect();

    let mut env = Environment::new();
    env.add_template("metadata_rs", include_str!("nodejs/metadata_rs.j2"))?;
    let rendered = env
        .get_template("metadata_rs")?
        .render(context! { fields => Serde(&fields) })?;

    let output = workspace_dir.join("bindings/nodejs/src/metadata.rs");
    fs::write(output, format!("{rendered}\n"))?;
    Ok(())
}

/// Precompute how one core accessor surfaces in JS.
///
/// This table is the only place that maps a core return shape to its JS
/// form. It keeps the types the binding exposed before codegen, so existing
/// code sees no change: booleans are methods like `fs.Stats#isFile()`,
/// everything else is a nullable getter, timestamps are RFC 3339 strings, and
/// user metadata is a plain object. The match is exhaustive, so a new shape
/// in `metadata.rs` fails to compile here until it is mapped.
fn metadata_field(f: metadata::MetadataField) -> MetadataField {
    let name = f.name;
    let mut doc = f.doc;
    let getter = "getter".to_string();
    let method = String::new();

    let (napi, rs_type, rs_expr, note) = match f.kind {
        MetadataKind::Mode => (
            getter,
            "Option<crate::EntryMode>",
            format!("Some(self.0.{name}().into())"),
            "",
        ),
        MetadataKind::Bool => (method, "bool", format!("self.0.{name}()"), ""),
        MetadataKind::U64 => (getter, "Option<u64>", format!("Some(self.0.{name}())"), ""),
        MetadataKind::OptionBool => (
            method,
            "Option<bool>",
            format!("self.0.{name}()"),
            "Returns `null` when the service does not report it.",
        ),
        MetadataKind::OptionStr => (
            getter,
            "Option<String>",
            format!("self.0.{name}().map(|v| v.to_string())"),
            "",
        ),
        MetadataKind::OptionTimestamp => (
            getter,
            "Option<String>",
            format!("self.0.{name}().map(|v| v.to_string())"),
            "The time is formatted as RFC 3339, like `1996-12-19T16:39:57Z`.",
        ),
        MetadataKind::OptionUserMetadata => {
            // Core returns a borrowed view, while JS receives a copy, so the
            // core doc would be misleading here.
            doc = format!(
                "Return a copy of this entry's {} as a plain object, or `null` when absent.",
                name.replace('_', " ")
            );
            (
                getter,
                "Option<std::collections::HashMap<String, String>>",
                format!(
                    "self.0.{name}().map(|m| \
                     m.into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())"
                ),
                "Each read returns a new object, so mutating it does not update this `Metadata`.",
            )
        }
    };

    MetadataField {
        name,
        kind: f.kind,
        doc,
        note: note.to_string(),
        napi,
        rs_type: rs_type.to_string(),
        rs_expr,
    }
}

/// A core options struct that JS exposes, and the module it renders to.
struct JsOptions {
    /// The core struct name, which the napi struct keeps.
    name: &'static str,
    /// The module under `bindings/nodejs/src/options/`.
    module: &'static str,
    /// The core fields that JS exposes, in JS order, with the core kind that
    /// their JS type was chosen for.
    ///
    /// A core field missing here is not exposed in JS, and the conversion
    /// sets it to its default. Generation fails when core changes the kind of
    /// an exposed field, so the JS type never changes silently.
    fields: &'static [(&'static str, OptionKind)],
}

const LIST_OPTIONS: JsOptions = JsOptions {
    name: "ListOptions",
    module: "list",
    fields: &[
        ("limit", OptionKind::OptionUsize),
        ("start_after", OptionKind::OptionString),
        ("recursive", OptionKind::Bool),
        ("versions", OptionKind::Bool),
        ("deleted", OptionKind::Bool),
    ],
};

const STAT_OPTIONS: JsOptions = JsOptions {
    name: "StatOptions",
    module: "stat",
    fields: &[
        ("version", OptionKind::OptionString),
        ("if_match", OptionKind::OptionString),
        ("if_none_match", OptionKind::OptionString),
        ("if_modified_since", OptionKind::OptionTimestamp),
        ("if_unmodified_since", OptionKind::OptionTimestamp),
        ("override_content_type", OptionKind::OptionString),
        ("override_cache_control", OptionKind::OptionString),
        ("override_content_disposition", OptionKind::OptionString),
    ],
};

const DELETE_OPTIONS: JsOptions = JsOptions {
    name: "DeleteOptions",
    module: "delete",
    fields: &[
        ("version", OptionKind::OptionString),
        ("recursive", OptionKind::Bool),
        ("if_match", OptionKind::OptionString),
    ],
};

/// Render model for one field of a napi options object.
#[derive(Serialize)]
struct OptionsField {
    /// snake_case name, as in core. napi exposes it in camelCase.
    name: String,
    /// Rust type of the napi field. napi-rs derives the TS type from it.
    rs_type: &'static str,
    /// The core doc comment, one entry per line, followed by the JS note of
    /// the field's kind, if any.
    doc: Vec<String>,
}

/// One field of the core options literal that the conversion builds.
#[derive(Serialize)]
struct OptionsConversion {
    name: String,
    /// Expression that reads the JS value from `value`.
    expr: String,
}

/// Render `bindings/nodejs/src/options/<module>.rs` for each core options
/// struct that JS exposes, from `core/core/src/types/options.rs`.
///
/// `generated.d.ts` is derived from these files by `napi build`.
fn generate_options(workspace_dir: &Path) -> Result<()> {
    let parsed = core_options::parse(&workspace_dir.join("core/core/src/types/options.rs"))?;
    let capabilities = capability::parse(&workspace_dir.join("core/core/src/types/capability.rs"))?;

    let dir = workspace_dir.join("bindings/nodejs/src/options");
    fs::create_dir_all(&dir)?;
    for options in [&LIST_OPTIONS, &STAT_OPTIONS, &DELETE_OPTIONS] {
        let rendered = render_options(&parsed, options, &capabilities)?;
        fs::write(
            dir.join(format!("{}.rs", options.module)),
            format!("{rendered}\n"),
        )?;
    }
    Ok(())
}

fn render_options(
    parsed: &[OptionsStruct],
    options: &JsOptions,
    capabilities: &[CapabilityField],
) -> Result<String> {
    let struct_name = options.name;
    let Some(core) = parsed.iter().find(|core| core.name == struct_name) else {
        bail!("core has no options struct `{struct_name}`");
    };

    let mut fields = Vec::with_capacity(options.fields.len());
    let mut fallible = false;
    for &(name, kind) in options.fields {
        let Some(field) = core.fields.iter().find(|field| field.name == name) else {
            bail!("core {struct_name} has no field `{name}`");
        };
        if field.kind != kind {
            bail!(
                "core {struct_name}::{name} is {:?}, but its JS type was chosen for {kind:?}",
                field.kind
            );
        }
        let js = js_type(struct_name, field)?;
        fallible |= js.fallible;
        let mut doc = js_doc(&field.doc, options, capabilities);
        if !js.note.is_empty() {
            doc.push(String::new());
            doc.extend(js.note.iter().map(|line| line.to_string()));
        }
        fields.push(OptionsField {
            name: field.name.clone(),
            rs_type: js.rs_type,
            doc,
        });
    }

    // List every core field instead of ending with `..Default::default()`, so
    // a new core field fails to compile in the binding until this file is
    // regenerated, and the regenerated conversion shows it as unexposed.
    let mut conversions = Vec::with_capacity(core.fields.len());
    for field in &core.fields {
        let exposed = options.fields.iter().any(|&(name, _)| name == field.name);
        let expr = if exposed {
            js_type(struct_name, field)?.expr
        } else {
            "Default::default()".to_string()
        };
        conversions.push(OptionsConversion {
            name: field.name.clone(),
            expr,
        });
    }

    let mut env = Environment::new();
    env.add_template("options_rs", include_str!("nodejs/options_rs.j2"))?;
    Ok(env.get_template("options_rs")?.render(context! {
        name => struct_name,
        doc => js_doc(&core.doc, options, capabilities),
        fields => Serde(&fields),
        conversions => Serde(&conversions),
        fallible => fallible,
        has_unmirrored_fields => core.has_unmirrored_fields,
    })?)
}

/// How an exposed core option field surfaces in JS.
struct JsType {
    /// Rust type of the napi field.
    rs_type: &'static str,
    /// Expression that converts the napi field back to the core field.
    expr: String,
    /// Whether `expr` can fail, which makes the conversion a `TryFrom`.
    fallible: bool,
    /// Extra doc paragraph, one entry per line, for kinds whose JS form
    /// needs explaining.
    note: &'static [&'static str],
}

/// The napi type of an exposed core option field and the expression that
/// converts it back.
///
/// These keep the types the binding used before codegen: `limit` is a
/// `number` read as `u32`, so an explicit `0` reaches core as `Some(0)`, an
/// omitted boolean is `false`, and a timestamp is a string that must parse.
fn js_type(struct_name: &str, field: &OptionField) -> Result<JsType> {
    let name = &field.name;
    let infallible = |rs_type, expr| JsType {
        rs_type,
        expr,
        fallible: false,
        note: &[],
    };
    Ok(match field.kind {
        OptionKind::OptionUsize => {
            infallible("Option<u32>", format!("value.{name}.map(|v| v as usize)"))
        }
        OptionKind::OptionString => infallible("Option<String>", format!("value.{name}")),
        OptionKind::Bool => infallible("Option<bool>", format!("value.{name}.unwrap_or_default()")),
        // Laid out as rustfmt formats the chain inside the struct literal.
        OptionKind::OptionTimestamp => JsType {
            rs_type: "Option<String>",
            expr: format!(
                "value\n                .{name}\n                \
                 .map(|v| super::parse_timestamp(&v, \"{}\"))\n                \
                 .transpose()?",
                heck::AsLowerCamelCase(name)
            ),
            fallible: true,
            note: &[
                "Pass an ISO 8601 string, such as `2024-01-01T00:00:00Z` or the result",
                "of `Date.prototype.toISOString()`. A string that does not parse fails",
                "the operation.",
            ],
        },
        kind => bail!("core {struct_name}::{name} is {kind:?}, which has no JS type yet"),
    })
}

/// The core doc comment as it reads in JS. napi-rs copies it into
/// `generated.d.ts`.
///
/// Rustdoc links to code become plain code spans. Reference links to the
/// conditional operations specification point to its website page. Other
/// crate reference links keep their label.
///
/// Code spans that name a JS property use its JS name (see [`js_code_span`]).
/// OpenDAL error kinds appear in the JS error message.
fn js_doc(lines: &[String], options: &JsOptions, capabilities: &[CapabilityField]) -> Vec<String> {
    let mut doc = String::new();
    for line in lines {
        let line = rewrite_code_spans(&render_crate_reference_links(line), |code| {
            js_code_span(code, options, capabilities)
        });
        doc.push_str(&line.replace(
            "`crate::ErrorKind::Unsupported`",
            "an error whose message includes `Unsupported`",
        ));
        doc.push('\n');
    }

    for kind in ["NotFound", "ConditionNotMatch", "Conflict"] {
        let reference = format!("`crate::ErrorKind::{kind}`");
        let error = format!("an error whose message includes `{kind}`");
        doc = doc
            .replace(
                &format!("returns {reference}"),
                &format!("produces {error}"),
            )
            .replace(
                &format!("returns\n{reference}"),
                &format!("produces\n{error}"),
            )
            .replace(&reference, &error);
    }
    doc.split_terminator('\n').map(str::to_owned).collect()
}

/// Render the known specification link and keep only the label of other
/// reference-style links to crate items.
fn render_crate_reference_links(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(pos) = rest.find("][crate::") {
        let target = &rest[pos + 2..];
        let (Some(open), Some(close)) = (rest[..pos].rfind('['), target.find(']')) else {
            break;
        };
        out.push_str(&rest[..open]);
        if &target[..close] == "crate::docs::specs::conditional_operations" {
            out.push_str(&rest[open..=pos]);
            out.push_str(
                "(https://opendal.apache.org/docs/specifications/conditional-operations/)",
            );
        } else {
            out.push_str(&rest[open + 1..pos]);
        }
        rest = &target[close + 1..];
    }
    out.push_str(rest);
    out
}

/// The JS name of a code span that names a property of the Node.js surface,
/// or `None` to keep the code span as written.
///
/// napi-rs exposes snake_case Rust names in lower camel case, so an exposed
/// field of these options like `start_after` reads `startAfter`, and a core
/// capability like `Capability::list_with_start_after` reads
/// `Capability.listWithStartAfter`, the getter on the JS `Capability` that
/// `op.capability()` returns.
fn js_code_span(
    code: &str,
    options: &JsOptions,
    capabilities: &[CapabilityField],
) -> Option<String> {
    if options.fields.iter().any(|&(name, _)| name == code) {
        return Some(heck::AsLowerCamelCase(code).to_string());
    }
    let name = code
        .strip_prefix("crate::")
        .unwrap_or(code)
        .strip_prefix("Capability::")?;
    capabilities
        .iter()
        .any(|f| f.name == name)
        .then(|| format!("Capability.{}", heck::AsLowerCamelCase(name)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, kind: MetadataKind) -> MetadataField {
        metadata_field(metadata::MetadataField {
            name: name.to_string(),
            kind,
            doc: "Doc.".to_string(),
        })
    }

    #[test]
    fn test_metadata_predicates_are_methods() {
        assert_eq!(field("is_deleted", MetadataKind::Bool).napi, "");
        assert_eq!(field("is_current", MetadataKind::OptionBool).napi, "");
        assert_eq!(field("etag", MetadataKind::OptionStr).napi, "getter");
        assert_eq!(field("mode", MetadataKind::Mode).napi, "getter");
    }

    #[test]
    fn test_metadata_keeps_existing_js_types() {
        let cases = [
            ("mode", MetadataKind::Mode, "Option<crate::EntryMode>"),
            ("content_length", MetadataKind::U64, "Option<u64>"),
            (
                "last_modified",
                MetadataKind::OptionTimestamp,
                "Option<String>",
            ),
            (
                "user_metadata",
                MetadataKind::OptionUserMetadata,
                "Option<std::collections::HashMap<String, String>>",
            ),
        ];
        for (name, kind, rs_type) in cases {
            assert_eq!(field(name, kind).rs_type, rs_type, "{name}");
        }
    }

    #[test]
    fn test_render_core_metadata() {
        let source = crate::workspace_dir().join("core/core/src/types/metadata.rs");
        let fields: Vec<MetadataField> = metadata::parse(&source)
            .unwrap()
            .into_iter()
            .map(metadata_field)
            .collect();

        let mut env = Environment::new();
        env.add_template("metadata_rs", include_str!("nodejs/metadata_rs.j2"))
            .unwrap();
        let rendered = env
            .get_template("metadata_rs")
            .unwrap()
            .render(context! { fields => Serde(&fields) })
            .unwrap();

        for expected in [
            "#[napi]\n    pub fn is_file(&self) -> bool",
            "#[napi]\n    pub fn is_directory(&self) -> bool",
            "#[napi]\n    pub fn is_current(&self) -> Option<bool>",
            "#[napi(getter)]\n    pub fn content_language(&self) -> Option<String>",
        ] {
            assert!(rendered.contains(expected), "missing `{expected}`");
        }
        assert!(!rendered.contains("pub fn is_dir(&self)"));
        // JS receives a copy of user metadata, not core's borrowed view.
        assert!(!rendered.contains("borrowed"));
    }

    fn core_options(name: &str) -> OptionsStruct {
        let source = crate::workspace_dir().join("core/core/src/types/options.rs");
        core_options::parse(&source)
            .unwrap()
            .into_iter()
            .find(|options| options.name == name)
            .unwrap()
    }

    fn core_capabilities() -> Vec<CapabilityField> {
        capability::parse(&crate::workspace_dir().join("core/core/src/types/capability.rs"))
            .unwrap()
    }

    fn render(core: OptionsStruct, options: &JsOptions) -> Result<String> {
        render_options(&[core], options, &core_capabilities())
    }

    /// The napi struct, which napi-rs turns into `generated.d.ts`.
    fn napi_struct(rendered: &str) -> &str {
        let start = rendered.find("#[napi(object)]").unwrap();
        let end = rendered[start..].find("\n}\n").unwrap();
        &rendered[start..start + end]
    }

    /// The doc lines of one napi field, without their `///` prefix.
    fn field_doc<'a>(rendered: &'a str, field: &str) -> Vec<&'a str> {
        let napi = napi_struct(rendered);
        let end = napi.find(&format!("    pub {field}: ")).unwrap();
        let mut doc: Vec<&str> = napi[..end]
            .lines()
            .rev()
            .take_while(|line| line.starts_with("    ///"))
            .map(|line| line.trim_start_matches("    ///").trim_start())
            .collect();
        doc.reverse();
        doc
    }

    #[test]
    fn test_options_new_core_field_is_not_exposed() {
        for options in [&LIST_OPTIONS, &STAT_OPTIONS, &DELETE_OPTIONS] {
            let core = core_options(options.name);
            let mut mutated = core.clone();
            mutated.fields.insert(
                0,
                core_options::OptionField {
                    name: "fake_option".to_string(),
                    kind: OptionKind::OptionString,
                    doc: vec!["A fake option.".to_string()],
                },
            );

            let before = render(core, options).unwrap();
            let after = render(mutated, options).unwrap();
            assert_eq!(
                napi_struct(&before),
                napi_struct(&after),
                "{}",
                options.name
            );
            assert!(!before.contains("fake_option"), "{}", options.name);
            assert!(
                after.contains("fake_option: Default::default(),"),
                "{}",
                options.name
            );
        }
    }

    #[test]
    fn test_options_reject_unknown_shapes() {
        let mut missing = core_options("ListOptions");
        missing.fields.retain(|field| field.name != "limit");
        let err = render(missing, &LIST_OPTIONS).unwrap_err().to_string();
        assert!(err.contains("ListOptions has no field `limit`"), "{err}");

        let mut missing = core_options("StatOptions");
        missing.fields.retain(|field| field.name != "if_match");
        let err = render(missing, &STAT_OPTIONS).unwrap_err().to_string();
        assert!(err.contains("StatOptions has no field `if_match`"), "{err}");

        let mut missing = core_options("DeleteOptions");
        missing.fields.retain(|field| field.name != "recursive");
        let err = render(missing, &DELETE_OPTIONS).unwrap_err().to_string();
        assert!(
            err.contains("DeleteOptions has no field `recursive`"),
            "{err}"
        );

        // A kind change must fail, whether or not JS supports the new kind:
        // `limit` must not change its JS type, `startAfter` must not turn
        // into a boolean, `ifModifiedSince` must keep being parsed, and the
        // delete `recursive` must stay a boolean.
        for (options, name, kind, expected) in [
            (
                &LIST_OPTIONS,
                "limit",
                OptionKind::OptionU64,
                "ListOptions::limit is OptionU64",
            ),
            (
                &LIST_OPTIONS,
                "start_after",
                OptionKind::Bool,
                "ListOptions::start_after is Bool",
            ),
            (
                &STAT_OPTIONS,
                "if_modified_since",
                OptionKind::OptionString,
                "StatOptions::if_modified_since is OptionString",
            ),
            (
                &STAT_OPTIONS,
                "version",
                OptionKind::OptionTimestamp,
                "StatOptions::version is OptionTimestamp",
            ),
            (
                &DELETE_OPTIONS,
                "recursive",
                OptionKind::OptionString,
                "DeleteOptions::recursive is OptionString",
            ),
        ] {
            let mut changed = core_options(options.name);
            let field = changed.fields.iter_mut().find(|f| f.name == name).unwrap();
            field.kind = kind;
            let err = render(changed, options).unwrap_err().to_string();
            assert!(err.contains(expected), "{err}");
        }
    }

    #[test]
    fn test_list_options_docs_come_from_core() {
        let mut core = core_options("ListOptions");
        core.doc = vec!["Struct doc from core.".to_string()];
        let limit = core.fields.iter_mut().find(|f| f.name == "limit").unwrap();
        limit.doc = vec![
            "First line.".to_string(),
            String::new(),
            "Third line.".to_string(),
        ];

        let rendered = render(core, &LIST_OPTIONS).unwrap();
        assert!(rendered.contains("/// Struct doc from core.\n#[napi(object)]"));
        assert!(rendered.contains(
            "    /// First line.\n    ///\n    /// Third line.\n    pub limit: Option<u32>,"
        ));
    }

    #[test]
    fn test_options_keep_existing_js_fields() {
        // The members and order of each struct in `generated.d.ts` on main,
        // and the core fields that JS does not expose.
        for (options, expected, unexposed) in [
            (
                &STAT_OPTIONS,
                &[
                    "version: Option<String>,",
                    "if_match: Option<String>,",
                    "if_none_match: Option<String>,",
                    "if_modified_since: Option<String>,",
                    "if_unmodified_since: Option<String>,",
                    "override_content_type: Option<String>,",
                    "override_cache_control: Option<String>,",
                    "override_content_disposition: Option<String>,",
                ][..],
                &["if_version_match", "if_version_not_match", "checksum"][..],
            ),
            (
                &DELETE_OPTIONS,
                &[
                    "version: Option<String>,",
                    "recursive: Option<bool>,",
                    "if_match: Option<String>,",
                ][..],
                &[
                    "if_none_match",
                    "if_version_match",
                    "if_version_not_match",
                    "if_not_changed",
                ][..],
            ),
        ] {
            let name = options.name;
            let rendered = render(core_options(name), options).unwrap();
            let fields: Vec<&str> = napi_struct(&rendered)
                .lines()
                .filter_map(|line| line.strip_prefix("    pub "))
                .collect();
            assert_eq!(fields, expected, "{name}");
            for unexposed in unexposed {
                assert!(
                    rendered.contains(&format!("            {unexposed}: Default::default(),\n")),
                    "{name}::{unexposed}"
                );
            }
        }
    }

    #[test]
    fn test_delete_options_conversion() {
        let rendered = render(core_options("DeleteOptions"), &DELETE_OPTIONS).unwrap();
        assert!(
            rendered.contains("impl From<DeleteOptions> for opendal::options::DeleteOptions {")
        );
        assert!(!rendered.contains("TryFrom"));
        // The conversion on main: strings pass through, and an omitted
        // `recursive` deletes a single object.
        for line in [
            "            version: value.version,\n",
            "            recursive: value.recursive.unwrap_or_default(),\n",
            "            if_match: value.if_match,\n",
        ] {
            assert!(rendered.contains(line), "{line}");
        }
    }

    #[test]
    fn test_options_conversion_parses_timestamps() {
        let stat = render(core_options("StatOptions"), &STAT_OPTIONS).unwrap();
        assert!(stat.contains("impl TryFrom<StatOptions> for opendal::options::StatOptions {"));
        for (name, js) in [
            ("if_modified_since", "ifModifiedSince"),
            ("if_unmodified_since", "ifUnmodifiedSince"),
        ] {
            assert!(stat.contains(&format!(
                "            {name}: value\n                .{name}\n                \
                 .map(|v| super::parse_timestamp(&v, \"{js}\"))\n                \
                 .transpose()?,\n"
            )));
            // The JS note follows the core doc as its own paragraph.
            let doc = field_doc(&stat, name);
            let note = doc.iter().rposition(|line| line.is_empty()).unwrap() + 1;
            let note = doc[note..].join(" ");
            assert!(note.contains("ISO 8601"), "{name}: {note}");
            assert!(
                note.contains("`Date.prototype.toISOString()`"),
                "{name}: {note}"
            );
        }
        for name in [
            "version",
            "if_match",
            "if_none_match",
            "override_content_type",
            "override_cache_control",
            "override_content_disposition",
        ] {
            assert!(stat.contains(&format!("            {name}: value.{name},\n")));
            assert!(
                !field_doc(&stat, name).join(" ").contains("ISO 8601"),
                "{name}"
            );
        }

        // A conversion that cannot fail stays a `From`.
        let list = render(core_options("ListOptions"), &LIST_OPTIONS).unwrap();
        assert!(list.contains("impl From<ListOptions> for opendal::options::ListOptions {"));
        assert!(!list.contains("TryFrom"));
    }

    #[test]
    fn test_js_doc_renders_rustdoc_links() {
        let lines = [
            "Rely on [`crate::layers::SimulateLayer`](crate::layers::SimulateLayer) and [`Self::recursive`].",
            "A [plain](https://opendal.apache.org) link and `code` stay.",
            "Read the [operation contract][crate::docs::specs::conditional_operations].",
            "and [`Capability::list_with_limit`][crate::Capability::list_with_limit]; [a][b] stays.",
        ]
        .map(String::from);
        assert_eq!(
            js_doc(&lines, &LIST_OPTIONS, &core_capabilities()),
            [
                "Rely on `crate::layers::SimulateLayer` and `Self::recursive`.",
                "A [plain](https://opendal.apache.org) link and `code` stay.",
                "Read the [operation contract](https://opendal.apache.org/docs/specifications/conditional-operations/).",
                "and `Capability.listWithLimit`; [a][b] stays.",
            ]
        );
    }

    #[test]
    fn test_js_doc_uses_js_names() {
        let lines = [
            "- Pagination: `limit`, `start_after`.",
            "Requires [`Capability::list_with_limit`](crate::Capability::list_with_limit).",
            "Requires [`crate::Capability::list_with_versions`] and `Capability::list_with_deleted`.",
            "Unknown `Capability::no_such_flag`, `start_after_key`, `glob`, and prose start_after stay.",
        ]
        .map(String::from);
        assert_eq!(
            js_doc(&lines, &LIST_OPTIONS, &core_capabilities()),
            [
                "- Pagination: `limit`, `startAfter`.",
                "Requires `Capability.listWithLimit`.",
                "Requires `Capability.listWithVersions` and `Capability.listWithDeleted`.",
                "Unknown `Capability::no_such_flag`, `start_after_key`, `glob`, and prose start_after stay.",
            ]
        );

        // Field names are translated only for the struct they belong to.
        let lines = ["Use `if_none_match`, not `start_after`.".to_string()];
        assert_eq!(
            js_doc(&lines, &STAT_OPTIONS, &core_capabilities()),
            ["Use `ifNoneMatch`, not `start_after`."]
        );
    }

    #[test]
    fn test_js_doc_describes_errors_by_message() {
        let lines = [
            "Fails with [`crate::ErrorKind::Unsupported`] when unsupported.",
            "The operation returns [`crate::ErrorKind::Unsupported`] when the",
            "A missing file returns [`crate::ErrorKind::NotFound`]. A failed condition returns",
            "[`crate::ErrorKind::ConditionNotMatch`]. Some calls also return `Unsupported`.",
            "A service conflict surfaces as [`crate::ErrorKind::Conflict`].",
            "An unrelated `crate::ErrorKind::PermissionDenied` stays.",
        ]
        .map(String::from);
        for options in [&LIST_OPTIONS, &STAT_OPTIONS, &DELETE_OPTIONS] {
            assert_eq!(
                js_doc(&lines, options, &core_capabilities()),
                [
                    "Fails with an error whose message includes `Unsupported` when unsupported.",
                    "The operation returns an error whose message includes `Unsupported` when the",
                    "A missing file produces an error whose message includes `NotFound`. A failed condition produces",
                    "an error whose message includes `ConditionNotMatch`. Some calls also return `Unsupported`.",
                    "A service conflict surfaces as an error whose message includes `Conflict`.",
                    "An unrelated `crate::ErrorKind::PermissionDenied` stays.",
                ],
                "{}",
                options.name
            );
        }
    }

    #[test]
    fn test_options_docs_describe_errors_by_message() {
        // Core's struct and field docs, as rendered for JS, for each struct.
        for (options, expected) in [
            (
                &LIST_OPTIONS,
                &[concat!(
                    "/// The operation fails with an error whose message includes `Unsupported` when an option\n",
                    "/// requires a capability that the operator lacks.\n",
                    "#[napi(object)]",
                )][..],
            ),
            (
                &STAT_OPTIONS,
                &[
                    "/// produces an error whose message includes `NotFound` for a missing file.",
                    "/// an error whose message includes `ConditionNotMatch`, and a condition the service does\n",
                    concat!(
                        "    /// an error whose message includes `ConditionNotMatch`; a missing file produces\n",
                        "    /// an error whose message includes `NotFound`. Only concrete ETag values are\n",
                    ),
                    concat!(
                        "/// not advertise through its capability returns\n",
                        "/// an error whose message includes `Unsupported`; OpenDAL never silently drops a\n",
                    ),
                    concat!(
                        "    /// The operation returns an error whose message includes `Unsupported` when the\n",
                        "    /// service does not advertise `Capability.statWithIfMatch`.\n",
                        "    pub if_match: Option<String>,",
                    ),
                    concat!(
                        "    /// The operation returns an error whose message includes `Unsupported` when the\n",
                        "    /// service does not advertise\n",
                        "    /// `Capability.statWithIfUnmodifiedSince`.\n",
                    ),
                ][..],
            ),
            (
                &DELETE_OPTIONS,
                &[
                    "/// an error whose message includes `Conflict`.\n",
                    "/// combination of conditions also returns `Unsupported`.\n",
                    "    /// delete with an error whose message includes `ConditionNotMatch`. Only concrete\n",
                    concat!(
                        "/// - A condition the service does not advertise through its capability fails\n",
                        "/// the delete with an error whose message includes `Unsupported`; OpenDAL never\n",
                    ),
                    concat!(
                        "    /// The operation returns an error whose message includes `Unsupported` when the\n",
                        "    /// service does not advertise `Capability.deleteWithIfMatch`.\n",
                        "    pub if_match: Option<String>,",
                    ),
                ][..],
            ),
        ] {
            let name = options.name;
            let rendered = render(core_options(name), options).unwrap();
            for expected in expected {
                assert!(rendered.contains(expected), "{name}: {expected}");
            }
            assert!(
                !rendered.contains("crate::ErrorKind::"),
                "{name}: {rendered}"
            );
        }
    }

    #[test]
    fn test_list_options_docs_use_js_names() {
        let rendered = render(core_options("ListOptions"), &LIST_OPTIONS).unwrap();
        // Core writes `start_after` as a plain code span in the struct doc and
        // the capability as a rustdoc link in the field doc.
        assert!(rendered.contains("/// - Pagination: `limit`, `startAfter`.\n"));
        assert!(rendered.contains(
            "    /// Setting this requires `Capability.listWithStartAfter`.\n    pub start_after: Option<String>,"
        ));
        for line in rendered
            .lines()
            .filter(|l| l.trim_start().starts_with("///"))
        {
            assert!(!line.contains("`start_after`"), "{line}");
            assert!(!line.contains("Capability::"), "{line}");
        }
    }

    #[test]
    fn test_options_docs_use_js_capability_names() {
        let specification_link = "[conditional operation specification](https://opendal.apache.org/docs/specifications/conditional-operations/)";
        // Core links each version or condition option to the capability that
        // it requires.
        for (options, expected) in [
            (
                &STAT_OPTIONS,
                &[
                    ("version", "`Capability.statWithVersion`"),
                    ("if_match", "`Capability.statWithIfMatch`"),
                    ("if_none_match", "`Capability.statWithIfNoneMatch`"),
                    ("if_modified_since", "`Capability.statWithIfModifiedSince`"),
                    (
                        "if_unmodified_since",
                        "`Capability.statWithIfUnmodifiedSince`",
                    ),
                ][..],
            ),
            (
                &DELETE_OPTIONS,
                &[
                    ("version", "`Capability.deleteWithVersion`"),
                    ("if_match", "`Capability.deleteWithIfMatch`"),
                ][..],
            ),
        ] {
            let rendered = render(core_options(options.name), options).unwrap();
            for (name, capability) in expected {
                let doc = field_doc(&rendered, name).join(" ");
                assert!(doc.contains(capability), "{name}: {doc}");
            }
            assert!(rendered.contains(&format!("/// See the {specification_link}\n")));
            // Rust capability paths and rustdoc link syntax stay out of the generated docs.
            for line in rendered
                .lines()
                .filter(|l| l.trim_start().starts_with("///"))
            {
                assert!(!line.contains("Capability::"), "{line}");
                assert!(
                    !line.replace(specification_link, "").contains('['),
                    "{line}"
                );
            }
        }
    }
}
