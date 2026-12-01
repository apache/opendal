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

use crate::generate::capability::{self, CapabilityField};
use crate::generate::core_options::{self, OptionKind, OptionsStruct};
use crate::generate::metadata::{self, MetadataKind};
use crate::generate::parser::{Config, ConfigType, Services, service_feature, sorted_services};
use crate::generate::rustdoc::rewrite_code_spans;
use anyhow::{Context, Result, bail};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use toml_edit::{DocumentMut, Item};

/// Naming of the service sets the PyPI wheels are built with per platform, for
/// example `services-platform-linux`.
const PLATFORM_FEATURE_PREFIX: &str = "services-platform-";

// Declarative layers with Python config schemas in python_config.j2.
const LAYER_CONFIGS: &[&str] = &[
    "concurrent_limit",
    "logging",
    "mime_guess",
    "retry",
    "timeout",
];

/// Subset of the `cargo metadata --format-version 1` output consumed here.
/// The schema is controlled by cargo, so only the fields this generator reads
/// are declared; serde ignores everything else.
#[derive(Deserialize)]
struct CargoMetadata {
    packages: Vec<MetadataPackage>,
    resolve: MetadataResolve,
}

#[derive(Deserialize)]
struct MetadataPackage {
    name: String,
    id: String,
}

#[derive(Deserialize)]
struct MetadataResolve {
    nodes: Vec<MetadataResolveNode>,
}

#[derive(Deserialize)]
struct MetadataResolveNode {
    id: String,
    features: Vec<String>,
}

fn cargo_metadata(workspace_dir: &Path, features: &[String]) -> Result<CargoMetadata> {
    let mut command = Command::new("cargo");
    command
        .arg("metadata")
        .arg("--format-version")
        .arg("1")
        .arg("--manifest-path")
        .arg(workspace_dir.join("bindings/python/Cargo.toml"));
    if !features.is_empty() {
        command.arg("--features").arg(features.join(","));
    }

    let output = command
        .output()
        .context("failed to run `cargo metadata` for bindings/python")?;
    if !output.status.success() {
        bail!(
            "`cargo metadata` failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    serde_json::from_slice(&output.stdout).context("failed to parse `cargo metadata` output")
}

/// Parse the `services-platform-*` feature names declared in the `[features]`
/// table of `bindings/python/Cargo.toml`.
fn platform_features(workspace_dir: &Path) -> Result<Vec<String>> {
    let manifest_path = workspace_dir.join("bindings/python/Cargo.toml");
    let manifest = fs::read_to_string(&manifest_path)
        .with_context(|| format!("failed to read {}", manifest_path.display()))?;
    let document = manifest
        .parse::<DocumentMut>()
        .with_context(|| format!("failed to parse {}", manifest_path.display()))?;
    let features = document
        .get("features")
        .and_then(Item::as_table)
        .with_context(|| format!("no [features] table in {}", manifest_path.display()))?;

    let mut platforms: Vec<String> = features
        .iter()
        .map(|(name, _)| name.to_string())
        .filter(|name| name.starts_with(PLATFORM_FEATURE_PREFIX))
        .collect();
    platforms.sort();
    if platforms.is_empty() {
        bail!(
            "no `{PLATFORM_FEATURE_PREFIX}*` feature declared in {}",
            manifest_path.display()
        );
    }

    Ok(platforms)
}

/// Resolve the facade features enabled across the PyPI wheel platforms.
/// `cargo metadata` only resolves features and never compiles, so services that
/// build on a subset of the wheel platforms, such as SFTP and Foyer, are still
/// resolved on every host.
///
/// The enabled services are read from the resolve node of the `opendal` facade
/// crate, whose `services-*` features are exactly one per service, instead of
/// the binding's own feature namespace, which also carries aggregate sets such
/// as `services-all` and `services-platform-*`.
fn enabled_facade_features(workspace_dir: &Path) -> Result<Vec<String>> {
    let platforms = platform_features(workspace_dir)?;
    let metadata = cargo_metadata(workspace_dir, &platforms)?;

    let package = metadata
        .packages
        .iter()
        .find(|package| package.name == "opendal")
        .with_context(|| "package `opendal` not found in `cargo metadata` output")?;
    let node = metadata
        .resolve
        .nodes
        .into_iter()
        .find(|node| node.id == package.id)
        .with_context(|| "resolve node for `opendal` not found in `cargo metadata` output")?;
    Ok(node.features)
}

pub fn generate(workspace_dir: PathBuf, services: Services) -> Result<()> {
    let features = enabled_facade_features(&workspace_dir)?;
    // Service keys are directory names under core/services, which mix `-` and
    // `_` (e.g. `aliyun-drive` vs `mini_moka`), so normalize both sides.
    let enabled_services: HashSet<String> = features
        .iter()
        .filter_map(|name| name.strip_prefix("services-"))
        .map(|service| service.replace('-', "_"))
        .collect();
    if enabled_services.is_empty() {
        bail!("no `services-*` feature enabled by the `{PLATFORM_FEATURE_PREFIX}*` features");
    }
    let srvs = sorted_services(services, |srv| {
        enabled_services.contains(&srv.replace('-', "_"))
    });
    let layers: Vec<_> = LAYER_CONFIGS
        .iter()
        .copied()
        .filter(|name| features.contains(&format!("layers-{}", snake_to_kebab_case(name))))
        .collect();
    let mut env = Environment::new();
    env.add_template("python", include_str!("python.j2"))?;
    env.add_template("python_config", include_str!("python_config.j2"))?;
    env.add_function("snake_to_kebab_case", snake_to_kebab_case);
    env.add_function("service_to_feature", service_feature);
    env.add_function("service_to_pascal", service_to_pascal);
    env.add_function("make_python_type", make_python_type);
    env.add_function("make_pydoc_param_header", make_pydoc_param_header);
    env.add_function("make_pydoc_param", make_pydoc_param);
    env.add_function("make_config_field_type", make_config_field_type);
    env.add_function("make_config_field_doc", make_config_field_doc);
    env.add_function("config_field_is_required", config_field_is_required);

    // Map-valued config fields per service. `from_config` converts a dict to
    // a JSON object string only for these fields. `Services` is a `HashMap`,
    // so sort by service name to keep the generated file stable.
    let mut map_fields: Vec<(String, Vec<String>)> = srvs
        .iter()
        .filter_map(|(name, srv)| {
            let fields: Vec<String> = srv
                .config
                .iter()
                .filter(|config| config.value == ConfigType::HashMap)
                .map(|config| config.name.clone())
                .collect();
            (!fields.is_empty()).then(|| (name.clone(), fields))
        })
        .collect();
    map_fields.sort();

    // Generate the `Scheme` enum and the map-field lookup (Rust).
    let tmpl = env.get_template("python")?;
    let output = workspace_dir.join("bindings/python/src/services.rs");
    let mut rendered = tmpl.render(context! {
        srvs => Serde(&srvs),
        map_fields => Serde(&map_fields),
    })?;
    if !rendered.ends_with('\n') {
        rendered.push('\n');
    }
    fs::write(output, rendered)?;

    // Generate the service, context, and layer config TypedDicts (Python).
    let tmpl = env.get_template("python_config")?;
    let output = workspace_dir.join("bindings/python/python/opendal/config.py");
    let mut rendered = tmpl.render(context! { srvs => Serde(&srvs), layers => Serde(&layers) })?;
    if !rendered.ends_with('\n') {
        rendered.push('\n');
    }
    fs::write(output, rendered)?;

    // Generate the operator options that come from core (Rust), then the
    // typed operator options TypedDicts (Python).
    let generated = generate_options_rs(&workspace_dir)?;
    generate_options_py(&workspace_dir, &generated)?;

    // Generate the `Capability` pyclass (Rust) from core.
    generate_capability(&workspace_dir)?;

    // Generate the `Metadata` pyclass (Rust) from core.
    generate_metadata(&workspace_dir)?;

    Ok(())
}

/// Render `bindings/python/src/capability.rs` from
/// `core/core/src/types/capability.rs`, so that every core capability field is
/// exposed with its core doc comment and nothing is maintained by hand.
///
/// The `.pyi` stub is derived from this pyclass by `just stub-gen`.
fn generate_capability(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("core/core/src/types/capability.rs");
    let fields = capability::parse(&source)?;

    let mut env = Environment::new();
    env.add_template("capability_rs", include_str!("python/capability_rs.j2"))?;
    let rendered = env
        .get_template("capability_rs")?
        .render(context! { fields => Serde(&fields) })?;

    let output = workspace_dir.join("bindings/python/src/capability.rs");
    fs::write(output, format!("{rendered}\n"))?;
    Ok(())
}

/// Render model handed to the `Metadata` template. Every per-kind decision is
/// precomputed in `metadata_field` so the template stays purely structural.
#[derive(Debug, Serialize)]
struct MetadataField {
    /// Accessor name in snake_case, exactly as written in core.
    name: String,
    /// First paragraph of the core accessor doc.
    doc: String,
    /// Rust return type of the getter, as converted to Python by PyO3.
    py_type: &'static str,
    /// Expression that produces the getter value from the core metadata.
    py_value: String,
    /// `format!` placeholder used for this accessor in `__repr__`.
    repr_fmt: Option<&'static str>,
}

/// Map one core accessor to its Python getter.
fn metadata_field(accessor: metadata::MetadataAccessor) -> Result<MetadataField> {
    if accessor.name == "checksum" && accessor.output == syn::parse_quote!(-> Option<Checksum>) {
        return Ok(MetadataField {
            name: accessor.name,
            doc: "Return the full-object checksum as (algorithm, raw digest bytes), or None."
                .to_string(),
            py_type: "Option<(&'static str, Vec<u8>)>",
            py_value: "self.0.checksum().and_then(options::checksum_into_python)".to_string(),
            repr_fmt: None,
        });
    }

    let f = accessor.into_field()?;
    let name = &f.name;
    let mut doc = f.doc;
    let (py_type, py_value, repr_fmt) = match f.kind {
        MetadataKind::Mode => (
            "EntryMode",
            format!("EntryMode::new(self.0.{name}())"),
            "{}",
        ),
        MetadataKind::Bool => ("bool", format!("self.0.{name}()"), "{}"),
        MetadataKind::U64 => ("u64", format!("self.0.{name}()"), "{}"),
        MetadataKind::OptionBool => ("Option<bool>", format!("self.0.{name}()"), "{:?}"),
        MetadataKind::OptionStr => ("Option<&str>", format!("self.0.{name}()"), "{:?}"),
        MetadataKind::OptionTimestamp => (
            "Option<jiff::Timestamp>",
            format!("self.0.{name}().map(utils::timestamp_to_jiff)"),
            "{:?}",
        ),
        MetadataKind::OptionUserMetadata => {
            // Core returns a borrowed view, while Python receives an owned copy,
            // so the core doc would be misleading here.
            doc = format!(
                "Return a copy of this entry's {} as a dict.",
                name.replace('_', " ")
            );
            (
                "Option<std::collections::HashMap<String, String>>",
                format!(
                    "self.0.{name}().map(|metadata| {{ metadata.into_iter().map(|(key, value)| (key.to_string(), value.to_string())).collect() }})"
                ),
                "{:?}",
            )
        }
    };

    Ok(MetadataField {
        name: f.name,
        doc,
        py_type,
        py_value,
        repr_fmt: Some(repr_fmt),
    })
}

/// Render `bindings/python/src/metadata.rs` from
/// `core/core/src/types/metadata.rs`, including the Python checksum mapping.
///
/// The derived `is_file` and `is_dir` getters are part of the template, and
/// the `.pyi` stub is derived from this pyclass by `just stub-gen`.
fn generate_metadata(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("core/core/src/types/metadata.rs");
    let fields: Vec<MetadataField> = metadata::parse_accessors(&source)?
        .into_iter()
        .map(metadata_field)
        .collect::<Result<_>>()?;

    let mut env = Environment::new();
    env.add_template("metadata_rs", include_str!("python/metadata_rs.j2"))?;
    let rendered = env
        .get_template("metadata_rs")?
        .render(context! { fields => Serde(&fields) })?;

    let output = workspace_dir.join("bindings/python/src/metadata.rs");
    fs::write(output, format!("{rendered}\n"))?;
    Ok(())
}

fn snake_to_kebab_case(str: &str) -> String {
    str.replace('_', "-")
}

fn service_to_pascal(service: &str) -> String {
    let mut result = String::with_capacity(service.len());
    let mut capitalize = true;

    for &b in service.as_bytes() {
        if b == b'_' || b == b'-' {
            capitalize = true;
        } else if capitalize {
            result.push((b as char).to_ascii_uppercase());
            capitalize = false;
        } else {
            result.push(b as char);
        }
    }

    result
}

/// Format a block of text with trimming, wrapping, and indentation.
///
/// # Arguments
/// * `text` - The input text to format.
/// * `indent` - Number of spaces to prepend to each line.
/// * `max_line_length` - Maximum total line width including indentation.
///
/// # Returns
/// A formatted string where:
/// - Paragraphs and sentences are split properly.
/// - Each line is trimmed and wrapped within `max_line_length`.
/// - All lines end with a single `\n` (except the very last one).
/// - Whitespace is normalized and excess whitespace is removed.
pub fn format_text(text: &str, indent: usize, max_line_length: usize) -> String {
    // Precompute indentation string
    let indent_str = " ".repeat(indent);
    let effective_width = max_line_length.saturating_sub(indent);

    // Preallocate output buffer with a rough estimate (input len + ~20%)
    let mut output = String::with_capacity(text.len() + text.len() / 5);

    // Small closure to normalize whitespace (single space, trim edges)
    let normalize = |s: &str| {
        let mut result = String::with_capacity(s.len());
        let mut prev_space = true;
        for ch in s.chars() {
            if ch.is_whitespace() {
                if !prev_space {
                    result.push(' ');
                    prev_space = true;
                }
            } else {
                result.push(ch);
                prev_space = false;
            }
        }
        result.trim().to_owned()
    };

    // Split input into "segments" (roughly sentences or paragraphs)
    let mut start = 0;
    let chars: Vec<char> = text.chars().collect();
    let mut segments = Vec::new();

    for (i, &ch) in chars.iter().enumerate() {
        match ch {
            '.' | '!' | '?' if i + 1 < chars.len() && chars[i + 1].is_whitespace() => {
                // Sentence end
                segments.push(&text[start..=i]);
                start = i + 1;
            }
            '\n' => {
                if i > start {
                    segments.push(&text[start..i]);
                }
                start = i + 1;
            }
            _ => {}
        }
    }
    if start < text.len() {
        segments.push(&text[start..]);
    }

    // Process each normalized segment
    for segment in segments {
        let normalized = normalize(segment);
        if normalized.is_empty() {
            continue;
        }

        let mut line = String::with_capacity(effective_width);
        for word in normalized.split_whitespace() {
            if line.is_empty() {
                line.push_str(word);
            } else if line.len() + 1 + word.len() <= effective_width {
                line.push(' ');
                line.push_str(word);
            } else {
                // Emit current line
                output.push_str(&indent_str);
                output.push_str(line.trim_end());
                output.push('\n');

                // Start new line with this word
                line.clear();
                line.push_str(word);
            }
        }

        // Emit any remaining words in this paragraph
        if !line.is_empty() {
            output.push_str(&indent_str);
            output.push_str(line.trim_end());
            output.push('\n');
        }
    }

    // Remove any trailing newline(s)
    while output.ends_with('\n') {
        output.pop();
    }

    output
}

// Compose first line: param_name : type[, optional]
pub fn make_pydoc_param_header(
    name: &str,
    ty: Serde<ConfigType>,
    optional: bool,
) -> Result<String, minijinja::Error> {
    let py_type = make_python_type(ty)?;
    let optional_str = if optional { ", optional" } else { "" };
    let first_line = format!("{} : {}{}", name, py_type, optional_str);

    Ok(first_line)
}

/// Generate a properly indented NumPy-style docstring line for a parameter
pub fn make_pydoc_param(comments: &str, ty: Serde<ConfigType>) -> Result<String, minijinja::Error> {
    // Collect description parts
    let mut desc_parts = Vec::new();
    let comments = comments.trim();

    if !comments.is_empty() {
        let trimmed = comments.replace('\n', " ");
        if !trimmed.is_empty() {
            desc_parts.push(trimmed);
        }
    }

    match ty.0 {
        ConfigType::Duration => desc_parts.push(
            "a human readable duration string see https://docs.rs/humantime/latest/humantime/fn.parse_duration.html for more details".to_string()
        ),
        ConfigType::Vec => desc_parts.push(
            "A \",\" separated string, for example \"127.0.0.1:1,127.0.0.1:2\"".to_string()
        ),
        _ => {}
    }

    Ok(format_text(&desc_parts.join(". "), 20, 72)
        .trim_end()
        .to_string())
}

/// Field names that denote a local filesystem path, for which the generated
/// config item type is widened to accept `os.PathLike[str]` in addition to
/// `str`. Kept intentionally small and explicit.
fn is_path_like_field(name: &str) -> bool {
    matches!(name, "root" | "atomic_write_dir")
}

/// Render the Python type annotation for a generated `TypedDict` item.
///
/// Returns only the *base* value type (no `Required[...]`/`NotRequired[...]`
/// wrapper — the template applies that based on `config_field_is_required`).
/// Curated path-like `String` fields are widened to `str | os.PathLike[str]`.
fn make_config_field_type(field: Serde<Config>) -> Result<String, minijinja::Error> {
    Ok(match field.value {
        ConfigType::Bool => "bool".to_string(),
        ConfigType::Duration => "str | timedelta".to_string(),
        ConfigType::Usize
        | ConfigType::U64
        | ConfigType::I64
        | ConfigType::U32
        | ConfigType::U16 => "int".to_string(),
        ConfigType::Vec => "list[str]".to_string(),
        ConfigType::HashMap => "dict[str, str]".to_string(),
        ConfigType::String => {
            if is_path_like_field(&field.name) {
                "str | os.PathLike[str]".to_string()
            } else {
                "str".to_string()
            }
        }
    })
}

/// Whether a generated `TypedDict` item is `Required[...]`.
///
/// The base `TypedDict` is declared `total=False`, so every item is optional
/// (`NotRequired`) unless it is a required core field. `bool` flags are always
/// treated as optional, matching the Java binding and historical stub-gen.
fn config_field_is_required(field: Serde<Config>) -> Result<bool, minijinja::Error> {
    Ok(!field.optional && field.value != ConfigType::Bool)
}

/// Render the field docstring body, ready to embed in a `"""..."""` docstring.
///
/// Returns an empty string when there is nothing to document (the template then
/// omits the docstring). Backslashes and `"""` runs are escaped, and a trailing
/// `"` is escaped so it cannot merge with the closing delimiter.
fn make_config_field_doc(field: Serde<Config>) -> Result<String, minijinja::Error> {
    let mut parts = Vec::new();
    let comments = field.comments.trim();
    if !comments.is_empty() {
        let normalized = comments.replace('\n', " ");
        if !normalized.is_empty() {
            parts.push(normalized);
        }
    }

    match field.value {
        ConfigType::Duration => parts.push(
            "A datetime.timedelta or human readable duration string, e.g. \"5s\" (see \
             https://docs.rs/humantime/latest/humantime/fn.parse_duration.html)."
                .to_string(),
        ),
        ConfigType::Vec => {
            parts.push("A list of strings; serialized as a \",\" separated value.".to_string())
        }
        _ => {}
    }

    if let Some(deprecated) = &field.deprecated {
        parts.push(format!(
            "[Deprecated since {}] {}",
            deprecated.since,
            deprecated.note.trim()
        ));
    }

    Ok(escape_docstring(&parts.join(" ")))
}

/// Make a string safe to place inside a Python triple-quoted docstring.
fn escape_docstring(text: &str) -> String {
    let mut out = text.replace('\\', "\\\\").replace(r#"""""#, r#"\"\"\""#);
    // A docstring body ending in `"` would merge with the closing `"""`.
    if out.ends_with('"') {
        out.pop();
        out.push_str("\\\"");
    }
    out
}

fn make_python_type(ty: Serde<ConfigType>) -> Result<String, minijinja::Error> {
    Ok(match ty.0 {
        ConfigType::Bool => "builtins.bool",
        ConfigType::Duration => "typing.Any",
        ConfigType::I64
        | ConfigType::Usize
        | ConfigType::U64
        | ConfigType::U32
        | ConfigType::U16 => "builtins.int",
        ConfigType::Vec => "typing.Any",
        ConfigType::HashMap => "builtins.dict",
        ConfigType::String => "builtins.str",
    }
    .to_string())
}

/// License header shared by generated Python files.
const PYTHON_LICENSE_HEADER: &str = "\
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# \"License\"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# \"AS IS\" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
";

/// A Python options class generated from the core options struct of the
/// same name. The class and field docstrings come from the core doc comments.
struct PyOptions {
    /// The class name, e.g. `ListOptions`.
    name: &'static str,
    /// The keyword arguments in their Python order, each as:
    ///
    /// - the name, which is also the Rust field it sets;
    /// - the core field it sets: a field of the core struct of the same
    ///   name, or `Struct::field` for a field of another core struct, which
    ///   the generated conversion leaves out. Only `offset` and `size` set a
    ///   `BytesRange`, and they set it together;
    /// - the kind that core field must have;
    /// - the Rust field type, which the methods in `operator.rs` build the
    ///   class with (see [`lowering`]).
    ///
    /// A core field that no keyword argument sets is not exposed and keeps
    /// its default.
    options: &'static [(&'static str, &'static str, OptionKind, &'static str)],
    /// Keyword arguments, after `options`, that set a core field which the
    /// core options parser skips, so core gives them no kind or doc.
    unmirrored: &'static [PyUnmirrored],
    /// Python docs that replace the core doc of a keyword argument, as
    /// `(name, lines)`, where the core doc does not hold for Python. Each
    /// keyword argument in `unmirrored` needs one.
    docs: &'static [(&'static str, &'static [&'static str])],
    /// Python wording for core text that does not hold for Python, as
    /// `(core, Python)`. Generation fails once no doc contains the core text.
    rewrites: &'static [(&'static str, &'static str)],
}

/// A keyword argument that sets a core field which the core options parser
/// skips (`NOT_MIRRORED` in `core_options.rs`), converted by hand.
struct PyUnmirrored {
    /// The name, which is also the Rust field and the core field it sets.
    name: &'static str,
    py_type: OptionType,
    rust_type: &'static str,
    /// Appended to the `extract_optional` call that reads the keyword.
    extract: &'static str,
    /// Appended to `opts.<name>` to set the core field.
    convert: &'static str,
}

/// The Python options classes, generated from `core/core/src/types/options.rs`.
const GENERATED_OPTIONS: &[PyOptions] = &[
    PyOptions {
        name: "ListOptions",
        options: &[
            ("limit", "limit", OptionKind::OptionUsize, "Option<usize>"),
            (
                "start_after",
                "start_after",
                OptionKind::OptionString,
                "Option<String>",
            ),
            ("recursive", "recursive", OptionKind::Bool, "Option<bool>"),
            ("versions", "versions", OptionKind::Bool, "Option<bool>"),
            ("deleted", "deleted", OptionKind::Bool, "Option<bool>"),
            ("glob", "glob", OptionKind::OptionString, "Option<String>"),
        ],
        unmirrored: &[],
        docs: &[],
        // Python cannot turn off recursive list simulation, so the
        // `list_with_recursive` requirement never applies to it. Its place
        // keeps what the dropped `SimulateLayer` sentence says.
        rewrites: &[(
            "Combining a multi-directory pattern with `start_after`, `versions`, \
             or `deleted` during client-side simulation also requires \
             `op.capability().list_with_recursive`.",
            "Services with native glob support handle patterns directly; \
             otherwise OpenDAL evaluates patterns client-side.",
        )],
    },
    PyOptions {
        name: "StatOptions",
        options: &[
            (
                "version",
                "version",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_match",
                "if_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_none_match",
                "if_none_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_match",
                "if_version_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_not_match",
                "if_version_not_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_modified_since",
                "if_modified_since",
                OptionKind::OptionTimestamp,
                "Option<jiff::Timestamp>",
            ),
            (
                "if_unmodified_since",
                "if_unmodified_since",
                OptionKind::OptionTimestamp,
                "Option<jiff::Timestamp>",
            ),
            (
                "content_type",
                "override_content_type",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "cache_control",
                "override_cache_control",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_disposition",
                "override_content_disposition",
                OptionKind::OptionString,
                "Option<String>",
            ),
            ("checksum", "checksum", OptionKind::Bool, "bool"),
        ],
        unmirrored: &[],
        docs: &[],
        rewrites: &[],
    },
    PyOptions {
        name: "DeleteOptions",
        options: &[
            (
                "version",
                "version",
                OptionKind::OptionString,
                "Option<String>",
            ),
            ("recursive", "recursive", OptionKind::Bool, "Option<bool>"),
            (
                "if_match",
                "if_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_none_match",
                "if_none_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_match",
                "if_version_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_not_match",
                "if_version_not_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_not_changed",
                "if_not_changed",
                OptionKind::OptionMetadata,
                "Option<ocore::Metadata>",
            ),
        ],
        unmirrored: &[],
        docs: &[],
        rewrites: &[],
    },
    PyOptions {
        name: "DeleterOptions",
        options: &[(
            "concurrent",
            "concurrent",
            OptionKind::Usize,
            "Option<usize>",
        )],
        unmirrored: &[],
        docs: &[],
        // `delete_many` builds the deleter; Python has no `Deleter`.
        rewrites: &[(
            "Options for creating a `crate::Deleter`.",
            "Options for `delete_many()`.",
        )],
    },
    // `read` and `presign_read` convert this class to core `ReadOptions`.
    // `open` in read mode, and `read` with a positive `prefetch`, convert it
    // to core `ReaderOptions` instead, by hand in
    // `bindings/python/src/options.rs`, which also adds `prefetch`.
    PyOptions {
        name: "ReadOptions",
        options: &[
            (
                "version",
                "version",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "concurrent",
                "concurrent",
                OptionKind::Usize,
                "Option<usize>",
            ),
            ("chunk", "chunk", OptionKind::OptionUsize, "Option<usize>"),
            ("gap", "gap", OptionKind::OptionUsize, "Option<usize>"),
            ("offset", "range", OptionKind::BytesRange, "Option<u64>"),
            (
                "prefetch",
                "ReaderOptions::prefetch",
                OptionKind::Usize,
                "Option<usize>",
            ),
            ("size", "range", OptionKind::BytesRange, "Option<u64>"),
            ("limit", "limit", OptionKind::OptionU64, "Option<u64>"),
            (
                "if_match",
                "if_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_none_match",
                "if_none_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_match",
                "if_version_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_not_match",
                "if_version_not_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_modified_since",
                "if_modified_since",
                OptionKind::OptionTimestamp,
                "Option<jiff::Timestamp>",
            ),
            (
                "if_unmodified_since",
                "if_unmodified_since",
                OptionKind::OptionTimestamp,
                "Option<jiff::Timestamp>",
            ),
            (
                "content_length_hint",
                "content_length_hint",
                OptionKind::OptionU64,
                "Option<u64>",
            ),
            (
                "content_type",
                "override_content_type",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "cache_control",
                "override_cache_control",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_disposition",
                "override_content_disposition",
                OptionKind::OptionString,
                "Option<String>",
            ),
        ],
        unmirrored: &[],
        // Core documents `range` in Rust range syntax, `gap` for
        // `Reader::fetch`, which Python does not expose, and `prefetch` for
        // the Rust `Reader`.
        docs: &[
            (
                "gap",
                &[
                    "Each call to `read()` reads a single byte range, and so does each read",
                    "from a file that `open()` returns, so `gap` has no effect.",
                ],
            ),
            (
                "offset",
                &[
                    "Read from this byte offset instead of from the start of the file.",
                    "",
                    "An offset at or beyond the end of the file can return empty bytes or",
                    "raise `opendal.exceptions.RangeNotSatisfied`, depending on the service",
                    "and on `chunk`.",
                ],
            ),
            (
                "prefetch",
                &[
                    "The number of completed chunks that stop counting against `concurrent`",
                    "while they wait to be consumed, in a read with `chunk` and a `concurrent`",
                    "above one.",
                    "",
                    "With the default `prefetch` of `0`, such a read keeps at most `concurrent`",
                    "chunks in flight or waiting. Completed chunks keep their slots until",
                    "consumed. Once all slots are occupied, a new request starts only after",
                    "a chunk is consumed. A positive `prefetch` lets up to that many waiting",
                    "chunks free their slots, so up to `concurrent` plus `prefetch` chunks can",
                    "be in flight or waiting, at the cost of memory.",
                    "",
                    "A positive `prefetch` cannot be combined with `limit`, `content_type`,",
                    "`cache_control`, or `content_disposition` in `read()`. Combining them",
                    "raises `ValueError`.",
                ],
            ),
            (
                "size",
                &[
                    "Read this many bytes from `offset`. Without `size`, the read continues to",
                    "the end of the file.",
                    "",
                    "A `size` of `0` validates the other options, then returns empty bytes",
                    "without accessing storage. When `size` is positive, a file that ends",
                    "before `offset` plus `size` fails the read.",
                ],
            ),
        ],
        // Python has no suffix range or `Writer`, presigns a read without a
        // `limit`, takes `limit` only in `read()`, and `read` returns `bytes`.
        rewrites: &[
            (
                "A read with a zero limit or an empty range validates",
                "A read with `limit=0` or `size=0` validates",
            ),
            (
                "then returns an empty buffer without accessing",
                "then returns empty bytes without accessing",
            ),
            (
                "A zero limit returns\nan empty buffer after",
                "A zero limit returns\nempty bytes after",
            ),
            (
                "Setting a limit with a positive `chunk`, with `concurrent` greater\n\
                 than one, or when presigning a read raises `opendal.exceptions.ConfigInvalid`.",
                "Setting a limit with a positive `chunk` or with `concurrent` greater\n\
                 than one raises `opendal.exceptions.ConfigInvalid`. `open()` raises\n\
                 `TypeError` for a `limit` other than `None`.",
            ),
            (
                "\n\n`crate::Writer::copy_from_options` copies at most the same number of\n\
                 bytes from the start of the selected range.",
                "",
            ),
            (
                "and an open-ended or nonempty suffix range first",
                "and no `size` first",
            ),
        ],
    },
    PyOptions {
        name: "WriteOptions",
        options: &[
            ("append", "append", OptionKind::Bool, "Option<bool>"),
            ("chunk", "chunk", OptionKind::OptionUsize, "Option<usize>"),
            (
                "concurrent",
                "concurrent",
                OptionKind::Usize,
                "Option<usize>",
            ),
            (
                "cache_control",
                "cache_control",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_type",
                "content_type",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_disposition",
                "content_disposition",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_encoding",
                "content_encoding",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_language",
                "content_language",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_match",
                "if_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_none_match",
                "if_none_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_match",
                "if_version_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_not_match",
                "if_version_not_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_not_exists",
                "if_not_exists",
                OptionKind::Bool,
                "Option<bool>",
            ),
            (
                "if_not_changed",
                "if_not_changed",
                OptionKind::OptionMetadata,
                "Option<ocore::Metadata>",
            ),
            (
                "user_metadata",
                "user_metadata",
                OptionKind::OptionStringMap,
                "Option<std::collections::HashMap<String, String>>",
            ),
            (
                "expires",
                "expires",
                OptionKind::OptionDuration,
                "Option<std::time::Duration>",
            ),
        ],
        // The core options parser skips `WriteChecksum`, so Python converts
        // its own `WriteChecksum` forms (see `WRITE_CHECKSUMS`).
        unmirrored: &[PyUnmirrored {
            name: "checksum",
            py_type: OptionType::WriteChecksum,
            rust_type: "Option<ocore::WriteChecksum>",
            extract: ".map(|value: pyo3::Bound<'_, pyo3::PyAny>| \
                      super::parse_write_checksum(&value))\
                      .transpose()?",
            convert: "",
        }],
        docs: &[(
            "checksum",
            &[
                "Request checksum verification for this write. See `WriteChecksum` for",
                "each form and its errors. `None` preserves the service default.",
            ],
        )],
        // Python has no writer or `Reader::metadata`; `open()` sets a `chunk`
        // and files raise `OSError`.
        rewrites: &[
            (
                concat!(
                    "Creating a writer does not access storage, so\n",
                    "depending on the service, a check against the stored file fails while\n",
                    "writing or when closing the writer. Combining `if_not_changed` with a\n",
                    "conflicting `if_match` or `if_version_match` fails before the writer\n",
                    "exists, without accessing storage.",
                ),
                concat!(
                    "In a write mode, `open()` does not access storage,\n",
                    "so depending on the service, a check against the stored file fails\n",
                    "while writing to the file or when closing it. Combining `if_not_changed`\n",
                    "with a conflicting `if_match` or `if_version_match` fails before\n",
                    "`write()` or `open()` accesses storage.",
                ),
            ),
            (
                "surfaces as\n`opendal.exceptions.Conflict`.",
                concat!(
                    "surfaces as\n`opendal.exceptions.Conflict`, or as `OSError` from the `write()` or\n",
                    "`flush()` of a file from `open()`.",
                ),
            ),
            (
                "- If not supported, will return an error",
                "- If not supported, raises `opendal.exceptions.Unsupported`",
            ),
            (
                concat!(
                    "buffered at once; a service without that minimum receives each write\n",
                    "as it arrives",
                ),
                concat!(
                    "buffered at once. Without that minimum, `write()` passes its bytes to\n",
                    "the service writer as one write, and `open()` sets `chunk` to 256 KiB",
                ),
            ),
            (
                "Sets concurrent write operations for this writer.",
                "Sets concurrent write operations for `write()` or a file from `open()`.",
            ),
            (
                concat!(
                    "`crate::Operator::write_with` and `crate::Operator::write_options`\n",
                    "without `chunk` pass the whole buffer to the service writer as one\n",
                    "write.",
                ),
                "`write()` without `chunk` passes its bytes to the service writer as one\nwrite.",
            ),
            (
                concat!(
                    "A later stat returns this metadata when the service exposes user metadata.\n",
                    "`crate::Reader::metadata` may omit it, for example on `fs`.",
                ),
                concat!(
                    "A later `stat()` returns this metadata as `user_metadata` when the\n",
                    "service exposes user metadata.",
                ),
            ),
        ],
    },
    PyOptions {
        name: "CopyOptions",
        options: &[
            (
                "if_not_exists",
                "if_not_exists",
                OptionKind::Bool,
                "Option<bool>",
            ),
            (
                "if_match",
                "if_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_none_match",
                "if_none_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_match",
                "if_version_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_not_match",
                "if_version_not_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_not_changed",
                "if_not_changed",
                OptionKind::OptionMetadata,
                "Option<ocore::Metadata>",
            ),
            (
                "source_version",
                "source_version",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "user_metadata",
                "user_metadata",
                OptionKind::OptionStringMap,
                "Option<std::collections::HashMap<String, String>>",
            ),
            (
                "content_type",
                "content_type",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_language",
                "content_language",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "source_content_length_hint",
                "source_content_length_hint",
                OptionKind::OptionU64,
                "Option<u64>",
            ),
            (
                "concurrent",
                "concurrent",
                OptionKind::Usize,
                "Option<usize>",
            ),
            ("chunk", "chunk", OptionKind::OptionUsize, "Option<usize>"),
        ],
        unmirrored: &[],
        docs: &[],
        // Python names the copy arguments `source` and `target`, has no
        // copier, and `copy()` returns `None`.
        rewrites: &[
            (
                "which error the copy\nreturns is unspecified",
                "which exception the copy\nraises is unspecified",
            ),
            (
                "allows `from` and `to` to be the same path",
                "allows `source` and `target` to be the same path",
            ),
            (
                "Sets concurrent copy operations for this copier.",
                "Sets concurrent copy operations for `copy()`.",
            ),
            (
                concat!(
                    "the value to plan copied ranges and to construct the returned metadata.\n",
                    "An incorrect value can therefore cause incomplete copy planning, failed\n",
                    "requests, or incorrect result metadata.",
                ),
                concat!(
                    "the value to plan copied ranges. An incorrect value can therefore cause\n",
                    "incomplete copy planning or failed requests.",
                ),
            ),
        ],
    },
    PyOptions {
        name: "RenameOptions",
        options: &[(
            "if_not_exists",
            "if_not_exists",
            OptionKind::Bool,
            "Option<bool>",
        )],
        unmirrored: &[],
        docs: &[],
        rewrites: &[(
            "which error the rename returns\nis unspecified",
            "which exception the rename raises\nis unspecified",
        )],
    },
    PyOptions {
        name: "RestoreOptions",
        options: &[
            (
                "version",
                "version",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_not_exists",
                "if_not_exists",
                OptionKind::Bool,
                "Option<bool>",
            ),
        ],
        unmirrored: &[],
        docs: &[],
        rewrites: &[],
    },
    PyOptions {
        name: "ComposeOptions",
        options: &[
            (
                "cache_control",
                "cache_control",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_type",
                "content_type",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_disposition",
                "content_disposition",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "content_encoding",
                "content_encoding",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "user_metadata",
                "user_metadata",
                OptionKind::OptionStringMap,
                "Option<std::collections::HashMap<String, String>>",
            ),
            (
                "if_match",
                "if_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_none_match",
                "if_none_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_match",
                "if_version_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_version_not_match",
                "if_version_not_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_not_exists",
                "if_not_exists",
                OptionKind::Bool,
                "Option<bool>",
            ),
            (
                "if_not_changed",
                "if_not_changed",
                OptionKind::OptionMetadata,
                "Option<ocore::Metadata>",
            ),
            (
                "concurrent",
                "concurrent",
                OptionKind::Usize,
                "Option<usize>",
            ),
        ],
        unmirrored: &[],
        docs: &[],
        // Python has no `WriteOptions` class: `write()` takes the same
        // conditions as keyword arguments.
        rewrites: &[(
            "follow the matching `WriteOptions` contracts.",
            "follow the contracts of the matching `write()` keyword arguments.",
        )],
    },
    PyOptions {
        name: "ComposeSourceOptions",
        options: &[
            (
                "version",
                "version",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_match",
                "if_match",
                OptionKind::OptionString,
                "Option<String>",
            ),
            (
                "if_not_changed",
                "if_not_changed",
                OptionKind::OptionMetadata,
                "Option<ocore::Metadata>",
            ),
        ],
        unmirrored: &[],
        docs: &[],
        rewrites: &[],
    },
];

/// The class order of `options.py`.
const OPTIONS_PY_ORDER: &[&str] = &[
    "ReadOptions",
    "WriteOptions",
    "ListOptions",
    "StatOptions",
    "CopyOptions",
    "RenameOptions",
    "DeleteOptions",
    "DeleterOptions",
    "RestoreOptions",
    "ComposeOptions",
    "ComposeSourceOptions",
];

/// The keyword arguments whose `options.py` type also accepts `None`, as
/// `open()` does at runtime, as `(class, name)`. The other keys exclude
/// `None`, because widening them gives code that reads their values a new
/// `None`.
const KWARGS_ACCEPT_NONE: &[(&str, &str)] = &[
    ("WriteOptions", "content_language"),
    ("WriteOptions", "expires"),
    ("StatOptions", "if_version_match"),
    ("StatOptions", "if_version_not_match"),
    ("ReadOptions", "limit"),
    ("ReadOptions", "if_version_match"),
    ("ReadOptions", "if_version_not_match"),
    ("ReadOptions", "content_length_hint"),
    ("DeleteOptions", "if_none_match"),
    ("DeleteOptions", "if_version_match"),
    ("DeleteOptions", "if_version_not_match"),
    ("DeleteOptions", "if_not_changed"),
    ("WriteOptions", "if_version_match"),
    ("WriteOptions", "if_version_not_match"),
    ("WriteOptions", "if_not_changed"),
    ("CopyOptions", "if_match"),
    ("CopyOptions", "if_none_match"),
    ("CopyOptions", "if_version_match"),
    ("CopyOptions", "if_version_not_match"),
    ("CopyOptions", "if_not_changed"),
    ("CopyOptions", "source_version"),
    ("CopyOptions", "user_metadata"),
    ("CopyOptions", "content_type"),
    ("CopyOptions", "content_language"),
    ("CopyOptions", "source_content_length_hint"),
    ("CopyOptions", "concurrent"),
    ("CopyOptions", "chunk"),
    ("DeleterOptions", "concurrent"),
    ("RestoreOptions", "version"),
    ("RestoreOptions", "if_not_exists"),
    ("ComposeOptions", "cache_control"),
    ("ComposeOptions", "content_type"),
    ("ComposeOptions", "content_disposition"),
    ("ComposeOptions", "content_encoding"),
    ("ComposeOptions", "user_metadata"),
    ("ComposeOptions", "if_match"),
    ("ComposeOptions", "if_none_match"),
    ("ComposeOptions", "if_version_match"),
    ("ComposeOptions", "if_version_not_match"),
    ("ComposeOptions", "if_not_exists"),
    ("ComposeOptions", "if_not_changed"),
    ("ComposeOptions", "concurrent"),
    ("ComposeSourceOptions", "version"),
    ("ComposeSourceOptions", "if_match"),
    ("ComposeSourceOptions", "if_not_changed"),
];

/// Render model of one generated Python options class.
#[derive(Debug, Serialize)]
struct PyClass {
    name: &'static str,
    /// The core doc comment, one entry per line.
    doc: Vec<String>,
    fields: Vec<PyField>,
    /// Every field of the core struct in core order, with the expression
    /// that sets it.
    conversion: Vec<ConvertField>,
}

#[derive(Debug, Serialize)]
struct PyField {
    /// The keyword argument and the Rust field.
    name: &'static str,
    /// The core field it sets, as listed in [`PyOptions::options`].
    core: &'static str,
    /// The kind of that core field, or `None` for a keyword argument in
    /// [`PyOptions::unmirrored`].
    kind: Option<OptionKind>,
    /// The core doc comment, one entry per line.
    doc: Vec<String>,
    /// The `options.py` type.
    #[serde(skip)]
    py_type: OptionType,
    rust_type: &'static str,
    /// Appended to the `extract_optional` call that reads the keyword.
    extract: &'static str,
    /// Appended to `opts.<name>` to set the core field.
    convert: &'static str,
}

#[derive(Debug, Serialize)]
struct ConvertField {
    name: String,
    expr: String,
}

/// How a keyword argument moves from Python to core, for each core kind and
/// Rust field type that generated classes use: the `options.py` type, the
/// suffix of the `extract_optional` call, and the suffix of `opts.<name>` in
/// the conversion to core.
fn lowering(kind: OptionKind, rust_type: &str) -> Option<(OptionType, &'static str, &'static str)> {
    Some(match (kind, rust_type) {
        (OptionKind::OptionString, "Option<String>") => (OptionType::Str, "", ""),
        (OptionKind::OptionUsize, "Option<usize>") => (OptionType::Int, "", ""),
        (OptionKind::OptionU64, "Option<u64>") => (OptionType::Int, "", ""),
        // A count whose keyword argument defaults to `None`, such as
        // `read(concurrent=None)`. An omitted count is `0`.
        (OptionKind::Usize, "Option<usize>") => (OptionType::Int, "", ".unwrap_or_default()"),
        // `offset` or `size`. The conversion builds the range from both with
        // `ReadOptions::make_range` in `bindings/python/src/options.rs`.
        (OptionKind::BytesRange, "Option<u64>") => (OptionType::Int, "", ""),
        (OptionKind::OptionTimestamp, "Option<jiff::Timestamp>") => (
            OptionType::DateTime,
            "",
            ".map(crate::utils::timestamp_from_jiff)",
        ),
        (OptionKind::OptionStringMap, "Option<std::collections::HashMap<String, String>>") => {
            (OptionType::Dict, "", "")
        }
        (OptionKind::OptionDuration, "Option<std::time::Duration>") => {
            (OptionType::TimeDelta, "", "")
        }
        // A `Metadata` that `stat()` or `list()` returned, read without
        // taking it from the caller.
        (OptionKind::OptionMetadata, "Option<ocore::Metadata>") => (
            OptionType::Metadata,
            ".map(|meta: pyo3::PyRef<'_, crate::Metadata>| meta.to_core())",
            "",
        ),
        // A flag whose keyword argument defaults to `None`, such as
        // `list(recursive=None)`.
        (OptionKind::Bool, "Option<bool>") => (OptionType::Bool, "", ".unwrap_or(false)"),
        // A flag whose keyword argument defaults to `False`, such as
        // `stat(checksum=False)`.
        (OptionKind::Bool, "bool") => (OptionType::Bool, ".unwrap_or_default()", ""),
        _ => return None,
    })
}

/// The value of a core field that Python does not expose. Every core options
/// struct derives `Default`, so this equals the field's default.
fn default_expr(kind: OptionKind) -> &'static str {
    match kind {
        OptionKind::Bool => "false",
        OptionKind::Usize => "0",
        OptionKind::BytesRange => "Default::default()",
        _ => "None",
    }
}

/// The Python names of the core items that generated docstrings reference.
struct PyNames {
    /// The core capabilities; the Python `Capability` has an attribute of
    /// the same name for each.
    capabilities: Vec<CapabilityField>,
    /// The core `Metadata` accessors; the Python `Metadata` has a property
    /// of the same name for each.
    metadata: Vec<String>,
    /// Each core `ErrorKind` variant and the `opendal.exceptions` class that
    /// `bindings/python/src/errors.rs` raises for it.
    exceptions: BTreeMap<String, String>,
}

impl PyNames {
    fn parse(workspace_dir: &Path) -> Result<Self> {
        let capabilities =
            capability::parse(&workspace_dir.join("core/core/src/types/capability.rs"))?;
        let metadata =
            metadata::parse_accessors(&workspace_dir.join("core/core/src/types/metadata.rs"))?
                .into_iter()
                .map(|accessor| accessor.name)
                .collect();
        let errors = workspace_dir.join("bindings/python/src/errors.rs");
        // `format_pyerr_impl` maps each kind with a line such as
        // `ocore::ErrorKind::Unsupported => Unsupported::new_err(e),`.
        let exceptions: BTreeMap<String, String> = fs::read_to_string(&errors)?
            .lines()
            .filter_map(|line| {
                let (kind, class) = line
                    .trim()
                    .strip_prefix("ocore::ErrorKind::")?
                    .split_once(" => ")?;
                Some((
                    kind.to_string(),
                    class.strip_suffix("::new_err(e),")?.to_string(),
                ))
            })
            .collect();
        if !exceptions.contains_key("Unsupported") {
            bail!(
                "no ErrorKind to exception mapping parsed from {}",
                errors.display()
            );
        }
        Ok(Self {
            capabilities,
            metadata,
            exceptions,
        })
    }
}

/// The docstring of a generated class or field: the core doc comment, one
/// entry per line, adjusted for Python callers.
///
/// - Rustdoc links become plain code spans, because Python documentation
///   cannot resolve Rust paths: ``[`Capability::list_with_limit`](crate::Capability::list_with_limit)``
///   and ``[`crate::layers::SimulateLayer`]`` keep only their code span.
///   A link with plain text to a Rust path, such as
///   ``[checksum specification][crate::docs::specs::checksum]``, keeps only
///   its text. Links to URLs stay.
/// - Code spans that name a core capability, metadata accessor, error kind
///   (with or without `ErrorKind::`), or renamed field use the Python check,
///   property, exception, or keyword argument instead (see
///   [`py_code_span`]); other code spans stay as written. A `Self::` code
///   span that keeps no Python name fails generation, because that name
///   means nothing to Python callers.
/// - Core returns an error kind where Python raises the exception, so a
///   `returns` right before an exception reads `raises`.
/// - A sentence that names a Rust layer (a `crate::layers::` code span) is
///   dropped, because Python callers cannot install Rust layers or choose
///   Cargo features. The capability that the same doc names, such as
///   `op.capability().list_with_recursive`, is the check Python callers have.
///   The rest of that paragraph is joined into one line.
/// - A paragraph that links the performance guide is dropped, because the
///   guide covers the Rust API only.
///
/// `renames` pairs each core field of the class with the keyword argument
/// that sets it, where the two names differ.
///
/// The text is not escaped here; the renderers escape it for their output.
fn py_doc(
    core_doc: &[String],
    item: &str,
    names: &PyNames,
    renames: &[(&str, &str)],
) -> Result<Vec<String>> {
    if core_doc.iter().all(|line| line.is_empty()) {
        bail!("core {item} has no doc comment");
    }
    let lines: Vec<String> = core_doc
        .iter()
        .map(|line| rewrite_code_spans(line, |code| py_code_span(code, names, renames)))
        .collect();

    let mut out = Vec::with_capacity(lines.len());
    for paragraph in lines.split(|line| line.is_empty()) {
        // A `returns` may end the line before the exception.
        let text = raises(&paragraph.join("\n"));
        let paragraph: Vec<String> = if text.contains(PERFORMANCE_GUIDE) {
            Vec::new()
        } else if text.contains("`crate::layers::") {
            let text = text.replace('\n', " ");
            let kept: Vec<&str> = sentences(&text)
                .into_iter()
                .filter(|sentence| !sentence.contains("`crate::layers::"))
                .collect();
            if kept.is_empty() {
                Vec::new()
            } else {
                vec![kept.join(" ")]
            }
        } else {
            text.lines().map(String::from).collect()
        };
        if paragraph.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push(String::new());
        }
        out.extend(paragraph);
    }
    if out.is_empty() {
        bail!("core {item} has no doc comment that applies to Python");
    }
    if let Some(reference) = out.iter().find_map(|line| line.split("`Self::").nth(1)) {
        let name = reference.split('`').next().unwrap_or_default();
        bail!("core {item} docs name `Self::{name}`, which has no Python name");
    }
    Ok(out)
}

/// The link target of the Rust performance guide in core docs.
const PERFORMANCE_GUIDE: &str =
    "](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)";

/// Split prose into sentences at a `. ` that an uppercase letter or a code
/// span follows, so `e.g. a` and `(see below).` stay inside their sentence.
fn sentences(text: &str) -> Vec<&str> {
    let mut sentences = Vec::new();
    let mut start = 0;
    for (at, _) in text.match_indices(". ") {
        let next = text[at + 2..].chars().next();
        if next.is_some_and(|c| c.is_ascii_uppercase() || c == '`') {
            sentences.push(&text[start..=at]);
            start = at + 2;
        }
    }
    sentences.push(&text[start..]);
    sentences
}

/// Write `raises` for a `returns` (and `raise` for a `return`) that comes
/// right before an `opendal.exceptions` code span, across spaces or a line
/// break: core returns an error, while Python raises the exception.
fn raises(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("`opendal.exceptions.") {
        let head = &rest[..at];
        let word_end = head.trim_end().len();
        let word = head[..word_end]
            .rsplit(|c: char| !c.is_ascii_alphabetic())
            .next()
            .unwrap_or_default();
        let verb = match word {
            "returns" => Some("raises"),
            "Returns" => Some("Raises"),
            "return" => Some("raise"),
            "Return" => Some("Raise"),
            _ => None,
        };
        match verb {
            Some(verb) if word_end < at => {
                out.push_str(&head[..word_end - word.len()]);
                out.push_str(verb);
                out.push_str(&head[word_end..]);
            }
            _ => out.push_str(head),
        }
        out.push('`');
        rest = &rest[at + 1..];
    }
    out.push_str(rest);
    out
}

/// The Python form of a code span that names a core capability, metadata
/// accessor, error kind, or renamed field, or `None` to keep the code span as
/// written.
///
/// - `Capability::list_with_start_after` becomes
///   `op.capability().list_with_start_after`: the `Capability` that
///   `Operator.capability()` returns has an attribute of the same name for
///   every core capability, so callers can check it before setting an option.
/// - `Metadata::content_language` becomes `Metadata.content_language`: the
///   `Metadata` that `stat()` returns has a property of the same name for
///   every core accessor.
/// - `ErrorKind::Unsupported` becomes `opendal.exceptions.Unsupported`, the
///   exception that `bindings/python/src/errors.rs` raises for that kind.
///   So does a bare `Unsupported`, which core writes when an earlier
///   sentence already named the kind.
/// - A core field listed in `renames`, like `override_content_type`, becomes
///   the keyword argument that sets it, like `content_type`. Other keyword
///   arguments keep their core names, like `start_after`. A path to a field
///   that Python exposes, like `Self::recursive`, becomes its keyword
///   argument too.
/// - A Rust `Some(value)`, like `Some(0)`, becomes the Python value `0`;
///   `None` is already the Python value of an omitted option.
fn py_code_span(code: &str, names: &PyNames, renames: &[(&str, &str)]) -> Option<String> {
    if let Some(&(_, python)) = renames.iter().find(|&&(core, _)| core == code) {
        return Some(python.to_string());
    }
    if let Some(value) = code.strip_prefix("Some(").and_then(|v| v.strip_suffix(')')) {
        return Some(value.to_string());
    }
    let path = code.strip_prefix("crate::").unwrap_or(code);
    if let Some(name) = path.strip_prefix("Capability::") {
        return names
            .capabilities
            .iter()
            .any(|f| f.name == name)
            .then(|| format!("op.capability().{name}"));
    }
    if let Some(name) = path.strip_prefix("Metadata::") {
        return names
            .metadata
            .iter()
            .any(|accessor| accessor == name)
            .then(|| format!("Metadata.{name}"));
    }
    let kind = path.strip_prefix("ErrorKind::").unwrap_or(code);
    let class = names.exceptions.get(kind)?;
    Some(format!("opendal.exceptions.{class}"))
}

/// Build the render model of one generated class, checking the table against
/// the parsed core struct.
fn py_class(spec: &PyOptions, parsed: &[OptionsStruct], names: &PyNames) -> Result<PyClass> {
    let class = spec.name;
    let Some(core) = parsed.iter().find(|options| options.name == class) else {
        bail!("core options struct `{class}` not found");
    };
    // The generated conversion names every core field, so each field that
    // the parser skips needs an `unmirrored` keyword argument to set it.
    if core.has_unmirrored_fields && spec.unmirrored.is_empty() {
        bail!("core {class} has fields the core options parser skips; Python cannot set them");
    }
    if let Some(field) = spec.unmirrored.first()
        && !core.has_unmirrored_fields
    {
        bail!(
            "core {class} has no fields the core options parser skips; \
             list Python {class}.{} with its core kind",
            field.name
        );
    }
    let mut seen = HashSet::new();
    for field in &core.fields {
        if !seen.insert(field.name.as_str()) {
            bail!("core {class} contains duplicate field `{}`", field.name);
        }
    }

    // Core field names and `Class::field` or `Self::field` paths read as the
    // keyword argument. `offset` and `size` both set a range, so neither
    // renames it.
    let paths: Vec<(String, &str)> = spec
        .options
        .iter()
        .filter(|&&(_, core, kind, _)| kind != OptionKind::BytesRange && !core.contains("::"))
        .flat_map(|&(name, core, ..)| {
            [
                (format!("{class}::{core}"), name),
                (format!("Self::{core}"), name),
            ]
        })
        .collect();
    let renames: Vec<(&str, &str)> = spec
        .options
        .iter()
        .filter(|&&(name, core, kind, _)| name != core && kind != OptionKind::BytesRange)
        .map(|&(name, core, ..)| (core, name))
        .chain(paths.iter().map(|(path, name)| (path.as_str(), *name)))
        .collect();
    let listed = |name: &str| {
        spec.options.iter().any(|&(option, ..)| option == name)
            || spec.unmirrored.iter().any(|u| u.name == name)
    };
    for &(name, _) in spec.docs {
        if !listed(name) {
            bail!("Python {class} has a doc for `{name}`, which it does not list");
        }
    }
    let mut fields = Vec::with_capacity(spec.options.len());
    for &(name, core_name, kind, rust_type) in spec.options {
        if fields.iter().any(|field: &PyField| field.name == name) {
            bail!("Python {class} lists `{name}` twice");
        }
        if kind == OptionKind::BytesRange {
            if !["offset", "size"].contains(&name) {
                bail!(
                    "Python {class}.{name} sets core `{core_name}`, a range that only \
                     `offset` and `size` set"
                );
            }
        } else if fields.iter().any(|field: &PyField| field.core == core_name) {
            bail!("Python {class} sets core `{core_name}` twice");
        }
        let (owner, core_field) = core_name.split_once("::").unwrap_or((class, core_name));
        if owner == class && core_field != core_name {
            bail!("Python {class}.{name} must name core `{core_field}` without `{class}::`");
        }
        let Some(owner_struct) = parsed.iter().find(|options| options.name == owner) else {
            bail!("core options struct `{owner}` not found for Python {class}.{name}");
        };
        let Some(field) = owner_struct.fields.iter().find(|f| f.name == core_field) else {
            bail!("core {owner} has no field `{core_field}` for Python {class}.{name}");
        };
        if field.kind != kind {
            bail!(
                "core {owner}::{core_field} has kind {:?}; Python {class}.{name} requires {kind:?}",
                field.kind
            );
        }
        let Some((py_type, extract, convert)) = lowering(kind, rust_type) else {
            bail!(
                "Python {class}.{name} is a core {kind:?} with Rust type {rust_type}; \
                 teach dev/src/generate/python.rs about it"
            );
        };
        let doc = match spec.docs.iter().find(|&&(option, _)| option == name) {
            Some((_, doc)) => doc.iter().map(|line| line.to_string()).collect(),
            None if kind == OptionKind::BytesRange => bail!(
                "Python {class}.{name} needs a Python doc, because core documents \
                 `{core_name}` in Rust range syntax"
            ),
            None => py_doc(
                &field.doc,
                &format!("{owner}::{core_field}"),
                names,
                &renames,
            )?,
        };
        fields.push(PyField {
            name,
            core: core_name,
            kind: Some(kind),
            doc,
            py_type,
            rust_type,
            extract,
            convert,
        });
    }
    for unmirrored in spec.unmirrored {
        let name = unmirrored.name;
        if fields.iter().any(|field| field.name == name) {
            bail!("Python {class} lists `{name}` twice");
        }
        if fields.iter().any(|field| field.core == name) {
            bail!("Python {class} sets core `{name}` twice");
        }
        if core.fields.iter().any(|field| field.name == name) {
            bail!(
                "core {class}::{name} is no longer skipped by the core options parser; \
                 list Python {class}.{name} with its core kind"
            );
        }
        let Some(&(_, doc)) = spec.docs.iter().find(|&&(option, _)| option == name) else {
            bail!(
                "Python {class}.{name} needs a Python doc, because the core options parser \
                 skips core `{name}`"
            );
        };
        fields.push(PyField {
            name,
            core: name,
            kind: None,
            doc: doc.iter().map(|line| line.to_string()).collect(),
            py_type: unmirrored.py_type,
            rust_type: unmirrored.rust_type,
            extract: unmirrored.extract,
            convert: unmirrored.convert,
        });
    }

    // The rewrites change docs rendered from core, not the Python docs.
    let mut doc = py_doc(&core.doc, class, names, &renames)?;
    let mut unused: Vec<&str> = spec.rewrites.iter().map(|&(from, _)| from).collect();
    let from_core = fields
        .iter_mut()
        .filter(|f| !spec.docs.iter().any(|&(name, _)| name == f.name));
    for lines in std::iter::once(&mut doc).chain(from_core.map(|f| &mut f.doc)) {
        let mut text = lines.join("\n");
        for &(from, to) in spec.rewrites {
            if text.contains(from) {
                text = text.replace(from, to);
                unused.retain(|&text| text != from);
            }
        }
        *lines = text.split('\n').map(String::from).collect();
    }
    if let Some(text) = unused.first() {
        bail!(
            "core {class} docs no longer contain `{text}`; \
             update its Python rewrite in dev/src/generate/python.rs"
        );
    }

    let mut conversion = Vec::with_capacity(core.fields.len());
    for field in &core.fields {
        let setters: Vec<&PyField> = fields.iter().filter(|f| f.core == field.name).collect();
        let expr = match setters.as_slice() {
            [] => default_expr(field.kind).to_string(),
            [f] if f.kind != Some(OptionKind::BytesRange) => {
                format!("opts.{}{}", f.name, f.convert)
            }
            // `make_range` in `bindings/python/src/options.rs` builds the
            // range from `offset` and `size`, as `open` does.
            [_, _] => "opts.make_range()".to_string(),
            _ => bail!(
                "Python {class} sets core `{}` with only one of `offset` and `size`",
                field.name
            ),
        };
        conversion.push(ConvertField {
            name: field.name.clone(),
            expr,
        });
    }
    for field in fields.iter().filter(|f| f.kind.is_none()) {
        conversion.push(ConvertField {
            name: field.name.to_string(),
            expr: format!("opts.{}{}", field.name, field.convert),
        });
    }

    Ok(PyClass {
        name: class,
        doc,
        fields,
        conversion,
    })
}

fn generated_classes(parsed: &[OptionsStruct], names: &PyNames) -> Result<Vec<PyClass>> {
    GENERATED_OPTIONS
        .iter()
        .map(|spec| py_class(spec, parsed, names))
        .collect()
}

fn render_options_rs(classes: &[PyClass]) -> Result<String> {
    let write_checksum_names: Vec<(&str, &str)> = WRITE_CHECKSUMS
        .iter()
        .filter_map(|&(variant, form)| match form {
            PyWriteChecksum::Name(name) => Some((name, variant)),
            _ => None,
        })
        .collect();
    let mut env = Environment::new();
    env.add_template("options_rs", include_str!("python/options_rs.j2"))?;
    let rendered = env.get_template("options_rs")?.render(context! {
        classes => Serde(classes),
        checksum_algorithms => Serde(CHECKSUM_ALGORITHMS),
        write_checksum_names => Serde(&write_checksum_names),
    })?;
    Ok(format!("{rendered}\n"))
}

/// Render `bindings/python/src/options/generated.rs`, the option classes
/// generated from `core/core/src/types/options.rs`.
fn generate_options_rs(workspace_dir: &Path) -> Result<Vec<PyClass>> {
    let source = workspace_dir.join("core/core/src/types/options.rs");
    let names = PyNames::parse(workspace_dir)?;
    let classes = generated_classes(&core_options::parse(&source)?, &names)?;
    let checksum = workspace_dir.join("core/core/src/types/checksum.rs");
    let text = fs::read_to_string(&checksum)
        .with_context(|| format!("failed to read {}", checksum.display()))?;
    check_checksum_variants(&text)?;
    let output = workspace_dir.join("bindings/python/src/options/generated.rs");
    fs::create_dir_all(output.parent().expect("output has a parent"))?;
    fs::write(output, render_options_rs(&classes)?)?;
    Ok(classes)
}

/// The Python name of each core `ChecksumAlgo` variant, as
/// `(name, variant)`, in `ChecksumAlgorithm` order.
const CHECKSUM_ALGORITHMS: &[(&str, &str)] = &[
    ("crc32c", "Crc32c"),
    ("crc64nvme", "Crc64Nvme"),
    ("crc64ecma", "Crc64Ecma"),
    ("md5", "Md5"),
    ("sha1", "Sha1"),
    ("sha256", "Sha256"),
];

/// The Python form of a core `WriteChecksum` variant in the `checksum` write
/// argument.
#[derive(Debug, Clone, Copy)]
enum PyWriteChecksum {
    Name(&'static str),
    /// A `ChecksumAlgorithm` name.
    Algorithm,
    /// An `(algorithm, digest)` tuple.
    Digest,
    Deferred,
}

/// The Python form of each core `WriteChecksum` variant, in core order.
const WRITE_CHECKSUMS: &[(&str, PyWriteChecksum)] = &[
    ("Any", PyWriteChecksum::Name("any")),
    // Deferred in #9316, because `Fast` excludes B2.
    ("Fast", PyWriteChecksum::Deferred),
    ("Algo", PyWriteChecksum::Algorithm),
    ("Expected", PyWriteChecksum::Digest),
];

/// Fail when core `ChecksumAlgo` or `WriteChecksum`, parsed from the text of
/// `core/core/src/types/checksum.rs`, has a variant that
/// `CHECKSUM_ALGORITHMS` or `WRITE_CHECKSUMS` does not list, or lacks one
/// that they list. Both enums are `#[non_exhaustive]`, so the binding's Rust
/// code cannot match them exhaustively.
fn check_checksum_variants(text: &str) -> Result<()> {
    let file = syn::parse_file(text).context("failed to parse core checksum types")?;
    let listed = [
        (
            "ChecksumAlgo",
            "CHECKSUM_ALGORITHMS",
            CHECKSUM_ALGORITHMS
                .iter()
                .map(|&(_, variant)| variant)
                .collect::<Vec<_>>(),
        ),
        (
            "WriteChecksum",
            "WRITE_CHECKSUMS",
            WRITE_CHECKSUMS
                .iter()
                .map(|&(variant, _)| variant)
                .collect(),
        ),
    ];
    for (name, table, listed) in listed {
        let Some(core) = file.items.iter().find_map(|item| match item {
            syn::Item::Enum(e) if e.ident == name => Some(e),
            _ => None,
        }) else {
            bail!("core has no enum `{name}`");
        };
        let variants: Vec<String> = core.variants.iter().map(|v| v.ident.to_string()).collect();
        if let Some(variant) = variants.iter().find(|v| !listed.contains(&v.as_str())) {
            bail!("core {name}::{variant} has no Python form; add it to {table}");
        }
        if let Some(variant) = listed.iter().find(|v| !variants.iter().any(|c| c == *v)) {
            bail!("{table} lists {name}::{variant}, which core does not define");
        }
    }
    Ok(())
}

/// The `options.py` type of a keyword argument.
#[derive(Debug, Clone, Copy)]
enum OptionType {
    Str,
    Int,
    Bool,
    DateTime,
    TimeDelta,
    Dict,
    Metadata,
    WriteChecksum,
}

fn make_option_type(ty: OptionType) -> &'static str {
    match ty {
        OptionType::Str => "str",
        OptionType::Int => "int",
        OptionType::Bool => "bool",
        OptionType::DateTime => "datetime",
        OptionType::TimeDelta => "timedelta",
        OptionType::Dict => "dict[str, str]",
        OptionType::Metadata => "Metadata",
        OptionType::WriteChecksum => "WriteChecksum | None",
    }
}

/// The `options.py` aliases of the checksum names: `ChecksumAlgorithm`, and
/// `WriteChecksum`, the `checksum` write argument.
fn checksum_aliases_py() -> String {
    let algorithms: Vec<String> = CHECKSUM_ALGORITHMS
        .iter()
        .map(|&(name, _)| format!("\"{name}\""))
        .collect();
    let mut forms: Vec<String> = Vec::new();
    for &(_, form) in WRITE_CHECKSUMS {
        match form {
            PyWriteChecksum::Algorithm => forms.push("ChecksumAlgorithm".to_string()),
            PyWriteChecksum::Name(name) => forms.push(format!("Literal[\"{name}\"]")),
            PyWriteChecksum::Digest => forms.push("tuple[ChecksumAlgorithm, bytes]".to_string()),
            PyWriteChecksum::Deferred => {}
        }
    }
    format!(
        "\nChecksumAlgorithm: TypeAlias = Literal[\n    {}\n]\n\
         \"\"\"Full-object checksum algorithms. Each service defines the algorithms it supports.\"\"\"\n\
         \nWriteChecksum: TypeAlias = (\n    {}\n)\n{WRITE_CHECKSUM_ALIAS_DOC}",
        algorithms.join(", "),
        forms.join(" | "),
    )
}

/// The docstring of the `WriteChecksum` alias in `options.py`, the one
/// place that describes each form.
const WRITE_CHECKSUM_ALIAS_DOC: &str =
    "\"\"\"The checksum verification that `write()` and `open()` request for one write.

Pass one of:

- `\"any\"`. OpenDAL selects an algorithm that the service supports. The
  service can verify each part or block instead of the full object.
- A `ChecksumAlgorithm` name. The service computes a full-object checksum
  with that algorithm and verifies it before commit.
- An `(algorithm, digest)` tuple with the raw digest bytes, the form of
  `Metadata.checksum`. The service verifies the full object against the
  digest before commit.

When the service lacks `op.capability().write_with_checksum` or cannot
verify the requested checksum, for example `\"sha256\"` on `s3`, the write
raises `opendal.exceptions.Unsupported` before it sends a request. A digest
of the wrong length raises `opendal.exceptions.ConfigInvalid`. An append
write raises `opendal.exceptions.Unsupported` for an algorithm name or a
tuple.

When OpenDAL recognizes that the service rejected the checksum before
commit, the write raises `opendal.exceptions.ChecksumMismatch` and the
stored file stays as it was. Another service error propagates, for example
as `opendal.exceptions.Unexpected`, and leaves the commit status unknown.
\"\"\"
";

/// Generate `bindings/python/python/opendal/options.py`, the typed keyword
/// arguments accepted by the operator methods, from the generated classes.
fn generate_options_py(workspace_dir: &Path, generated: &[PyClass]) -> Result<()> {
    let output = workspace_dir.join("bindings/python/python/opendal/options.py");
    fs::write(output, render_options_py(generated)?)?;
    Ok(())
}

fn render_options_py(generated: &[PyClass]) -> Result<String> {
    let mut classes = Vec::with_capacity(generated.len());
    for name in OPTIONS_PY_ORDER {
        let Some(class) = generated.iter().find(|class| class.name == *name) else {
            bail!("options class {name} is not generated");
        };
        classes.push(class);
    }
    if let Some(extra) = generated
        .iter()
        .find(|class| !OPTIONS_PY_ORDER.contains(&class.name))
    {
        bail!("add {} to OPTIONS_PY_ORDER", extra.name);
    }
    for &(class, name) in KWARGS_ACCEPT_NONE {
        if !generated
            .iter()
            .any(|c| c.name == class && c.fields.iter().any(|f| f.name == name))
        {
            bail!("KWARGS_ACCEPT_NONE lists {class}.{name}, which is not generated");
        }
    }

    let mut out = String::new();
    out.push_str(PYTHON_LICENSE_HEADER);
    out.push_str("\n# DO NOT EDIT IT MANUALLY. This file is generated by opendal/dev/generate/python.rs.\n\n");
    out.push_str(OPTIONS_MODULE_DOC);
    out.push_str(
        "\nfrom __future__ import annotations\n\nfrom datetime import datetime, timedelta\nfrom os import PathLike\nfrom typing import Literal, Required, TypeAlias, TypedDict\n\nfrom opendal.types import Metadata\n",
    );
    out.push_str(&checksum_aliases_py());

    let mut exports = vec!["ChecksumAlgorithm".to_string(), "WriteChecksum".to_string()];
    for class in &classes {
        let kwargs = typed_dict_name(class.name);
        exports.push(kwargs.clone());
        out.push_str(&format!("\n\nclass {kwargs}(TypedDict, total=False):\n"));
        push_docstring(&mut out, &class.doc.join("\n"));
        out.push('\n');
        if class.name == "ComposeSourceOptions" {
            out.push_str(COMPOSE_SOURCE_PATH);
        }
        for field in &class.fields {
            out.push_str(&format!(
                "    {}: {}\n",
                field.name,
                kwargs_type(class, field)
            ));
            push_docstring(&mut out, &field.doc.join("\n"));
        }
    }

    exports.push("DeleteEntry".to_string());
    out.push_str(DELETE_ENTRY);

    // `open` accepts the union of the read and write options. A TypedDict
    // cannot narrow an inherited key, so `OpenKwargs` lists the keys itself.
    let mut open_keys: Vec<(&str, String)> = Vec::new();
    for name in ["ReadOptions", "WriteOptions"] {
        let Some(class) = classes.iter().find(|class| class.name == name) else {
            bail!("options class {name} is not generated");
        };
        for field in &class.fields {
            let ty = if OPEN_NONE_ONLY.contains(&(class.name, field.name)) {
                "None".to_string()
            } else {
                kwargs_type(class, field)
            };
            match open_keys.iter().find(|(key, _)| *key == field.name) {
                Some((_, existing)) if *existing != ty => bail!(
                    "OpenKwargs.{} is `{existing}` for reading and `{ty}` for writing",
                    field.name
                ),
                Some(_) => {}
                None => open_keys.push((field.name, ty)),
            }
        }
    }
    for &(class, name) in OPEN_NONE_ONLY {
        if !open_keys
            .iter()
            .any(|(key, ty)| *key == name && ty == "None")
        {
            bail!("OPEN_NONE_ONLY lists {class}.{name}, which is not generated");
        }
    }
    exports.push("OpenKwargs".to_string());
    out.push_str(
        "\n\nclass OpenKwargs(TypedDict, total=False):\n    \"\"\"Keyword arguments for `Operator.open` and `AsyncOperator.open`.\n\n    Accepted keys depend on `mode`: read modes (`\"r\"`, `\"rb\"`, `\"br\"`) accept\n    reader options, while write, append, and create modes (`\"w\"`, `\"wb\"`,\n    `\"ab\"`, `\"xb\"`, etc.) accept writer options. `Operator.open()` and\n    `AsyncOperator.open()` ignore an option of the other mode when its value\n    is `None`, and raise `TypeError` for any other value, such as `offset=0`\n    in write mode.\n\n    The `content_type`, `cache_control`, and `content_disposition` options\n    apply only when writing, appending, or creating. In read mode, `open()`\n    ignores each of them when its value is `None` and raises `TypeError` for\n    any other value. Use the operator's `read()` method to supply response\n    header overrides. `limit` applies only to `read()`, so `OpenKwargs` types\n    it as `None`, and `open()` raises `TypeError` for any other value.\n\n    In read mode, `open()` raises `opendal.exceptions.Unsupported` for an\n    option that the service does not support. With a positive `chunk`, no\n    `size`, and no `content_length_hint`, `open()` first stats the file, so\n    it also raises the\n    `opendal.exceptions` class that the read options name for a missing file\n    or a failed condition. Otherwise those errors occur later and raise\n    `OSError` from the file's read methods, or from `seek()` when seeking\n    from the end needs the file's size.\n\n    In write, append, and create modes, `open()` sets `chunk` to 256 KiB when\n    `chunk` is unset or `0` and the service has no\n    `op.capability().write_multi_min_size`. `open()` raises\n    `opendal.exceptions.Unsupported` for appending, a condition, `expires`,\n    or a `checksum` that the service does not support. Errors while writing\n    surface from the file: its `write()`, and the `flush()` of a file from\n    `Operator.open`, raise `opendal.exceptions.ConditionNotMatch` for a failed\n    condition and `OSError` for any other error, while `close()` raises each\n    error as its `opendal.exceptions` class.\n    \"\"\"\n\n",
    );
    for (key, ty) in &open_keys {
        out.push_str(&format!("    {key}: {ty}\n"));
    }

    out.push_str("\n\n__all__ = [\n");
    for name in &exports {
        out.push_str(&format!("    \"{name}\",\n"));
    }
    out.push_str("]\n");
    Ok(out)
}

/// The `options.py` name of a generated class: `ReadOptions` maps to the
/// `ReadKwargs` TypedDict, and `ComposeSourceOptions` to `ComposeSource`, one
/// source of `compose()`.
fn typed_dict_name(class: &str) -> String {
    match class {
        "ComposeSourceOptions" => "ComposeSource".to_string(),
        _ => format!("{}Kwargs", class.strip_suffix("Options").unwrap_or(class)),
    }
}

/// The first key of `ComposeSource`. Core takes the source path apart from
/// `ComposeSourceOptions`, so core has no doc for it.
const COMPOSE_SOURCE_PATH: &str =
    "    path: Required[str | PathLike[str]]\n    \"\"\"The path of the source object.\"\"\"\n";

/// One entry of `delete_many`, after the generated `DeleteKwargs`.
const DELETE_ENTRY: &str = "\n\nDeleteEntry: TypeAlias = str | PathLike[str] | tuple[str | PathLike[str], DeleteKwargs]\n\
\"\"\"A path to delete with default options, or a `(path, options)` pair.\"\"\"\n";

/// The `options.py` type of a keyword argument in its `*Kwargs` class.
fn kwargs_type(class: &PyClass, field: &PyField) -> String {
    let none = if KWARGS_ACCEPT_NONE.contains(&(class.name, field.name)) {
        " | None"
    } else {
        ""
    };
    format!("{}{none}", make_option_type(field.py_type))
}

/// The keyword arguments, as `(class, name)`, that `open()` accepts in no mode
/// except as `None`, because core `ReaderOptions` cannot carry them.
const OPEN_NONE_ONLY: &[(&str, &str)] = &[("ReadOptions", "limit")];

/// Module docstring for the generated `options.py`.
const OPTIONS_MODULE_DOC: &str = "\
\"\"\"Typed options for operator methods.

Each `*Kwargs` is a `TypedDict` describing the keyword arguments accepted by
the corresponding `Operator` / `AsyncOperator` method, e.g. `ReadKwargs` for
`read`. Every key is optional; an unset key is equivalent to the method's
default.

Build an options dict, then unpack it into the call:

```python
import opendal

opts: opendal.options.ReadKwargs = {
    \"offset\": 1024,
    \"size\": 2048,
}
op.read(\"path/to/file\", **opts)
```

A static type checker validates the keys and their value types against the
method's keyword arguments.
\"\"\"
";

/// Render a class or field docstring as a `"""..."""` block in a class body,
/// one line per source line. Python reads the block back as `doc`, whatever
/// quotes or backslashes it holds, and `just fmt` leaves it unchanged.
fn push_docstring(out: &mut String, doc: &str) {
    let doc = docstring_source(doc, !doc.contains('\n'));
    let lines: Vec<&str> = doc.lines().collect();
    if lines.is_empty() {
        return;
    }
    out.push_str("    \"\"\"");
    out.push_str(lines[0]);
    if lines.len() == 1 {
        out.push_str("\"\"\"\n");
    } else {
        for line in &lines[1..] {
            out.push('\n');
            if !line.is_empty() {
                out.push_str("    ");
                out.push_str(line);
            }
        }
        out.push_str("\n    \"\"\"\n");
    }
}

/// The text between the `"""` quotes of a docstring that Python reads back as
/// `doc`. `closes_inline` says the closing quotes follow the text on the same
/// line.
///
/// A backslash becomes `\u005c`. A `"` becomes `\u0022` when it would join
/// the quotes around it: a leading `"`, every third `"` in a row, and the
/// quotes right before inline closing quotes. `just fmt` keeps these escapes:
/// ruff's D301 accepts `\u` escapes, but its fix for any other escape adds an
/// `r` prefix that changes the value, and `ruff format` puts a space after
/// opening quotes that a `"` follows, which D210 then rejects.
/// `scripts/postprocess_stubs.py` applies the same escapes to the stubs.
fn docstring_source(doc: &str, closes_inline: bool) -> String {
    const BACKSLASH: &str = r"\u005c";
    const QUOTE: &str = r"\u0022";
    let trailing = if closes_inline {
        doc.len() - doc.trim_end_matches('"').len()
    } else {
        0
    };
    let (body, quotes) = doc.split_at(doc.len() - trailing);
    let mut out = String::with_capacity(doc.len());
    let mut run = 0;
    for (at, c) in body.char_indices() {
        match c {
            '\\' => out.push_str(BACKSLASH),
            '"' if at == 0 || run == 2 => out.push_str(QUOTE),
            c => out.push(c),
        }
        run = match c {
            '"' if at > 0 && run < 2 => run + 1,
            _ => 0,
        };
    }
    for _ in quotes.chars() {
        out.push_str(QUOTE);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generate::core_options::OptionField;
    use proc_macro2::TokenTree;
    use std::collections::BTreeMap;

    fn core_options() -> Vec<OptionsStruct> {
        let path = crate::workspace_dir().join("core/core/src/types/options.rs");
        core_options::parse(&path).expect("core options must parse")
    }

    fn py_names() -> PyNames {
        PyNames::parse(&crate::workspace_dir()).expect("Python names must parse")
    }

    fn generated_class(parsed: &[OptionsStruct], name: &str) -> PyClass {
        let classes = generated_classes(parsed, &py_names()).unwrap();
        let names: Vec<&str> = classes.iter().map(|class| class.name).collect();
        assert_eq!(
            names,
            [
                "ListOptions",
                "StatOptions",
                "DeleteOptions",
                "DeleterOptions",
                "ReadOptions",
                "WriteOptions",
                "CopyOptions",
                "RenameOptions",
                "RestoreOptions",
                "ComposeOptions",
                "ComposeSourceOptions"
            ]
        );
        classes
            .into_iter()
            .find(|class| class.name == name)
            .unwrap()
    }

    /// The `StatOptions` keyword arguments whose core fields have other
    /// names, as `(core, Python)`.
    const STAT_RENAMES: [(&str, &str); 3] = [
        ("override_content_type", "content_type"),
        ("override_cache_control", "cache_control"),
        ("override_content_disposition", "content_disposition"),
    ];

    /// The `ReadOptions` keyword arguments whose core fields have other
    /// names, as `(core, Python)`. `offset` and `size` set core `range`
    /// together, so they rename nothing.
    const READ_RENAMES: [(&str, &str); 4] = [
        ("ReaderOptions::prefetch", "prefetch"),
        ("override_content_type", "content_type"),
        ("override_cache_control", "cache_control"),
        ("override_content_disposition", "content_disposition"),
    ];

    /// The Python wording of the `ReadOptions` docs for core text that names
    /// what Python does not expose, as `(core, Python)`.
    const READ_REWRITES: [(&str, &str); 6] = [
        (
            "A read with a zero limit or an empty range validates",
            "A read with `limit=0` or `size=0` validates",
        ),
        (
            "then returns an empty buffer without accessing",
            "then returns empty bytes without accessing",
        ),
        (
            "A zero limit returns\nan empty buffer after",
            "A zero limit returns\nempty bytes after",
        ),
        (
            "Setting a limit with a positive `chunk`, with `concurrent` greater\n\
             than one, or when presigning a read raises `opendal.exceptions.ConfigInvalid`.",
            "Setting a limit with a positive `chunk` or with `concurrent` greater\n\
             than one raises `opendal.exceptions.ConfigInvalid`. `open()` raises\n\
             `TypeError` for a `limit` other than `None`.",
        ),
        (
            "\n\n`crate::Writer::copy_from_options` copies at most the same number of\n\
             bytes from the start of the selected range.",
            "",
        ),
        (
            "and an open-ended or nonempty suffix range first",
            "and no `size` first",
        ),
    ];

    /// `py_doc` of a core `ReadOptions` doc, with the Python wording.
    fn read_doc(core_doc: &[String], item: &str) -> Vec<String> {
        let text = py_doc(core_doc, item, &py_names(), &READ_RENAMES)
            .unwrap()
            .join("\n");
        READ_REWRITES
            .iter()
            .fold(text, |text, (from, to)| text.replace(from, to))
            .split('\n')
            .map(String::from)
            .collect()
    }

    /// The Python docs of the `ReadOptions` keyword arguments whose core
    /// docs do not hold for Python, as `(name, doc)`.
    const READ_PYTHON_DOCS: [(&str, &str); 4] = [
        (
            "gap",
            "Each call to `read()` reads a single byte range, and so does each read\n\
             from a file that `open()` returns, so `gap` has no effect.",
        ),
        (
            "offset",
            "Read from this byte offset instead of from the start of the file.\n\
             \n\
             An offset at or beyond the end of the file can return empty bytes or\n\
             raise `opendal.exceptions.RangeNotSatisfied`, depending on the service\n\
             and on `chunk`.",
        ),
        (
            "prefetch",
            "The number of completed chunks that stop counting against `concurrent`\n\
             while they wait to be consumed, in a read with `chunk` and a `concurrent`\n\
             above one.\n\
             \n\
             With the default `prefetch` of `0`, such a read keeps at most `concurrent`\n\
             chunks in flight or waiting. Completed chunks keep their slots until\n\
             consumed. Once all slots are occupied, a new request starts only after\n\
             a chunk is consumed. A positive `prefetch` lets up to that many waiting\n\
             chunks free their slots, so up to `concurrent` plus `prefetch` chunks can\n\
             be in flight or waiting, at the cost of memory.\n\
             \n\
             A positive `prefetch` cannot be combined with `limit`, `content_type`,\n\
             `cache_control`, or `content_disposition` in `read()`. Combining them\n\
             raises `ValueError`.",
        ),
        (
            "size",
            "Read this many bytes from `offset`. Without `size`, the read continues to\n\
             the end of the file.\n\
             \n\
             A `size` of `0` validates the other options, then returns empty bytes\n\
             without accessing storage. When `size` is positive, a file that ends\n\
             before `offset` plus `size` fails the read.",
        ),
    ];

    /// The `WriteOptions` keyword arguments on main (a2ef00d6e), copied
    /// from `bindings/python/src/options.rs`, plus `content_language`,
    /// `expires`, the version conditions, and `if_not_changed`.
    const WRITE_KWARGS: [&str; 17] = [
        "append",
        "chunk",
        "concurrent",
        "cache_control",
        "content_type",
        "content_disposition",
        "content_encoding",
        "content_language",
        "if_match",
        "if_none_match",
        "if_version_match",
        "if_version_not_match",
        "if_not_exists",
        "if_not_changed",
        "user_metadata",
        "expires",
        "checksum",
    ];

    /// The Python wording of the `WriteOptions` docs for core text that
    /// does not hold for Python, as `(core, Python)`.
    const WRITE_REWRITES: [(&str, &str); 7] = [
        (
            "Creating a writer does not access storage, so\n\
             depending on the service, a check against the stored file fails while\n\
             writing or when closing the writer. Combining `if_not_changed` with a\n\
             conflicting `if_match` or `if_version_match` fails before the writer\n\
             exists, without accessing storage.",
            "In a write mode, `open()` does not access storage,\n\
             so depending on the service, a check against the stored file fails\n\
             while writing to the file or when closing it. Combining `if_not_changed`\n\
             with a conflicting `if_match` or `if_version_match` fails before\n\
             `write()` or `open()` accesses storage.",
        ),
        (
            "surfaces as\n`opendal.exceptions.Conflict`.",
            "surfaces as\n`opendal.exceptions.Conflict`, or as `OSError` from the `write()` or\n\
             `flush()` of a file from `open()`.",
        ),
        (
            "- If not supported, will return an error",
            "- If not supported, raises `opendal.exceptions.Unsupported`",
        ),
        (
            "buffered at once; a service without that minimum receives each write\n\
             as it arrives",
            "buffered at once. Without that minimum, `write()` passes its bytes to\n\
             the service writer as one write, and `open()` sets `chunk` to 256 KiB",
        ),
        (
            "Sets concurrent write operations for this writer.",
            "Sets concurrent write operations for `write()` or a file from `open()`.",
        ),
        (
            "`crate::Operator::write_with` and `crate::Operator::write_options`\n\
             without `chunk` pass the whole buffer to the service writer as one\n\
             write.",
            "`write()` without `chunk` passes its bytes to the service writer as one\n\
             write.",
        ),
        (
            "A later stat returns this metadata when the service exposes user metadata.\n\
             `crate::Reader::metadata` may omit it, for example on `fs`.",
            "A later `stat()` returns this metadata as `user_metadata` when the\n\
             service exposes user metadata.",
        ),
    ];

    /// `py_doc` of a core `WriteOptions` doc, with the Python wording and
    /// `WriteOptions::field` paths read as keyword arguments.
    fn write_doc(core_doc: &[String], item: &str) -> Vec<String> {
        let paths: Vec<(String, &str)> = WRITE_KWARGS
            .iter()
            .map(|&name| (format!("WriteOptions::{name}"), name))
            .collect();
        let renames: Vec<(&str, &str)> = paths
            .iter()
            .map(|(path, name)| (path.as_str(), *name))
            .collect();
        let text = py_doc(core_doc, item, &py_names(), &renames)
            .unwrap()
            .join("\n");
        WRITE_REWRITES
            .iter()
            .fold(text, |text, (from, to)| text.replace(from, to))
            .split('\n')
            .map(String::from)
            .collect()
    }

    /// The Python `checksum` doc. It replaces the core doc, which names the
    /// Rust `WriteChecksum` variants.
    const WRITE_CHECKSUM_DOC: &str = "Request checksum verification for this write. See `WriteChecksum` for\n\
         each form and its errors. `None` preserves the service default.";

    /// The Python wording of the `ListOptions` docs for core text that does
    /// not hold for Python, as `(core, Python)`. Python drops the core
    /// sentence that names `SimulateLayer`, and the `list_with_recursive`
    /// requirement, which Python callers cannot fail.
    const LIST_REWRITES: [(&str, &str); 1] = [(
        "Combining a multi-directory pattern with `start_after`, `versions`, or \
         `deleted` during client-side simulation also requires \
         `op.capability().list_with_recursive`.",
        "Services with native glob support handle patterns directly; otherwise \
         OpenDAL evaluates patterns client-side.",
    )];

    /// `py_doc` of a core `ListOptions` doc, with the Python wording.
    fn list_doc(core_doc: &[String], item: &str) -> Vec<String> {
        let renames = [("Self::recursive", "recursive")];
        let text = py_doc(core_doc, item, &py_names(), &renames)
            .unwrap()
            .join("\n");
        LIST_REWRITES
            .iter()
            .fold(text, |text, (from, to)| text.replace(from, to))
            .split('\n')
            .map(String::from)
            .collect()
    }

    /// The Python wording of the `CopyOptions` docs for core text that does
    /// not hold for Python, as `(core, Python)`.
    const COPY_REWRITES: [(&str, &str); 4] = [
        (
            "which error the copy\nreturns is unspecified",
            "which exception the copy\nraises is unspecified",
        ),
        (
            "allows `from` and `to` to be the same path",
            "allows `source` and `target` to be the same path",
        ),
        (
            "Sets concurrent copy operations for this copier.",
            "Sets concurrent copy operations for `copy()`.",
        ),
        (
            "the value to plan copied ranges and to construct the returned metadata.\n\
             An incorrect value can therefore cause incomplete copy planning, failed\n\
             requests, or incorrect result metadata.",
            "the value to plan copied ranges. An incorrect value can therefore cause\n\
             incomplete copy planning or failed requests.",
        ),
    ];

    /// `py_doc` of a core `CopyOptions` doc, with the Python wording and
    /// `Self::field` paths read as keyword arguments.
    fn copy_doc(core_doc: &[String], item: &str) -> Vec<String> {
        let renames = [
            ("Self::content_type", "content_type"),
            ("Self::content_language", "content_language"),
            ("Self::user_metadata", "user_metadata"),
            ("Self::source_version", "source_version"),
        ];
        let text = py_doc(core_doc, item, &py_names(), &renames)
            .unwrap()
            .join("\n");
        COPY_REWRITES
            .iter()
            .fold(text, |text, (from, to)| text.replace(from, to))
            .split('\n')
            .map(String::from)
            .collect()
    }

    /// The Python wording of the `RenameOptions` docs for core text that
    /// does not hold for Python, as `(core, Python)`.
    const RENAME_REWRITES: [(&str, &str); 1] = [(
        "which error the rename returns\nis unspecified",
        "which exception the rename raises\nis unspecified",
    )];

    /// `py_doc` of a core `RenameOptions` doc, with the Python wording.
    fn rename_doc(core_doc: &[String], item: &str) -> Vec<String> {
        let text = py_doc(core_doc, item, &py_names(), &[]).unwrap().join("\n");
        RENAME_REWRITES
            .iter()
            .fold(text, |text, (from, to)| text.replace(from, to))
            .split('\n')
            .map(String::from)
            .collect()
    }

    /// The docstrings of every class and class field in `source`, keyed by
    /// `Class` and `Class.field`, as Python's `ast` parses them and
    /// `inspect.cleandoc` dedents them. Panics when `source` is not valid
    /// Python.
    fn python_docstrings(source: &str) -> BTreeMap<String, String> {
        use std::io::Write;
        use std::process::Stdio;

        const SCRIPT: &str = r#"
import ast, inspect, json, sys
docs = {}
for cls in ast.parse(sys.stdin.read()).body:
    if not isinstance(cls, ast.ClassDef):
        continue
    field = None
    for i, node in enumerate(cls.body):
        if isinstance(node, ast.AnnAssign):
            field = node.target.id
        elif isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            key = cls.name if i == 0 else f"{cls.name}.{field}"
            docs[key] = inspect.cleandoc(node.value.value)
print(json.dumps(docs))
"#;
        let mut child = Command::new("python3")
            .args(["-c", SCRIPT])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("python3 must be installed to check generated Python");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(source.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "generated Python does not parse:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// The code spans in `doc` that start with `prefix`, without it.
    fn spans<'a>(doc: &'a [String], prefix: &str) -> Vec<&'a str> {
        doc.iter()
            .flat_map(|line| line.split('`').skip(1).step_by(2))
            .filter_map(|span| span.strip_prefix(prefix))
            .collect()
    }

    /// The `ListOptions` surface on main (4ae8e6122), copied from
    /// `bindings/python/src/options.rs`, plus `glob`, and the Python checks
    /// and exceptions its docs name, copied from the capabilities and error
    /// kinds of each field in `core/core/src/types/options.rs`. The doc
    /// wording itself is core's, so a core reword passes.
    fn assert_list_surface(class: &PyClass) {
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(
            fields,
            [
                "limit: Option<usize>",
                "start_after: Option<String>",
                "recursive: Option<bool>",
                "versions: Option<bool>",
                "deleted: Option<bool>",
                "glob: Option<String>",
            ]
        );

        assert_eq!(
            spans(&class.doc, "opendal.exceptions."),
            ["Unsupported"],
            "{:?}",
            class.doc
        );
        let references: Vec<String> = class
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{}: {} / {}",
                    f.name,
                    spans(&f.doc, "op.capability().").join(" "),
                    spans(&f.doc, "opendal.exceptions.").join(" ")
                )
            })
            .collect();
        assert_eq!(
            references,
            [
                "limit:  / ",
                "start_after: list_with_start_after / ",
                "recursive: list_with_recursive / ",
                "versions: list_with_versions / ",
                "deleted: list_with_deleted / ",
                "glob: list_with_glob / ConfigInvalid",
            ]
        );

        // No Rust-only names reach Python callers.
        for line in class
            .doc
            .iter()
            .chain(class.fields.iter().flat_map(|f| &f.doc))
        {
            for rust in [
                "crate::",
                "Capability::",
                "ErrorKind::",
                "Self::",
                "SimulateLayer",
                "auto-simulate",
            ] {
                assert!(!line.contains(rust), "{line}");
            }
        }
    }

    /// The `StatOptions` surface on main (809b76472), copied from
    /// `bindings/python/src/options.rs`, plus `if_version_match` and
    /// `if_version_not_match`, and the Python checks and exceptions
    /// its docs name, copied from the capability and error kinds of each
    /// field in `core/core/src/types/options.rs`. The doc wording itself is
    /// core's, so a core reword passes.
    fn assert_stat_surface(class: &PyClass) {
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(
            fields,
            [
                "version: Option<String>",
                "if_match: Option<String>",
                "if_none_match: Option<String>",
                "if_version_match: Option<String>",
                "if_version_not_match: Option<String>",
                "if_modified_since: Option<jiff::Timestamp>",
                "if_unmodified_since: Option<jiff::Timestamp>",
                "content_type: Option<String>",
                "cache_control: Option<String>",
                "content_disposition: Option<String>",
                "checksum: bool",
            ]
        );

        assert_eq!(
            spans(&class.doc, "opendal.exceptions."),
            ["NotFound", "ConditionNotMatch", "Unsupported"],
            "{:?}",
            class.doc
        );
        let references: Vec<String> = class
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{}: {} / {}",
                    f.name,
                    spans(&f.doc, "op.capability().").join(" "),
                    spans(&f.doc, "opendal.exceptions.").join(" ")
                )
            })
            .collect();
        let condition = "ConditionNotMatch NotFound Unsupported";
        assert_eq!(
            references,
            [
                "version: stat_with_version / NotFound".to_string(),
                format!("if_match: stat_with_if_match / {condition}"),
                format!("if_none_match: stat_with_if_none_match / {condition}"),
                format!("if_version_match: stat_with_if_version_match / {condition}"),
                format!("if_version_not_match: stat_with_if_version_not_match / {condition}"),
                format!("if_modified_since: stat_with_if_modified_since / {condition}"),
                format!("if_unmodified_since: stat_with_if_unmodified_since / {condition}"),
                "content_type:  / ".to_string(),
                "cache_control:  / ".to_string(),
                "content_disposition:  / ".to_string(),
                "checksum:  / ".to_string(),
            ]
        );

        // No Rust-only names reach Python callers, and Python raises the
        // exceptions that core returns.
        for doc in std::iter::once(&class.doc).chain(class.fields.iter().map(|f| &f.doc)) {
            let text = doc.join(" ");
            for rust in [
                "crate::",
                "Capability::",
                "ErrorKind::",
                "returns `opendal.exceptions.",
                "`override_",
            ] {
                assert!(!text.contains(rust), "{rust} in {text}");
            }
        }
    }

    /// The `DeleteOptions` surface on main (501c5d96f), copied from
    /// `bindings/python/src/options.rs`, plus the remaining conditions, and
    /// the Python checks and exceptions
    /// its docs name: each field's capability is the one `OpDelete::check`
    /// in `core/core/src/raw/ops.rs` enforces for it, and the exceptions are
    /// the error kinds of each field in `core/core/src/types/options.rs`.
    /// The doc wording itself is core's, so a core reword passes.
    fn assert_delete_surface(class: &PyClass) {
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(
            fields,
            [
                "version: Option<String>",
                "recursive: Option<bool>",
                "if_match: Option<String>",
                "if_none_match: Option<String>",
                "if_version_match: Option<String>",
                "if_version_not_match: Option<String>",
                "if_not_changed: Option<ocore::Metadata>",
            ]
        );

        // Core names `Unsupported` twice, the second time without
        // `ErrorKind::`.
        assert_eq!(
            spans(&class.doc, "opendal.exceptions."),
            [
                "ConditionNotMatch",
                "Unsupported",
                "Unsupported",
                "Conflict"
            ],
            "{:?}",
            class.doc
        );
        let references: Vec<String> = class
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{}: {} / {}",
                    f.name,
                    spans(&f.doc, "op.capability().").join(" "),
                    spans(&f.doc, "opendal.exceptions.").join(" ")
                )
            })
            .collect();
        assert_eq!(
            references,
            [
                "version: delete_with_version / ",
                "recursive: delete_with_recursive / Unsupported",
                "if_match: delete_with_if_match / ConditionNotMatch Unsupported",
                "if_none_match: delete_with_if_none_match / ConditionNotMatch Unsupported",
                "if_version_match: delete_with_if_version_match / ConditionNotMatch Unsupported",
                "if_version_not_match: delete_with_if_version_not_match / \
                 ConditionNotMatch Unsupported",
                "if_not_changed:  / ConditionNotMatch Unsupported ConfigInvalid",
            ]
        );

        // No Rust-only names reach Python callers, no error kind keeps its
        // core name, and Python raises the exceptions that core returns.
        let exceptions = py_names().exceptions;
        for doc in std::iter::once(&class.doc).chain(class.fields.iter().map(|f| &f.doc)) {
            let text = doc.join(" ");
            for rust in [
                "crate::",
                "Capability::",
                "ErrorKind::",
                "returns `opendal.exceptions.",
            ] {
                assert!(!text.contains(rust), "{rust} in {text}");
            }
            for kind in exceptions.keys() {
                assert!(!text.contains(&format!("`{kind}`")), "{kind} in {text}");
            }
        }
    }

    /// The `ReadOptions` surface on main (f47ec7c1f), copied from
    /// `bindings/python/src/options.rs`, and the Python checks and exceptions
    /// its docs name: each field's capability is the one `OpRead::check` in
    /// `core/core/src/raw/ops.rs` enforces for it, and the exceptions are the
    /// error kinds of each field in `core/core/src/types/options.rs`, plus
    /// the one the Python `offset` doc names. The doc wording itself is
    /// core's, so a core reword passes.
    fn assert_read_surface(class: &PyClass) {
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(
            fields,
            [
                "version: Option<String>",
                "concurrent: Option<usize>",
                "chunk: Option<usize>",
                "gap: Option<usize>",
                "offset: Option<u64>",
                "prefetch: Option<usize>",
                "size: Option<u64>",
                "limit: Option<u64>",
                "if_match: Option<String>",
                "if_none_match: Option<String>",
                "if_version_match: Option<String>",
                "if_version_not_match: Option<String>",
                "if_modified_since: Option<jiff::Timestamp>",
                "if_unmodified_since: Option<jiff::Timestamp>",
                "content_length_hint: Option<u64>",
                "content_type: Option<String>",
                "cache_control: Option<String>",
                "content_disposition: Option<String>",
            ]
        );

        assert_eq!(
            spans(&class.doc, "opendal.exceptions."),
            ["NotFound", "ConditionNotMatch", "Unsupported"],
            "{:?}",
            class.doc
        );
        let references: Vec<String> = class
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{}: {} / {}",
                    f.name,
                    spans(&f.doc, "op.capability().").join(" "),
                    spans(&f.doc, "opendal.exceptions.").join(" ")
                )
            })
            .collect();
        let condition = "ConditionNotMatch NotFound Unsupported";
        assert_eq!(
            references,
            [
                "version: read_with_version / NotFound".to_string(),
                "concurrent:  / ".to_string(),
                "chunk: stat_with_if_modified_since / Unsupported".to_string(),
                "gap:  / ".to_string(),
                "offset:  / RangeNotSatisfied".to_string(),
                "prefetch:  / ".to_string(),
                "size:  / ".to_string(),
                "limit:  / RangeNotSatisfied ConfigInvalid".to_string(),
                format!("if_match: read_with_if_match / {condition}"),
                format!("if_none_match: read_with_if_none_match / {condition}"),
                format!("if_version_match: read_with_if_version_match / {condition}"),
                format!("if_version_not_match: read_with_if_version_not_match / {condition}"),
                format!("if_modified_since: read_with_if_modified_since / {condition}"),
                format!("if_unmodified_since: read_with_if_unmodified_since / {condition}"),
                "content_length_hint:  / ".to_string(),
                "content_type:  / ".to_string(),
                "cache_control:  / ".to_string(),
                "content_disposition:  / ".to_string(),
            ]
        );

        // No Rust-only names or Rust-only guides reach Python callers, no
        // error kind keeps its core name, and Python raises the exceptions
        // that core returns.
        let exceptions = py_names().exceptions;
        for doc in std::iter::once(&class.doc).chain(class.fields.iter().map(|f| &f.doc)) {
            let text = doc.join(" ");
            for rust in [
                "crate::",
                "Capability::",
                "ErrorKind::",
                "returns `opendal.exceptions.",
                "`override_",
                "`range`",
                "Some(",
                "Reader",
                "BytesRange",
                "performance guide",
                "suffix",
                "Writer",
                "presigning a read",
                "empty buffer",
            ] {
                assert!(!text.contains(rust), "{rust} in {text}");
            }
            for kind in exceptions.keys() {
                assert!(!text.contains(&format!("`{kind}`")), "{kind} in {text}");
            }
        }
    }

    /// The `WriteOptions` surface on main (a2ef00d6e), plus
    /// `content_language`, `expires`, the version conditions, and
    /// `if_not_changed`, and the checks and exceptions its docs name. It
    /// pins no core wording.
    fn assert_write_surface(class: &PyClass) {
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(
            fields,
            [
                "append: Option<bool>",
                "chunk: Option<usize>",
                "concurrent: Option<usize>",
                "cache_control: Option<String>",
                "content_type: Option<String>",
                "content_disposition: Option<String>",
                "content_encoding: Option<String>",
                "content_language: Option<String>",
                "if_match: Option<String>",
                "if_none_match: Option<String>",
                "if_version_match: Option<String>",
                "if_version_not_match: Option<String>",
                "if_not_exists: Option<bool>",
                "if_not_changed: Option<ocore::Metadata>",
                "user_metadata: Option<std::collections::HashMap<String, String>>",
                "expires: Option<std::time::Duration>",
                "checksum: Option<ocore::WriteChecksum>",
            ]
        );

        // Core names `Unsupported` twice, the second time without
        // `ErrorKind::`.
        assert_eq!(
            spans(&class.doc, "opendal.exceptions."),
            [
                "ConditionNotMatch",
                "Unsupported",
                "Unsupported",
                "Conflict"
            ],
            "{:?}",
            class.doc
        );
        let references: Vec<String> = class
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{}: {} / {}",
                    f.name,
                    spans(&f.doc, "op.capability().").join(" "),
                    spans(&f.doc, "opendal.exceptions.").join(" ")
                )
            })
            .collect();
        let condition = "ConditionNotMatch Unsupported";
        assert_eq!(
            references,
            [
                "append: write_can_append / Unsupported".to_string(),
                "chunk: write_multi_min_size write_multi_max_size write_multi_min_size \
                 write_multi_min_size write_multi_max_size / "
                    .to_string(),
                "concurrent:  / ".to_string(),
                "cache_control: write_with_cache_control / ".to_string(),
                "content_type: write_with_content_type / ".to_string(),
                "content_disposition: write_with_content_disposition / ".to_string(),
                "content_encoding: write_with_content_encoding / ".to_string(),
                "content_language: write_with_content_language / ".to_string(),
                format!("if_match: write_with_if_match / {condition}"),
                format!("if_none_match: write_with_if_none_match / {condition}"),
                format!("if_version_match: write_with_if_version_match / {condition}"),
                format!("if_version_not_match: write_with_if_version_not_match / {condition}"),
                format!("if_not_exists: write_with_if_not_exists / {condition}"),
                format!("if_not_changed:  / {condition} ConfigInvalid"),
                "user_metadata: write_with_user_metadata / ".to_string(),
                "expires: write_with_expires / Unsupported ConfigInvalid".to_string(),
                "checksum:  / ".to_string(),
            ]
        );

        // No Rust-only names reach Python callers, no error kind keeps its
        // core name, and Python raises the exceptions that core returns.
        let exceptions = py_names().exceptions;
        for doc in std::iter::once(&class.doc).chain(class.fields.iter().map(|f| &f.doc)) {
            let text = doc.join(" ");
            for rust in [
                "crate::",
                "Capability::",
                "ErrorKind::",
                "WriteOptions::",
                "Operator::",
                "Reader::",
                "Metadata::",
                "returns `opendal.exceptions.",
                "return an error",
                "Some(",
                "WriteChecksum::",
                "the writer",
                "this writer",
                "as it arrives",
            ] {
                assert!(!text.contains(rust), "{rust} in {text}");
            }
            for kind in exceptions.keys() {
                assert!(!text.contains(&format!("`{kind}`")), "{kind} in {text}");
            }
        }
    }

    /// The `CopyOptions` surface on main (c3dd68eb4), copied from
    /// `bindings/python/src/options.rs`, plus the remaining fields, and the
    /// Python checks and exceptions its docs name: the capabilities are the
    /// ones `OpCopy::check` in `core/core/src/raw/ops.rs` enforces, and the
    /// exceptions are the error kinds in `core/core/src/types/options.rs`.
    /// It pins no core wording.
    fn assert_copy_surface(class: &PyClass) {
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(
            fields,
            [
                "if_not_exists: Option<bool>",
                "if_match: Option<String>",
                "if_none_match: Option<String>",
                "if_version_match: Option<String>",
                "if_version_not_match: Option<String>",
                "if_not_changed: Option<ocore::Metadata>",
                "source_version: Option<String>",
                "user_metadata: Option<std::collections::HashMap<String, String>>",
                "content_type: Option<String>",
                "content_language: Option<String>",
                "source_content_length_hint: Option<u64>",
                "concurrent: Option<usize>",
                "chunk: Option<usize>",
            ]
        );

        assert_eq!(
            spans(&class.doc, "opendal.exceptions."),
            ["ConditionNotMatch", "Unsupported", "NotFound", "Conflict"],
            "{:?}",
            class.doc
        );
        let references: Vec<String> = class
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{}: {} / {}",
                    f.name,
                    spans(&f.doc, "op.capability().").join(" "),
                    spans(&f.doc, "opendal.exceptions.").join(" ")
                )
            })
            .collect();
        let condition = "ConditionNotMatch Unsupported";
        assert_eq!(
            references,
            [
                format!("if_not_exists: copy_with_if_not_exists / {condition}"),
                format!("if_match: copy_with_if_match / {condition}"),
                format!("if_none_match: copy_with_if_none_match / {condition}"),
                format!("if_version_match: copy_with_if_version_match / {condition}"),
                format!("if_version_not_match: copy_with_if_version_not_match / {condition}"),
                format!("if_not_changed:  / {condition} ConfigInvalid"),
                "source_version: copy_with_source_version / ".to_string(),
                "user_metadata: copy_with_user_metadata / Unsupported".to_string(),
                "content_type: copy_with_content_type / Unsupported".to_string(),
                "content_language: copy_with_content_language / Unsupported".to_string(),
                "source_content_length_hint:  / ".to_string(),
                "concurrent:  / ".to_string(),
                "chunk: copy_can_multi copy_multi_min_size copy_multi_max_size / ".to_string(),
            ]
        );

        // No Rust-only names reach Python callers, no error kind keeps its
        // core name, and Python raises the exceptions that core returns.
        let exceptions = py_names().exceptions;
        for doc in std::iter::once(&class.doc).chain(class.fields.iter().map(|f| &f.doc)) {
            let text = doc.join(" ");
            for rust in [
                "crate::",
                "Capability::",
                "ErrorKind::",
                "returns `opendal.exceptions.",
                "copy returns",
                "`from`",
                "copier",
                "returned metadata",
            ] {
                assert!(!text.contains(rust), "{rust} in {text}");
            }
            for kind in exceptions.keys() {
                assert!(!text.contains(&format!("`{kind}`")), "{kind} in {text}");
            }
        }
    }

    /// The `RenameOptions` surface on main (4f064d75f), copied from
    /// `bindings/python/src/options.rs`, and the Python checks and exceptions
    /// its docs name: the capability is the one `OpRename::from_options` in
    /// `core/core/src/raw/ops.rs` enforces for `if_not_exists`, and the
    /// exceptions are the error kinds in `core/core/src/types/options.rs`.
    /// It pins no core wording.
    fn assert_rename_surface(class: &PyClass) {
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(fields, ["if_not_exists: Option<bool>"]);

        assert_eq!(
            spans(&class.doc, "opendal.exceptions."),
            ["NotFound"],
            "{:?}",
            class.doc
        );
        let references: Vec<String> = class
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{}: {} / {}",
                    f.name,
                    spans(&f.doc, "op.capability().").join(" "),
                    spans(&f.doc, "opendal.exceptions.").join(" ")
                )
            })
            .collect();
        assert_eq!(
            references,
            ["if_not_exists: rename_with_if_not_exists / ConditionNotMatch Unsupported"]
        );

        // No Rust-only names reach Python callers, no error kind keeps its
        // core name, and Python raises the exceptions that core returns.
        let exceptions = py_names().exceptions;
        for doc in std::iter::once(&class.doc).chain(class.fields.iter().map(|f| &f.doc)) {
            let text = doc.join(" ");
            for rust in [
                "crate::",
                "Capability::",
                "ErrorKind::",
                "returns `opendal.exceptions.",
                "rename returns",
            ] {
                assert!(!text.contains(rust), "{rust} in {text}");
            }
            for kind in exceptions.keys() {
                assert!(!text.contains(&format!("`{kind}`")), "{kind} in {text}");
            }
        }
    }

    /// The keyword-only parameters of every `#[pyo3(signature)]` method in
    /// `bindings/python/src/operator.rs`, keyed by type and method, each as
    /// `name=default`.
    fn operator_kwargs() -> BTreeMap<(String, String), Vec<String>> {
        let path = crate::workspace_dir().join("bindings/python/src/operator.rs");
        let file = syn::parse_file(&fs::read_to_string(path).unwrap()).unwrap();
        let mut methods = BTreeMap::new();
        for item in file.items {
            let syn::Item::Impl(impl_) = item else {
                continue;
            };
            let syn::Type::Path(ty) = &*impl_.self_ty else {
                continue;
            };
            let ty = ty.path.segments.last().unwrap().ident.to_string();
            for item in impl_.items {
                let syn::ImplItem::Fn(method) = item else {
                    continue;
                };
                for attr in &method.attrs {
                    let syn::Meta::List(list) = &attr.meta else {
                        continue;
                    };
                    let tokens: Vec<TokenTree> = list.tokens.clone().into_iter().collect();
                    let (Some(TokenTree::Ident(key)), Some(TokenTree::Group(params))) =
                        (tokens.first(), tokens.get(2))
                    else {
                        continue;
                    };
                    if !attr.path().is_ident("pyo3") || key != "signature" {
                        continue;
                    }
                    // Split `(path, *, limit=None, ...)` at its top-level
                    // commas and keep the parameters after the bare `*`.
                    let mut split: Vec<Vec<TokenTree>> = vec![Vec::new()];
                    for token in params.stream() {
                        match token {
                            TokenTree::Punct(p) if p.as_char() == ',' => split.push(Vec::new()),
                            token => split.last_mut().unwrap().push(token),
                        }
                    }
                    let mut keyword_only = false;
                    let mut kwargs = Vec::new();
                    for mut param in split {
                        // Drop a stub annotation, as in
                        // `checksum: "ChecksumAlgorithm | None" = None`.
                        if let [
                            TokenTree::Ident(_),
                            TokenTree::Punct(colon),
                            TokenTree::Literal(_),
                            ..,
                        ] = param.as_slice()
                            && colon.as_char() == ':'
                        {
                            param.drain(1..3);
                        }
                        match param.as_slice() {
                            [TokenTree::Punct(p)] if p.as_char() == '*' => keyword_only = true,
                            [TokenTree::Ident(name), TokenTree::Punct(eq), default @ ..]
                                if keyword_only && eq.as_char() == '=' =>
                            {
                                let default: proc_macro2::TokenStream =
                                    default.iter().cloned().collect();
                                kwargs.push(format!("{name}={default}"))
                            }
                            [TokenTree::Ident(name)] if keyword_only => {
                                kwargs.push(name.to_string())
                            }
                            _ => {}
                        }
                    }
                    methods.insert((ty.clone(), method.sig.ident.to_string()), kwargs);
                }
            }
        }
        methods
    }

    /// The `ListOptions` API on main (4ae8e6122), copied from
    /// `bindings/python/src/options.rs`, plus `glob`, with docstrings taken
    /// from core.
    #[test]
    fn test_list_options_match_main() {
        let parsed = core_options();
        let class = generated_class(&parsed, "ListOptions");
        assert_list_surface(&class);

        // Each docstring is its own core doc comment, with the Python
        // wording.
        let core = parsed.iter().find(|o| o.name == "ListOptions").unwrap();
        assert_eq!(class.doc, list_doc(&core.doc, "ListOptions"));
        for field in &class.fields {
            let core = core.fields.iter().find(|f| f.name == field.name).unwrap();
            assert_eq!(field.doc, list_doc(&core.doc, field.name), "{}", field.name);
        }
        let glob = class.fields.iter().find(|f| f.name == "glob").unwrap();
        let glob = glob.doc.join(" ");
        for text in [
            "The pattern determines which depths can match, independently of `recursive`.",
            "Services with native glob support handle patterns directly; otherwise \
             OpenDAL evaluates patterns client-side.",
        ] {
            assert!(glob.contains(text), "{glob}");
        }
        // The error sentence is core's, with the Python exception.
        let core_glob = core.fields.iter().find(|f| f.name == "glob").unwrap();
        let error = core_glob
            .doc
            .iter()
            .find(|line| line.contains("ConfigInvalid"))
            .unwrap();
        let error = py_doc(std::slice::from_ref(error), "glob", &py_names(), &[])
            .unwrap()
            .join(" ");
        assert!(
            error.contains("`opendal.exceptions.ConfigInvalid`"),
            "{error}"
        );
        assert!(glob.contains(&error), "{glob}");

        // An explicit `limit`, including `0`, passes through, an omitted
        // flag is `false`, and an omitted `glob` is `None`.
        let set: Vec<String> = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .collect();
        assert_eq!(
            set,
            [
                "limit: opts.limit",
                "start_after: opts.start_after",
                "recursive: opts.recursive.unwrap_or(false)",
                "versions: opts.versions.unwrap_or(false)",
                "deleted: opts.deleted.unwrap_or(false)",
                "glob: opts.glob",
            ]
        );
    }

    /// The `StatOptions` API on main (809b76472), copied from
    /// `bindings/python/src/options.rs`, plus `if_version_match` and
    /// `if_version_not_match`, with docstrings taken from core.
    #[test]
    fn test_stat_options_match_main() {
        let parsed = core_options();
        let class = generated_class(&parsed, "StatOptions");
        assert_stat_surface(&class);

        // Each docstring is the core doc comment of the field it sets.
        let core = parsed.iter().find(|o| o.name == "StatOptions").unwrap();
        let names = py_names();
        assert_eq!(
            class.doc,
            py_doc(&core.doc, "StatOptions", &names, &STAT_RENAMES).unwrap()
        );
        for field in &class.fields {
            let name = STAT_RENAMES
                .iter()
                .find(|&&(_, python)| python == field.name)
                .map_or(field.name, |&(core, _)| core);
            let core = core.fields.iter().find(|f| f.name == name).unwrap();
            assert_eq!(
                field.doc,
                py_doc(&core.doc, name, &names, &STAT_RENAMES).unwrap()
            );
        }

        // Each keyword sets the core field main's `From` impl set it to, and
        // `if_version_match` and `if_version_not_match` set theirs, so no
        // core field keeps its default.
        let conversion: Vec<String> = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .collect();
        assert_eq!(
            conversion,
            [
                "version: opts.version",
                "if_match: opts.if_match",
                "if_none_match: opts.if_none_match",
                "if_version_match: opts.if_version_match",
                "if_version_not_match: opts.if_version_not_match",
                "if_modified_since: opts.if_modified_since.map(crate::utils::timestamp_from_jiff)",
                "if_unmodified_since: opts.if_unmodified_since.map(crate::utils::timestamp_from_jiff)",
                "override_content_type: opts.content_type",
                "override_cache_control: opts.cache_control",
                "override_content_disposition: opts.content_disposition",
                "checksum: opts.checksum",
            ]
        );

        // `FromPyObject` reads each key as main did, an omitted `checksum`
        // is `false`, and any other key is ignored.
        let rs = render_options_rs(&generated_classes(&parsed, &names).unwrap()).unwrap();
        let extract = rs
            .split_once("impl<'a, 'py> FromPyObject<'a, 'py> for StatOptions {")
            .unwrap()
            .1
            .split("\n}\n")
            .next()
            .unwrap();
        let reads: Vec<&str> = extract
            .lines()
            .map(str::trim)
            .filter(|line| line.contains("extract_optional"))
            .collect();
        assert_eq!(
            reads,
            [
                "version: extract_optional(&dict, \"version\")?,",
                "if_match: extract_optional(&dict, \"if_match\")?,",
                "if_none_match: extract_optional(&dict, \"if_none_match\")?,",
                "if_version_match: extract_optional(&dict, \"if_version_match\")?,",
                "if_version_not_match: extract_optional(&dict, \"if_version_not_match\")?,",
                "if_modified_since: extract_optional(&dict, \"if_modified_since\")?,",
                "if_unmodified_since: extract_optional(&dict, \"if_unmodified_since\")?,",
                "content_type: extract_optional(&dict, \"content_type\")?,",
                "cache_control: extract_optional(&dict, \"cache_control\")?,",
                "content_disposition: extract_optional(&dict, \"content_disposition\")?,",
                "checksum: extract_optional(&dict, \"checksum\")?.unwrap_or_default(),",
            ]
        );
        assert!(!extract.contains("reject_unknown_kwargs"));
    }

    /// The `DeleteOptions` API on main (501c5d96f), copied from
    /// `bindings/python/src/options.rs`, plus the remaining conditions, with
    /// docstrings taken from core.
    #[test]
    fn test_delete_options_match_main() {
        let parsed = core_options();
        let class = generated_class(&parsed, "DeleteOptions");
        assert_delete_surface(&class);

        // Each docstring is the core doc comment of the field it sets.
        let core = parsed.iter().find(|o| o.name == "DeleteOptions").unwrap();
        let names = py_names();
        assert_eq!(
            class.doc,
            py_doc(&core.doc, "DeleteOptions", &names, &[]).unwrap()
        );
        for field in &class.fields {
            let core = core.fields.iter().find(|f| f.name == field.name).unwrap();
            assert_eq!(
                field.doc,
                py_doc(&core.doc, field.name, &names, &[]).unwrap()
            );
        }

        // Each keyword sets the core field main's `From` impl set it to, an
        // omitted `recursive` is `false`, and the remaining conditions set
        // theirs, so no core field keeps its default.
        let conversion: Vec<String> = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .collect();
        assert_eq!(
            conversion,
            [
                "version: opts.version",
                "recursive: opts.recursive.unwrap_or(false)",
                "if_match: opts.if_match",
                "if_none_match: opts.if_none_match",
                "if_version_match: opts.if_version_match",
                "if_version_not_match: opts.if_version_not_match",
                "if_not_changed: opts.if_not_changed",
            ]
        );

        // `FromPyObject` reads each key as main did, reads `if_not_changed`
        // from a Python `Metadata`, and ignores any other key.
        let rs = render_options_rs(&generated_classes(&parsed, &names).unwrap()).unwrap();
        let extract = rs
            .split_once("impl<'a, 'py> FromPyObject<'a, 'py> for DeleteOptions {")
            .unwrap()
            .1
            .split("\n}\n")
            .next()
            .unwrap();
        let reads: Vec<&str> = extract
            .lines()
            .map(str::trim)
            .filter(|line| line.contains("extract_optional"))
            .collect();
        assert_eq!(
            reads,
            [
                "version: extract_optional(&dict, \"version\")?,",
                "recursive: extract_optional(&dict, \"recursive\")?,",
                "if_match: extract_optional(&dict, \"if_match\")?,",
                "if_none_match: extract_optional(&dict, \"if_none_match\")?,",
                "if_version_match: extract_optional(&dict, \"if_version_match\")?,",
                "if_version_not_match: extract_optional(&dict, \"if_version_not_match\")?,",
                "if_not_changed: extract_optional(&dict, \"if_not_changed\")?\
                 .map(|meta: pyo3::PyRef<'_, crate::Metadata>| meta.to_core()),",
            ]
        );
        assert!(!extract.contains("reject_unknown_kwargs"));
    }

    /// `DeleterOptions` sets core `concurrent` from the `delete_many`
    /// keyword argument, an omitted `concurrent` is `0`, and the docs come
    /// from core with `delete_many()` in place of the Rust `Deleter`.
    #[test]
    fn test_deleter_options_match_core() {
        let parsed = core_options();
        let class = generated_class(&parsed, "DeleterOptions");
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(fields, ["concurrent: Option<usize>"]);
        let conversion: Vec<String> = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .collect();
        assert_eq!(
            conversion,
            ["concurrent: opts.concurrent.unwrap_or_default()"]
        );

        let core = parsed.iter().find(|o| o.name == "DeleterOptions").unwrap();
        let names = py_names();
        let doc = py_doc(&core.doc, "DeleterOptions", &names, &[])
            .unwrap()
            .join("\n")
            .replace(
                "Options for creating a `crate::Deleter`.",
                "Options for `delete_many()`.",
            );
        assert_eq!(class.doc.join("\n"), doc);
        assert!(class.doc[0].starts_with("Options for `delete_many()`."));
        let concurrent = &core.fields[0];
        assert_eq!(
            class.fields[0].doc,
            py_doc(&concurrent.doc, "concurrent", &names, &[]).unwrap()
        );
        for text in std::iter::once(&class.doc).chain(class.fields.iter().map(|f| &f.doc)) {
            assert!(!text.join(" ").contains("crate::"), "{text:?}");
        }
    }

    /// `RestoreOptions` sets core `version` and `if_not_exists` from the
    /// `restore` keyword arguments, an omitted `if_not_exists` is `false`,
    /// and each docstring is the core doc comment.
    #[test]
    fn test_restore_options_match_core() {
        let parsed = core_options();
        let class = generated_class(&parsed, "RestoreOptions");
        let fields: Vec<String> = class
            .fields
            .iter()
            .map(|f| format!("{}: {}", f.name, f.rust_type))
            .collect();
        assert_eq!(
            fields,
            ["version: Option<String>", "if_not_exists: Option<bool>"]
        );
        let conversion: Vec<String> = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .collect();
        assert_eq!(
            conversion,
            [
                "version: opts.version",
                "if_not_exists: opts.if_not_exists.unwrap_or(false)",
            ]
        );

        let core = parsed.iter().find(|o| o.name == "RestoreOptions").unwrap();
        let names = py_names();
        let renames = [("RestoreOptions::version", "version")];
        assert_eq!(
            class.doc,
            py_doc(&core.doc, "RestoreOptions", &names, &renames).unwrap()
        );
        for (field, core) in class.fields.iter().zip(&core.fields) {
            assert_eq!(
                field.doc,
                py_doc(&core.doc, field.name, &names, &renames).unwrap()
            );
        }
        let if_not_exists = class.fields[1].doc.join(" ");
        assert!(
            if_not_exists.contains("This option requires `version`;"),
            "{if_not_exists}"
        );
        for text in std::iter::once(&class.doc).chain(class.fields.iter().map(|f| &f.doc)) {
            let text = text.join(" ");
            for rust in ["crate::", "Capability::", "ErrorKind::", "RestoreOptions::"] {
                assert!(!text.contains(rust), "{rust} in {text}");
            }
        }
    }

    /// The `ReadOptions` API on main (f47ec7c1f), copied from
    /// `bindings/python/src/options.rs`, with docstrings taken from core
    /// except for the keyword arguments that core documents for Rust only.
    #[test]
    fn test_read_options_match_main() {
        let parsed = core_options();
        let class = generated_class(&parsed, "ReadOptions");
        assert_read_surface(&class);

        // Each docstring is the core doc comment of the field it sets, or
        // its Python doc.
        let core = parsed.iter().find(|o| o.name == "ReadOptions").unwrap();
        let reader = parsed.iter().find(|o| o.name == "ReaderOptions").unwrap();
        let names = py_names();
        assert_eq!(class.doc, read_doc(&core.doc, "ReadOptions"));
        for field in &class.fields {
            if let Some(&(_, doc)) = READ_PYTHON_DOCS.iter().find(|&&(n, _)| n == field.name) {
                assert_eq!(field.doc.join("\n"), doc, "{}", field.name);
                continue;
            }
            let name = READ_RENAMES
                .iter()
                .find(|&&(_, python)| python == field.name)
                .map_or(field.name, |&(core, _)| core);
            let core = core.fields.iter().find(|f| f.name == name).unwrap();
            assert_eq!(field.doc, read_doc(&core.doc, name), "{name}");
        }
        // The Python wording, as a reader sees it.
        let text = |doc: &[String]| doc.join(" ");
        assert!(
            text(&class.doc).contains(
                "A read with `limit=0` or `size=0` validates the read options and \
                 capabilities, then returns empty bytes without accessing storage or \
                 evaluating conditions against the file."
            ),
            "{:?}",
            class.doc
        );
        let chunk = class.fields.iter().find(|f| f.name == "chunk").unwrap();
        assert!(
            text(&chunk.doc).contains(
                "A read with a positive `chunk` and no `size` first stats the file to \
                 learn its length, unless `content_length_hint` is set. That stat \
                 carries the read's version and conditions"
            ),
            "{:?}",
            chunk.doc
        );
        let limit = class.fields.iter().find(|f| f.name == "limit").unwrap();
        assert!(
            text(&limit.doc).ends_with(
                "Setting a limit with a positive `chunk` or with `concurrent` greater \
                 than one raises `opendal.exceptions.ConfigInvalid`. `open()` raises \
                 `TypeError` for a `limit` other than `None`."
            ),
            "{:?}",
            limit.doc
        );
        // `prefetch` sets a field of core `ReaderOptions` and documents it.
        let prefetch = class.fields.iter().find(|f| f.name == "prefetch").unwrap();
        assert_eq!(prefetch.core, "ReaderOptions::prefetch");
        assert!(reader.fields.iter().any(|f| f.name == "prefetch"));

        // Each keyword sets the core field main's `From` impl set it to,
        // `offset` and `size` set the range through `make_range`, an omitted
        // `concurrent` is `0`, `prefetch` sets no `ReadOptions` field, the
        // new keywords set theirs, and only `checksum` keeps its default.
        let conversion: Vec<String> = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .collect();
        assert_eq!(
            conversion,
            [
                "range: opts.make_range()",
                "limit: opts.limit",
                "version: opts.version",
                "if_match: opts.if_match",
                "if_none_match: opts.if_none_match",
                "if_version_match: opts.if_version_match",
                "if_version_not_match: opts.if_version_not_match",
                "if_modified_since: opts.if_modified_since.map(crate::utils::timestamp_from_jiff)",
                "if_unmodified_since: opts.if_unmodified_since.map(crate::utils::timestamp_from_jiff)",
                "content_length_hint: opts.content_length_hint",
                "concurrent: opts.concurrent.unwrap_or_default()",
                "chunk: opts.chunk",
                "gap: opts.gap",
                "override_content_type: opts.content_type",
                "override_cache_control: opts.cache_control",
                "override_content_disposition: opts.content_disposition",
                "checksum: false",
            ]
        );

        // `FromPyObject` reads each key as main did, and any other key is
        // ignored; `open` rejects unknown keys before it extracts.
        let rs = render_options_rs(&generated_classes(&parsed, &names).unwrap()).unwrap();
        let extract = rs
            .split_once("impl<'a, 'py> FromPyObject<'a, 'py> for ReadOptions {")
            .unwrap()
            .1
            .split("\n}\n")
            .next()
            .unwrap();
        let reads: Vec<&str> = extract
            .lines()
            .map(str::trim)
            .filter(|line| line.contains("extract_optional"))
            .collect();
        assert_eq!(
            reads,
            [
                "version: extract_optional(&dict, \"version\")?,",
                "concurrent: extract_optional(&dict, \"concurrent\")?,",
                "chunk: extract_optional(&dict, \"chunk\")?,",
                "gap: extract_optional(&dict, \"gap\")?,",
                "offset: extract_optional(&dict, \"offset\")?,",
                "prefetch: extract_optional(&dict, \"prefetch\")?,",
                "size: extract_optional(&dict, \"size\")?,",
                "limit: extract_optional(&dict, \"limit\")?,",
                "if_match: extract_optional(&dict, \"if_match\")?,",
                "if_none_match: extract_optional(&dict, \"if_none_match\")?,",
                "if_version_match: extract_optional(&dict, \"if_version_match\")?,",
                "if_version_not_match: extract_optional(&dict, \"if_version_not_match\")?,",
                "if_modified_since: extract_optional(&dict, \"if_modified_since\")?,",
                "if_unmodified_since: extract_optional(&dict, \"if_unmodified_since\")?,",
                "content_length_hint: extract_optional(&dict, \"content_length_hint\")?,",
                "content_type: extract_optional(&dict, \"content_type\")?,",
                "cache_control: extract_optional(&dict, \"cache_control\")?,",
                "content_disposition: extract_optional(&dict, \"content_disposition\")?,",
            ]
        );
    }

    /// The `WriteOptions` API on main (a2ef00d6e), plus `content_language`,
    /// `expires`, the version conditions, and `if_not_changed`, with
    /// docstrings from core except for `checksum`.
    #[test]
    fn test_write_options_match_main() {
        let parsed = core_options();
        let class = generated_class(&parsed, "WriteOptions");
        assert_write_surface(&class);
        let names: Vec<&str> = class.fields.iter().map(|f| f.name).collect();
        assert_eq!(names, WRITE_KWARGS);

        // Each docstring is the core doc comment of the field it sets, with
        // the Python wording, and `checksum` keeps its doc from main.
        let core = parsed.iter().find(|o| o.name == "WriteOptions").unwrap();
        assert_eq!(class.doc, write_doc(&core.doc, "WriteOptions"));
        for field in &class.fields {
            if field.name == "checksum" {
                assert_eq!(field.doc.join("\n"), WRITE_CHECKSUM_DOC);
                continue;
            }
            let core = core.fields.iter().find(|f| f.name == field.name).unwrap();
            assert_eq!(
                field.doc,
                write_doc(&core.doc, field.name),
                "{}",
                field.name
            );
        }
        // The Python wording, as a reader sees it.
        let text = |doc: &[String]| doc.join(" ");
        assert!(
            text(&class.doc).contains(
                "In a write mode, `open()` does not access storage, so depending on the \
                 service, a check against the stored file fails while writing to the file \
                 or when closing it. Combining `if_not_changed` with a conflicting \
                 `if_match` or `if_version_match` fails before `write()` or `open()` \
                 accesses storage."
            ),
            "{:?}",
            class.doc
        );
        assert!(
            text(&class.doc).contains(
                "surfaces as `opendal.exceptions.Conflict`, or as `OSError` from the \
                 `write()` or `flush()` of a file from `open()`."
            ),
            "{:?}",
            class.doc
        );
        let doc = |name: &str| class.fields.iter().find(|f| f.name == name).unwrap();
        for (name, wording) in [
            (
                "chunk",
                "Without that minimum, `write()` passes its bytes to the service writer as \
                 one write, and `open()` sets `chunk` to 256 KiB",
            ),
            (
                "concurrent",
                "`write()` without `chunk` passes its bytes to the service writer as one write.",
            ),
            (
                "user_metadata",
                "A later `stat()` returns this metadata as `user_metadata` when the service \
                 exposes user metadata.",
            ),
        ] {
            assert!(
                text(&doc(name).doc).contains(wording),
                "{name}: {:?}",
                doc(name).doc
            );
        }
        // The stored language reads back as the `stat()` result property.
        assert_eq!(
            spans(&doc("content_language").doc, "Metadata."),
            ["content_language"],
            "{:?}",
            doc("content_language").doc
        );
        assert!(
            doc("if_none_match")
                .doc
                .join(" ")
                .contains("use `if_not_exists` when you only need to guard"),
            "{:?}",
            doc("if_none_match").doc
        );
        let append = doc("append");
        assert!(
            append
                .doc
                .contains(&"- If not supported, raises `opendal.exceptions.Unsupported`".into()),
            "{:?}",
            append.doc
        );

        // Each keyword sets the core field main set, and `content_language`,
        // `expires`, the version conditions, and `if_not_changed` pass
        // through, so no core field keeps its default.
        let conversion: Vec<String> = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .collect();
        assert_eq!(
            conversion,
            [
                "append: opts.append.unwrap_or(false)",
                "cache_control: opts.cache_control",
                "content_type: opts.content_type",
                "content_disposition: opts.content_disposition",
                "content_encoding: opts.content_encoding",
                "content_language: opts.content_language",
                "user_metadata: opts.user_metadata",
                "expires: opts.expires",
                "if_match: opts.if_match",
                "if_none_match: opts.if_none_match",
                "if_version_match: opts.if_version_match",
                "if_version_not_match: opts.if_version_not_match",
                "if_not_exists: opts.if_not_exists.unwrap_or(false)",
                "if_not_changed: opts.if_not_changed",
                "concurrent: opts.concurrent.unwrap_or_default()",
                "chunk: opts.chunk",
                "checksum: opts.checksum",
            ]
        );

        // `FromPyObject` reads each key as main did. `open` rejects unknown
        // keys before it extracts.
        let rs = render_options_rs(&generated_classes(&parsed, &py_names()).unwrap()).unwrap();
        let extract = rs
            .split_once("impl<'a, 'py> FromPyObject<'a, 'py> for WriteOptions {")
            .unwrap()
            .1
            .split("\n}\n")
            .next()
            .unwrap();
        let reads: Vec<&str> = extract
            .lines()
            .map(str::trim)
            .filter(|line| line.contains("extract_optional"))
            .collect();
        assert_eq!(
            reads,
            [
                "append: extract_optional(&dict, \"append\")?,",
                "chunk: extract_optional(&dict, \"chunk\")?,",
                "concurrent: extract_optional(&dict, \"concurrent\")?,",
                "cache_control: extract_optional(&dict, \"cache_control\")?,",
                "content_type: extract_optional(&dict, \"content_type\")?,",
                "content_disposition: extract_optional(&dict, \"content_disposition\")?,",
                "content_encoding: extract_optional(&dict, \"content_encoding\")?,",
                "content_language: extract_optional(&dict, \"content_language\")?,",
                "if_match: extract_optional(&dict, \"if_match\")?,",
                "if_none_match: extract_optional(&dict, \"if_none_match\")?,",
                "if_version_match: extract_optional(&dict, \"if_version_match\")?,",
                "if_version_not_match: extract_optional(&dict, \"if_version_not_match\")?,",
                "if_not_exists: extract_optional(&dict, \"if_not_exists\")?,",
                "if_not_changed: extract_optional(&dict, \"if_not_changed\")?\
                 .map(|meta: pyo3::PyRef<'_, crate::Metadata>| meta.to_core()),",
                "user_metadata: extract_optional(&dict, \"user_metadata\")?,",
                "expires: extract_optional(&dict, \"expires\")?,",
                "checksum: extract_optional(&dict, \"checksum\")?\
                 .map(|value: pyo3::Bound<'_, pyo3::PyAny>| super::parse_write_checksum(&value))\
                 .transpose()?,",
            ]
        );
        assert!(!extract.contains("reject_unknown_kwargs"));
    }

    /// The `CopyOptions` API on main (c3dd68eb4), copied from
    /// `bindings/python/src/options.rs`, plus the remaining fields, with
    /// docstrings taken from core.
    #[test]
    fn test_copy_options_match_main() {
        let parsed = core_options();
        let class = generated_class(&parsed, "CopyOptions");
        assert_copy_surface(&class);

        // Each docstring is the core doc comment of the field it sets, with
        // the Python wording.
        let core = parsed.iter().find(|o| o.name == "CopyOptions").unwrap();
        assert_eq!(class.doc, copy_doc(&core.doc, "CopyOptions"));
        for field in &class.fields {
            let core = core.fields.iter().find(|f| f.name == field.name).unwrap();
            assert_eq!(field.doc, copy_doc(&core.doc, field.name), "{}", field.name);
        }
        assert!(
            class.doc.join(" ").contains(
                "A missing source fails the copy with `opendal.exceptions.NotFound`; when a \
                 condition error applies at the same time, which exception the copy raises \
                 is unspecified."
            ),
            "{:?}",
            class.doc
        );

        // `if_not_exists` sets the core field main set, an omitted
        // `if_not_exists` is `false`, an omitted `concurrent` is `0`, and the
        // remaining keywords set theirs, so no core field keeps its default.
        let conversion: Vec<String> = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .collect();
        assert_eq!(
            conversion,
            [
                "if_not_exists: opts.if_not_exists.unwrap_or(false)",
                "if_match: opts.if_match",
                "if_none_match: opts.if_none_match",
                "if_version_match: opts.if_version_match",
                "if_version_not_match: opts.if_version_not_match",
                "if_not_changed: opts.if_not_changed",
                "source_version: opts.source_version",
                "user_metadata: opts.user_metadata",
                "content_type: opts.content_type",
                "content_language: opts.content_language",
                "source_content_length_hint: opts.source_content_length_hint",
                "concurrent: opts.concurrent.unwrap_or_default()",
                "chunk: opts.chunk",
            ]
        );

        // `FromPyObject` reads each key from a dict and ignores any other
        // key.
        let rs = render_options_rs(&generated_classes(&parsed, &py_names()).unwrap()).unwrap();
        let extract = rs
            .split_once("impl<'a, 'py> FromPyObject<'a, 'py> for CopyOptions {")
            .unwrap()
            .1
            .split("\n}\n")
            .next()
            .unwrap();
        let reads: Vec<&str> = extract
            .lines()
            .map(str::trim)
            .filter(|line| line.contains("extract_optional"))
            .collect();
        let expected: Vec<String> = class
            .fields
            .iter()
            .map(|f| {
                format!(
                    "{}: extract_optional(&dict, \"{}\")?{},",
                    f.name, f.name, f.extract
                )
            })
            .collect();
        assert_eq!(reads, expected);
        assert_eq!(
            reads[5],
            "if_not_changed: extract_optional(&dict, \"if_not_changed\")?\
             .map(|meta: pyo3::PyRef<'_, crate::Metadata>| meta.to_core()),"
        );
        assert!(!extract.contains("reject_unknown_kwargs"));
    }

    /// The `RenameOptions` API on main (4f064d75f), copied from
    /// `bindings/python/src/options.rs`, with docstrings taken from core.
    #[test]
    fn test_rename_options_match_main() {
        let parsed = core_options();
        let class = generated_class(&parsed, "RenameOptions");
        assert_rename_surface(&class);

        // Each docstring is the core doc comment of the field it sets, with
        // the Python wording.
        let core = parsed.iter().find(|o| o.name == "RenameOptions").unwrap();
        assert_eq!(class.doc, rename_doc(&core.doc, "RenameOptions"));
        for field in &class.fields {
            let core = core.fields.iter().find(|f| f.name == field.name).unwrap();
            assert_eq!(
                field.doc,
                rename_doc(&core.doc, field.name),
                "{}",
                field.name
            );
        }
        assert!(
            class.doc.join(" ").contains(
                "A missing source fails the rename with `opendal.exceptions.NotFound`; when \
                 a condition error applies at the same time, which exception the rename \
                 raises is unspecified."
            ),
            "{:?}",
            class.doc
        );

        // `if_not_exists` sets the core field main set, and an omitted
        // `if_not_exists` is `false`. A core field that Python does not set
        // keeps its default.
        let (set, defaulted): (Vec<_>, Vec<_>) = class
            .conversion
            .iter()
            .map(|f| format!("{}: {}", f.name, f.expr))
            .partition(|f| f.contains("opts."));
        assert_eq!(set, ["if_not_exists: opts.if_not_exists.unwrap_or(false)"]);
        for field in &defaulted {
            let value = field.split_once(": ").unwrap().1;
            assert!(
                ["None", "false", "0", "Default::default()"].contains(&value),
                "{field}"
            );
        }
    }

    /// `WRITE_OPTION_KEYS`, which `open` accepts in a write mode, matches main
    /// (a2ef00d6e) and the table.
    #[test]
    fn test_open_write_keys_match_main() {
        let path = crate::workspace_dir().join("bindings/python/src/options.rs");
        let file = syn::parse_file(&fs::read_to_string(path).unwrap()).unwrap();
        let item = file
            .items
            .iter()
            .find_map(|item| match item {
                syn::Item::Const(c) if c.ident == "WRITE_OPTION_KEYS" => Some(c),
                _ => None,
            })
            .expect("WRITE_OPTION_KEYS not found");
        let syn::Expr::Reference(r) = &*item.expr else {
            panic!("WRITE_OPTION_KEYS is not a slice reference");
        };
        let syn::Expr::Array(array) = &*r.expr else {
            panic!("WRITE_OPTION_KEYS is not an array");
        };
        let keys: Vec<String> = array
            .elems
            .iter()
            .map(|e| match e {
                syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(s),
                    ..
                }) => s.value(),
                _ => panic!("WRITE_OPTION_KEYS holds a non-string"),
            })
            .collect();
        assert_eq!(keys, WRITE_KWARGS);

        let class = generated_class(&core_options(), "WriteOptions");
        let names: Vec<&str> = class.fields.iter().map(|f| f.name).collect();
        assert_eq!(names, keys);
    }

    /// A `delete_many` entry accepts exactly the `DeleteOptions` keyword
    /// arguments, so `DeleteOptions::from_entry` rejects only unknown keys.
    #[test]
    fn test_delete_entry_keys_match_table() {
        let path = crate::workspace_dir().join("bindings/python/src/options.rs");
        let file = syn::parse_file(&fs::read_to_string(path).unwrap()).unwrap();
        let item = file
            .items
            .iter()
            .find_map(|item| match item {
                syn::Item::Const(c) if c.ident == "DELETE_OPTION_KEYS" => Some(c),
                _ => None,
            })
            .expect("DELETE_OPTION_KEYS not found");
        let syn::Expr::Reference(r) = &*item.expr else {
            panic!("DELETE_OPTION_KEYS is not a slice reference");
        };
        let syn::Expr::Array(array) = &*r.expr else {
            panic!("DELETE_OPTION_KEYS is not an array");
        };
        let keys: Vec<String> = array
            .elems
            .iter()
            .map(|e| match e {
                syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(s),
                    ..
                }) => s.value(),
                _ => panic!("DELETE_OPTION_KEYS holds a non-string"),
            })
            .collect();
        let class = generated_class(&core_options(), "DeleteOptions");
        let names: Vec<&str> = class.fields.iter().map(|f| f.name).collect();
        assert_eq!(names, keys);
    }

    /// `open` in read mode accepts the `ReadOptions` keyword arguments
    /// except `limit` and the response header overrides, and
    /// `reject_unknown_kwargs` treats every `ReadOptions` keyword argument as
    /// a read option. The lists in `bindings/python/src/options.rs` match
    /// main (f47ec7c1f) plus the version conditions and
    /// `content_length_hint`, and `limit` for `read`, and the table.
    #[test]
    fn test_open_read_keys_match_main() {
        let path = crate::workspace_dir().join("bindings/python/src/options.rs");
        let file = syn::parse_file(&fs::read_to_string(path).unwrap()).unwrap();
        let list = |name: &str| -> Vec<String> {
            let item = file
                .items
                .iter()
                .find_map(|item| match item {
                    syn::Item::Const(c) if c.ident == name => Some(c),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("{name} not found"));
            let syn::Expr::Reference(r) = &*item.expr else {
                panic!("{name} is not a slice reference");
            };
            let syn::Expr::Array(array) = &*r.expr else {
                panic!("{name} is not an array");
            };
            array
                .elems
                .iter()
                .map(|e| match e {
                    syn::Expr::Lit(syn::ExprLit {
                        lit: syn::Lit::Str(s),
                        ..
                    }) => s.value(),
                    _ => panic!("{name} holds a non-string"),
                })
                .collect()
        };
        let read = [
            "version",
            "concurrent",
            "chunk",
            "gap",
            "offset",
            "prefetch",
            "size",
            "limit",
            "if_match",
            "if_none_match",
            "if_version_match",
            "if_version_not_match",
            "if_modified_since",
            "if_unmodified_since",
            "content_length_hint",
            "content_type",
            "cache_control",
            "content_disposition",
        ];
        let rejected = [
            "limit",
            "content_type",
            "cache_control",
            "content_disposition",
        ];
        assert_eq!(list("READ_OPTION_KEYS"), read);
        let open: Vec<&str> = read
            .iter()
            .filter(|name| !rejected.contains(name))
            .copied()
            .collect();
        assert_eq!(list("OPEN_READ_OPTION_KEYS"), open);

        let class = generated_class(&core_options(), "ReadOptions");
        let names: Vec<&str> = class.fields.iter().map(|f| f.name).collect();
        assert_eq!(names, read);
        // The keys `open` rejects are the ones core `ReaderOptions` cannot
        // carry: `limit` and the response header overrides.
        let reader = core_options()
            .into_iter()
            .find(|o| o.name == "ReaderOptions")
            .unwrap();
        let uncarried: Vec<&str> = class
            .fields
            .iter()
            .filter(|f| {
                f.kind != Some(OptionKind::BytesRange)
                    && !reader
                        .fields
                        .iter()
                        .any(|r| r.name == f.core.strip_prefix("ReaderOptions::").unwrap_or(f.core))
            })
            .map(|f| f.name)
            .collect();
        assert_eq!(uncarried, rejected);
    }

    /// `open` and `read` with a positive `prefetch` convert the class to
    /// core `ReaderOptions` by hand in `bindings/python/src/options.rs`.
    /// That conversion must set every core `ReaderOptions` field that a
    /// keyword argument sets, so a keyword added to the table cannot be
    /// silently dropped there. The keywords it carries match main
    /// (f47ec7c1f): the range goes to the reader separately, and the
    /// overrides are rejected before the conversion.
    #[test]
    fn test_reader_options_conversion_covers_table() {
        let path = crate::workspace_dir().join("bindings/python/src/options.rs");
        let file = syn::parse_file(&fs::read_to_string(path).unwrap()).unwrap();
        let last_ident = |ty: &syn::Type| match ty {
            syn::Type::Path(p) => p.path.segments.last().map(|s| s.ident.to_string()),
            _ => None,
        };
        let conversion = file
            .items
            .iter()
            .find_map(|item| {
                let syn::Item::Impl(impl_) = item else {
                    return None;
                };
                let (trait_, _) = impl_.trait_.as_ref()?;
                let from = trait_.segments.last()?;
                let syn::PathArguments::AngleBracketed(args) = &from.arguments else {
                    return None;
                };
                let Some(syn::GenericArgument::Type(source)) = args.args.first() else {
                    return None;
                };
                (from.ident == "From"
                    && last_ident(source).as_deref() == Some("ReadOptions")
                    && last_ident(&impl_.self_ty).as_deref() == Some("ReaderOptions"))
                .then_some(impl_)
            })
            .expect("From<ReadOptions> for ReaderOptions not found");
        let syn::ImplItem::Fn(from) = &conversion.items[0] else {
            panic!("expected `fn from`");
        };
        let Some(syn::Stmt::Expr(syn::Expr::Struct(init), None)) = from.block.stmts.last() else {
            panic!("expected a struct literal");
        };
        // Each core field and the `opts` field its value starts from, as in
        // `opts.concurrent.unwrap_or_default()`.
        let set: BTreeMap<String, String> = init
            .fields
            .iter()
            .map(|f| {
                let syn::Member::Named(name) = &f.member else {
                    panic!("unnamed member");
                };
                let mut expr = &f.expr;
                while let syn::Expr::MethodCall(call) = expr {
                    expr = &call.receiver;
                }
                let source = match expr {
                    syn::Expr::Field(field) => match (&*field.base, &field.member) {
                        (syn::Expr::Path(base), syn::Member::Named(member))
                            if base.path.is_ident("opts") =>
                        {
                            member.to_string()
                        }
                        _ => String::new(),
                    },
                    _ => String::new(),
                };
                (name.to_string(), source)
            })
            .collect();

        let parsed = core_options();
        let reader = parsed.iter().find(|o| o.name == "ReaderOptions").unwrap();
        let class = generated_class(&parsed, "ReadOptions");
        let mut carried = Vec::new();
        for field in &class.fields {
            let core = field
                .core
                .strip_prefix("ReaderOptions::")
                .unwrap_or(field.core);
            if !reader.fields.iter().any(|f| f.name == core) {
                continue;
            }
            let source = set
                .get(core)
                .unwrap_or_else(|| panic!("the ReaderOptions conversion does not set `{core}`"));
            assert_eq!(source, field.name, "ReaderOptions::{core}");
            carried.push(field.name);
        }
        assert_eq!(
            carried,
            [
                "version",
                "concurrent",
                "chunk",
                "gap",
                "prefetch",
                "if_match",
                "if_none_match",
                "if_version_match",
                "if_version_not_match",
                "if_modified_since",
                "if_unmodified_since",
                "content_length_hint",
            ]
        );
    }

    /// The `options.py` TypedDicts on main (4ae8e6122 for `ListKwargs`,
    /// 809b76472 for `StatKwargs`, 501c5d96f for `DeleteKwargs`, f47ec7c1f
    /// for `ReadKwargs`, a2ef00d6e for `WriteKwargs`, 4f064d75f for
    /// `CopyKwargs` and `RenameKwargs`): the class order and
    /// the keys and types of the generated classes, with docstrings taken
    /// from core.
    #[test]
    fn test_options_py_matches_main() {
        let generated = generated_classes(&core_options(), &py_names()).unwrap();
        let py = render_options_py(&generated).unwrap();
        let classes: Vec<&str> = py
            .lines()
            .filter_map(|line| line.strip_prefix("class "))
            .map(|class| class.split('(').next().unwrap())
            .collect();
        assert_eq!(
            classes,
            [
                "ReadKwargs",
                "WriteKwargs",
                "ListKwargs",
                "StatKwargs",
                "CopyKwargs",
                "RenameKwargs",
                "DeleteKwargs",
                "DeleterKwargs",
                "RestoreKwargs",
                "ComposeKwargs",
                "ComposeSource",
                "OpenKwargs",
            ]
        );

        // The `identifier: type` lines of a class body; docstring lines are
        // not keys.
        let keys = |class: &str, next: &str| -> Vec<String> {
            py.split_once(&format!("\n\nclass {class}(TypedDict, total=False):\n"))
                .unwrap()
                .1
                .split_once(&format!("\n\n\nclass {next}("))
                .unwrap()
                .0
                .lines()
                .filter_map(|line| line.strip_prefix("    "))
                .filter(|line| {
                    line.split_once(": ").is_some_and(|(key, _)| {
                        !key.is_empty() && key.chars().all(|c| c.is_ascii_lowercase() || c == '_')
                    })
                })
                .map(String::from)
                .collect()
        };
        assert_eq!(
            keys("ReadKwargs", "WriteKwargs"),
            [
                "version: str",
                "concurrent: int",
                "chunk: int",
                "gap: int",
                "offset: int",
                "prefetch: int",
                "size: int",
                "limit: int | None",
                "if_match: str",
                "if_none_match: str",
                "if_version_match: str | None",
                "if_version_not_match: str | None",
                "if_modified_since: datetime",
                "if_unmodified_since: datetime",
                "content_length_hint: int | None",
                "content_type: str",
                "cache_control: str",
                "content_disposition: str",
            ]
        );
        assert_eq!(
            keys("WriteKwargs", "ListKwargs"),
            [
                "append: bool",
                "chunk: int",
                "concurrent: int",
                "cache_control: str",
                "content_type: str",
                "content_disposition: str",
                "content_encoding: str",
                "content_language: str | None",
                "if_match: str",
                "if_none_match: str",
                "if_version_match: str | None",
                "if_version_not_match: str | None",
                "if_not_exists: bool",
                "if_not_changed: Metadata | None",
                "user_metadata: dict[str, str]",
                "expires: timedelta | None",
                "checksum: WriteChecksum | None",
            ]
        );
        assert_eq!(
            keys("ListKwargs", "StatKwargs"),
            [
                "limit: int",
                "start_after: str",
                "recursive: bool",
                "versions: bool",
                "deleted: bool",
                "glob: str",
            ]
        );
        assert_eq!(
            keys("StatKwargs", "CopyKwargs"),
            [
                "version: str",
                "if_match: str",
                "if_none_match: str",
                "if_version_match: str | None",
                "if_version_not_match: str | None",
                "if_modified_since: datetime",
                "if_unmodified_since: datetime",
                "content_type: str",
                "cache_control: str",
                "content_disposition: str",
                "checksum: bool",
            ]
        );
        assert_eq!(
            keys("CopyKwargs", "RenameKwargs"),
            [
                "if_not_exists: bool",
                "if_match: str | None",
                "if_none_match: str | None",
                "if_version_match: str | None",
                "if_version_not_match: str | None",
                "if_not_changed: Metadata | None",
                "source_version: str | None",
                "user_metadata: dict[str, str] | None",
                "content_type: str | None",
                "content_language: str | None",
                "source_content_length_hint: int | None",
                "concurrent: int | None",
                "chunk: int | None",
            ]
        );
        assert_eq!(
            keys("RenameKwargs", "DeleteKwargs"),
            ["if_not_exists: bool"]
        );
        assert_eq!(
            keys("DeleteKwargs", "DeleterKwargs"),
            [
                "version: str",
                "recursive: bool",
                "if_match: str",
                "if_none_match: str | None",
                "if_version_match: str | None",
                "if_version_not_match: str | None",
                "if_not_changed: Metadata | None",
            ]
        );

        let deleter = py
            .split_once("\n\nclass DeleterKwargs(TypedDict, total=False):\n")
            .unwrap()
            .1
            .split_once("\n\n\nclass RestoreKwargs(")
            .unwrap()
            .0;
        let deleter_keys: Vec<&str> = deleter
            .lines()
            .filter(|line| line.starts_with("    ") && line.contains(": int"))
            .map(str::trim)
            .collect();
        assert_eq!(deleter_keys, ["concurrent: int | None"]);
        let restore = py
            .split_once("\n\nclass RestoreKwargs(TypedDict, total=False):\n")
            .unwrap()
            .1
            .split_once("\n\n\nclass ComposeKwargs(")
            .unwrap()
            .0;
        let restore_keys: Vec<&str> = restore
            .lines()
            .filter(|line| line.starts_with("    ") && line.contains(" | None"))
            .map(str::trim)
            .collect();
        assert_eq!(
            restore_keys,
            ["version: str | None", "if_not_exists: bool | None"]
        );
        assert_eq!(
            keys("ComposeKwargs", "ComposeSource"),
            [
                "cache_control: str | None",
                "content_type: str | None",
                "content_disposition: str | None",
                "content_encoding: str | None",
                "user_metadata: dict[str, str] | None",
                "if_match: str | None",
                "if_none_match: str | None",
                "if_version_match: str | None",
                "if_version_not_match: str | None",
                "if_not_exists: bool | None",
                "if_not_changed: Metadata | None",
                "concurrent: int | None",
            ]
        );
        // `ComposeSource` requires the `path` that `extract_compose_sources`
        // reads before the generated keys.
        let source_keys: Vec<&str> = py
            .split_once("\n\nclass ComposeSource(TypedDict, total=False):\n")
            .unwrap()
            .1
            .split_once("\n\n\nDeleteEntry: ")
            .unwrap()
            .0
            .lines()
            .filter(|line| line.starts_with("    ") && line.contains(": ") && !line.contains('`'))
            .map(str::trim)
            .collect();
        assert_eq!(
            source_keys,
            [
                "path: Required[str | PathLike[str]]",
                "version: str | None",
                "if_match: str | None",
                "if_not_changed: Metadata | None",
            ]
        );
        assert!(py.contains("    \"ComposeSource\",\n"));

        // `open()` takes every read and write key with the same type as
        // `ReadKwargs` or `WriteKwargs`, except `limit`, which it takes only
        // as `None`.
        let open_keys: Vec<&str> = py
            .split_once("\n\nclass OpenKwargs(TypedDict, total=False):\n")
            .unwrap()
            .1
            .split_once("\n\n\n__all__")
            .unwrap()
            .0
            .lines()
            .filter(|line| {
                line.strip_prefix("    ")
                    .and_then(|line| line.split_once(": "))
                    .is_some_and(|(key, _)| key.chars().all(|c| c.is_ascii_lowercase() || c == '_'))
            })
            .map(str::trim)
            .collect();
        let mut expected: Vec<String> = keys("ReadKwargs", "WriteKwargs")
            .into_iter()
            .map(|key| match key.as_str() {
                "limit: int | None" => "limit: None".to_string(),
                _ => key,
            })
            .collect();
        for key in keys("WriteKwargs", "ListKwargs") {
            if !expected.contains(&key) {
                expected.push(key);
            }
        }
        assert_eq!(open_keys, expected);
        assert!(open_keys.contains(&"limit: None"));

        // `delete_many` takes a path or a `(path, DeleteKwargs)` pair, the
        // entries that `extract_delete_entries` accepts.
        assert!(py.contains(
            "\nDeleteEntry: TypeAlias = str | PathLike[str] | \
             tuple[str | PathLike[str], DeleteKwargs]\n"
        ));
        assert!(py.contains("    \"DeleteEntry\",\n"));

        // The docstrings parse back, as Python reads them, to the docs.
        let docs = python_docstrings(&py);
        // `open` in read mode raises some errors differently from `read`,
        // which the shared `ReadKwargs` docs describe.
        let open = docs["OpenKwargs"].replace('\n', " ");
        for name in [
            "`opendal.exceptions.Unsupported`",
            "`OSError`",
            "With a positive `chunk`, no `size`, and no `content_length_hint`, `open()` \
             first stats the file",
            "`limit` applies only to `read()`, so `OpenKwargs` types it as `None`, and \
             `open()` raises `TypeError` for any other value.",
            "or from `seek()` when seeking from the end needs the file's size",
            "`Operator.open()` and `AsyncOperator.open()` ignore an option of the other \
             mode when its value is `None`, and raise `TypeError` for any other value, \
             such as `offset=0` in write mode.",
            "options apply only when writing, appending, or creating. In read mode, \
             `open()` ignores each of them when its value is `None` and raises \
             `TypeError` for any other value.",
            "In write, append, and create modes, `open()` sets `chunk` to 256 KiB when \
             `chunk` is unset or `0` and the service has no \
             `op.capability().write_multi_min_size`. `open()` raises \
             `opendal.exceptions.Unsupported` for appending, a condition, `expires`, or a \
             `checksum`",
            "raise `opendal.exceptions.ConditionNotMatch` for a failed condition and \
             `OSError` for any other error, while `close()` raises each error as its \
             `opendal.exceptions` class.",
        ] {
            assert!(open.contains(name), "{name}");
        }
        for class in &generated {
            let kwargs = typed_dict_name(class.name);
            assert_eq!(docs[&kwargs], class.doc.join("\n"));
            for field in &class.fields {
                assert_eq!(
                    docs[&format!("{kwargs}.{}", field.name)],
                    field.doc.join("\n")
                );
            }
        }
    }

    /// The checksum algorithm names on main (a2ef00d6e), copied from
    /// `bindings/python/src/options.rs` and `python/opendal/options.py`, plus
    /// the `"any"` and `(algorithm, digest)` forms of the `checksum` write
    /// argument.
    #[test]
    fn test_checksum_names_match_main() {
        let generated = generated_classes(&core_options(), &py_names()).unwrap();
        let rs = render_options_rs(&generated).unwrap();
        let table = |name: &str| -> Vec<String> {
            rs.split_once(&format!("pub(crate) const {name}: "))
                .unwrap()
                .1
                .split_once("];")
                .unwrap()
                .0
                .lines()
                .skip(1)
                .map(|line| line.trim().to_string())
                .collect()
        };
        assert_eq!(
            table("CHECKSUM_ALGORITHMS"),
            [
                "(\"crc32c\", ocore::ChecksumAlgo::Crc32c),",
                "(\"crc64nvme\", ocore::ChecksumAlgo::Crc64Nvme),",
                "(\"crc64ecma\", ocore::ChecksumAlgo::Crc64Ecma),",
                "(\"md5\", ocore::ChecksumAlgo::Md5),",
                "(\"sha1\", ocore::ChecksumAlgo::Sha1),",
                "(\"sha256\", ocore::ChecksumAlgo::Sha256),",
            ]
        );
        assert_eq!(
            table("WRITE_CHECKSUM_NAMES"),
            ["(\"any\", ocore::WriteChecksum::Any),"]
        );

        let py = render_options_py(&generated).unwrap();
        assert!(py.contains(
            "\nChecksumAlgorithm: TypeAlias = Literal[\n    \
             \"crc32c\", \"crc64nvme\", \"crc64ecma\", \"md5\", \"sha1\", \"sha256\"\n]\n"
        ));
        assert!(py.contains(
            "\nWriteChecksum: TypeAlias = (\n    \
             Literal[\"any\"] | ChecksumAlgorithm | tuple[ChecksumAlgorithm, bytes]\n)\n"
        ));
        assert!(py.contains("\n__all__ = [\n    \"ChecksumAlgorithm\",\n    \"WriteChecksum\",\n"));

        // The `WriteChecksum` docstring describes each form, with the
        // capability and the exceptions that Python exposes.
        let doc: Vec<String> = py
            .split_once("bytes]\n)\n\"\"\"")
            .unwrap()
            .1
            .split_once("\"\"\"")
            .unwrap()
            .0
            .lines()
            .map(String::from)
            .collect();
        assert_eq!(spans(&doc, "op.capability()."), ["write_with_checksum"]);
        let raised = spans(&doc, "opendal.exceptions.");
        assert_eq!(
            raised,
            [
                "Unsupported",
                "ConfigInvalid",
                "Unsupported",
                "ChecksumMismatch",
                "Unexpected"
            ]
        );
        let exceptions = py_names().exceptions;
        for name in raised {
            assert!(exceptions.values().any(|class| class == name), "{name}");
        }
        let text = doc.join(" ");
        for form in [
            "- `\"any\"`.",
            "- A `ChecksumAlgorithm` name.",
            "- An `(algorithm, digest)` tuple",
        ] {
            assert!(text.contains(form), "{form}");
        }
    }

    /// A core `ChecksumAlgo` or `WriteChecksum` variant without a Python form
    /// fails generation, and so does a listed variant that core removes.
    #[test]
    fn test_checksum_variants_reject_core_drift() {
        let path = crate::workspace_dir().join("core/core/src/types/checksum.rs");
        let core = fs::read_to_string(path).unwrap();
        check_checksum_variants(&core).unwrap();
        let cases = [
            (
                core.replace("    Crc64Ecma,\n}", "    Crc64Ecma,\n    Blake3,\n}"),
                "core ChecksumAlgo::Blake3 has no Python form; add it to CHECKSUM_ALGORITHMS",
            ),
            (
                core.replace(
                    "    Expected(Checksum),\n}",
                    "    Expected(Checksum),\n    Strict(Checksum),\n}",
                ),
                "core WriteChecksum::Strict has no Python form; add it to WRITE_CHECKSUMS",
            ),
            (
                core.replace("    Md5,\n", ""),
                "CHECKSUM_ALGORITHMS lists ChecksumAlgo::Md5, which core does not define",
            ),
            (
                core.replace("    Fast,\n", ""),
                "WRITE_CHECKSUMS lists WriteChecksum::Fast, which core does not define",
            ),
            (
                core.replace("pub enum WriteChecksum {", "pub enum WriteIntent {"),
                "core has no enum `WriteChecksum`",
            ),
        ];
        for (text, error) in cases {
            assert_ne!(text, core, "{error}");
            assert_eq!(
                check_checksum_variants(&text).unwrap_err().to_string(),
                error
            );
        }
    }

    /// A key that `ReadKwargs` and `WriteKwargs` type differently fails
    /// generation, because `OpenKwargs` takes each key once.
    #[test]
    fn test_open_kwargs_reject_conflicting_types() {
        let mut generated = generated_classes(&core_options(), &py_names()).unwrap();
        let write = generated
            .iter_mut()
            .find(|c| c.name == "WriteOptions")
            .unwrap();
        write
            .fields
            .iter_mut()
            .find(|f| f.name == "chunk")
            .unwrap()
            .py_type = OptionType::Str;
        assert_eq!(
            render_options_py(&generated).unwrap_err().to_string(),
            "OpenKwargs.chunk is `int` for reading and `str` for writing"
        );
    }

    /// A `KWARGS_ACCEPT_NONE` entry must name a generated keyword argument.
    #[test]
    fn test_kwargs_accept_none_names_generated_keys() {
        let mut generated = generated_classes(&core_options(), &py_names()).unwrap();
        let write = generated
            .iter_mut()
            .find(|c| c.name == "WriteOptions")
            .unwrap();
        write.fields.retain(|f| f.name != "expires");
        assert_eq!(
            render_options_py(&generated).unwrap_err().to_string(),
            "KWARGS_ACCEPT_NONE lists WriteOptions.expires, which is not generated"
        );
    }

    /// The `list` and `scan` keyword arguments and defaults on main
    /// (4ae8e6122), copied from `python/opendal/operator.pyi`, plus `glob`
    /// on `list`.
    #[test]
    fn test_list_signatures_match_main() {
        let methods = operator_kwargs();
        let list =
            "limit=None start_after=None recursive=None versions=None deleted=None glob=None";
        let scan = "limit=None start_after=None versions=None deleted=None";
        for (ty, method, kwargs) in [
            ("Operator", "list", list),
            ("Operator", "scan", scan),
            ("AsyncOperator", "list", list),
            ("AsyncOperator", "scan", scan),
        ] {
            let key = (ty.to_string(), method.to_string());
            assert_eq!(methods[&key].join(" "), kwargs, "{ty}.{method}");
        }
    }

    /// The `stat` and `presign_stat` keyword arguments and defaults on main
    /// (809b76472), copied from `python/opendal/operator.pyi`, plus
    /// `if_version_match` and `if_version_not_match` on `stat`.
    #[test]
    fn test_stat_signatures_match_main() {
        let methods = operator_kwargs();
        let stat = "version=None if_match=None if_none_match=None \
                    if_version_match=None if_version_not_match=None \
                    if_modified_since=None if_unmodified_since=None \
                    content_type=None cache_control=None content_disposition=None \
                    checksum=false";
        let presign = "version=None if_match=None if_none_match=None \
                       if_modified_since=None if_unmodified_since=None \
                       content_type=None cache_control=None content_disposition=None";
        for (ty, method, kwargs) in [
            ("Operator", "stat", stat),
            ("AsyncOperator", "stat", stat),
            ("AsyncOperator", "presign_stat", presign),
        ] {
            let key = (ty.to_string(), method.to_string());
            assert_eq!(methods[&key].join(" "), kwargs, "{ty}.{method}");
        }
        assert!(!methods.contains_key(&("Operator".to_string(), "presign_stat".to_string())));
    }

    /// The `delete` and `presign_delete` keyword arguments and defaults on
    /// main (501c5d96f), copied from `python/opendal/operator.pyi`, plus the
    /// remaining conditions on `delete`.
    #[test]
    fn test_delete_signatures_match_main() {
        let methods = operator_kwargs();
        let delete = "version=None recursive=None if_match=None if_none_match=None \
                      if_version_match=None if_version_not_match=None if_not_changed=None";
        for (ty, method, kwargs) in [
            ("Operator", "delete", delete),
            ("AsyncOperator", "delete", delete),
            ("AsyncOperator", "presign_delete", "version=None"),
        ] {
            let key = (ty.to_string(), method.to_string());
            assert_eq!(methods[&key].join(" "), kwargs, "{ty}.{method}");
        }
        assert!(!methods.contains_key(&("Operator".to_string(), "presign_delete".to_string())));
    }

    /// The `read` and `presign_read` keyword arguments and defaults on main
    /// (f47ec7c1f), copied from `python/opendal/operator.pyi`, plus `limit`,
    /// the version conditions, and `content_length_hint` on `read`.
    #[test]
    fn test_read_signatures_match_main() {
        let methods = operator_kwargs();
        let read = "version=None concurrent=None chunk=None gap=None offset=None \
                    prefetch=None size=None limit=None if_match=None if_none_match=None \
                    if_version_match=None if_version_not_match=None \
                    if_modified_since=None if_unmodified_since=None \
                    content_length_hint=None content_type=None \
                    cache_control=None content_disposition=None";
        let presign = "version=None if_match=None if_none_match=None \
                       if_modified_since=None if_unmodified_since=None content_type=None \
                       cache_control=None content_disposition=None";
        for (ty, method, kwargs) in [
            ("Operator", "read", read),
            ("AsyncOperator", "read", read),
            ("AsyncOperator", "presign_read", presign),
        ] {
            let key = (ty.to_string(), method.to_string());
            assert_eq!(methods[&key].join(" "), kwargs, "{ty}.{method}");
        }
        assert!(!methods.contains_key(&("Operator".to_string(), "presign_read".to_string())));
    }

    /// The `write` and `presign_write` keyword arguments and defaults on
    /// main (a2ef00d6e), copied from `python/opendal/operator.pyi`, plus
    /// `content_language`, `expires`, the version conditions, and
    /// `if_not_changed` on `write`.
    #[test]
    fn test_write_signatures_match_main() {
        let methods = operator_kwargs();
        let write = "append=None chunk=None concurrent=None cache_control=None \
                     content_type=None content_disposition=None content_encoding=None \
                     content_language=None if_match=None if_none_match=None \
                     if_version_match=None if_version_not_match=None if_not_exists=None \
                     if_not_changed=None user_metadata=None expires=None checksum=None";
        let presign = "content_type=None content_disposition=None content_encoding=None \
                       cache_control=None if_match=None if_none_match=None \
                       if_not_exists=None user_metadata=None";
        for (ty, method, kwargs) in [
            ("Operator", "write", write),
            ("AsyncOperator", "write", write),
            ("AsyncOperator", "presign_write", presign),
        ] {
            let key = (ty.to_string(), method.to_string());
            assert_eq!(methods[&key].join(" "), kwargs, "{ty}.{method}");
        }
        assert!(!methods.contains_key(&("Operator".to_string(), "presign_write".to_string())));
    }

    /// The `copy` keyword arguments and defaults on main (c3dd68eb4), copied
    /// from `python/opendal/operator.pyi`.
    #[test]
    fn test_copy_signatures_match_main() {
        let methods = operator_kwargs();
        let copy = "if_not_exists=None if_match=None if_none_match=None \
                    if_version_match=None if_version_not_match=None if_not_changed=None \
                    source_version=None user_metadata=None content_type=None \
                    content_language=None source_content_length_hint=None concurrent=None \
                    chunk=None";
        for ty in ["Operator", "AsyncOperator"] {
            let key = (ty.to_string(), "copy".to_string());
            assert_eq!(methods[&key].join(" "), copy, "{ty}.copy");
            let presign = (ty.to_string(), "presign_copy".to_string());
            assert!(!methods.contains_key(&presign), "{ty}.presign_copy");
        }
    }

    /// The `rename` keyword arguments and defaults on main (4f064d75f), copied
    /// from `python/opendal/operator.pyi`.
    #[test]
    fn test_rename_signatures_match_main() {
        let methods = operator_kwargs();
        for ty in ["Operator", "AsyncOperator"] {
            let key = (ty.to_string(), "rename".to_string());
            assert_eq!(methods[&key].join(" "), "if_not_exists=None", "{ty}.rename");
            let presign = (ty.to_string(), "presign_rename".to_string());
            assert!(!methods.contains_key(&presign), "{ty}.presign_rename");
        }
    }

    /// The `compose` keyword arguments and defaults, in core order.
    #[test]
    fn test_compose_signatures() {
        let methods = operator_kwargs();
        let compose = "cache_control=None content_type=None content_disposition=None \
                       content_encoding=None user_metadata=None if_match=None \
                       if_none_match=None if_version_match=None if_version_not_match=None \
                       if_not_exists=None if_not_changed=None concurrent=None";
        for ty in ["Operator", "AsyncOperator"] {
            let key = (ty.to_string(), "compose".to_string());
            assert_eq!(methods[&key].join(" "), compose, "{ty}.compose");
        }
    }

    /// `ComposeOptions` and `ComposeSourceOptions` set every core field, an
    /// omitted `if_not_exists` is `false`, an omitted `concurrent` is `0`, and
    /// each docstring is the core doc comment with the Python wording.
    #[test]
    fn test_compose_options_match_core() {
        let parsed = core_options();
        let names = py_names();
        for (class, fields, conversion, rewrite) in [
            (
                "ComposeOptions",
                &[
                    "cache_control: Option<String>",
                    "content_type: Option<String>",
                    "content_disposition: Option<String>",
                    "content_encoding: Option<String>",
                    "user_metadata: Option<std::collections::HashMap<String, String>>",
                    "if_match: Option<String>",
                    "if_none_match: Option<String>",
                    "if_version_match: Option<String>",
                    "if_version_not_match: Option<String>",
                    "if_not_exists: Option<bool>",
                    "if_not_changed: Option<ocore::Metadata>",
                    "concurrent: Option<usize>",
                ][..],
                &[
                    "cache_control: opts.cache_control",
                    "content_type: opts.content_type",
                    "content_disposition: opts.content_disposition",
                    "content_encoding: opts.content_encoding",
                    "user_metadata: opts.user_metadata",
                    "if_match: opts.if_match",
                    "if_none_match: opts.if_none_match",
                    "if_version_match: opts.if_version_match",
                    "if_version_not_match: opts.if_version_not_match",
                    "if_not_exists: opts.if_not_exists.unwrap_or(false)",
                    "if_not_changed: opts.if_not_changed",
                    "concurrent: opts.concurrent.unwrap_or_default()",
                ][..],
                Some((
                    "follow the matching `WriteOptions` contracts.",
                    "follow the contracts of the matching `write()` keyword arguments.",
                )),
            ),
            (
                "ComposeSourceOptions",
                &[
                    "version: Option<String>",
                    "if_match: Option<String>",
                    "if_not_changed: Option<ocore::Metadata>",
                ][..],
                &[
                    "version: opts.version",
                    "if_match: opts.if_match",
                    "if_not_changed: opts.if_not_changed",
                ][..],
                None,
            ),
        ] {
            let generated = generated_class(&parsed, class);
            let actual: Vec<String> = generated
                .fields
                .iter()
                .map(|f| format!("{}: {}", f.name, f.rust_type))
                .collect();
            assert_eq!(actual, fields, "{class}");
            let actual: Vec<String> = generated
                .conversion
                .iter()
                .map(|f| format!("{}: {}", f.name, f.expr))
                .collect();
            assert_eq!(actual, conversion, "{class}");

            let core = parsed.iter().find(|o| o.name == class).unwrap();
            let doc = |core_doc: &[String], item: &str| -> Vec<String> {
                let text = py_doc(core_doc, item, &names, &[]).unwrap().join("\n");
                rewrite
                    .map_or(text.clone(), |(from, to)| text.replace(from, to))
                    .split('\n')
                    .map(String::from)
                    .collect()
            };
            assert_eq!(generated.doc, doc(&core.doc, class));
            if let Some((_, to)) = rewrite {
                assert!(generated.doc.join(" ").contains(to), "{class}");
            }
            for (field, core) in generated.fields.iter().zip(&core.fields) {
                assert_eq!(
                    field.doc,
                    doc(&core.doc, field.name),
                    "{class}.{}",
                    field.name
                );
            }
            for text in
                std::iter::once(&generated.doc).chain(generated.fields.iter().map(|f| &f.doc))
            {
                let text = text.join(" ");
                for rust in ["crate::", "Capability::", "ErrorKind::", "WriteOptions"] {
                    assert!(!text.contains(rust), "{rust} in {text}");
                }
            }
        }
    }

    /// A `ComposeSource` dict takes `path` and the `ComposeSourceOptions`
    /// keys, the list that `ComposeSourceOptions::from_source` checks.
    #[test]
    fn test_compose_source_keys_match_table() {
        let path = crate::workspace_dir().join("bindings/python/src/options.rs");
        let file = syn::parse_file(&fs::read_to_string(path).unwrap()).unwrap();
        let keys: Vec<String> = file
            .items
            .iter()
            .find_map(|item| match item {
                syn::Item::Const(c) if c.ident == "COMPOSE_SOURCE_KEYS" => Some(&c.expr),
                _ => None,
            })
            .and_then(|expr| match &**expr {
                syn::Expr::Reference(r) => match &*r.expr {
                    syn::Expr::Array(array) => Some(array),
                    _ => None,
                },
                _ => None,
            })
            .expect("COMPOSE_SOURCE_KEYS is a slice of an array")
            .elems
            .iter()
            .map(|e| match e {
                syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(s),
                    ..
                }) => s.value(),
                _ => panic!("COMPOSE_SOURCE_KEYS holds a non-string"),
            })
            .collect();
        let class = generated_class(&core_options(), "ComposeSourceOptions");
        let expected: Vec<&str> = std::iter::once("path")
            .chain(class.fields.iter().map(|f| f.name))
            .collect();
        assert_eq!(keys, expected);
        assert_eq!(keys, ["path", "version", "if_match", "if_not_changed"]);
    }

    /// Each method takes the keyword arguments of its options class, and a
    /// keyword whose Rust field is `bool` defaults to `false` while the
    /// others default to `None`.
    #[test]
    fn test_signatures_match_options_table() {
        let parsed = core_options();
        let methods = operator_kwargs();
        // `scan` is the deprecated `list` with `recursive=True` and no
        // `glob`, `presign_stat` takes no version condition or checksum,
        // `presign_delete` takes only a version,
        // `presign_read` takes no range, `limit`, read tuning, or version
        // condition, and `presign_write`
        // takes no write mode, tuning, or checksum.
        for (ty, method, class, omitted) in [
            ("Operator", "list", "ListOptions", &[][..]),
            (
                "Operator",
                "scan",
                "ListOptions",
                &["recursive", "glob"][..],
            ),
            ("AsyncOperator", "list", "ListOptions", &[][..]),
            (
                "AsyncOperator",
                "scan",
                "ListOptions",
                &["recursive", "glob"][..],
            ),
            ("Operator", "stat", "StatOptions", &[][..]),
            ("AsyncOperator", "stat", "StatOptions", &[][..]),
            (
                "AsyncOperator",
                "presign_stat",
                "StatOptions",
                &["if_version_match", "if_version_not_match", "checksum"][..],
            ),
            ("Operator", "delete", "DeleteOptions", &[][..]),
            ("AsyncOperator", "delete", "DeleteOptions", &[][..]),
            (
                "AsyncOperator",
                "presign_delete",
                "DeleteOptions",
                &[
                    "recursive",
                    "if_match",
                    "if_none_match",
                    "if_version_match",
                    "if_version_not_match",
                    "if_not_changed",
                ][..],
            ),
            ("Operator", "delete_many", "DeleterOptions", &[][..]),
            ("AsyncOperator", "delete_many", "DeleterOptions", &[][..]),
            ("Operator", "read", "ReadOptions", &[][..]),
            ("AsyncOperator", "read", "ReadOptions", &[][..]),
            (
                "AsyncOperator",
                "presign_read",
                "ReadOptions",
                &[
                    "concurrent",
                    "chunk",
                    "gap",
                    "offset",
                    "prefetch",
                    "size",
                    "limit",
                    "if_version_match",
                    "if_version_not_match",
                    "content_length_hint",
                ][..],
            ),
            ("Operator", "write", "WriteOptions", &[][..]),
            ("AsyncOperator", "write", "WriteOptions", &[][..]),
            (
                "AsyncOperator",
                "presign_write",
                "WriteOptions",
                &[
                    "append",
                    "chunk",
                    "concurrent",
                    "content_language",
                    "if_version_match",
                    "if_version_not_match",
                    "if_not_changed",
                    "expires",
                    "checksum",
                ][..],
            ),
            ("Operator", "copy", "CopyOptions", &[][..]),
            ("AsyncOperator", "copy", "CopyOptions", &[][..]),
            ("Operator", "rename", "RenameOptions", &[][..]),
            ("AsyncOperator", "rename", "RenameOptions", &[][..]),
            ("Operator", "restore", "RestoreOptions", &[][..]),
            ("AsyncOperator", "restore", "RestoreOptions", &[][..]),
            ("Operator", "compose", "ComposeOptions", &[][..]),
            ("AsyncOperator", "compose", "ComposeOptions", &[][..]),
        ] {
            let class = generated_class(&parsed, class);
            let mut expected: Vec<String> = class
                .fields
                .iter()
                .filter(|f| !omitted.contains(&f.name))
                .map(|f| {
                    let default = if f.rust_type == "bool" {
                        "false"
                    } else {
                        "None"
                    };
                    format!("{}={default}", f.name)
                })
                .collect();
            let mut actual = methods[&(ty.to_string(), method.to_string())].clone();
            expected.sort();
            actual.sort();
            assert_eq!(
                actual, expected,
                "{ty}.{method} must take the {} keyword arguments",
                class.name
            );
        }
    }

    /// Each operator method that builds a generated options class sets every
    /// field that one of its keyword arguments names from that keyword
    /// argument, so no keyword is dropped before the conversion to core.
    #[test]
    fn test_methods_forward_every_keyword() {
        let path = crate::workspace_dir().join("bindings/python/src/operator.rs");
        let file = syn::parse_file(&fs::read_to_string(path).unwrap()).unwrap();
        let classes = generated_classes(&core_options(), &py_names()).unwrap();
        let mut checked = Vec::new();
        for item in &file.items {
            let syn::Item::Impl(impl_) = item else {
                continue;
            };
            let syn::Type::Path(ty) = &*impl_.self_ty else {
                continue;
            };
            let ty = ty.path.segments.last().unwrap().ident.to_string();
            for item in &impl_.items {
                let syn::ImplItem::Fn(method) = item else {
                    continue;
                };
                let params: Vec<String> = method
                    .sig
                    .inputs
                    .iter()
                    .filter_map(|arg| match arg {
                        syn::FnArg::Typed(typed) => match &*typed.pat {
                            syn::Pat::Ident(ident) => Some(ident.ident.to_string()),
                            _ => None,
                        },
                        syn::FnArg::Receiver(_) => None,
                    })
                    .collect();
                for stmt in &method.block.stmts {
                    let syn::Stmt::Local(local) = stmt else {
                        continue;
                    };
                    let Some(init) = &local.init else {
                        continue;
                    };
                    let syn::Expr::Struct(literal) = &*init.expr else {
                        continue;
                    };
                    let name = literal.path.segments.last().unwrap().ident.to_string();
                    let Some(class) = classes.iter().find(|c| c.name == name) else {
                        continue;
                    };
                    let method = format!("{ty}.{}", method.sig.ident);
                    let mut set = Vec::new();
                    for field in &literal.fields {
                        let syn::Member::Named(member) = &field.member else {
                            panic!("{method}: unnamed member");
                        };
                        let member = member.to_string();
                        // `checksum.map(..).transpose()?` starts from `checksum`.
                        let mut expr = &field.expr;
                        loop {
                            match expr {
                                syn::Expr::MethodCall(call) => expr = &call.receiver,
                                syn::Expr::Try(try_) => expr = &try_.expr,
                                _ => break,
                            }
                        }
                        let source = match expr {
                            syn::Expr::Path(path) => path.path.get_ident().map(|i| i.to_string()),
                            _ => None,
                        };
                        if params.contains(&member) {
                            assert_eq!(
                                source.as_deref(),
                                Some(member.as_str()),
                                "{method} sets {name}.{member} from another value"
                            );
                        }
                        set.push(member);
                    }
                    for field in &class.fields {
                        let keyword = field.name.to_string();
                        assert!(
                            !params.contains(&keyword) || set.contains(&keyword),
                            "{method} drops its `{keyword}` keyword argument"
                        );
                    }
                    checked.push(format!("{method} -> {name}"));
                }
            }
        }
        checked.sort();
        assert_eq!(
            checked,
            [
                "AsyncOperator.compose -> ComposeOptions",
                "AsyncOperator.copy -> CopyOptions",
                "AsyncOperator.delete -> DeleteOptions",
                "AsyncOperator.delete_many -> DeleterOptions",
                "AsyncOperator.list -> ListOptions",
                "AsyncOperator.presign_delete -> DeleteOptions",
                "AsyncOperator.presign_read -> ReadOptions",
                "AsyncOperator.presign_stat -> StatOptions",
                "AsyncOperator.presign_write -> WriteOptions",
                "AsyncOperator.read -> ReadOptions",
                "AsyncOperator.rename -> RenameOptions",
                "AsyncOperator.restore -> RestoreOptions",
                "AsyncOperator.stat -> StatOptions",
                "AsyncOperator.write -> WriteOptions",
                "Operator.compose -> ComposeOptions",
                "Operator.copy -> CopyOptions",
                "Operator.delete -> DeleteOptions",
                "Operator.delete_many -> DeleterOptions",
                "Operator.list -> ListOptions",
                "Operator.read -> ReadOptions",
                "Operator.rename -> RenameOptions",
                "Operator.restore -> RestoreOptions",
                "Operator.stat -> StatOptions",
                "Operator.write -> WriteOptions",
            ]
        );
    }

    #[test]
    fn test_new_core_field_is_not_exposed() {
        let parsed = core_options();
        let base_rs = render_options_rs(&generated_classes(&parsed, &py_names()).unwrap()).unwrap();
        let base_py = render_options_py(&generated_classes(&parsed, &py_names()).unwrap()).unwrap();

        let mut mutated = parsed.clone();
        for options in mutated.iter_mut().filter(|o| {
            [
                "ListOptions",
                "StatOptions",
                "DeleteOptions",
                "DeleterOptions",
                "ReadOptions",
                "WriteOptions",
                "CopyOptions",
                "RenameOptions",
                "RestoreOptions",
                "ComposeOptions",
                "ComposeSourceOptions",
            ]
            .contains(&o.name.as_str())
        }) {
            for (name, kind) in [
                ("fake_option", OptionKind::OptionString),
                ("fake_flag", OptionKind::Bool),
            ] {
                options.fields.push(OptionField {
                    name: name.to_string(),
                    kind,
                    doc: Vec::new(),
                });
            }
        }
        let classes = generated_classes(&mutated, &py_names()).unwrap();
        let rs = render_options_rs(&classes).unwrap();
        let py = render_options_py(&classes).unwrap();

        assert_eq!(py, base_py);
        let added: Vec<&str> = rs.lines().filter(|l| l.contains("fake_")).collect();
        assert_eq!(
            added,
            [
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
                "            fake_option: None,",
                "            fake_flag: false,",
            ]
        );
        let kept: Vec<&str> = rs.lines().filter(|l| !l.contains("fake_")).collect();
        assert_eq!(kept, base_rs.lines().collect::<Vec<_>>());
    }

    #[test]
    fn test_options_reject_core_drift() {
        fn position(options: &OptionsStruct, name: &str) -> usize {
            options.fields.iter().position(|f| f.name == name).unwrap()
        }
        type Mutation = fn(&mut OptionsStruct);
        let cases: [(&str, Mutation, &str); 53] = [
            (
                "ListOptions",
                |list| {
                    list.fields.remove(position(list, "limit"));
                },
                "core ListOptions has no field `limit` for Python ListOptions.limit",
            ),
            (
                "ListOptions",
                |list| {
                    let i = position(list, "limit");
                    list.fields[i].kind = OptionKind::OptionU64;
                },
                "core ListOptions::limit has kind OptionU64; \
                 Python ListOptions.limit requires OptionUsize",
            ),
            // A change to another kind that Python supports must fail too,
            // instead of silently turning `start_after` into a bool.
            (
                "ListOptions",
                |list| {
                    let i = position(list, "start_after");
                    list.fields[i].kind = OptionKind::Bool;
                },
                "core ListOptions::start_after has kind Bool; \
                 Python ListOptions.start_after requires OptionString",
            ),
            (
                "ListOptions",
                |list| {
                    let i = position(list, "glob");
                    list.fields[i].kind = OptionKind::Bool;
                },
                "core ListOptions::glob has kind Bool; \
                 Python ListOptions.glob requires OptionString",
            ),
            (
                "ListOptions",
                |list| {
                    let glob = list.fields[position(list, "glob")].clone();
                    list.fields.push(glob);
                },
                "core ListOptions contains duplicate field `glob`",
            ),
            (
                "ListOptions",
                |list| {
                    let i = position(list, "limit");
                    list.fields[i].doc.clear();
                },
                "core ListOptions::limit has no doc comment",
            ),
            (
                "ListOptions",
                |list| {
                    let i = position(list, "limit");
                    list.fields[i].doc =
                        vec!["Install [`crate::layers::SimulateLayer`] to page.".to_string()];
                },
                "core ListOptions::limit has no doc comment that applies to Python",
            ),
            (
                "ListOptions",
                |list| list.has_unmirrored_fields = true,
                "core ListOptions has fields the core options parser skips; Python cannot set them",
            ),
            (
                "StatOptions",
                |stat| {
                    stat.fields.remove(position(stat, "override_content_type"));
                },
                "core StatOptions has no field `override_content_type` \
                 for Python StatOptions.content_type",
            ),
            (
                "StatOptions",
                |stat| {
                    let i = position(stat, "if_modified_since");
                    stat.fields[i].kind = OptionKind::OptionString;
                },
                "core StatOptions::if_modified_since has kind OptionString; \
                 Python StatOptions.if_modified_since requires OptionTimestamp",
            ),
            (
                "StatOptions",
                |stat| {
                    let i = position(stat, "override_cache_control");
                    stat.fields[i].kind = OptionKind::OptionTimestamp;
                },
                "core StatOptions::override_cache_control has kind OptionTimestamp; \
                 Python StatOptions.cache_control requires OptionString",
            ),
            (
                "StatOptions",
                |stat| {
                    let i = position(stat, "checksum");
                    stat.fields[i].kind = OptionKind::OptionString;
                },
                "core StatOptions::checksum has kind OptionString; \
                 Python StatOptions.checksum requires Bool",
            ),
            (
                "StatOptions",
                |stat| {
                    let i = position(stat, "override_content_disposition");
                    stat.fields[i].doc.clear();
                },
                "core StatOptions::override_content_disposition has no doc comment",
            ),
            (
                "StatOptions",
                |stat| stat.has_unmirrored_fields = true,
                "core StatOptions has fields the core options parser skips; Python cannot set them",
            ),
            (
                "DeleteOptions",
                |delete| {
                    delete.fields.remove(position(delete, "recursive"));
                },
                "core DeleteOptions has no field `recursive` for Python DeleteOptions.recursive",
            ),
            (
                "DeleteOptions",
                |delete| {
                    let i = position(delete, "recursive");
                    delete.fields[i].kind = OptionKind::Usize;
                },
                "core DeleteOptions::recursive has kind Usize; \
                 Python DeleteOptions.recursive requires Bool",
            ),
            (
                "DeleteOptions",
                |delete| {
                    let i = position(delete, "if_match");
                    delete.fields[i].kind = OptionKind::OptionMetadata;
                },
                "core DeleteOptions::if_match has kind OptionMetadata; \
                 Python DeleteOptions.if_match requires OptionString",
            ),
            (
                "DeleteOptions",
                |delete| {
                    let i = position(delete, "version");
                    delete.fields[i].doc.clear();
                },
                "core DeleteOptions::version has no doc comment",
            ),
            (
                "DeleteOptions",
                |delete| delete.has_unmirrored_fields = true,
                "core DeleteOptions has fields the core options parser skips; Python cannot set them",
            ),
            (
                "ReadOptions",
                |read| {
                    read.fields.remove(position(read, "range"));
                },
                "core ReadOptions has no field `range` for Python ReadOptions.offset",
            ),
            (
                "ReadOptions",
                |read| {
                    let i = position(read, "range");
                    read.fields[i].kind = OptionKind::OptionU64;
                },
                "core ReadOptions::range has kind OptionU64; \
                 Python ReadOptions.offset requires BytesRange",
            ),
            (
                "ReadOptions",
                |read| {
                    let i = position(read, "concurrent");
                    read.fields[i].kind = OptionKind::OptionUsize;
                },
                "core ReadOptions::concurrent has kind OptionUsize; \
                 Python ReadOptions.concurrent requires Usize",
            ),
            (
                "ReadOptions",
                |read| {
                    let i = position(read, "gap");
                    read.fields[i].kind = OptionKind::Usize;
                },
                "core ReadOptions::gap has kind Usize; Python ReadOptions.gap requires OptionUsize",
            ),
            (
                "ReadOptions",
                |read| {
                    read.fields
                        .remove(position(read, "override_content_disposition"));
                },
                "core ReadOptions has no field `override_content_disposition` \
                 for Python ReadOptions.content_disposition",
            ),
            (
                "ReadOptions",
                |read| {
                    let i = position(read, "chunk");
                    read.fields[i].doc.clear();
                },
                "core ReadOptions::chunk has no doc comment",
            ),
            (
                "ReadOptions",
                |read| {
                    let i = position(read, "chunk");
                    read.fields[i].doc = vec![
                        "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)".to_string(),
                        "for more details.".to_string(),
                    ];
                },
                "core ReadOptions::chunk has no doc comment that applies to Python",
            ),
            (
                "ReadOptions",
                |read| read.has_unmirrored_fields = true,
                "core ReadOptions has fields the core options parser skips; Python cannot set them",
            ),
            (
                "ReadOptions",
                |read| {
                    for line in &mut read.doc {
                        *line = line.replace("a zero limit or an empty range", "an empty range");
                    }
                },
                "core ReadOptions docs no longer contain \
                 `A read with a zero limit or an empty range validates`; \
                 update its Python rewrite in dev/src/generate/python.rs",
            ),
            (
                "ReadOptions",
                |read| {
                    let i = position(read, "limit");
                    for line in &mut read.fields[i].doc {
                        *line = line.replace("when presigning a read", "when presigning");
                    }
                },
                "core ReadOptions docs no longer contain \
                 `Setting a limit with a positive `chunk`, with `concurrent` greater\n\
                 than one, or when presigning a read raises `opendal.exceptions.ConfigInvalid`.`; \
                 update its Python rewrite in dev/src/generate/python.rs",
            ),
            (
                "ReaderOptions",
                |reader| {
                    reader.fields.remove(position(reader, "prefetch"));
                },
                "core ReaderOptions has no field `prefetch` for Python ReadOptions.prefetch",
            ),
            (
                "ReaderOptions",
                |reader| {
                    let i = position(reader, "prefetch");
                    reader.fields[i].kind = OptionKind::OptionUsize;
                },
                "core ReaderOptions::prefetch has kind OptionUsize; \
                 Python ReadOptions.prefetch requires Usize",
            ),
            (
                "WriteOptions",
                |write| {
                    write.fields.remove(position(write, "if_not_exists"));
                },
                "core WriteOptions has no field `if_not_exists` \
                 for Python WriteOptions.if_not_exists",
            ),
            (
                "WriteOptions",
                |write| {
                    let i = position(write, "append");
                    write.fields[i].kind = OptionKind::OptionString;
                },
                "core WriteOptions::append has kind OptionString; \
                 Python WriteOptions.append requires Bool",
            ),
            (
                "WriteOptions",
                |write| {
                    let i = position(write, "concurrent");
                    write.fields[i].kind = OptionKind::OptionUsize;
                },
                "core WriteOptions::concurrent has kind OptionUsize; \
                 Python WriteOptions.concurrent requires Usize",
            ),
            (
                "WriteOptions",
                |write| {
                    let i = position(write, "user_metadata");
                    write.fields[i].kind = OptionKind::OptionMetadata;
                },
                "core WriteOptions::user_metadata has kind OptionMetadata; \
                 Python WriteOptions.user_metadata requires OptionStringMap",
            ),
            (
                "WriteOptions",
                |write| {
                    let i = position(write, "content_language");
                    write.fields[i].kind = OptionKind::OptionStringMap;
                },
                "core WriteOptions::content_language has kind OptionStringMap; \
                 Python WriteOptions.content_language requires OptionString",
            ),
            (
                "WriteOptions",
                |write| {
                    let i = position(write, "expires");
                    write.fields[i].kind = OptionKind::OptionU64;
                },
                "core WriteOptions::expires has kind OptionU64; \
                 Python WriteOptions.expires requires OptionDuration",
            ),
            (
                "WriteOptions",
                |write| {
                    let i = position(write, "content_encoding");
                    write.fields[i].doc.clear();
                },
                "core WriteOptions::content_encoding has no doc comment",
            ),
            // Once core mirrors `checksum`, Python must list it with its
            // core kind instead of converting it by hand.
            (
                "WriteOptions",
                |write| write.has_unmirrored_fields = false,
                "core WriteOptions has no fields the core options parser skips; \
                 list Python WriteOptions.checksum with its core kind",
            ),
            (
                "WriteOptions",
                |write| {
                    let i = position(write, "append");
                    for line in &mut write.fields[i].doc {
                        *line = line.replace("will return an error", "fails");
                    }
                },
                "core WriteOptions docs no longer contain \
                 `- If not supported, will return an error`; \
                 update its Python rewrite in dev/src/generate/python.rs",
            ),
            // A rewrite that spans lines fails once core rewraps it.
            (
                "WriteOptions",
                |write| {
                    for line in &mut write.doc {
                        *line = line.replace("fails before the writer", "fails early");
                    }
                },
                "core WriteOptions docs no longer contain \
                 `Creating a writer does not access storage, so\n\
                 depending on the service, a check against the stored file fails while\n\
                 writing or when closing the writer. Combining `if_not_changed` with a\n\
                 conflicting `if_match` or `if_version_match` fails before the writer\n\
                 exists, without accessing storage.`; \
                 update its Python rewrite in dev/src/generate/python.rs",
            ),
            (
                "CopyOptions",
                |copy| {
                    copy.fields.remove(position(copy, "if_not_exists"));
                },
                "core CopyOptions has no field `if_not_exists` \
                 for Python CopyOptions.if_not_exists",
            ),
            (
                "CopyOptions",
                |copy| {
                    let i = position(copy, "if_not_exists");
                    copy.fields[i].kind = OptionKind::OptionString;
                },
                "core CopyOptions::if_not_exists has kind OptionString; \
                 Python CopyOptions.if_not_exists requires Bool",
            ),
            (
                "CopyOptions",
                |copy| {
                    let i = position(copy, "if_not_exists");
                    copy.fields[i].doc.clear();
                },
                "core CopyOptions::if_not_exists has no doc comment",
            ),
            (
                "CopyOptions",
                |copy| copy.has_unmirrored_fields = true,
                "core CopyOptions has fields the core options parser skips; Python cannot set them",
            ),
            (
                "CopyOptions",
                |copy| {
                    for line in &mut copy.doc {
                        *line = line.replace("which error the copy", "which error it");
                    }
                },
                "core CopyOptions docs no longer contain \
                 `which error the copy\nreturns is unspecified`; \
                 update its Python rewrite in dev/src/generate/python.rs",
            ),
            (
                "RenameOptions",
                |rename| {
                    rename.fields.remove(position(rename, "if_not_exists"));
                },
                "core RenameOptions has no field `if_not_exists` \
                 for Python RenameOptions.if_not_exists",
            ),
            (
                "RenameOptions",
                |rename| {
                    let i = position(rename, "if_not_exists");
                    rename.fields[i].kind = OptionKind::OptionString;
                },
                "core RenameOptions::if_not_exists has kind OptionString; \
                 Python RenameOptions.if_not_exists requires Bool",
            ),
            (
                "RenameOptions",
                |rename| {
                    let i = position(rename, "if_not_exists");
                    rename.fields[i].doc.clear();
                },
                "core RenameOptions::if_not_exists has no doc comment",
            ),
            (
                "RenameOptions",
                |rename| rename.has_unmirrored_fields = true,
                "core RenameOptions has fields the core options parser skips; \
                 Python cannot set them",
            ),
            (
                "RenameOptions",
                |rename| {
                    for line in &mut rename.doc {
                        *line = line.replace("which error the rename", "which error it");
                    }
                },
                "core RenameOptions docs no longer contain \
                 `which error the rename returns\nis unspecified`; \
                 update its Python rewrite in dev/src/generate/python.rs",
            ),
            (
                "ComposeSourceOptions",
                |source| {
                    let i = position(source, "if_not_changed");
                    source.fields[i].kind = OptionKind::OptionString;
                },
                "core ComposeSourceOptions::if_not_changed has kind OptionString; \
                 Python ComposeSourceOptions.if_not_changed requires OptionMetadata",
            ),
            (
                "ComposeOptions",
                |compose| {
                    for line in &mut compose.doc {
                        *line = line.replace("`WriteOptions`", "`WriteOptions` field");
                    }
                },
                "core ComposeOptions docs no longer contain \
                 `follow the matching `WriteOptions` contracts.`; \
                 update its Python rewrite in dev/src/generate/python.rs",
            ),
        ];

        let parsed = core_options();
        for (class, mutate, error) in cases {
            let mut mutated = parsed.clone();
            mutate(mutated.iter_mut().find(|o| o.name == class).unwrap());
            assert_eq!(
                generated_classes(&mutated, &py_names())
                    .unwrap_err()
                    .to_string(),
                error
            );
        }
    }

    /// A table row must name each keyword and core field once, and use a
    /// pair of core kind and Rust type that the generator can convert. Only
    /// `offset` and `size` set a range, together, each with a Python doc. A
    /// field of another core struct must exist, and every Python doc must
    /// belong to a listed keyword.
    #[test]
    fn test_options_table_rejects_bad_rows() {
        let parsed = core_options();
        type Rows = &'static [(&'static str, &'static str, OptionKind, &'static str)];
        type Docs = &'static [(&'static str, &'static [&'static str])];
        const OFFSET: (&str, &str, OptionKind, &str) =
            ("offset", "range", OptionKind::BytesRange, "Option<u64>");
        const SIZE: (&str, &str, OptionKind, &str) =
            ("size", "range", OptionKind::BytesRange, "Option<u64>");
        const RANGE_DOCS: Docs = &[("offset", &["Offset."]), ("size", &["Size."])];
        let cases: [(&str, Rows, Docs, &str); 10] = [
            (
                "StatOptions",
                &[("version", "version", OptionKind::OptionString, "String")],
                &[],
                "Python StatOptions.version is a core OptionString with Rust type String; \
                 teach dev/src/generate/python.rs about it",
            ),
            (
                "StatOptions",
                &[("checksum", "checksum", OptionKind::Bool, "Option<String>")],
                &[],
                "Python StatOptions.checksum is a core Bool with Rust type Option<String>; \
                 teach dev/src/generate/python.rs about it",
            ),
            (
                "StatOptions",
                &[
                    (
                        "content_type",
                        "override_content_type",
                        OptionKind::OptionString,
                        "Option<String>",
                    ),
                    (
                        "mime",
                        "override_content_type",
                        OptionKind::OptionString,
                        "Option<String>",
                    ),
                ],
                &[],
                "Python StatOptions sets core `override_content_type` twice",
            ),
            (
                "StatOptions",
                &[
                    (
                        "version",
                        "version",
                        OptionKind::OptionString,
                        "Option<String>",
                    ),
                    (
                        "version",
                        "if_match",
                        OptionKind::OptionString,
                        "Option<String>",
                    ),
                ],
                &[],
                "Python StatOptions lists `version` twice",
            ),
            (
                "StatOptions",
                &[(
                    "version",
                    "version",
                    OptionKind::OptionString,
                    "Option<String>",
                )],
                &[("checksum", &["Checksum."])],
                "Python StatOptions has a doc for `checksum`, which it does not list",
            ),
            (
                "ReadOptions",
                &[
                    OFFSET,
                    ("length", "range", OptionKind::BytesRange, "Option<u64>"),
                ],
                &[("offset", &["Offset."]), ("length", &["Length."])],
                "Python ReadOptions.length sets core `range`, a range that only \
                 `offset` and `size` set",
            ),
            (
                "ReadOptions",
                &[OFFSET],
                RANGE_DOCS.split_at(1).0,
                "Python ReadOptions sets core `range` with only one of `offset` and `size`",
            ),
            (
                "ReadOptions",
                &[OFFSET, SIZE],
                RANGE_DOCS.split_at(1).0,
                "Python ReadOptions.size needs a Python doc, because core documents \
                 `range` in Rust range syntax",
            ),
            (
                "ReadOptions",
                &[
                    OFFSET,
                    SIZE,
                    (
                        "prefetch",
                        "ReaderOpts::prefetch",
                        OptionKind::Usize,
                        "Option<usize>",
                    ),
                ],
                RANGE_DOCS,
                "core options struct `ReaderOpts` not found for Python ReadOptions.prefetch",
            ),
            (
                "ReadOptions",
                &[
                    OFFSET,
                    SIZE,
                    (
                        "prefetch",
                        "ReadOptions::concurrent",
                        OptionKind::Usize,
                        "Option<usize>",
                    ),
                ],
                RANGE_DOCS,
                "Python ReadOptions.prefetch must name core `concurrent` without `ReadOptions::`",
            ),
        ];
        for (name, options, docs, error) in cases {
            let spec = PyOptions {
                name,
                options,
                unmirrored: &[],
                docs,
                rewrites: &[],
            };
            assert_eq!(
                py_class(&spec, &parsed, &py_names())
                    .unwrap_err()
                    .to_string(),
                error
            );
        }

        // A rewrite applies to docs rendered from core only, so a phrase
        // that only a Python doc holds still fails generation.
        let spec = PyOptions {
            name: "ReadOptions",
            options: &[OFFSET, SIZE],
            unmirrored: &[],
            docs: &[
                ("offset", &["Offset, in Python words."]),
                ("size", &["Size."]),
            ],
            rewrites: &[("in Python words", "rewritten")],
        };
        assert_eq!(
            py_class(&spec, &parsed, &py_names())
                .unwrap_err()
                .to_string(),
            "core ReadOptions docs no longer contain `in Python words`; \
             update its Python rewrite in dev/src/generate/python.rs"
        );

        // `offset` and `size`, in either order, set the range together, and
        // neither renames a `range` that another doc names.
        let mut parsed = parsed;
        let read = parsed.iter_mut().find(|o| o.name == "ReadOptions").unwrap();
        read.doc = vec!["Reads `range`.".to_string()];
        for options in [&[OFFSET, SIZE][..], &[SIZE, OFFSET][..]] {
            let spec = PyOptions {
                name: "ReadOptions",
                options,
                unmirrored: &[],
                docs: RANGE_DOCS,
                rewrites: &[],
            };
            let class = py_class(&spec, &parsed, &py_names()).unwrap();
            assert_eq!(class.doc, ["Reads `range`."]);
            let range = class.conversion.iter().find(|f| f.name == "range").unwrap();
            assert_eq!(range.expr, "opts.make_range()");
            let docs: Vec<String> = class.fields.iter().map(|f| f.doc.join("\n")).collect();
            let expected: Vec<&str> = options
                .iter()
                .map(|&(name, ..)| if name == "offset" { "Offset." } else { "Size." })
                .collect();
            assert_eq!(docs, expected);
        }
    }

    /// An `unmirrored` row needs a Python doc, a unique name, and a core
    /// struct whose parser skips a field and does not list this one.
    #[test]
    fn test_options_table_rejects_bad_unmirrored_rows() {
        const CHECKSUM: PyUnmirrored = PyUnmirrored {
            name: "checksum",
            py_type: OptionType::WriteChecksum,
            rust_type: "Option<ocore::WriteChecksum>",
            extract: "",
            convert: "",
        };
        const APPEND: (&str, &str, OptionKind, &str) =
            ("append", "append", OptionKind::Bool, "Option<bool>");
        type Rows = &'static [(&'static str, &'static str, OptionKind, &'static str)];
        type Docs = &'static [(&'static str, &'static [&'static str])];
        const DOC: Docs = &[("checksum", &["Checksum."])];
        let parsed = core_options();
        let cases: [(&str, Rows, &[PyUnmirrored], Docs, &str); 6] = [
            (
                "WriteOptions",
                &[APPEND],
                &[],
                &[],
                "core WriteOptions has fields the core options parser skips; \
                 Python cannot set them",
            ),
            (
                "StatOptions",
                &[],
                &[CHECKSUM],
                DOC,
                "core StatOptions has no fields the core options parser skips; \
                 list Python StatOptions.checksum with its core kind",
            ),
            (
                "WriteOptions",
                &[("checksum", "append", OptionKind::Bool, "Option<bool>")],
                &[CHECKSUM],
                DOC,
                "Python WriteOptions lists `checksum` twice",
            ),
            (
                "WriteOptions",
                &[("appending", "append", OptionKind::Bool, "Option<bool>")],
                &[PyUnmirrored {
                    name: "append",
                    ..CHECKSUM
                }],
                &[("append", &["Append."])],
                "Python WriteOptions sets core `append` twice",
            ),
            (
                "WriteOptions",
                &[],
                &[PyUnmirrored {
                    name: "concurrent",
                    ..CHECKSUM
                }],
                &[("concurrent", &["Concurrent."])],
                "core WriteOptions::concurrent is no longer skipped by the core options \
                 parser; list Python WriteOptions.concurrent with its core kind",
            ),
            (
                "WriteOptions",
                &[APPEND],
                &[CHECKSUM],
                &[],
                "Python WriteOptions.checksum needs a Python doc, because the core options \
                 parser skips core `checksum`",
            ),
        ];
        for (name, options, unmirrored, docs, error) in cases {
            let spec = PyOptions {
                name,
                options,
                unmirrored,
                docs,
                rewrites: &[],
            };
            assert_eq!(
                py_class(&spec, &parsed, &py_names())
                    .unwrap_err()
                    .to_string(),
                error
            );
        }

        // The keyword argument follows the listed ones and sets its core
        // field by hand.
        let spec = PyOptions {
            name: "WriteOptions",
            options: &[APPEND],
            unmirrored: &[PyUnmirrored {
                convert: ".map(Algo)",
                ..CHECKSUM
            }],
            docs: DOC,
            rewrites: &[],
        };
        let class = py_class(&spec, &parsed, &py_names()).unwrap();
        let names: Vec<&str> = class.fields.iter().map(|f| f.name).collect();
        assert_eq!(names, ["append", "checksum"]);
        assert_eq!(class.fields[1].doc, ["Checksum."]);
        assert_eq!(class.fields[1].kind, None);
        let checksum = class.conversion.last().unwrap();
        assert_eq!(
            format!("{}: {}", checksum.name, checksum.expr),
            "checksum: opts.checksum.map(Algo)"
        );
    }

    #[test]
    fn test_py_doc_strips_rustdoc_links() {
        let lines = [
            "Use [`crate::Operator::list_with`](crate::Operator::list_with) and [`Self::recursive`].",
            "",
            "A [plain](https://opendal.apache.org) link and `code` stay.",
            "",
            "See the [checksum specification][crate::docs::specs::checksum], [the guide](crate::docs::x),",
            "and [`Self::checksum`][crate::StatOptions::checksum]; [rfc](https://example.com), [x] and `v[0]` stay.",
        ]
        .map(String::from);
        let renames = [
            ("Self::recursive", "recursive"),
            ("Self::checksum", "checksum"),
        ];
        assert_eq!(
            py_doc(&lines, "Test", &py_names(), &renames).unwrap(),
            [
                "Use `crate::Operator::list_with` and `recursive`.",
                "",
                "A [plain](https://opendal.apache.org) link and `code` stay.",
                "",
                "See the checksum specification, the guide,",
                "and `checksum`; [rfc](https://example.com), [x] and `v[0]` stay.",
            ]
        );
    }

    #[test]
    fn test_py_doc_uses_python_names() {
        let lines = [
            "- Pagination: `limit`, `start_after`.",
            "Requires [`Capability::list_with_limit`](crate::Capability::list_with_limit).",
            "Requires [`crate::Capability::list_with_versions`] and `Capability::list_with_deleted`.",
            "Fails with [`crate::ErrorKind::Unsupported`] or `ErrorKind::ConditionNotMatch`.",
            "Bare `Unsupported` and [`NotFound`] name kinds too.",
            "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, and prose Capability::list stay.",
            "So do `NoSuchKind`, `crate::NotFound`, `ErrorKind`, `notfound`, and prose Unsupported.",
            "Stat returns [`Metadata::content_language`] and `crate::Metadata::etag`, not `Metadata::no_such_field`.",
        ]
        .map(String::from);
        assert_eq!(
            py_doc(&lines, "Test", &py_names(), &[]).unwrap(),
            [
                "- Pagination: `limit`, `start_after`.",
                "Requires `op.capability().list_with_limit`.",
                "Requires `op.capability().list_with_versions` and `op.capability().list_with_deleted`.",
                "Fails with `opendal.exceptions.Unsupported` or `opendal.exceptions.ConditionNotMatch`.",
                "Bare `opendal.exceptions.Unsupported` and `opendal.exceptions.NotFound` name kinds too.",
                "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, and prose Capability::list stay.",
                "So do `NoSuchKind`, `crate::NotFound`, `ErrorKind`, `notfound`, and prose Unsupported.",
                "Stat returns `Metadata.content_language` and `Metadata.etag`, not `Metadata::no_such_field`.",
            ]
        );

        // A core field that a keyword argument of another name sets, or a
        // `Self::` path to it, reads as that keyword argument.
        let lines = [
            "Conflicts with [`override_content_type`](Self::override_content_type) and `override_cache_control`,",
            "not `override_content_disposition`, [`Self::override_cache_control`], or override_content_type.",
        ]
        .map(String::from);
        let renames = [
            STAT_RENAMES[0],
            STAT_RENAMES[1],
            ("Self::override_cache_control", "cache_control"),
        ];
        assert_eq!(
            py_doc(&lines, "Test", &py_names(), &renames).unwrap(),
            [
                "Conflicts with `content_type` and `cache_control`,",
                "not `override_content_disposition`, `cache_control`, or override_content_type.",
            ]
        );

        // A `Self::` path without a Python name fails, unless Python drops
        // its sentence.
        let lines = ["Independent of [`Self::recursive`].".to_string()];
        assert_eq!(
            py_doc(&lines, "Test", &py_names(), &[])
                .unwrap_err()
                .to_string(),
            "core Test docs name `Self::recursive`, which has no Python name"
        );
        let lines =
            ["Kept. Built by [`crate::layers::SimulateLayer`] from [`Self::new`].".to_string()];
        assert_eq!(py_doc(&lines, "Test", &py_names(), &[]).unwrap(), ["Kept."]);
    }

    /// Core returns an error kind, while Python raises the exception.
    #[test]
    fn test_py_doc_raises_exceptions() {
        let lines = [
            "A missing file returns [`crate::ErrorKind::NotFound`]; a stale one returns",
            "[`crate::ErrorKind::ConditionNotMatch`].",
            "",
            "Returns `ErrorKind::Unsupported` and may return  `ErrorKind::NotFound`.",
            "It returns `Capability::stat_with_version`, fails with `ErrorKind::Unsupported`,",
            "returns `NoSuchKind`, and noreturns `ErrorKind::NotFound`.",
            "A combination also returns `Unsupported`.",
        ]
        .map(String::from);
        assert_eq!(
            py_doc(&lines, "Test", &py_names(), &[]).unwrap(),
            [
                "A missing file raises `opendal.exceptions.NotFound`; a stale one raises",
                "`opendal.exceptions.ConditionNotMatch`.",
                "",
                "Raises `opendal.exceptions.Unsupported` and may raise  `opendal.exceptions.NotFound`.",
                "It returns `op.capability().stat_with_version`, fails with `opendal.exceptions.Unsupported`,",
                "returns `NoSuchKind`, and noreturns `opendal.exceptions.NotFound`.",
                "A combination also raises `opendal.exceptions.Unsupported`.",
            ]
        );
    }

    /// Python callers cannot install Rust layers, so a sentence that names
    /// one is dropped; the rest of its paragraph stays.
    #[test]
    fn test_py_doc_drops_rust_layer_sentences() {
        let lines = [
            "Whether to list recursively; default `false`.",
            "",
            "Requires [`Capability::list_with_recursive`](crate::Capability::list_with_recursive).",
            "Services without native recursive listing rely on [`crate::layers::SimulateLayer`]",
            "(installed automatically by the default `auto-simulate` feature). Use it e.g. for scans.",
            "",
            "Or install [`crate::layers::SimulateLayer`] yourself.",
            "",
            "- A list item.",
            "- Another item.",
        ]
        .map(String::from);
        assert_eq!(
            py_doc(&lines, "Test", &py_names(), &[]).unwrap(),
            [
                "Whether to list recursively; default `false`.",
                "",
                "Requires `op.capability().list_with_recursive`. Use it e.g. for scans.",
                "",
                "- A list item.",
                "- Another item.",
            ]
        );
    }

    /// Python callers cannot use the Rust performance guide, so a paragraph
    /// that links it is dropped, and a Rust `Some(value)` reads as the
    /// Python value.
    #[test]
    fn test_py_doc_drops_performance_guide_and_option_wrappers() {
        let lines = [
            "Set `chunk`. `Some(0)` has the same behavior as `None`,",
            "and `Some(\"a\")` reads as `\"a\"`; `Some`, `Some(0`, and `IsSome(1)` stay.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
            "for more details.",
            "",
            "The [specs](https://github.com/apache/opendal/tree/main/core/core/src/docs/specs) and",
            "[performance tips](https://example.com/performance) stay.",
        ]
        .map(String::from);
        assert_eq!(
            py_doc(&lines, "Test", &py_names(), &[]).unwrap(),
            [
                "Set `chunk`. `0` has the same behavior as `None`,",
                "and `\"a\"` reads as `\"a\"`; `Some`, `Some(0`, and `IsSome(1)` stay.",
                "",
                "The [specs](https://github.com/apache/opendal/tree/main/core/core/src/docs/specs) and",
                "[performance tips](https://example.com/performance) stay.",
            ]
        );
    }

    /// Core docs may hold any text: quotes, backslashes, and rewording reach
    /// valid Python with their value intact, and the surface checks, which
    /// pin no core wording, still pass.
    #[test]
    fn test_list_options_survive_any_core_doc() {
        let mut parsed = core_options();
        // The capability each field names, whatever markup core uses for it.
        let capabilities: BTreeMap<&str, String> = generated_class(&parsed, "ListOptions")
            .fields
            .iter()
            .map(|f| (f.name, spans(&f.doc, "op.capability().").join(" ")))
            .collect();
        let list = parsed.iter_mut().find(|o| o.name == "ListOptions").unwrap();
        list.doc = [
            r#""Options" for list operations, with \d, \\ and """ inside."#,
            "",
            "Fails with [`crate::ErrorKind::Unsupported`] when an option",
            r#"needs a missing capability, a "quoted" ending""#,
        ]
        .map(String::from)
        .to_vec();
        for field in &mut list.fields {
            let capability = match capabilities.get(field.name.as_str()) {
                Some(name) if !name.is_empty() => {
                    format!(" Needs [`Capability::{name}`](crate::Capability::{name}).")
                }
                _ => String::new(),
            };
            field.doc = vec![format!(r#"Reworded "{}" doc.{capability}"#, field.name)];
        }
        fn field<'a>(list: &'a mut OptionsStruct, name: &str) -> &'a mut Vec<String> {
            &mut list.fields.iter_mut().find(|f| f.name == name).unwrap().doc
        }
        *field(list, "limit") = vec![r#"Maximum results "per request""#.to_string()];
        field(list, "start_after")[0].push_str(r" Keys match \d+.");
        *field(list, "deleted") = vec![
            r#"Ends with """"#.to_string(),
            String::new(),
            r#"Needs [`Capability::list_with_deleted`](crate::Capability::list_with_deleted) and \ "x""#
                .to_string(),
        ];
        // The Python rewrite replaces the dropped `SimulateLayer` sentence
        // and the `list_with_recursive` requirement.
        *field(list, "glob") = [
            "Reworded glob doc, independent of [`Self::recursive`].",
            "",
            "Needs [`Capability::list_with_glob`](crate::Capability::list_with_glob). Uses",
            "[`crate::layers::SimulateLayer`] otherwise. Combining a multi-directory pattern",
            "with `start_after`, `versions`, or `deleted` during client-side simulation also",
            "requires `Capability::list_with_recursive`. Malformed or empty patterns fail with",
            "[`crate::ErrorKind::ConfigInvalid`].",
        ]
        .map(String::from)
        .to_vec();

        let generated = generated_classes(&parsed, &py_names()).unwrap();
        let class = &generated[0];
        assert_eq!(class.name, "ListOptions");
        assert_list_surface(class);
        assert_eq!(
            class.fields[1].doc,
            [
                r#"Reworded "start_after" doc. Needs `op.capability().list_with_start_after`. Keys match \d+."#
            ]
        );
        assert_eq!(
            class.fields[5].doc,
            [
                "Reworded glob doc, independent of `recursive`.",
                "",
                "Needs `op.capability().list_with_glob`. Services with native glob support \
                 handle patterns directly; otherwise OpenDAL evaluates patterns client-side. \
                 Malformed or empty patterns fail with `opendal.exceptions.ConfigInvalid`.",
            ]
        );

        let py = render_options_py(&generated).unwrap();
        // `bindings/python/tests/test_stub_docstrings.py` checks that
        // `just fmt` keeps the first of these lines.
        for line in [
            r#"    """\u0022Options" for list operations, with \u005cd, \u005c\u005c and ""\u0022 inside."#,
            r#"    needs a missing capability, a "quoted" ending""#,
            r#"    """Maximum results "per request\u0022""""#,
            r#"    """Reworded "start_after" doc. Needs `op.capability().list_with_start_after`. Keys match \u005cd+.""""#,
        ] {
            assert!(py.lines().any(|l| l == line), "{line}\n{py}");
        }
        // Ruff's D301 fix rewrites any other escape, and `ruff format`
        // separates a `"` from the opening quotes.
        for (at, _) in py.match_indices('\\') {
            assert!(py[at + 1..].starts_with('u'), "{}", &py[at..]);
        }
        assert!(!py.contains("\"\"\"\""), "{py}");

        let docs = python_docstrings(&py);
        assert_eq!(
            docs["ListKwargs"],
            "\"Options\" for list operations, with \\d, \\\\ and \"\"\" inside.\n\
             \n\
             Fails with `opendal.exceptions.Unsupported` when an option\n\
             needs a missing capability, a \"quoted\" ending\""
        );
        assert_eq!(docs["ListKwargs.limit"], r#"Maximum results "per request""#);
        for field in &class.fields {
            assert_eq!(
                docs[&format!("ListKwargs.{}", field.name)],
                field.doc.join("\n")
            );
        }

        // The pyclass doc, which pyo3-introspection writes into
        // `_opendal.pyi`, is core's text unescaped.
        let rs = render_options_rs(&generated).unwrap();
        for line in [
            r#"/// "Options" for list operations, with \d, \\ and """ inside."#,
            "    /// Maximum results \"per request\"\n    pub limit: Option<usize>,",
        ] {
            assert!(rs.contains(line), "{line}\n{rs}");
        }
    }

    /// Core may reword the `StatOptions` docs and use either markup for
    /// capabilities and error kinds: the surface checks, which pin no core
    /// wording, still pass, and Python reads back each docstring.
    #[test]
    fn test_stat_options_survive_core_rewording() {
        let mut parsed = core_options();
        let base = generated_class(&parsed, "StatOptions");
        let stat = parsed.iter_mut().find(|o| o.name == "StatOptions").unwrap();
        stat.doc = [
            r#""Stat" options, with \d."#,
            "",
            "A missing file returns",
            "`ErrorKind::NotFound`, a failed condition returns [`crate::ErrorKind::ConditionNotMatch`],",
            "and a missing capability returns [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported).",
        ]
        .map(String::from)
        .to_vec();
        for field in &mut stat.fields {
            let Some(python) = base.fields.iter().find(|f| f.core == field.name) else {
                continue;
            };
            let mut doc = vec![format!(
                r#"Reworded "{}" doc, see [the spec][crate::docs::specs::x]."#,
                field.name
            )];
            for (i, name) in spans(&python.doc, "op.capability().")
                .into_iter()
                .enumerate()
            {
                doc.push(match i % 2 {
                    0 => format!("Check `Capability::{name}`."),
                    _ => format!("Check [`Capability::{name}`](crate::Capability::{name})."),
                });
            }
            for name in spans(&python.doc, "opendal.exceptions.") {
                doc.push("It returns".to_string());
                doc.push(format!("[`crate::ErrorKind::{name}`]."));
            }
            if field.name == "override_content_type" {
                doc.push(
                    "Pairs with [`override_cache_control`](Self::override_cache_control).".into(),
                );
            }
            field.doc = doc;
        }

        let generated = generated_classes(&parsed, &py_names()).unwrap();
        let class = generated.iter().find(|c| c.name == "StatOptions").unwrap();
        assert_stat_surface(class);

        let py = render_options_py(&generated).unwrap();
        let docs = python_docstrings(&py);
        assert_eq!(
            docs["StatKwargs"],
            "\"Stat\" options, with \\d.\n\
             \n\
             A missing file raises\n\
             `opendal.exceptions.NotFound`, a failed condition raises \
             `opendal.exceptions.ConditionNotMatch`,\n\
             and a missing capability raises `opendal.exceptions.Unsupported`."
        );
        assert_eq!(
            docs["StatKwargs.content_type"],
            "Reworded \"override_content_type\" doc, see the spec.\n\
             Pairs with `cache_control`."
        );
        assert_eq!(
            docs["StatKwargs.version"],
            "Reworded \"version\" doc, see the spec.\n\
             Check `op.capability().stat_with_version`.\n\
             It raises\n\
             `opendal.exceptions.NotFound`."
        );
        for field in &class.fields {
            assert_eq!(
                docs[&format!("StatKwargs.{}", field.name)],
                field.doc.join("\n")
            );
        }
    }

    /// Core may reword the `DeleteOptions` docs and name an error kind with
    /// or without `ErrorKind::`: the surface checks, which pin no core
    /// wording, still pass, and Python reads back each docstring.
    #[test]
    fn test_delete_options_survive_core_rewording() {
        let mut parsed = core_options();
        let base = generated_class(&parsed, "DeleteOptions");
        let delete = parsed
            .iter_mut()
            .find(|o| o.name == "DeleteOptions")
            .unwrap();
        delete.doc = [
            r#""Delete" options, with \d."#,
            "",
            "- A failed condition returns `ErrorKind::ConditionNotMatch`.",
            "- A missing capability returns [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported),",
            "and a combination also returns `Unsupported`.",
            "- A conflict surfaces as [`crate::ErrorKind::Conflict`].",
        ]
        .map(String::from)
        .to_vec();
        for field in &mut delete.fields {
            let Some(python) = base.fields.iter().find(|f| f.core == field.name) else {
                continue;
            };
            let mut doc = vec![format!(
                r#"Reworded "{}" doc, see [the spec][crate::docs::specs::x]."#,
                field.name
            )];
            for name in spans(&python.doc, "op.capability().") {
                doc.push(format!("Check `Capability::{name}`."));
            }
            for (i, name) in spans(&python.doc, "opendal.exceptions.")
                .into_iter()
                .enumerate()
            {
                doc.push(match i % 2 {
                    0 => format!("It returns `{name}`."),
                    _ => format!("It returns [`crate::ErrorKind::{name}`]."),
                });
            }
            field.doc = doc;
        }

        let generated = generated_classes(&parsed, &py_names()).unwrap();
        let class = generated
            .iter()
            .find(|c| c.name == "DeleteOptions")
            .unwrap();
        assert_delete_surface(class);

        let py = render_options_py(&generated).unwrap();
        let docs = python_docstrings(&py);
        assert_eq!(
            docs["DeleteKwargs"],
            "\"Delete\" options, with \\d.\n\
             \n\
             - A failed condition raises `opendal.exceptions.ConditionNotMatch`.\n\
             - A missing capability raises `opendal.exceptions.Unsupported`,\n\
             and a combination also raises `opendal.exceptions.Unsupported`.\n\
             - A conflict surfaces as `opendal.exceptions.Conflict`."
        );
        assert_eq!(
            docs["DeleteKwargs.if_match"],
            "Reworded \"if_match\" doc, see the spec.\n\
             Check `op.capability().delete_with_if_match`.\n\
             It raises `opendal.exceptions.ConditionNotMatch`.\n\
             It raises `opendal.exceptions.Unsupported`."
        );
        for field in &class.fields {
            assert_eq!(
                docs[&format!("DeleteKwargs.{}", field.name)],
                field.doc.join("\n")
            );
        }
    }

    /// Core may reword the `ReadOptions` docs, use either markup for
    /// capabilities and error kinds, and reword the docs that Python
    /// replaces: the surface checks, which pin no core wording, still pass,
    /// the Python docs stay, and Python reads back each docstring.
    #[test]
    fn test_read_options_survive_core_rewording() {
        let mut parsed = core_options();
        let base = generated_class(&parsed, "ReadOptions");
        let read = parsed.iter_mut().find(|o| o.name == "ReadOptions").unwrap();
        read.doc = [
            r#""Read" options, with \d."#,
            "",
            "A missing file returns",
            "`ErrorKind::NotFound`, a failed condition returns [`crate::ErrorKind::ConditionNotMatch`],",
            "and a missing capability returns [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported).",
            "",
            r#"A read with a zero limit or an empty range validates "its" options,"#,
            "then returns an empty buffer without accessing storage.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance).",
        ]
        .map(String::from)
        .to_vec();
        for field in &mut read.fields {
            let mut doc = vec![format!(
                r#"Reworded "{}" doc, see [the spec][crate::docs::specs::x]."#,
                field.name
            )];
            if let Some(python) = base.fields.iter().find(|f| f.core == field.name) {
                for (i, name) in spans(&python.doc, "op.capability().")
                    .into_iter()
                    .enumerate()
                {
                    doc.push(match i % 2 {
                        0 => format!("Check `Capability::{name}`."),
                        _ => format!("Check [`Capability::{name}`](crate::Capability::{name})."),
                    });
                }
                for name in spans(&python.doc, "opendal.exceptions.") {
                    doc.push("It returns".to_string());
                    doc.push(format!("[`crate::ErrorKind::{name}`]."));
                }
            }
            if field.name == "limit" {
                doc.truncate(1);
                doc.push("A non-zero limit at EOF returns".into());
                doc.push("[`crate::ErrorKind::RangeNotSatisfied`].".into());
                doc.push("A zero limit returns".into());
                doc.push("an empty buffer after validation.".into());
                doc.push(
                    "Setting a limit with a positive `chunk`, with `concurrent` greater".into(),
                );
                doc.push(
                    "than one, or when presigning a read returns [`crate::ErrorKind::ConfigInvalid`]."
                        .into(),
                );
                doc.push(String::new());
                doc.push(
                    "[`crate::Writer::copy_from_options`] copies at most the same number of".into(),
                );
                doc.push("bytes from the start of the selected range.".into());
            }
            if field.name == "chunk" {
                doc.push("`Some(0)` equals `None`.".into());
                doc.push(
                    "A positive `chunk` and an open-ended or nonempty suffix range first stat, \
                     unless `content_length_hint` is set."
                        .into(),
                );
                doc.push(String::new());
                doc.push("Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance).".into());
            }
            if field.name == "override_content_type" {
                doc.push(
                    "Pairs with [`override_cache_control`](Self::override_cache_control).".into(),
                );
            }
            field.doc = doc;
        }
        let reader = parsed
            .iter_mut()
            .find(|o| o.name == "ReaderOptions")
            .unwrap();
        for field in &mut reader.fields {
            field.doc = vec![format!("Reworded reader {} doc.", field.name)];
        }

        let generated = generated_classes(&parsed, &py_names()).unwrap();
        let class = generated.iter().find(|c| c.name == "ReadOptions").unwrap();
        assert_read_surface(class);

        let py = render_options_py(&generated).unwrap();
        let docs = python_docstrings(&py);
        assert_eq!(
            docs["ReadKwargs"],
            "\"Read\" options, with \\d.\n\
             \n\
             A missing file raises\n\
             `opendal.exceptions.NotFound`, a failed condition raises \
             `opendal.exceptions.ConditionNotMatch`,\n\
             and a missing capability raises `opendal.exceptions.Unsupported`.\n\
             \n\
             A read with `limit=0` or `size=0` validates \"its\" options,\n\
             then returns empty bytes without accessing storage."
        );
        assert_eq!(
            docs["ReadKwargs.chunk"],
            "Reworded \"chunk\" doc, see the spec.\n\
             Check `op.capability().stat_with_if_modified_since`.\n\
             It raises\n\
             `opendal.exceptions.Unsupported`.\n\
             `0` equals `None`.\n\
             A positive `chunk` and no `size` first stat, unless `content_length_hint` is set."
        );
        assert_eq!(
            docs["ReadKwargs.limit"],
            "Reworded \"limit\" doc, see the spec.\n\
             A non-zero limit at EOF raises\n\
             `opendal.exceptions.RangeNotSatisfied`.\n\
             A zero limit returns\n\
             empty bytes after validation.\n\
             Setting a limit with a positive `chunk` or with `concurrent` greater\n\
             than one raises `opendal.exceptions.ConfigInvalid`. `open()` raises\n\
             `TypeError` for a `limit` other than `None`."
        );
        assert_eq!(
            docs["ReadKwargs.content_type"],
            "Reworded \"override_content_type\" doc, see the spec.\n\
             Pairs with `cache_control`."
        );
        assert_eq!(
            docs["ReadKwargs.if_match"],
            "Reworded \"if_match\" doc, see the spec.\n\
             Check `op.capability().read_with_if_match`.\n\
             It raises\n\
             `opendal.exceptions.ConditionNotMatch`.\n\
             It raises\n\
             `opendal.exceptions.NotFound`.\n\
             It raises\n\
             `opendal.exceptions.Unsupported`."
        );
        for (name, doc) in READ_PYTHON_DOCS {
            assert_eq!(docs[&format!("ReadKwargs.{name}")], doc, "{name}");
        }
        for field in &class.fields {
            assert_eq!(
                docs[&format!("ReadKwargs.{}", field.name)],
                field.doc.join("\n")
            );
        }
    }

    /// Reworded core `WriteOptions` docs, in either markup and with quotes and
    /// backslashes, pass the surface checks and read back in Python.
    #[test]
    fn test_write_options_survive_core_rewording() {
        let mut parsed = core_options();
        let base = generated_class(&parsed, "WriteOptions");
        let write = parsed
            .iter_mut()
            .find(|o| o.name == "WriteOptions")
            .unwrap();
        write.doc = [
            r#""Write" options, with \d."#,
            "",
            "- A failed condition returns `ErrorKind::ConditionNotMatch`. Creating a writer does not access storage, so",
            "depending on the service, a check against the stored file fails while",
            "writing or when closing the writer. Combining `if_not_changed` with a",
            "conflicting `if_match` or `if_version_match` fails before the writer",
            "exists, without accessing storage.",
            "- A missing capability returns [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported),",
            "and a combination also returns `Unsupported`.",
            "- A conflict surfaces as",
            "[`crate::ErrorKind::Conflict`].",
        ]
        .map(String::from)
        .to_vec();
        for field in &mut write.fields {
            let mut doc = vec![format!(
                r#"Reworded "{}" doc, see [the spec][crate::docs::specs::x]."#,
                field.name
            )];
            if let Some(python) = base.fields.iter().find(|f| f.core == field.name) {
                for (i, name) in spans(&python.doc, "op.capability().")
                    .into_iter()
                    .enumerate()
                {
                    doc.push(match i % 2 {
                        0 => format!("Check `Capability::{name}`."),
                        _ => format!("Check [`Capability::{name}`](crate::Capability::{name})."),
                    });
                }
                // The Python wording of `append` names its exception.
                if field.name != "append" {
                    for name in spans(&python.doc, "opendal.exceptions.") {
                        doc.push("It returns".to_string());
                        doc.push(format!("[`crate::ErrorKind::{name}`]."));
                    }
                }
            }
            let core_text: &[&str] = match field.name.as_str() {
                "chunk" => &[
                    "buffered at once; a service without that minimum receives each write",
                    "as it arrives",
                ],
                "concurrent" => &[
                    "Sets concurrent write operations for this writer.",
                    "[`crate::Operator::write_with`] and [`crate::Operator::write_options`]",
                    "without `chunk` pass the whole buffer to the service writer as one",
                    "write.",
                ],
                "user_metadata" => &[
                    "A later stat returns this metadata when the service exposes user metadata.",
                    "[`crate::Reader::metadata`] may omit it, for example on `fs`.",
                ],
                _ => &[],
            };
            doc.extend(core_text.iter().map(|line| line.to_string()));
            match field.name.as_str() {
                "append" => doc.push("- If not supported, will return an error".into()),
                "if_none_match" => doc.push(
                    "Prefer [`WriteOptions::if_not_exists`], or `WriteOptions::append`.".into(),
                ),
                _ => {}
            }
            field.doc = doc;
        }

        let generated = generated_classes(&parsed, &py_names()).unwrap();
        let class = generated.iter().find(|c| c.name == "WriteOptions").unwrap();
        assert_write_surface(class);

        let py = render_options_py(&generated).unwrap();
        let docs = python_docstrings(&py);
        assert_eq!(
            docs["WriteKwargs"],
            "\"Write\" options, with \\d.\n\
             \n\
             - A failed condition raises `opendal.exceptions.ConditionNotMatch`. \
             In a write mode, `open()` does not access storage,\n\
             so depending on the service, a check against the stored file fails\n\
             while writing to the file or when closing it. Combining `if_not_changed`\n\
             with a conflicting `if_match` or `if_version_match` fails before\n\
             `write()` or `open()` accesses storage.\n\
             - A missing capability raises `opendal.exceptions.Unsupported`,\n\
             and a combination also raises `opendal.exceptions.Unsupported`.\n\
             - A conflict surfaces as\n\
             `opendal.exceptions.Conflict`, or as `OSError` from the `write()` or\n\
             `flush()` of a file from `open()`."
        );
        assert_eq!(
            docs["WriteKwargs.append"],
            "Reworded \"append\" doc, see the spec.\n\
             Check `op.capability().write_can_append`.\n\
             - If not supported, raises `opendal.exceptions.Unsupported`"
        );
        assert_eq!(
            docs["WriteKwargs.if_none_match"],
            "Reworded \"if_none_match\" doc, see the spec.\n\
             Check `op.capability().write_with_if_none_match`.\n\
             It raises\n\
             `opendal.exceptions.ConditionNotMatch`.\n\
             It raises\n\
             `opendal.exceptions.Unsupported`.\n\
             Prefer `if_not_exists`, or `append`."
        );
        assert_eq!(
            docs["WriteKwargs.chunk"],
            "Reworded \"chunk\" doc, see the spec.\n\
             Check `op.capability().write_multi_min_size`.\n\
             Check `op.capability().write_multi_max_size`.\n\
             Check `op.capability().write_multi_min_size`.\n\
             Check `op.capability().write_multi_min_size`.\n\
             Check `op.capability().write_multi_max_size`.\n\
             buffered at once. Without that minimum, `write()` passes its bytes to\n\
             the service writer as one write, and `open()` sets `chunk` to 256 KiB"
        );
        assert_eq!(
            docs["WriteKwargs.concurrent"],
            "Reworded \"concurrent\" doc, see the spec.\n\
             Sets concurrent write operations for `write()` or a file from `open()`.\n\
             `write()` without `chunk` passes its bytes to the service writer as one\n\
             write."
        );
        assert_eq!(
            docs["WriteKwargs.user_metadata"],
            "Reworded \"user_metadata\" doc, see the spec.\n\
             Check `op.capability().write_with_user_metadata`.\n\
             A later `stat()` returns this metadata as `user_metadata` when the\n\
             service exposes user metadata."
        );
        assert_eq!(docs["WriteKwargs.checksum"], WRITE_CHECKSUM_DOC);
        for field in &class.fields {
            assert_eq!(
                docs[&format!("WriteKwargs.{}", field.name)],
                field.doc.join("\n")
            );
        }
    }

    /// Reworded core `CopyOptions` docs, in either markup and with quotes and
    /// backslashes, pass the surface checks and read back in Python.
    #[test]
    fn test_copy_options_survive_core_rewording() {
        let mut parsed = core_options();
        let base = generated_class(&parsed, "CopyOptions");
        let copy = parsed.iter_mut().find(|o| o.name == "CopyOptions").unwrap();
        copy.doc = [
            r#""Copy" options, with \d."#,
            "",
            "- A failed condition returns `ErrorKind::ConditionNotMatch`.",
            "- A missing capability returns [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported).",
            "- A missing source returns `NotFound`; which error the copy",
            "returns is unspecified.",
            "- A conflict surfaces as [`crate::ErrorKind::Conflict`].",
        ]
        .map(String::from)
        .to_vec();
        for field in &mut copy.fields {
            let Some(python) = base.fields.iter().find(|f| f.core == field.name) else {
                continue;
            };
            let mut doc = vec![format!(
                r#"Reworded "{}" doc, see [the spec][crate::docs::specs::x]."#,
                field.name
            )];
            for name in spans(&python.doc, "op.capability().") {
                doc.push(format!(
                    "Check [`Capability::{name}`](crate::Capability::{name})."
                ));
            }
            for (i, name) in spans(&python.doc, "opendal.exceptions.")
                .into_iter()
                .enumerate()
            {
                doc.push(match i % 2 {
                    0 => format!("It returns `{name}`."),
                    _ => format!("It returns [`crate::ErrorKind::{name}`]."),
                });
            }
            match field.name.as_str() {
                "user_metadata" => {
                    doc.push("It allows `from` and `to` to be the same path.".into())
                }
                "content_type" => doc.push("Pairs with [`Self::content_language`].".into()),
                "concurrent" => doc.push("Sets concurrent copy operations for this copier.".into()),
                "source_content_length_hint" => doc.extend(
                    [
                        "OpenDAL uses",
                        "the value to plan copied ranges and to construct the returned metadata.",
                        "An incorrect value can therefore cause incomplete copy planning, failed",
                        "requests, or incorrect result metadata.",
                    ]
                    .map(String::from),
                ),
                _ => {}
            }
            field.doc = doc;
        }

        let generated = generated_classes(&parsed, &py_names()).unwrap();
        let class = generated.iter().find(|c| c.name == "CopyOptions").unwrap();
        assert_copy_surface(class);

        let py = render_options_py(&generated).unwrap();
        let docs = python_docstrings(&py);
        assert_eq!(
            docs["CopyKwargs"],
            "\"Copy\" options, with \\d.\n\
             \n\
             - A failed condition raises `opendal.exceptions.ConditionNotMatch`.\n\
             - A missing capability raises `opendal.exceptions.Unsupported`.\n\
             - A missing source raises `opendal.exceptions.NotFound`; which exception the copy\n\
             raises is unspecified.\n\
             - A conflict surfaces as `opendal.exceptions.Conflict`."
        );
        assert_eq!(
            docs["CopyKwargs.if_not_exists"],
            "Reworded \"if_not_exists\" doc, see the spec.\n\
             Check `op.capability().copy_with_if_not_exists`.\n\
             It raises `opendal.exceptions.ConditionNotMatch`.\n\
             It raises `opendal.exceptions.Unsupported`."
        );
        assert_eq!(
            docs["CopyKwargs.content_type"],
            "Reworded \"content_type\" doc, see the spec.\n\
             Check `op.capability().copy_with_content_type`.\n\
             It raises `opendal.exceptions.Unsupported`.\n\
             Pairs with `content_language`."
        );
        assert_eq!(
            docs["CopyKwargs.source_content_length_hint"],
            "Reworded \"source_content_length_hint\" doc, see the spec.\n\
             OpenDAL uses\n\
             the value to plan copied ranges. An incorrect value can therefore cause\n\
             incomplete copy planning or failed requests."
        );
        for field in &class.fields {
            assert_eq!(
                docs[&format!("CopyKwargs.{}", field.name)],
                field.doc.join("\n")
            );
        }
    }

    /// Reworded core `RenameOptions` docs, in either markup and with quotes
    /// and backslashes, pass the surface checks and read back in Python.
    #[test]
    fn test_rename_options_survive_core_rewording() {
        let mut parsed = core_options();
        let base = generated_class(&parsed, "RenameOptions");
        let rename = parsed
            .iter_mut()
            .find(|o| o.name == "RenameOptions")
            .unwrap();
        rename.doc = [
            r#""Rename" options, with \d."#,
            "",
            "- A missing source returns [`ErrorKind::NotFound`](crate::ErrorKind::NotFound);",
            "which error the rename returns",
            "is unspecified.",
        ]
        .map(String::from)
        .to_vec();
        for field in &mut rename.fields {
            let Some(python) = base.fields.iter().find(|f| f.core == field.name) else {
                continue;
            };
            let mut doc = vec![format!(
                r#"Reworded "{}" doc, see [the spec][crate::docs::specs::x]."#,
                field.name
            )];
            for name in spans(&python.doc, "op.capability().") {
                doc.push(format!(
                    "Check [`Capability::{name}`](crate::Capability::{name})."
                ));
            }
            for (i, name) in spans(&python.doc, "opendal.exceptions.")
                .into_iter()
                .enumerate()
            {
                doc.push(match i % 2 {
                    0 => format!("It returns `{name}`."),
                    _ => format!("It returns [`crate::ErrorKind::{name}`]."),
                });
            }
            field.doc = doc;
        }

        let generated = generated_classes(&parsed, &py_names()).unwrap();
        let class = generated
            .iter()
            .find(|c| c.name == "RenameOptions")
            .unwrap();
        assert_rename_surface(class);

        let py = render_options_py(&generated).unwrap();
        let docs = python_docstrings(&py);
        assert_eq!(
            docs["RenameKwargs"],
            "\"Rename\" options, with \\d.\n\
             \n\
             - A missing source raises `opendal.exceptions.NotFound`;\n\
             which exception the rename raises\n\
             is unspecified."
        );
        assert_eq!(
            docs["RenameKwargs.if_not_exists"],
            "Reworded \"if_not_exists\" doc, see the spec.\n\
             Check `op.capability().rename_with_if_not_exists`.\n\
             It raises `opendal.exceptions.ConditionNotMatch`.\n\
             It raises `opendal.exceptions.Unsupported`."
        );
    }

    /// The hand-written `read` docstrings in `bindings/python/src/operator.rs`
    /// agree with the generated `ReadOptions` docs: both name the overrides
    /// that a positive `prefetch` rejects with `ValueError`, which
    /// `use_prefetch_reader` in `bindings/python/src/options.rs` checks, and
    /// both say that `gap` has no effect.
    #[test]
    fn test_read_docstrings_agree_with_read_options() {
        let root = crate::workspace_dir().join("bindings/python/src");
        let operator = fs::read_to_string(root.join("operator.rs")).unwrap();
        let options = fs::read_to_string(root.join("options.rs")).unwrap();
        let class = generated_class(&core_options(), "ReadOptions");
        let doc = |name: &str| {
            class
                .fields
                .iter()
                .find(|f| f.name == name)
                .unwrap()
                .doc
                .join(" ")
        };

        let check = options
            .split_once("pub fn use_prefetch_reader(&self)")
            .unwrap()
            .1
            .split_once("\n    }\n")
            .unwrap()
            .0;
        let rejected: Vec<&str> = class
            .fields
            .iter()
            .filter(|f| check.contains(&format!("self.{}.is_some()", f.name)))
            .map(|f| f.name)
            .collect();
        assert_eq!(
            rejected,
            [
                "limit",
                "content_type",
                "cache_control",
                "content_disposition"
            ]
        );

        let prefetch = doc("prefetch");
        let notes = "A positive `prefetch` cannot be combined with `limit`, `content_type`,\n    \
                     /// `cache_control`, or `content_disposition`. Combining them raises\n    \
                     /// `ValueError`.";
        assert_eq!(
            operator.matches(notes).count(),
            2,
            "Operator.read and AsyncOperator.read"
        );
        for name in rejected {
            assert!(prefetch.contains(&format!("`{name}`")), "{prefetch}");
        }
        assert!(prefetch.contains("raises `ValueError`"), "{prefetch}");

        assert!(doc("gap").ends_with("so `gap` has no effect."));
        // Both `read` docstrings describe `prefetch` with the first sentence
        // of its option doc.
        let comments: String = operator
            .lines()
            .filter_map(|line| line.trim_start().strip_prefix("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .join(" ");
        let summary = prefetch.split_once(". ").unwrap().0;
        assert_eq!(
            comments.matches(&format!("{summary}.")).count(),
            2,
            "Operator.read and AsyncOperator.read: {summary}"
        );

        // `open` names the same deferred errors as `OpenKwargs`.
        let seek = "read methods, or from `seek()` when seeking from the end needs the";
        assert_eq!(
            operator.matches(seek).count(),
            2,
            "Operator.open and AsyncOperator.open"
        );
        let gap = "    /// gap : int, optional\n    \
                   ///     Has no effect, because `read()` reads a single byte range.\n";
        assert_eq!(
            operator.matches(gap).count(),
            2,
            "Operator.read and AsyncOperator.read"
        );
    }

    /// The hand-written `write` and `open` docstrings agree with the
    /// generated `WriteOptions` and `OpenKwargs` docs.
    #[test]
    fn test_write_docstrings_agree_with_write_options() {
        let path = crate::workspace_dir().join("bindings/python/src/operator.rs");
        let operator = fs::read_to_string(path).unwrap();
        let class = generated_class(&core_options(), "WriteOptions");
        let conditions: Vec<String> = class
            .fields
            .iter()
            .filter(|f| spans(&f.doc, "opendal.exceptions.").contains(&"ConditionNotMatch"))
            .map(|f| format!("`{}`", f.name))
            .collect();
        assert_eq!(
            conditions,
            [
                "`if_match`",
                "`if_none_match`",
                "`if_version_match`",
                "`if_version_not_match`",
                "`if_not_exists`",
                "`if_not_changed`",
            ]
        );
        let raises = format!(
            "    /// ConditionNotMatch\n    ///     If {}, {}, {},\n    ///     {}, {}, or {} fails.\n",
            conditions[0],
            conditions[1],
            conditions[2],
            conditions[3],
            conditions[4],
            conditions[5]
        );
        assert_eq!(
            operator.matches(&raises).count(),
            2,
            "Operator.write and AsyncOperator.write"
        );
        // Both `write` docstrings describe `concurrent` as its option doc does.
        let concurrent = class
            .fields
            .iter()
            .find(|f| f.name == "concurrent")
            .unwrap();
        let one_write = "passes its bytes to the service writer as one";
        assert!(concurrent.doc.join(" ").contains(one_write));
        let param = format!(
            "    /// concurrent : int, optional\n    \
             ///     The number of writes to run concurrently. Without `chunk`, `write()`\n    \
             ///     {one_write} write, which only a\n"
        );
        assert_eq!(
            operator.matches(&param).count(),
            2,
            "Operator.write and AsyncOperator.write"
        );
        let deferred = "In write, append, or create mode, if writing fails other than by a\n    \
                        ///     failed condition. The failure surfaces from the file's `write()`";
        assert_eq!(
            operator.matches(deferred).count(),
            2,
            "Operator.open and AsyncOperator.open"
        );
        // `open()` sets the 256 KiB `chunk` that `OpenKwargs` and the `chunk`
        // doc name, under the condition `OpenKwargs` states.
        let code = operator.split_whitespace().collect::<Vec<_>>().join(" ");
        let default_chunk = "if matches!(writer_opts.chunk, None | Some(0)) \
                             && this.info().capability().write_multi_min_size.is_none() \
                             { writer_opts.chunk = Some(256 * 1024); }";
        assert_eq!(
            code.matches(default_chunk).count(),
            2,
            "Operator.open and AsyncOperator.open"
        );
    }

    /// The hand-written `copy` docstrings name the capability and exceptions
    /// of the generated `CopyOptions.if_not_exists` doc.
    #[test]
    fn test_copy_docstrings_agree_with_copy_options() {
        let path = crate::workspace_dir().join("bindings/python/src/operator.rs");
        let operator = fs::read_to_string(path).unwrap();
        let class = generated_class(&core_options(), "CopyOptions");
        let doc = &class.fields[0].doc;
        let capability = spans(doc, "op.capability().");
        let exceptions = spans(doc, "opendal.exceptions.");
        assert_eq!(capability, ["copy_with_if_not_exists"]);
        assert_eq!(exceptions, ["ConditionNotMatch", "Unsupported"]);
        let param = format!(
            "    /// if_not_exists : bool, optional\n    \
             ///     If True, require `{}` and raise `{}`\n    \
             ///     if the service lacks it. Raise `{}` if the target\n    \
             ///     already exists. Defaults to False, which allows overwriting.\n",
            capability[0], exceptions[1], exceptions[0]
        );
        assert_eq!(
            operator.matches(&param).count(),
            2,
            "Operator.copy and AsyncOperator.copy"
        );
    }

    /// The hand-written `rename` docstrings name the capability and
    /// exceptions of the generated `RenameOptions.if_not_exists` doc.
    #[test]
    fn test_rename_docstrings_agree_with_rename_options() {
        let path = crate::workspace_dir().join("bindings/python/src/operator.rs");
        let operator = fs::read_to_string(path).unwrap();
        let class = generated_class(&core_options(), "RenameOptions");
        let doc = &class.fields[0].doc;
        let capability = spans(doc, "op.capability().");
        let exceptions = spans(doc, "opendal.exceptions.");
        assert_eq!(capability, ["rename_with_if_not_exists"]);
        assert_eq!(exceptions, ["ConditionNotMatch", "Unsupported"]);
        let param = format!(
            "    /// if_not_exists : bool, optional\n    \
             ///     If True, require `{}` and raise `{}`\n    \
             ///     if the service lacks it. Raise `{}` if the target\n    \
             ///     already exists, leaving both files unchanged. Defaults to False,\n    \
             ///     which allows overwriting.\n",
            capability[0], exceptions[1], exceptions[0]
        );
        assert_eq!(
            operator.matches(&param).count(),
            2,
            "Operator.rename and AsyncOperator.rename"
        );
    }

    /// Every capability and exception the generated docstrings name exists
    /// in the Python API: `python/opendal/capability.pyi` and
    /// `python/opendal/exceptions.pyi`.
    #[test]
    fn test_options_docs_name_python_api() {
        let stub = |name: &str| {
            fs::read_to_string(
                crate::workspace_dir()
                    .join("bindings/python/python/opendal")
                    .join(name),
            )
            .unwrap()
        };
        let capability = stub("capability.pyi");
        let attributes: HashSet<&str> = capability
            .lines()
            .filter_map(|line| line.strip_prefix("    def ")?.split_once("(self, /)"))
            .map(|(name, _)| name)
            .collect();
        assert!(attributes.contains("list_with_start_after"));
        let exceptions = stub("exceptions.pyi");
        let classes: HashSet<&str> = exceptions
            .lines()
            .filter_map(|line| line.strip_prefix("class ")?.split_once('('))
            .map(|(name, _)| name)
            .collect();
        assert!(classes.contains("NotFound"));

        let parsed = core_options();
        for (class, expected_checks, expected_raised) in [
            (
                "ListOptions",
                &[
                    "list_with_start_after",
                    "list_with_recursive",
                    "list_with_versions",
                    "list_with_deleted",
                    "list_with_glob",
                ][..],
                &["ConfigInvalid", "Unsupported"][..],
            ),
            (
                "StatOptions",
                &[
                    "stat_with_version",
                    "stat_with_if_match",
                    "stat_with_if_none_match",
                    "stat_with_if_version_match",
                    "stat_with_if_version_not_match",
                    "stat_with_if_modified_since",
                    "stat_with_if_unmodified_since",
                ][..],
                &["ConditionNotMatch", "NotFound", "Unsupported"][..],
            ),
            (
                "DeleteOptions",
                &[
                    "delete_with_version",
                    "delete_with_recursive",
                    "delete_with_if_match",
                    "delete_with_if_none_match",
                    "delete_with_if_version_match",
                    "delete_with_if_version_not_match",
                ][..],
                &[
                    "ConditionNotMatch",
                    "ConfigInvalid",
                    "Conflict",
                    "Unsupported",
                ][..],
            ),
            (
                "ReadOptions",
                &[
                    "read_with_version",
                    "stat_with_if_modified_since",
                    "read_with_if_match",
                    "read_with_if_none_match",
                    "read_with_if_version_match",
                    "read_with_if_version_not_match",
                    "read_with_if_modified_since",
                    "read_with_if_unmodified_since",
                ][..],
                &[
                    "ConditionNotMatch",
                    "ConfigInvalid",
                    "NotFound",
                    "RangeNotSatisfied",
                    "Unsupported",
                ][..],
            ),
            (
                "WriteOptions",
                &[
                    "write_can_append",
                    "write_multi_min_size",
                    "write_multi_max_size",
                    "write_multi_min_size",
                    "write_multi_min_size",
                    "write_multi_max_size",
                    "write_with_cache_control",
                    "write_with_content_type",
                    "write_with_content_disposition",
                    "write_with_content_encoding",
                    "write_with_content_language",
                    "write_with_if_match",
                    "write_with_if_none_match",
                    "write_with_if_version_match",
                    "write_with_if_version_not_match",
                    "write_with_if_not_exists",
                    "write_with_user_metadata",
                    "write_with_expires",
                ][..],
                &[
                    "ConditionNotMatch",
                    "ConfigInvalid",
                    "Conflict",
                    "Unsupported",
                ][..],
            ),
            (
                "CopyOptions",
                &[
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
                    "copy_multi_min_size",
                    "copy_multi_max_size",
                ][..],
                &[
                    "ConditionNotMatch",
                    "ConfigInvalid",
                    "Conflict",
                    "NotFound",
                    "Unsupported",
                ][..],
            ),
            (
                "RenameOptions",
                &["rename_with_if_not_exists"][..],
                &["ConditionNotMatch", "NotFound", "Unsupported"][..],
            ),
            (
                "RestoreOptions",
                &["restore_with_version", "restore_with_if_not_exists"][..],
                &["ConditionNotMatch", "ConfigInvalid", "Unsupported"][..],
            ),
            (
                "ComposeOptions",
                &[][..],
                &["ConfigInvalid", "Unsupported"][..],
            ),
            (
                "ComposeSourceOptions",
                &[
                    "compose_with_source_version",
                    "compose_with_source_if_match",
                ][..],
                &["ConfigInvalid", "Unsupported"][..],
            ),
        ] {
            let class = generated_class(&parsed, class);
            let docs: Vec<String> = class
                .doc
                .iter()
                .chain(class.fields.iter().flat_map(|f| &f.doc))
                .cloned()
                .collect();
            let checks = spans(&docs, "op.capability().");
            for name in &checks {
                assert!(attributes.contains(name), "{name} is not in capability.pyi");
            }
            assert_eq!(checks, expected_checks, "{}", class.name);
            let mut raised = spans(&docs, "opendal.exceptions.");
            for name in &raised {
                assert!(classes.contains(name), "{name} is not in exceptions.pyi");
            }
            raised.sort();
            raised.dedup();
            assert_eq!(raised, expected_raised, "{}", class.name);
        }

        // Every exception that the generator may name exists.
        for class in py_names().exceptions.values() {
            assert!(
                classes.contains(class.as_str()),
                "{class} is not in exceptions.pyi"
            );
        }
    }
}
