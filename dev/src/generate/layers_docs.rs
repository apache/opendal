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

//! Generate `website/data/layers.json` from parsed Rust layer docs and
//! per-binding layer projections.
//!
//! Each layer entry carries a language-neutral `configs` list extracted from
//! Rust source/rustdoc plus per-binding projections (`examples`) containing:
//! - idiomatic quick-start (`minimal`) and copy-and-trim (`full`) snippets,
//! - optional declarative registry-config (`registry`) snippets (`layers=...` /
//!   `layer.<name>.*`) when the layer is registered in `OperatorRegistry` and
//!   compiled into that binding, and
//! - per-binding option metadata (`configs`: language-specific identifier,
//!   native type, and unit) so the website can display layer configuration in
//!   the active language.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use heck::{ToLowerCamelCase, ToUpperCamelCase};
use serde::Serialize;
use toml_edit::{DocumentMut, Item};

use super::Output;
use super::layer_parser::{Layer, LayerConfigField, LayerConfigType};
use super::parser::AttrDeprecated;

const DEFAULT_GROUP: &str = "General";

#[derive(Serialize)]
struct CategoryMeta {
    id: &'static str,
    label: &'static str,
    slugs: &'static [&'static str],
}

/// Ordered catalog categories shown on `/layers` and in `llms-layers.txt`.
const CATEGORIES: &[CategoryMeta] = &[
    CategoryMeta {
        id: "resilience",
        label: "Resilience & Traffic",
        slugs: &[
            "retry",
            "timeout",
            "concurrent-limit",
            "throttle",
            "aimd",
            "hedge",
            "tail-cut",
        ],
    },
    CategoryMeta {
        id: "observability",
        label: "Observability",
        slugs: &[
            "logging",
            "metrics",
            "tracing",
            "otel-metrics",
            "otel-trace",
            "prometheus",
            "prometheus-client",
            "fastmetrics",
            "fastrace",
            "dtrace",
            "async-backtrace",
            "await-tree",
            "hotpath",
        ],
    },
    CategoryMeta {
        id: "caching",
        label: "Caching & Routing",
        slugs: &["cache", "foyer", "route", "immutable-index"],
    },
    CategoryMeta {
        id: "data",
        label: "Data & Compatibility",
        slugs: &[
            "checksum",
            "mime-guess",
            "capability-override",
            "sanity-check",
            "chaos",
        ],
    },
];

/// Default `layers-*` features enabled by `rust/opendal/Cargo.toml`'s `default` feature.
const FACADE_DEFAULT_LAYERS: &[&str] = &[
    "layers-concurrent-limit",
    "layers-logging",
    "layers-retry",
    "layers-timeout",
];

struct Binding {
    id: &'static str,
    label: &'static str,
    language: &'static str,
    cargo: Option<&'static str>,
}

const BINDINGS: &[Binding] = &[
    Binding {
        id: "rust",
        label: "Rust",
        language: "rust",
        cargo: None,
    },
    Binding {
        id: "java",
        label: "Java",
        language: "java",
        cargo: Some("bindings/java/Cargo.toml"),
    },
    Binding {
        id: "python",
        label: "Python",
        language: "python",
        cargo: Some("bindings/python/Cargo.toml"),
    },
    Binding {
        id: "nodejs",
        label: "Node.js",
        language: "javascript",
        cargo: Some("bindings/nodejs/Cargo.toml"),
    },
    Binding {
        id: "ruby",
        label: "Ruby",
        language: "ruby",
        cargo: Some("bindings/ruby/Cargo.toml"),
    },
    Binding {
        id: "go",
        label: "Go",
        language: "go",
        cargo: Some("bindings/c/Cargo.toml"),
    },
    Binding {
        id: "c",
        label: "C",
        language: "c",
        cargo: Some("bindings/c/Cargo.toml"),
    },
    Binding {
        id: "cpp",
        label: "C++",
        language: "cpp",
        cargo: Some("bindings/cpp/Cargo.toml"),
    },
    Binding {
        id: "dotnet",
        label: ".NET",
        language: "csharp",
        cargo: Some("bindings/dotnet/Cargo.toml"),
    },
];

#[derive(Serialize)]
pub struct LayersOutput {
    bindings: Vec<BindingMeta>,
    categories: &'static [CategoryMeta],
    layers: Vec<LayerDoc>,
}

#[derive(Serialize)]
struct BindingMeta {
    id: String,
    label: String,
    language: String,
}

#[derive(Serialize)]
struct LayerDoc {
    slug: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    feature: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    registry_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deprecated: Option<AttrDeprecated>,
    description: String,
    note: String,
    groups: Vec<String>,
    configs: Vec<LayerConfigDoc>,
    examples: Vec<LayerExample>,
}

#[derive(Serialize)]
struct LayerConfigDoc {
    name: String,
    #[serde(rename = "type")]
    type_name: String,
    required: bool,
    group: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    default: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    example: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    registry_key: Option<String>,
    rust_method: String,
    rust_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    deprecated: Option<AttrDeprecated>,
    comments: String,
}

#[derive(Serialize)]
struct LayerExample {
    binding: String,
    language: String,
    minimal: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    full: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    registry: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    /// Per-option projection keyed by canonical `LayerConfigDoc.name`.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    configs: BTreeMap<String, BindingConfigMeta>,
}

#[derive(Clone, Serialize)]
struct BindingConfigMeta {
    /// Option identifier or method name as spelled in this binding.
    name: String,
    /// Native type name in this binding (e.g. `Duration`, `TimeSpan`, `float`).
    #[serde(rename = "type")]
    type_name: String,
    /// Unit when the binding encodes a duration/size in a raw numeric type (e.g. `seconds`, `ms`).
    #[serde(skip_serializing_if = "Option::is_none")]
    unit: Option<String>,
    /// Formatted default literal in this binding, when different from the canonical default.
    #[serde(skip_serializing_if = "Option::is_none")]
    default: Option<String>,
}

/// Generate `website/data/layers.json` from parsed layers.
pub(crate) fn generate(out: &mut Output, workspace_dir: &Path, layers: &[Layer]) -> Result<()> {
    let output = build_output(workspace_dir, layers)?;

    let path = workspace_dir.join("website/data/layers.json");
    let json = serde_json::to_string_pretty(&output)?;
    out.write(&path, format!("{json}\n"))?;
    log::info!(
        "generated {} with {} layers",
        path.display(),
        output.layers.len()
    );
    Ok(())
}

pub fn build_output(workspace_dir: &Path, layers: &[Layer]) -> Result<LayersOutput> {
    let enabled_layers: Vec<Option<HashSet<String>>> = BINDINGS
        .iter()
        .map(|b| enabled_layer_features(workspace_dir, b))
        .collect::<Result<_>>()?;

    let mut layer_docs = Vec::with_capacity(layers.len());
    for layer in layers {
        let mut groups = Vec::new();
        for c in &layer.configs {
            let g = c.group.clone().unwrap_or_else(|| DEFAULT_GROUP.to_string());
            if !groups.contains(&g) {
                groups.push(g);
            }
        }

        let config_docs: Vec<LayerConfigDoc> = layer.configs.iter().map(to_config_doc).collect();
        let mut examples = Vec::new();

        for (binding, enabled) in BINDINGS.iter().zip(enabled_layers.iter()) {
            let has_registry = layer.registry_name.is_some()
                && layer
                    .feature
                    .as_ref()
                    .is_none_or(|feat| enabled.as_ref().is_none_or(|set| set.contains(feat)));

            if let Some(example) = render_binding_example(binding, layer, has_registry) {
                examples.push(example);
            }
        }

        layer_docs.push(LayerDoc {
            slug: layer.slug.clone(),
            name: layer.name.clone(),
            feature: layer.feature.clone(),
            registry_name: layer.registry_name.clone(),
            deprecated: layer.deprecated.clone(),
            description: layer.description.clone(),
            note: layer.note.clone(),
            groups,
            configs: config_docs,
            examples,
        });
    }

    Ok(LayersOutput {
        bindings: BINDINGS
            .iter()
            .map(|b| BindingMeta {
                id: b.id.to_string(),
                label: b.label.to_string(),
                language: b.language.to_string(),
            })
            .collect(),
        categories: CATEGORIES,
        layers: layer_docs,
    })
}

fn to_config_doc(c: &LayerConfigField) -> LayerConfigDoc {
    LayerConfigDoc {
        name: c.name.clone(),
        type_name: c.value_type.display_name().to_string(),
        required: c.required,
        group: c.group.clone().unwrap_or_else(|| DEFAULT_GROUP.to_string()),
        default: c.default_value.clone(),
        example: c.example.clone(),
        values: c.values.clone(),
        registry_key: c.registry_key.clone(),
        rust_method: c.rust_method.clone(),
        rust_only: c.rust_only,
        deprecated: c.deprecated.clone(),
        comments: c.comments.clone(),
    }
}

/// Inspect a binding's `Cargo.toml` to discover which `layers-*` features it compiles in.
fn enabled_layer_features(workspace: &Path, binding: &Binding) -> Result<Option<HashSet<String>>> {
    let Some(cargo_rel) = binding.cargo else {
        return Ok(None);
    };
    let path = workspace.join(cargo_rel);
    let content =
        fs::read_to_string(&path).with_context(|| format!("failed to read {}", path.display()))?;
    let doc = content
        .parse::<DocumentMut>()
        .with_context(|| format!("failed to parse {}", path.display()))?;

    let mut set = HashSet::new();
    let opendal_dep = doc.get("dependencies").and_then(|d| d.get("opendal"));
    let default_features = opendal_dep
        .and_then(|d| d.get("default-features"))
        .and_then(Item::as_bool)
        .unwrap_or(true);
    if default_features {
        for feat in FACADE_DEFAULT_LAYERS {
            set.insert((*feat).to_string());
        }
    }
    if let Some(arr) = opendal_dep
        .and_then(|d| d.get("features"))
        .and_then(Item::as_array)
    {
        for val in arr.iter().filter_map(|v| v.as_str()) {
            if val.starts_with("layers-") {
                set.insert(val.to_string());
            }
        }
    }
    Ok(Some(set))
}

/// Render a binding's example + per-option metadata for `layer`, or `None` if
/// the binding does not expose a published example for this layer.
fn render_binding_example(
    binding: &Binding,
    layer: &Layer,
    has_registry: bool,
) -> Option<LayerExample> {
    let registry_snippet = if has_registry {
        layer
            .registry_name
            .as_deref()
            .map(|reg| render_registry_snippet(binding.id, reg, &layer.configs))
    } else {
        None
    };

    match binding.id {
        "rust" => Some(render_rust(layer, registry_snippet)),
        "java" => render_java(layer, registry_snippet),
        "python" => render_python(layer, registry_snippet),
        "nodejs" => render_nodejs(layer, registry_snippet),
        "ruby" => render_ruby(layer, registry_snippet),
        "go" => render_go(layer, registry_snippet),
        "c" => render_c(layer, has_registry, registry_snippet),
        "cpp" => render_cpp(layer, registry_snippet),
        "dotnet" => render_dotnet(layer, registry_snippet),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Duration & literal formatters across languages
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct ParsedDuration {
    amount: u64,
    unit: DurationUnit,
}

#[derive(Clone, Copy)]
enum DurationUnit {
    Millis,
    Seconds,
    Minutes,
}

fn parse_duration_str(s: &str) -> Option<ParsedDuration> {
    if let Some(ms) = s.strip_suffix("ms") {
        return Some(ParsedDuration {
            amount: ms.parse().ok()?,
            unit: DurationUnit::Millis,
        });
    }
    if let Some(secs) = s.strip_suffix('s') {
        return Some(ParsedDuration {
            amount: secs.parse().ok()?,
            unit: DurationUnit::Seconds,
        });
    }
    if let Some(mins) = s.strip_suffix('m') {
        return Some(ParsedDuration {
            amount: mins.parse().ok()?,
            unit: DurationUnit::Minutes,
        });
    }
    None
}

fn format_duration(binding: &str, s: &str) -> String {
    let Some(d) = parse_duration_str(s) else {
        return format!("\"{s}\"");
    };
    match binding {
        "rust" => match d.unit {
            DurationUnit::Millis => format!("Duration::from_millis({})", d.amount),
            DurationUnit::Seconds => format!("Duration::from_secs({})", d.amount),
            DurationUnit::Minutes => format!("Duration::from_secs({})", d.amount * 60),
        },
        "java" => match d.unit {
            DurationUnit::Millis => format!("Duration.ofMillis({})", d.amount),
            DurationUnit::Seconds => format!("Duration.ofSeconds({})", d.amount),
            DurationUnit::Minutes => format!("Duration.ofMinutes({})", d.amount),
        },
        "python" => match d.unit {
            DurationUnit::Millis => format_float_secs(d.amount as f64 / 1000.0),
            DurationUnit::Seconds => format!("{}", d.amount),
            DurationUnit::Minutes => format!("{}", d.amount * 60),
        },
        "nodejs" => match d.unit {
            DurationUnit::Millis => format_js_int(d.amount),
            DurationUnit::Seconds => format_js_int(d.amount * 1000),
            DurationUnit::Minutes => format_js_int(d.amount * 60_000),
        },
        "ruby" => match d.unit {
            DurationUnit::Millis => format_float_secs(d.amount as f64 / 1000.0),
            DurationUnit::Seconds => format!("{}", d.amount),
            DurationUnit::Minutes => format!("{}", d.amount * 60),
        },
        "go" => match d.unit {
            DurationUnit::Millis => format!("{}*time.Millisecond", d.amount),
            DurationUnit::Seconds => format!("{}*time.Second", d.amount),
            DurationUnit::Minutes => format!("{}*time.Minute", d.amount),
        },
        "cpp" => match d.unit {
            DurationUnit::Millis => format!("std::chrono::milliseconds({})", d.amount),
            DurationUnit::Seconds => format!("std::chrono::seconds({})", d.amount),
            DurationUnit::Minutes => format!("std::chrono::minutes({})", d.amount),
        },
        "dotnet" => match d.unit {
            DurationUnit::Millis => format!("TimeSpan.FromMilliseconds({})", d.amount),
            DurationUnit::Seconds => format!("TimeSpan.FromSeconds({})", d.amount),
            DurationUnit::Minutes => format!("TimeSpan.FromMinutes({})", d.amount),
        },
        _ => format!("\"{s}\""),
    }
}

fn format_float_secs(v: f64) -> String {
    if v.fract() == 0.0 {
        format!("{:.0}", v)
    } else {
        format!("{v}")
    }
}

fn format_js_int(v: u64) -> String {
    format_underscored_u64(v)
}

fn format_underscored_u64(v: u64) -> String {
    let s = v.to_string();
    if s.len() <= 4 {
        return s;
    }
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().enumerate() {
        let remaining = s.len() - i;
        if i > 0 && remaining.is_multiple_of(3) {
            out.push('_');
        }
        out.push(ch);
    }
    out
}

fn sample_value(field: &LayerConfigField) -> &str {
    if let Some(ex) = field.example.as_deref() {
        return ex;
    }
    if let Some(def) = field.default_value.as_deref() {
        return def;
    }
    match field.value_type {
        LayerConfigType::Bool => "true",
        LayerConfigType::Integer => "16",
        LayerConfigType::Float => "1.0",
        LayerConfigType::String => "...",
        LayerConfigType::Duration => "10s",
        LayerConfigType::Enum => field.values.first().map(String::as_str).unwrap_or("fast"),
        LayerConfigType::FloatList => "[0.1, 1.0, 10.0]",
        LayerConfigType::StringList => "path/to/file",
        LayerConfigType::Operator => "cache",
        LayerConfigType::Custom => "...",
    }
}

fn format_typed_value(binding: &str, field: &LayerConfigField, raw: &str) -> String {
    match field.value_type {
        LayerConfigType::Bool => match binding {
            "python" => {
                if raw == "true" {
                    "True".to_string()
                } else {
                    "False".to_string()
                }
            }
            _ => raw.to_string(),
        },
        LayerConfigType::Integer => {
            if let Ok(n) = raw.parse::<u64>() {
                match binding {
                    "rust" | "java" | "nodejs" | "ruby" | "dotnet" => format_underscored_u64(n),
                    _ => raw.to_string(),
                }
            } else {
                raw.to_string()
            }
        }
        LayerConfigType::Float => match binding {
            "java" | "dotnet" | "cpp" if field.name == "factor" => {
                if raw.contains('.') {
                    format!("{raw}f")
                } else {
                    format!("{raw}.0f")
                }
            }
            "rust" => {
                if raw.contains('.') {
                    raw.to_string()
                } else {
                    format!("{raw}.0")
                }
            }
            _ => raw.to_string(),
        },
        LayerConfigType::String | LayerConfigType::Enum => format!("\"{raw}\""),
        LayerConfigType::Duration => format_duration(binding, raw),
        LayerConfigType::FloatList => format!("vec!{raw}"),
        LayerConfigType::StringList => format!("\"{raw}\""),
        LayerConfigType::Operator | LayerConfigType::Custom => raw.to_string(),
    }
}

fn first_line(comments: &str) -> &str {
    comments
        .lines()
        .find(|l| !l.trim().is_empty())
        .map(str::trim)
        .unwrap_or("")
}

fn comment_block(comments: &str, indent: &str, marker: &str) -> String {
    let summary = first_line(comments);
    if summary.is_empty() {
        String::new()
    } else {
        format!("{indent}{marker}{summary}\n")
    }
}

// ---------------------------------------------------------------------------
// Registry (`layers` + `layer.<name>.*`) snippet generator
// ---------------------------------------------------------------------------

fn render_registry_snippet(binding: &str, reg_name: &str, configs: &[LayerConfigField]) -> String {
    let reg_fields: Vec<&LayerConfigField> = configs
        .iter()
        .filter(|c| c.registry_key.is_some())
        .collect();

    let mut entries: Vec<(String, String, bool, String)> = vec![(
        "layers".to_string(),
        reg_name.to_string(),
        true,
        String::new(),
    )];
    for f in &reg_fields {
        let key = format!("layer.{reg_name}.{}", f.registry_key.as_deref().unwrap());
        let val = sample_value(f).to_string();
        entries.push((key, val, f.required, first_line(&f.comments).to_string()));
    }

    match binding {
        "rust" => {
            let mut out = String::from(
                "use opendal::Operator;\n\nlet op = Operator::via_iter(\"memory\", [\n",
            );
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("    // {doc}\n"));
                }
                let prefix = if active { "    " } else { "    // " };
                out.push_str(&format!("{prefix}(\"{k}\", \"{v}\"),\n"));
            }
            out.push_str("])?;");
            out
        }
        "java" => {
            let mut out = String::from(
                "import java.util.HashMap;\nimport java.util.Map;\nimport org.apache.opendal.Operator;\n\nMap<String, String> config = new HashMap<>();\n",
            );
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("// {doc}\n"));
                }
                let prefix = if active { "" } else { "// " };
                out.push_str(&format!("{prefix}config.put(\"{k}\", \"{v}\");\n"));
            }
            out.push_str("Operator op = Operator.of(\"memory\", config);");
            out
        }
        "python" => {
            let mut out = String::from(
                "import opendal\n\nop = opendal.Operator(\n    \"memory\",\n    **{\n",
            );
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("        # {doc}\n"));
                }
                let prefix = if active { "        " } else { "        # " };
                out.push_str(&format!("{prefix}\"{k}\": \"{v}\",\n"));
            }
            out.push_str("    },\n)");
            out
        }
        "nodejs" => {
            let mut out = String::from(
                "import { Operator } from \"opendal\";\n\nconst op = new Operator(\"memory\", {\n",
            );
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("  // {doc}\n"));
                }
                let prefix = if active { "  " } else { "  // " };
                out.push_str(&format!("{prefix}\"{k}\": \"{v}\",\n"));
            }
            out.push_str("});");
            out
        }
        "ruby" => {
            let mut out =
                String::from("require \"opendal\"\n\nop = OpenDal::Operator.new(\"memory\", {\n");
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("  # {doc}\n"));
                }
                let prefix = if active { "  " } else { "  # " };
                out.push_str(&format!("{prefix}\"{k}\" => \"{v}\",\n"));
            }
            out.push_str("})");
            out
        }
        "go" => {
            let mut out = String::from(
                "import opendal \"github.com/apache/opendal/bindings/go\"\n\nop, err := opendal.NewOperator(\"memory\", opendal.OperatorOptions{\n",
            );
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("\t// {doc}\n"));
                }
                let prefix = if active { "\t" } else { "\t// " };
                out.push_str(&format!("{prefix}\"{k}\": \"{v}\",\n"));
            }
            out.push_str("})");
            out
        }
        "c" => {
            let mut out =
                String::from("opendal_operator_options *opts = opendal_operator_options_new();\n");
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("// {doc}\n"));
                }
                let prefix = if active { "" } else { "// " };
                out.push_str(&format!(
                    "{prefix}opendal_operator_options_set(opts, \"{k}\", \"{v}\");\n"
                ));
            }
            out.push_str(
                "\nopendal_operator *op = NULL;\n\
opendal_error *err = opendal_operator_new_with_layers(\"memory\", opts, NULL, &op);\n\
opendal_operator_options_free(opts);\n\
if (err) {\n\
    opendal_error_free(err);\n\
    return 1;\n\
}\n\
// Use op here.\n\
opendal_operator_free(op);",
            );
            out
        }
        "cpp" => {
            let mut out = String::from(
                "#include \"opendal.hpp\"\n\nstd::unordered_map<std::string, std::string> config{\n",
            );
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("    // {doc}\n"));
                }
                let prefix = if active { "    " } else { "    // " };
                out.push_str(&format!("{prefix}{{\"{k}\", \"{v}\"}},\n"));
            }
            out.push_str("};\nopendal::Operator op(\"memory\", config);");
            out
        }
        "dotnet" => {
            let mut out = String::from(
                "using OpenDAL;\n\nusing var op = new Operator(\"memory\", new Dictionary<string, string>\n{\n",
            );
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("    // {doc}\n"));
                }
                let prefix = if active { "    " } else { "    // " };
                out.push_str(&format!("{prefix}[\"{k}\"] = \"{v}\",\n"));
            }
            out.push_str("});");
            out
        }
        _ => String::new(),
    }
}

// ---------------------------------------------------------------------------
// Per-binding renderers
// ---------------------------------------------------------------------------

fn rust_type_label(field: &LayerConfigField) -> &'static str {
    match field.value_type {
        LayerConfigType::Bool => "bool",
        LayerConfigType::Integer => "usize / u32",
        LayerConfigType::Float => "f64 / f32",
        LayerConfigType::String => "&str / String",
        LayerConfigType::Duration => "Duration",
        LayerConfigType::Enum => "ChecksumAlgo / policy",
        LayerConfigType::FloatList => "Vec<f64>",
        LayerConfigType::StringList => "String",
        LayerConfigType::Operator => "Operator",
        LayerConfigType::Custom => "Rust type / trait",
    }
}

fn render_rust(layer: &Layer, registry: Option<String>) -> LayerExample {
    let name = &layer.name;
    let mut configs = BTreeMap::new();
    for c in &layer.configs {
        let display_name = if c.rust_method == "new" {
            format!("new({}: ...)", c.name)
        } else if c.value_type == LayerConfigType::Bool
            && (c.rust_method == "with_jitter" || c.rust_method.starts_with("without_"))
        {
            format!("{}()", c.rust_method)
        } else {
            c.rust_method.clone()
        };
        let formatted_default = c.default_value.as_deref().map(|d| {
            if c.value_type == LayerConfigType::Duration {
                format_duration("rust", d)
            } else {
                d.to_string()
            }
        });
        configs.insert(
            c.name.clone(),
            BindingConfigMeta {
                name: display_name,
                type_name: rust_type_label(c).to_string(),
                unit: None,
                default: formatted_default,
            },
        );
    }

    let minimal = match layer.slug.as_str() {
        "aimd" => format!("use opendal::layers::{name};\n\nlet op = op.layer({name}::default());"),
        "cache" => format!(
            "use opendal::layers::{name};\n\nlet cache = opendal::Operator::new(opendal::services::Memory::default())?;\nlet op = op.layer({name}::new(cache)?);"
        ),
        "capability-override" => format!(
            "use opendal::layers::{name};\n\nlet op = op.layer({name}::from_overrides(\"write_with_if_not_exists=false\")?);"
        ),
        "chaos" => format!("use opendal::layers::{name};\n\nlet op = op.layer({name}::new(0.1));"),
        "concurrent-limit" => {
            format!("use opendal::layers::{name};\n\nlet op = op.layer({name}::new(16));")
        }
        "fastmetrics" => format!(
            "use opendal::layers::{name};\n\nlet metrics = {name}::builder().register_global()?;\nlet op = op.layer(metrics);"
        ),
        "foyer" => format!(
            "use opendal::layers::{name};\n\nlet cache = foyer::HybridCacheBuilder::new()\n    .memory(1024)\n    .with_shards(4)\n    .storage()\n    .build()\n    .await?;\nlet op = op.layer({name}::new(cache));"
        ),
        "immutable-index" => format!(
            "use opendal::layers::{name};\n\nlet mut index = {name}::new();\nindex.insert(\"reports/summary.csv\".to_string());\nlet op = op.layer(index);"
        ),
        "logging" => {
            format!("use opendal::layers::{name};\n\nlet op = op.layer({name}::default());")
        }
        "otel-metrics" => format!(
            "use opendal::layers::{name};\n\nlet meter = opentelemetry::global::meter(\"opendal\");\nlet op = op.layer({name}::builder().register(&meter));"
        ),
        "prometheus" => format!(
            "use opendal::layers::{name};\n\nlet metrics = {name}::builder().register_default()?;\nlet op = op.layer(metrics);"
        ),
        "prometheus-client" => format!(
            "use opendal::layers::{name};\n\nlet mut registry = prometheus_client::registry::Registry::default();\nlet metrics = {name}::builder().register(&mut registry);\nlet op = op.layer(metrics);"
        ),
        "retry" => format!(
            "use opendal::layers::{name};\n\nlet op = op.layer({name}::new().with_max_times(3));"
        ),
        "route" => format!(
            "use opendal::layers::{name};\n\nlet archive = opendal::Operator::new(opendal::services::Memory::default())?;\nlet routes = {name}::builder().route(\"archive/**\", archive).build()?;\nlet op = op.layer(routes);"
        ),
        "sanity-check" => format!("use opendal::layers::{name};\n\nlet op = op.layer({name});"),
        "throttle" => format!(
            "use opendal::layers::{name};\n\nlet op = op.layer({name}::new(1_048_576, 8_388_608));"
        ),
        "timeout" => format!(
            "use std::time::Duration;\nuse opendal::layers::{name};\n\nlet op = op.layer(\n    {name}::new()\n        .with_timeout(Duration::from_secs(10))\n        .with_io_timeout(Duration::from_secs(30)),\n);"
        ),
        _ => format!("use opendal::layers::{name};\n\nlet op = op.layer({name}::new());"),
    };

    let full = render_rust_full(layer);

    LayerExample {
        binding: "rust".to_string(),
        language: "rust".to_string(),
        minimal,
        full,
        registry,
        note: None,
        configs,
    }
}

fn render_rust_full(layer: &Layer) -> Option<String> {
    let setters: Vec<&LayerConfigField> = layer
        .configs
        .iter()
        .filter(|c| !c.rust_only && c.rust_method != "new" && c.rust_method != "from_overrides")
        .filter(|c| {
            !matches!(
                c.value_type,
                LayerConfigType::Custom | LayerConfigType::Operator
            )
        })
        .collect();
    if setters.is_empty() {
        return None;
    }

    let uses_duration = setters
        .iter()
        .any(|c| c.value_type == LayerConfigType::Duration);
    let mut out = String::new();
    if uses_duration {
        out.push_str("use std::time::Duration;\n");
    }
    out.push_str(&format!("use opendal::layers::{};\n\n", layer.name));

    let (open, close) = match layer.slug.as_str() {
        "aimd" => (
            format!("let layer = {}::builder()\n", layer.name),
            "    .build()?;\nlet op = op.layer(layer);".to_string(),
        ),
        "tail-cut" => (
            format!("let layer = {}::builder()\n", layer.name),
            "    .build();\nlet op = op.layer(layer);".to_string(),
        ),
        "cache" => (
            format!(
                "let cache = opendal::Operator::new(opendal::services::Memory::default())?;\nlet layer = {}::new(cache)?\n",
                layer.name
            ),
            ";\nlet op = op.layer(layer);".to_string(),
        ),
        "concurrent-limit" => (
            format!("let layer = {}::new(16)\n", layer.name),
            ";\nlet op = op.layer(layer);".to_string(),
        ),
        "checksum" => (
            format!("let layer = {}::new()\n", layer.name),
            ";\nlet op = op.layer(layer);".to_string(),
        ),
        _ => (
            format!("let layer = {}::new()\n", layer.name),
            ";\nlet op = op.layer(layer);".to_string(),
        ),
    };

    out.push_str(&open);
    for f in setters {
        out.push_str(&comment_block(&f.comments, "    ", "// "));
        let call = if f.rust_method == "with_jitter" || f.rust_method.starts_with("without_") {
            format!(".{}()", f.rust_method)
        } else if f.value_type == LayerConfigType::Enum && layer.slug == "checksum" {
            ".with_write_fast()".to_string()
        } else {
            let val = format_typed_value("rust", f, sample_value(f));
            format!(".{}({val})", f.rust_method)
        };
        out.push_str(&format!("    // {call}\n"));
    }
    if close.starts_with(';') {
        // Trim trailing newline before semicolon when closing chained calls.
        out.push_str("    ;\nlet op = op.layer(layer);");
    } else {
        out.push_str(&close);
    }
    Some(out)
}

fn java_wrap(layer_expr: &str) -> String {
    format!(
        "import org.apache.opendal.AsyncOperator;\n\
import org.apache.opendal.layer.*;\n\n\
try (AsyncOperator base = AsyncOperator.of(\"memory\", java.util.Collections.emptyMap());\n\
     AsyncOperator op = base.layer({layer_expr})) {{\n\
    // Use op here.\n\
}}"
    )
}

fn java_type_label(field: &LayerConfigField) -> &'static str {
    match field.value_type {
        LayerConfigType::Bool => "boolean",
        LayerConfigType::Integer => "long / int",
        LayerConfigType::Float => {
            if field.name == "factor" {
                "float"
            } else {
                "double"
            }
        }
        LayerConfigType::String | LayerConfigType::Enum => "String",
        LayerConfigType::Duration => "java.time.Duration",
        LayerConfigType::Operator => "AsyncOperator / Operator",
        LayerConfigType::StringList => "String...",
        _ => "Object",
    }
}

fn render_java(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let supported_options: &[&str] = match layer.slug.as_str() {
        "cache" => &["cache", "chunk_size", "ttl"],
        "capability-override" => &["overrides"],
        "chaos" => &["error_ratio"],
        "concurrent-limit" => &[
            "permits",
            "read_permits",
            "write_permits",
            "list_permits",
            "http_permits",
        ],
        "hedge" => &[
            "delay",
            "stat_delay",
            "read_delay",
            "max_hedges",
            "hedge_stat",
            "hedge_read",
        ],
        "immutable-index" => &["keys"],
        "logging" | "mime-guess" | "sanity-check" => &[],
        "retry" => &["jitter", "factor", "min_delay", "max_delay", "max_times"],
        "route" => &["route"],
        "tail-cut" => &[
            "percentile",
            "safety_factor",
            "window",
            "min_samples",
            "min_deadline",
            "max_deadline",
        ],
        "throttle" => &["bandwidth", "burst"],
        "timeout" => &["timeout", "io_timeout", "operation_timeout"],
        _ => return None,
    };

    let mut configs = BTreeMap::new();
    for opt in supported_options {
        if let Some(field) = layer.configs.iter().find(|c| c.name == *opt) {
            let java_name = field.name.to_lower_camel_case();
            let formatted_default = field.default_value.as_deref().map(|d| {
                if field.value_type == LayerConfigType::Duration {
                    format_duration("java", d)
                } else {
                    d.to_string()
                }
            });
            configs.insert(
                field.name.clone(),
                BindingConfigMeta {
                    name: java_name,
                    type_name: java_type_label(field).to_string(),
                    unit: None,
                    default: formatted_default,
                },
            );
        }
    }

    let minimal = match layer.slug.as_str() {
        "cache" => "import org.apache.opendal.AsyncOperator;\nimport org.apache.opendal.layer.CacheLayer;\nimport java.util.Collections;\n\ntry (AsyncOperator base = AsyncOperator.of(\"memory\", Collections.emptyMap());\n     AsyncOperator cache = AsyncOperator.of(\"memory\", Collections.emptyMap());\n     CacheLayer layer = CacheLayer.builder(cache).build();\n     AsyncOperator op = base.layer(layer)) {\n    // Read through op.\n}".to_string(),
        "capability-override" => java_wrap("new CapabilityOverrideLayer(\"write_with_if_not_exists=false\")"),
        "chaos" => java_wrap("new ChaosLayer(0.1)"),
        "concurrent-limit" => java_wrap("new ConcurrentLimitLayer(16)"),
        "hedge" => java_wrap("HedgeLayer.builder().build()"),
        "immutable-index" => java_wrap("new ImmutableIndexLayer(\"reports/summary.csv\")"),
        "logging" => java_wrap("new LoggingLayer()"),
        "mime-guess" => java_wrap("new MimeGuessLayer()"),
        "retry" => java_wrap("RetryLayer.builder().maxTimes(3).build()"),
        "route" => "import org.apache.opendal.AsyncOperator;\nimport org.apache.opendal.layer.RouteLayer;\nimport java.util.Collections;\n\ntry (AsyncOperator base = AsyncOperator.of(\"memory\", Collections.emptyMap());\n     AsyncOperator archive = AsyncOperator.of(\"memory\", Collections.emptyMap());\n     RouteLayer routes = RouteLayer.builder().route(\"archive/**\", archive).build();\n     AsyncOperator op = base.layer(routes)) {\n    // Paths under archive/ use the second operator.\n}".to_string(),
        "sanity-check" => java_wrap("new SanityCheckLayer()"),
        "tail-cut" => java_wrap("new TailCutLayer()"),
        "throttle" => java_wrap("new ThrottleLayer(1_048_576, 8_388_608)"),
        "timeout" => java_wrap("new TimeoutLayer()\n         .withTimeout(java.time.Duration.ofSeconds(10))\n         .withIoTimeout(java.time.Duration.ofSeconds(30))"),
        _ => return None,
    };

    let full = match layer.slug.as_str() {
        "retry" | "hedge" | "tail-cut" | "concurrent-limit" | "timeout" => {
            Some(render_java_builder_full(layer, supported_options))
        }
        _ => None,
    };

    Some(LayerExample {
        binding: "java".to_string(),
        language: "java".to_string(),
        minimal,
        full,
        registry,
        note: None,
        configs,
    })
}

fn render_java_builder_full(layer: &Layer, options: &[&str]) -> String {
    let fields: Vec<&LayerConfigField> = options
        .iter()
        .filter_map(|opt| layer.configs.iter().find(|c| c.name == *opt))
        .filter(|c| {
            !matches!(
                c.value_type,
                LayerConfigType::Custom | LayerConfigType::Operator
            )
        })
        .collect();
    let uses_duration = fields
        .iter()
        .any(|f| f.value_type == LayerConfigType::Duration);
    let mut out = String::new();
    if uses_duration {
        out.push_str("import java.time.Duration;\n");
    }
    out.push_str(&format!(
        "import org.apache.opendal.AsyncOperator;\nimport org.apache.opendal.layer.{};\n\n",
        layer.name
    ));
    let builder_open = if layer.slug == "concurrent-limit" {
        format!("{} layer = {}.builder(16)\n", layer.name, layer.name)
    } else {
        format!("{} layer = {}.builder()\n", layer.name, layer.name)
    };
    out.push_str(&builder_open);
    for f in fields {
        if layer.slug == "concurrent-limit" && f.name == "permits" {
            continue;
        }
        out.push_str(&comment_block(&f.comments, "    ", "// "));
        let method = f.name.to_lower_camel_case();
        let val = format_typed_value("java", f, sample_value(f));
        out.push_str(&format!("    // .{method}({val})\n"));
    }
    out.push_str("    .build();\nAsyncOperator op = base.layer(layer);");
    out
}

/// `(canonical_name, binding_name, binding_type, optional_unit)`
type OptionSpec = (
    &'static str,
    &'static str,
    &'static str,
    Option<&'static str>,
);

fn render_python(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let (supported_options, minimal): (&[OptionSpec], String) = match layer.slug.as_str() {
            "capability-override" => (
                &[("overrides", "overrides", "str", None)],
                "import opendal\n\nop = opendal.Operator(\"memory\")\nop = op.layer(opendal.layers.CapabilityOverrideLayer(\"write_with_if_not_exists=false\"))".to_string(),
            ),
            "concurrent-limit" => (
                &[("permits", "limit", "int", None)],
                "import opendal\n\nop = opendal.Operator(\"memory\")\nop = op.layer(opendal.layers.ConcurrentLimitLayer(16))".to_string(),
            ),
            "mime-guess" => (
                &[],
                "import opendal\n\nop = opendal.Operator(\"memory\")\nop = op.layer(opendal.layers.MimeGuessLayer())".to_string(),
            ),
            "retry" => (
                &[
                    ("max_times", "max_times", "int", None),
                    ("factor", "factor", "float", None),
                    ("jitter", "jitter", "bool", None),
                    ("min_delay", "min_delay", "float", Some("seconds")),
                    ("max_delay", "max_delay", "float", Some("seconds")),
                ],
                "import opendal\n\nop = opendal.Operator(\"memory\")\nop = op.layer(opendal.layers.RetryLayer(max_times=3))".to_string(),
            ),
            "timeout" => (
                &[
                    ("timeout", "timeout", "float", Some("seconds")),
                    ("io_timeout", "io_timeout", "float", Some("seconds")),
                ],
                "import opendal\n\nop = opendal.Operator(\"memory\")\nop = op.layer(opendal.layers.TimeoutLayer(timeout=10, io_timeout=30))".to_string(),
            ),
            _ => return None,
        };

    let mut configs = BTreeMap::new();
    for &(canonical, py_name, py_type, unit) in supported_options {
        let default = layer
            .configs
            .iter()
            .find(|c| c.name == canonical)
            .and_then(|c| c.default_value.as_deref())
            .map(|d| {
                if unit == Some("seconds") {
                    format_duration("python", d)
                } else if py_type == "bool" {
                    if d == "true" { "True" } else { "False" }.to_string()
                } else {
                    d.to_string()
                }
            });
        configs.insert(
            canonical.to_string(),
            BindingConfigMeta {
                name: py_name.to_string(),
                type_name: py_type.to_string(),
                unit: unit.map(ToString::to_string),
                default,
            },
        );
    }

    let full = if matches!(layer.slug.as_str(), "retry" | "timeout") {
        let mut out = format!(
            "import opendal\n\nop = opendal.Operator(\"memory\")\nop = op.layer(\n    opendal.layers.{}(\n",
            layer.name
        );
        for &(canonical, py_name, _, _) in supported_options {
            if let Some(f) = layer.configs.iter().find(|c| c.name == canonical) {
                out.push_str(&comment_block(&f.comments, "        ", "# "));
                let val = format_typed_value("python", f, sample_value(f));
                out.push_str(&format!("        # {py_name}={val},\n"));
            }
        }
        out.push_str("    )\n)");
        Some(out)
    } else {
        None
    };

    Some(LayerExample {
        binding: "python".to_string(),
        language: "python".to_string(),
        minimal,
        full,
        registry,
        note: None,
        configs,
    })
}

fn render_nodejs(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let (supported_options, minimal): (&[OptionSpec], String) = match layer.slug.as_str() {
            "capability-override" => (
                &[("overrides", "overrides", "string", None)],
                "import { Operator, layers } from \"opendal\";\n\nconst layer = new layers.CapabilityOverrideLayer(\"write_with_if_not_exists=false\");\nconst op = new Operator(\"memory\").layer(layer.build());".to_string(),
            ),
            "concurrent-limit" => (
                &[
                    ("permits", "permits", "number", None),
                    ("http_permits", "httpPermits", "number", None),
                ],
                "import { Operator, layers } from \"opendal\";\n\nconst layer = new layers.ConcurrentLimitLayer(16);\nconst op = new Operator(\"memory\").layer(layer.build());".to_string(),
            ),
            "logging" => (
                &[],
                "import { Operator, layers } from \"opendal\";\n\nconst layer = new layers.LoggingLayer({ output: true });\nconst op = new Operator(\"memory\").layer(layer.build());".to_string(),
            ),
            "retry" => (
                &[
                    ("jitter", "jitter", "boolean", None),
                    ("max_times", "maxTimes", "number", None),
                    ("factor", "factor", "number", None),
                    ("min_delay", "minDelay", "number", Some("ms")),
                    ("max_delay", "maxDelay", "number", Some("ms")),
                ],
                "import { Operator, layers } from \"opendal\";\n\nconst layer = new layers.RetryLayer();\nlayer.maxTimes = 3;\nconst op = new Operator(\"memory\").layer(layer.build());".to_string(),
            ),
            "throttle" => (
                &[
                    ("bandwidth", "bandwidth", "number", Some("bytes/sec")),
                    ("burst", "burst", "number", Some("bytes")),
                ],
                "import { Operator, layers } from \"opendal\";\n\nconst layer = new layers.ThrottleLayer(1_048_576, 8_388_608);\nconst op = new Operator(\"memory\").layer(layer.build());".to_string(),
            ),
            "timeout" => (
                &[
                    ("timeout", "timeout", "number", Some("ms")),
                    ("io_timeout", "ioTimeout", "number", Some("ms")),
                ],
                "import { Operator, layers } from \"opendal\";\n\nconst layer = new layers.TimeoutLayer();\nlayer.timeout = 10_000;\nlayer.ioTimeout = 30_000;\nconst op = new Operator(\"memory\").layer(layer.build());".to_string(),
            ),
            _ => return None,
        };

    let mut configs = BTreeMap::new();
    for &(canonical, js_name, js_type, unit) in supported_options {
        let default = layer
            .configs
            .iter()
            .find(|c| c.name == canonical)
            .and_then(|c| c.default_value.as_deref())
            .map(|d| {
                if unit == Some("ms") {
                    format_duration("nodejs", d)
                } else {
                    d.to_string()
                }
            });
        configs.insert(
            canonical.to_string(),
            BindingConfigMeta {
                name: js_name.to_string(),
                type_name: js_type.to_string(),
                unit: unit.map(ToString::to_string),
                default,
            },
        );
    }

    let full = if matches!(
        layer.slug.as_str(),
        "retry" | "timeout" | "concurrent-limit"
    ) {
        let ctor = if layer.slug == "concurrent-limit" {
            "new layers.ConcurrentLimitLayer(16)"
        } else {
            &format!("new layers.{}()", layer.name)
        };
        let mut out =
            format!("import {{ Operator, layers }} from \"opendal\";\n\nconst layer = {ctor};\n");
        for &(canonical, js_name, _, _) in supported_options {
            if canonical == "permits" {
                continue;
            }
            if let Some(f) = layer.configs.iter().find(|c| c.name == canonical) {
                out.push_str(&comment_block(&f.comments, "", "// "));
                let val = format_typed_value("nodejs", f, sample_value(f));
                out.push_str(&format!("// layer.{js_name} = {val};\n"));
            }
        }
        out.push_str("const op = new Operator(\"memory\").layer(layer.build());");
        Some(out)
    } else {
        None
    };

    let note = if layer.slug == "logging" {
        Some(
            "The Node.js example requires a binding built from OpenDAL's main branch. The npm package `opendal@0.50.0` supports neither `output` nor `onLog`."
                .to_string(),
        )
    } else {
        None
    };

    Some(LayerExample {
        binding: "nodejs".to_string(),
        language: "javascript".to_string(),
        minimal,
        full,
        registry,
        note,
        configs,
    })
}

fn render_ruby(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let (supported_options, minimal): (&[OptionSpec], String) = match layer.slug.as_str() {
            "concurrent-limit" => (
                &[("permits", "permits", "Integer", None)],
                "require \"opendal\"\n\nop = OpenDal::Operator.new(\"memory\", {})\nop = op.middleware(OpenDal::Middleware::ConcurrentLimit.new(16))".to_string(),
            ),
            "retry" => (
                &[],
                "require \"opendal\"\n\nop = OpenDal::Operator.new(\"memory\", {})\nop = op.middleware(OpenDal::Middleware::Retry.new)".to_string(),
            ),
            "throttle" => (
                &[
                    ("bandwidth", "bandwidth", "Integer", Some("bytes/sec")),
                    ("burst", "burst", "Integer", Some("bytes")),
                ],
                "require \"opendal\"\n\nop = OpenDal::Operator.new(\"memory\", {})\nop = op.middleware(OpenDal::Middleware::Throttle.new(1_048_576, 8_388_608))".to_string(),
            ),
            "timeout" => (
                &[
                    ("timeout", "timeout", "Float", Some("seconds")),
                    ("io_timeout", "io_timeout", "Float", Some("seconds")),
                ],
                "require \"opendal\"\n\nop = OpenDal::Operator.new(\"memory\", {})\nop = op.middleware(OpenDal::Middleware::Timeout.new(10, 30))".to_string(),
            ),
            _ => return None,
        };

    let mut configs = BTreeMap::new();
    for &(canonical, rb_name, rb_type, unit) in supported_options {
        let default = layer
            .configs
            .iter()
            .find(|c| c.name == canonical)
            .and_then(|c| c.default_value.as_deref())
            .map(|d| {
                if unit == Some("seconds") {
                    format_duration("ruby", d)
                } else {
                    d.to_string()
                }
            });
        configs.insert(
            canonical.to_string(),
            BindingConfigMeta {
                name: rb_name.to_string(),
                type_name: rb_type.to_string(),
                unit: unit.map(ToString::to_string),
                default,
            },
        );
    }

    Some(LayerExample {
        binding: "ruby".to_string(),
        language: "ruby".to_string(),
        minimal,
        full: None,
        registry,
        note: None,
        configs,
    })
}

fn render_go(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let (supported_options, minimal): (&[(&str, &str, &str)], String) = match layer.slug.as_str() {
        "retry" => (
            &[
                ("jitter", "RetryJitter()", "RetryOption"),
                ("factor", "RetryFactor", "float64"),
                ("min_delay", "RetryMinDelay", "time.Duration"),
                ("max_delay", "RetryMaxDelay", "time.Duration"),
                ("max_times", "RetryMaxTimes", "int"),
            ],
            "op, err := opendal.NewOperator(\n    \"memory\", opendal.OperatorOptions{},\n    opendal.WithRetry(opendal.RetryMaxTimes(3)),\n)\nif err != nil {\n    log.Fatal(err)\n}\ndefer op.Close()".to_string(),
        ),
        "timeout" => (
            &[
                ("timeout", "timeout", "time.Duration"),
                ("io_timeout", "ioTimeout", "time.Duration"),
            ],
            "op, err := opendal.NewOperator(\n    \"memory\", opendal.OperatorOptions{},\n    opendal.WithTimeout(10*time.Second, 30*time.Second),\n)\nif err != nil {\n    log.Fatal(err)\n}\ndefer op.Close()".to_string(),
        ),
        _ => return None,
    };

    let mut configs = BTreeMap::new();
    for &(canonical, go_name, go_type) in supported_options {
        let default = layer
            .configs
            .iter()
            .find(|c| c.name == canonical)
            .and_then(|c| c.default_value.as_deref())
            .map(|d| {
                if go_type == "time.Duration" {
                    format_duration("go", d)
                } else {
                    d.to_string()
                }
            });
        configs.insert(
            canonical.to_string(),
            BindingConfigMeta {
                name: go_name.to_string(),
                type_name: go_type.to_string(),
                unit: None,
                default,
            },
        );
    }

    let full = if layer.slug == "retry" {
        let mut out = String::from(
            "op, err := opendal.NewOperator(\n    \"memory\", opendal.OperatorOptions{},\n    opendal.WithRetry(\n",
        );
        for &(canonical, go_name, _) in supported_options {
            if let Some(f) = layer.configs.iter().find(|c| c.name == canonical) {
                out.push_str(&comment_block(&f.comments, "        ", "// "));
                if go_name.ends_with("()") {
                    out.push_str(&format!("        // opendal.{go_name},\n"));
                } else {
                    let val = format_typed_value("go", f, sample_value(f));
                    out.push_str(&format!("        // opendal.{go_name}({val}),\n"));
                }
            }
        }
        out.push_str("    ),\n)");
        Some(out)
    } else {
        None
    };

    Some(LayerExample {
        binding: "go".to_string(),
        language: "go".to_string(),
        minimal,
        full,
        registry,
        note: None,
        configs,
    })
}

fn render_c(layer: &Layer, has_registry: bool, registry: Option<String>) -> Option<LayerExample> {
    if !has_registry {
        return None;
    }
    let reg_name = layer.registry_name.as_deref()?;

    let mut configs = BTreeMap::new();
    for f in layer.configs.iter().filter(|c| c.registry_key.is_some()) {
        let key = f.registry_key.as_deref().unwrap();
        configs.insert(
            f.name.clone(),
            BindingConfigMeta {
                name: format!("layer.{reg_name}.{key}"),
                type_name: format!("string ({})", f.value_type.display_name()),
                unit: None,
                default: f.default_value.clone(),
            },
        );
    }

    // Minimal C snippet sets `layers=<reg_name>` plus required/showcase options.
    let mut settings: Vec<(String, String)> = vec![("layers".to_string(), reg_name.to_string())];
    match layer.slug.as_str() {
        "capability-override" => {
            settings.push((
                "layer.capability_override.overrides".to_string(),
                "write_with_if_not_exists=false".to_string(),
            ));
        }
        "concurrent-limit" => {
            settings.push((
                "layer.concurrent_limit.permits".to_string(),
                "16".to_string(),
            ));
        }
        "retry" => {
            settings.push(("layer.retry.max_times".to_string(), "3".to_string()));
        }
        "timeout" => {
            settings.push(("layer.timeout.timeout".to_string(), "10s".to_string()));
            settings.push(("layer.timeout.io_timeout".to_string(), "30s".to_string()));
        }
        _ => {
            for f in layer
                .configs
                .iter()
                .filter(|c| c.registry_key.is_some() && c.required)
            {
                let key = f.registry_key.as_deref().unwrap();
                settings.push((
                    format!("layer.{reg_name}.{key}"),
                    sample_value(f).to_string(),
                ));
            }
        }
    }

    let mut minimal =
        String::from("opendal_operator_options *opts = opendal_operator_options_new();\n");
    for (k, v) in settings {
        minimal.push_str(&format!(
            "opendal_operator_options_set(opts, \"{k}\", \"{v}\");\n"
        ));
    }
    minimal.push_str(
        "\nopendal_operator *op = NULL;\n\
opendal_error *err = opendal_operator_new_with_layers(\"memory\", opts, NULL, &op);\n\
opendal_operator_options_free(opts);\n\
if (err) {\n\
    opendal_error_free(err);\n\
    return 1;\n\
}\n\
// Use op here.\n\
opendal_operator_free(op);",
    );

    let full = if layer.configs.iter().any(|c| c.registry_key.is_some()) {
        registry.clone()
    } else {
        None
    };

    Some(LayerExample {
        binding: "c".to_string(),
        language: "c".to_string(),
        minimal,
        full,
        registry: None, // C's primary API already uses the registry options.
        note: None,
        configs,
    })
}

fn render_cpp(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let (supported_options, minimal): (&[(&str, &str, &str)], String) = match layer.slug.as_str() {
        "retry" => (
            &[
                ("jitter", "jitter", "bool"),
                ("factor", "factor", "float"),
                ("min_delay", "min_delay", "std::chrono::nanoseconds"),
                ("max_delay", "max_delay", "std::chrono::nanoseconds"),
                ("max_times", "max_times", "uint64_t"),
            ],
            "std::vector<std::unique_ptr<opendal::OperatorOption>> options;\noptions.push_back(opendal::WithRetry());\nopendal::Operator op(\"memory\", {}, std::move(options));".to_string(),
        ),
        "timeout" => (
            &[
                ("timeout", "timeout", "std::chrono::nanoseconds"),
                ("io_timeout", "io_timeout", "std::chrono::nanoseconds"),
            ],
            "std::vector<std::unique_ptr<opendal::OperatorOption>> options;\noptions.push_back(opendal::WithTimeout(std::chrono::seconds(10), std::chrono::seconds(30)));\nopendal::Operator op(\"memory\", {}, std::move(options));".to_string(),
        ),
        _ => return None,
    };

    let mut configs = BTreeMap::new();
    for &(canonical, cpp_name, cpp_type) in supported_options {
        let default = layer
            .configs
            .iter()
            .find(|c| c.name == canonical)
            .and_then(|c| c.default_value.as_deref())
            .map(|d| {
                if cpp_type.starts_with("std::chrono") {
                    format_duration("cpp", d)
                } else {
                    d.to_string()
                }
            });
        configs.insert(
            canonical.to_string(),
            BindingConfigMeta {
                name: cpp_name.to_string(),
                type_name: cpp_type.to_string(),
                unit: None,
                default,
            },
        );
    }

    let full = if layer.slug == "retry" {
        let mut out = String::from("opendal::RetryConfig retry;\n");
        for &(canonical, cpp_name, _) in supported_options {
            if let Some(f) = layer.configs.iter().find(|c| c.name == canonical) {
                out.push_str(&comment_block(&f.comments, "", "// "));
                let val = format_typed_value("cpp", f, sample_value(f));
                out.push_str(&format!("// retry.{cpp_name} = {val};\n"));
            }
        }
        out.push_str("std::vector<std::unique_ptr<opendal::OperatorOption>> options;\noptions.push_back(opendal::WithRetry(retry));\nopendal::Operator op(\"memory\", {}, std::move(options));");
        Some(out)
    } else {
        None
    };

    Some(LayerExample {
        binding: "cpp".to_string(),
        language: "cpp".to_string(),
        minimal,
        full,
        registry,
        note: None,
        configs,
    })
}

fn render_dotnet(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let (supported_options, minimal): (&[(&str, &str)], String) = match layer.slug.as_str() {
        "capability-override" => (
            &[("overrides", "string")],
            "using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new CapabilityOverrideLayer(\"write_with_if_not_exists=false\"));".to_string(),
        ),
        "concurrent-limit" => (
            &[("permits", "nuint"), ("http_permits", "nuint?")],
            "using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new ConcurrentLimitLayer(16));".to_string(),
        ),
        "mime-guess" => (
            &[],
            "using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new MimeGuessLayer());".to_string(),
        ),
        "retry" => (
            &[
                ("jitter", "bool"),
                ("factor", "float"),
                ("min_delay", "TimeSpan"),
                ("max_delay", "TimeSpan"),
                ("max_times", "nuint"),
            ],
            "using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new RetryLayer { MaxTimes = 3 });".to_string(),
        ),
        "throttle" => (
            &[("bandwidth", "uint"), ("burst", "uint")],
            "using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new ThrottleLayer(1_048_576, 8_388_608));".to_string(),
        ),
        "timeout" => (
            &[("timeout", "TimeSpan"), ("io_timeout", "TimeSpan")],
            "using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new TimeoutLayer {\n    Timeout = System.TimeSpan.FromSeconds(10),\n    IoTimeout = System.TimeSpan.FromSeconds(30),\n});".to_string(),
        ),
        _ => return None,
    };

    let mut configs = BTreeMap::new();
    for &(canonical, cs_type) in supported_options {
        let cs_name = canonical.to_upper_camel_case();
        let default = layer
            .configs
            .iter()
            .find(|c| c.name == canonical)
            .and_then(|c| c.default_value.as_deref())
            .map(|d| {
                if cs_type == "TimeSpan" {
                    format_duration("dotnet", d)
                } else {
                    d.to_string()
                }
            });
        configs.insert(
            canonical.to_string(),
            BindingConfigMeta {
                name: cs_name,
                type_name: cs_type.to_string(),
                unit: None,
                default,
            },
        );
    }

    let full = if matches!(layer.slug.as_str(), "retry" | "timeout") {
        let mut out = format!(
            "using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new {}\n{{\n",
            layer.name
        );
        for &(canonical, _) in supported_options {
            if let Some(f) = layer.configs.iter().find(|c| c.name == canonical) {
                out.push_str(&comment_block(&f.comments, "    ", "// "));
                let cs_name = canonical.to_upper_camel_case();
                let val = format_typed_value("dotnet", f, sample_value(f));
                out.push_str(&format!("    // {cs_name} = {val},\n"));
            }
        }
        out.push_str("});");
        Some(out)
    } else {
        None
    };

    Some(LayerExample {
        binding: "dotnet".to_string(),
        language: "csharp".to_string(),
        minimal,
        full,
        registry,
        note: None,
        configs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generate::layer_parser;
    use crate::workspace_dir;

    #[test]
    fn builds_layers_json_for_all_layers_and_bindings() {
        let ws = workspace_dir();
        let layers = layer_parser::parse(&ws).expect("layers parse");
        let output = build_output(&ws, &layers).expect("build layers output");

        assert_eq!(output.bindings.len(), BINDINGS.len());
        assert_eq!(output.layers.len(), layers.len());

        // Every parsed layer must appear in exactly one catalog category.
        let mut categorized: Vec<&str> = output
            .categories
            .iter()
            .flat_map(|c| c.slugs.iter().copied())
            .collect();
        categorized.sort_unstable();
        let mut actual_slugs: Vec<&str> = output.layers.iter().map(|l| l.slug.as_str()).collect();
        actual_slugs.sort_unstable();
        assert_eq!(categorized, actual_slugs);

        for layer in &output.layers {
            assert!(
                !layer.examples.is_empty() && layer.examples[0].binding == "rust",
                "layer {} must start with a rust example",
                layer.slug
            );

            // Every per-binding config key must correspond to a canonical config on the layer.
            let canonical_names: HashSet<&str> =
                layer.configs.iter().map(|c| c.name.as_str()).collect();
            for example in &layer.examples {
                for key in example.configs.keys() {
                    assert!(
                        canonical_names.contains(key.as_str()),
                        "layer {} binding {} references unknown config `{key}`",
                        layer.slug,
                        example.binding
                    );
                }
            }
        }

        let retry = output
            .layers
            .iter()
            .find(|l| l.slug == "retry")
            .expect("retry layer");
        let bindings: Vec<&str> = retry.examples.iter().map(|e| e.binding.as_str()).collect();
        assert_eq!(
            bindings,
            vec![
                "rust", "java", "python", "nodejs", "ruby", "go", "c", "cpp", "dotnet"
            ]
        );

        let py = retry
            .examples
            .iter()
            .find(|e| e.binding == "python")
            .expect("python retry");
        assert_eq!(py.configs["min_delay"].unit.as_deref(), Some("seconds"));
        assert!(py.registry.is_some());

        let node = retry
            .examples
            .iter()
            .find(|e| e.binding == "nodejs")
            .expect("nodejs retry");
        assert_eq!(node.configs["min_delay"].name, "minDelay");
        assert_eq!(node.configs["min_delay"].unit.as_deref(), Some("ms"));
    }

    #[test]
    fn duration_formatting_matches_each_language() {
        assert_eq!(
            format_duration("rust", "500ms"),
            "Duration::from_millis(500)"
        );
        assert_eq!(format_duration("java", "60s"), "Duration.ofSeconds(60)");
        assert_eq!(format_duration("python", "500ms"), "0.5");
        assert_eq!(format_duration("nodejs", "10s"), "10_000");
        assert_eq!(format_duration("go", "1s"), "1*time.Second");
        assert_eq!(format_duration("cpp", "30s"), "std::chrono::seconds(30)");
        assert_eq!(format_duration("dotnet", "10s"), "TimeSpan.FromSeconds(10)");
    }
}
