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
use heck::ToUpperCamelCase;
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
    /// Additional binding-specific options that do not map to a Rust layer setter
    /// (for example Node.js `LoggingLayerOptions`: `output`, `level`, `onLog`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    extra_configs: Vec<BindingExtraConfig>,
}

#[derive(Clone, Serialize)]
struct BindingExtraConfig {
    name: String,
    #[serde(rename = "type")]
    type_name: String,
    required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    default: Option<String>,
    comments: String,
}

#[derive(Clone, Default, Serialize)]
struct BindingConfigMeta {
    /// Option identifier or method name as spelled in this binding.
    name: String,
    /// Native type name in this binding (e.g. `Duration`, `TimeSpan`, `float`).
    #[serde(rename = "type")]
    type_name: String,
    /// Unit when the binding encodes a duration/size in a raw numeric type (e.g. `seconds`, `ms`).
    #[serde(skip_serializing_if = "Option::is_none")]
    unit: Option<String>,
    /// Required constructor arguments have no implicit default in this binding.
    #[serde(skip_serializing_if = "Option::is_none")]
    required: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    comments: Option<&'static str>,
    /// Formatted default literal in this binding.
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

fn string_literal(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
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
        LayerConfigType::String | LayerConfigType::Enum => {
            let lit = string_literal(raw);
            if binding == "rust" && field.takes_owned_string {
                format!("{lit}.to_string()")
            } else {
                lit
            }
        }
        LayerConfigType::Duration => format_duration(binding, raw),
        LayerConfigType::FloatList => format!("vec!{raw}"),
        LayerConfigType::StringList => {
            let lit = string_literal(raw);
            if binding == "rust" && field.takes_owned_string {
                format!("{lit}.to_string()")
            } else {
                lit
            }
        }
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
                out.push_str(&format!(
                    "{prefix}({}.to_string(), {}.to_string()),\n",
                    string_literal(&k),
                    string_literal(&v),
                ));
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
                out.push_str(&format!(
                    "{prefix}config.put({}, {});\n",
                    string_literal(&k),
                    string_literal(&v),
                ));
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
                out.push_str(&format!(
                    "{prefix}{}: {},\n",
                    string_literal(&k),
                    string_literal(&v),
                ));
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
                out.push_str(&format!(
                    "{prefix}{}: {},\n",
                    string_literal(&k),
                    string_literal(&v),
                ));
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
                let val = string_literal(&v).replace('#', "\\#");
                out.push_str(&format!("{prefix}{} => {val},\n", string_literal(&k)));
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
                out.push_str(&format!(
                    "{prefix}{}: {},\n",
                    string_literal(&k),
                    string_literal(&v),
                ));
            }
            out.push_str("})");
            out
        }
        "c" => {
            let mut out = String::from(
                "#include \"opendal.h\"\n\nopendal_operator_options *opts = opendal_operator_options_new();\n",
            );
            for (k, v, active, doc) in entries {
                if !doc.is_empty() {
                    out.push_str(&format!("// {doc}\n"));
                }
                let prefix = if active { "" } else { "// " };
                out.push_str(&format!(
                    "{prefix}opendal_operator_options_set(opts, {}, {});\n",
                    string_literal(&k),
                    string_literal(&v),
                ));
            }
            out.push_str(concat!(
                "\nopendal_operator *op = NULL;\n",
                "opendal_error *err = opendal_operator_new_with_layers(\"memory\", opts, NULL, &op);\n",
                "opendal_operator_options_free(opts);\n",
                "if (err) {\n",
                "    opendal_error_free(err);\n",
                "    return 1;\n",
                "}\n",
                "// Use op here.\n",
                "opendal_operator_free(op);",
            ));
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
                out.push_str(&format!(
                    "{prefix}{{{}, {}}},\n",
                    string_literal(&k),
                    string_literal(&v),
                ));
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
                out.push_str(&format!(
                    "{prefix}[{}] = {},\n",
                    string_literal(&k),
                    string_literal(&v),
                ));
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
                type_name: c.rust_type.clone(),
                unit: None,
                default: formatted_default,
                ..Default::default()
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
        _ if layer.ctor.is_unit_struct => {
            format!("use opendal::layers::{name};\n\nlet op = op.layer({name});")
        }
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
        extra_configs: Vec::new(),
    }
}

fn format_rust_setter_call(layer_slug: &str, f: &LayerConfigField) -> String {
    if f.rust_method == "with_jitter" || f.rust_method.starts_with("without_") {
        format!(".{}()", f.rust_method)
    } else if f.value_type == LayerConfigType::Enum && layer_slug == "checksum" {
        ".with_write_fast()".to_string()
    } else {
        let val = format_typed_value("rust", f, sample_value(f));
        format!(".{}({val})", f.rust_method)
    }
}

fn render_rust_full(layer: &Layer) -> Option<String> {
    let setters: Vec<&LayerConfigField> = layer
        .configs
        .iter()
        .filter(|c| c.rust_method != "new" && c.rust_method != "from_overrides")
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

    // Mutating `&mut self` methods (such as `ImmutableIndexLayer::insert`) cannot be chained.
    if setters.iter().all(|c| c.mut_ref_self) {
        if !layer.ctor.has_zero_arg_new {
            return None;
        }
        out.push_str(&format!("let mut layer = {}::new();\n", layer.name));
        for f in setters {
            out.push_str(&comment_block(&f.comments, "", "// "));
            let call = format_rust_setter_call(&layer.slug, f);
            out.push_str(&format!("// layer{call};\n"));
        }
        out.push_str("let op = op.layer(layer);");
        return Some(out);
    }

    // Builder-configured layers derive their open/close syntax from the parsed AST.
    if setters.iter().all(|c| c.is_builder_method) {
        if !layer.ctor.has_builder {
            return None;
        }
        let terminals = &layer.ctor.builder_terminals;
        let (preamble, terminal) =
            if let Some(t) = terminals.iter().find(|t| t.method == "register_global") {
                let q = if t.returns_result { "?" } else { "" };
                (String::new(), format!("    .register_global(){q};"))
            } else if let Some(t) = terminals.iter().find(|t| t.method == "register_default") {
                let q = if t.returns_result { "?" } else { "" };
                (String::new(), format!("    .register_default(){q};"))
            } else if let Some(t) = terminals.iter().find(|t| t.method == "build") {
                let q = if t.returns_result { "?" } else { "" };
                (String::new(), format!("    .build(){q};"))
            } else {
                let t = terminals.iter().find(|t| t.method == "register")?;
                let q = if t.returns_result { "?" } else { "" };
                match layer.slug.as_str() {
                    "prometheus-client" => (
                        "let mut registry = prometheus_client::registry::Registry::default();\n"
                            .to_string(),
                        format!("    .register(&mut registry){q};"),
                    ),
                    "otel-metrics" => (
                        "let meter = opentelemetry::global::meter(\"opendal\");\n".to_string(),
                        format!("    .register(&meter){q};"),
                    ),
                    _ => return None,
                }
            };

        out.push_str(&preamble);
        out.push_str(&format!("let layer = {}::builder()\n", layer.name));
        for f in setters {
            out.push_str(&comment_block(&f.comments, "    ", "// "));
            let call = format_rust_setter_call(&layer.slug, f);
            out.push_str(&format!("    // {call}\n"));
        }
        out.push_str(&format!("{terminal}\nlet op = op.layer(layer);"));
        return Some(out);
    }

    // Fluent `mut self -> Self` setters directly on the layer struct.
    let open = match layer.slug.as_str() {
        "cache" => format!(
            "let cache = opendal::Operator::new(opendal::services::Memory::default())?;\nlet layer = {}::new(cache)?\n",
            layer.name
        ),
        "concurrent-limit" => format!("let layer = {}::new(16)\n", layer.name),
        _ if layer.ctor.has_zero_arg_new => format!("let layer = {}::new()\n", layer.name),
        _ => return None,
    };

    out.push_str(&open);
    for f in setters {
        out.push_str(&comment_block(&f.comments, "    ", "// "));
        let call = format_rust_setter_call(&layer.slug, f);
        out.push_str(&format!("    // {call}\n"));
    }
    out.push_str("    ;\nlet op = op.layer(layer);");
    Some(out)
}

/// `(canonical_name, binding_name, binding_type, optional_unit)`
type OptionSpec = (
    &'static str,
    &'static str,
    &'static str,
    Option<&'static str>,
);

fn java_wrap(layer_expr: &str) -> String {
    format!(
        concat!(
            "import org.apache.opendal.AsyncOperator;\n",
            "import org.apache.opendal.layer.*;\n\n",
            "try (AsyncOperator base = AsyncOperator.of(\"memory\", java.util.Collections.emptyMap());\n",
            "     AsyncOperator op = base.layer({layer_expr})) {{\n",
            "    // Use op here.\n",
            "}}",
        ),
        layer_expr = layer_expr
    )
}

fn render_java(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let supported_options: &[OptionSpec] = match layer.slug.as_str() {
        "cache" => &[
            ("cache", "cache", "AsyncOperator / Operator", None),
            ("chunk_size", "chunkSize", "long", Some("bytes")),
            ("ttl", "ttl", "java.time.Duration", None),
        ],
        "capability-override" => &[("overrides", "overrides", "String", None)],
        "chaos" => &[("error_ratio", "errorRatio", "double", None)],
        "concurrent-limit" => &[
            ("permits", "permits", "long", None),
            ("read_permits", "readPermits", "long", None),
            ("write_permits", "writePermits", "long", None),
            ("list_permits", "listPermits", "long", None),
            ("http_permits", "httpPermits", "long", None),
        ],
        "hedge" => &[
            ("delay", "delay", "java.time.Duration", None),
            ("stat_delay", "statDelay", "java.time.Duration", None),
            ("read_delay", "readDelay", "java.time.Duration", None),
            ("max_hedges", "maxHedges", "int", None),
            ("hedge_stat", "hedgeStat", "boolean", None),
            ("hedge_read", "hedgeRead", "boolean", None),
        ],
        "immutable-index" => &[("keys", "keys", "String...", None)],
        "logging" | "mime-guess" | "sanity-check" => &[],
        "retry" => &[
            ("jitter", "jitter", "boolean", None),
            ("factor", "factor", "float", None),
            ("min_delay", "minDelay", "java.time.Duration", None),
            ("max_delay", "maxDelay", "java.time.Duration", None),
            ("max_times", "maxTimes", "long", None),
        ],
        "route" => &[("route", "route", "String, AsyncOperator / Operator", None)],
        "tail-cut" => &[
            ("percentile", "percentile", "int", None),
            ("safety_factor", "safetyFactor", "double", None),
            ("window", "window", "java.time.Duration", None),
            ("min_samples", "minSamples", "int", None),
            ("min_deadline", "minDeadline", "java.time.Duration", None),
            ("max_deadline", "maxDeadline", "java.time.Duration", None),
        ],
        "throttle" => &[
            ("bandwidth", "bandwidth", "long", Some("bytes/sec")),
            ("burst", "burst", "long", Some("bytes")),
        ],
        "timeout" => &[
            ("timeout", "timeout", "java.time.Duration", None),
            ("io_timeout", "ioTimeout", "java.time.Duration", None),
            (
                "operation_timeout",
                "operationTimeout",
                "Operation, java.time.Duration",
                None,
            ),
        ],
        _ => return None,
    };

    let mut configs = BTreeMap::new();
    for &(canonical, java_name, java_type, unit) in supported_options {
        if let Some(field) = layer.configs.iter().find(|c| c.name == canonical) {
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
                    name: java_name.to_string(),
                    type_name: java_type.to_string(),
                    unit: unit.map(ToString::to_string),
                    default: formatted_default,
                    ..Default::default()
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
        extra_configs: Vec::new(),
    })
}

fn render_java_builder_full(layer: &Layer, options: &[OptionSpec]) -> String {
    let fields: Vec<(&LayerConfigField, &str)> = options
        .iter()
        .filter_map(|&(canonical, java_name, _, _)| {
            layer
                .configs
                .iter()
                .find(|c| c.name == canonical)
                .map(|c| (c, java_name))
        })
        .filter(|(c, _)| {
            !matches!(
                c.value_type,
                LayerConfigType::Custom | LayerConfigType::Operator
            )
        })
        .collect();
    let uses_duration = fields
        .iter()
        .any(|(f, _)| f.value_type == LayerConfigType::Duration);
    let mut out = String::new();
    if uses_duration {
        out.push_str("import java.time.Duration;\n");
    }
    out.push_str(&format!(
        "import java.util.Collections;\nimport org.apache.opendal.AsyncOperator;\nimport org.apache.opendal.layer.{};\n\n",
        layer.name
    ));
    let builder_open = if layer.slug == "concurrent-limit" {
        format!("{} layer = {}.builder(16)\n", layer.name, layer.name)
    } else {
        format!("{} layer = {}.builder()\n", layer.name, layer.name)
    };
    out.push_str(&builder_open);
    for (f, method) in fields {
        if layer.slug == "concurrent-limit" && f.name == "permits" {
            continue;
        }
        out.push_str(&comment_block(&f.comments, "    ", "// "));
        let val = format_typed_value("java", f, sample_value(f));
        out.push_str(&format!("    // .{method}({val})\n"));
    }
    out.push_str(
        "    .build();\ntry (AsyncOperator base = AsyncOperator.of(\"memory\", Collections.emptyMap());\n     AsyncOperator op = base.layer(layer)) {\n    // Use op here.\n}",
    );
    out
}

fn render_python(layer: &Layer, registry: Option<String>) -> Option<LayerExample> {
    let (supported_options, minimal): (&[OptionSpec], String) = match layer.slug.as_str() {
            "capability-override" => (
                &[("overrides", "overrides", "str", None)],
                "import opendal\n\nop = opendal.Operator(\"memory\")\nop = op.layer(opendal.layers.CapabilityOverrideLayer(\"write_with_if_not_exists=false\"))".to_string(),
            ),
            "concurrent-limit" => (
                &[
                    ("permits", "limit", "int", None),
                    ("read_permits", "read_permits", "int", None),
                    ("write_permits", "write_permits", "int", None),
                    ("list_permits", "list_permits", "int", None),
                ],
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
                ..Default::default()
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
        extra_configs: Vec::new(),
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
                ..Default::default()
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
    } else if layer.slug == "logging" {
        Some(
            concat!(
                "import { Operator, layers } from \"opendal\";\n\n",
                "const layer = new layers.LoggingLayer({\n",
                "  // Write formatted events to stderr (`true` or `'stderr'`) or append to a `file://` URL.\n",
                "  // output: true,\n",
                "  // Minimum severity to emit: `debug`, `warn`, or `error`.\n",
                "  // level: \"debug\",\n",
                "  // Callback invoked on the Node.js event loop for each redacted operation event.\n",
                "  // onLog(event) { console.log(event); },\n",
                "});\n",
                "const op = new Operator(\"memory\").layer(layer.build());",
            )
            .to_string(),
        )
    } else {
        None
    };

    let extra_configs = if layer.slug == "logging" {
        vec![
            BindingExtraConfig {
                name: "output".to_string(),
                type_name: "boolean | 'stderr' | `file://${string}`".to_string(),
                required: false,
                default: None,
                comments: "Write formatted events to stderr (`true` or `'stderr'`) or append to a `file://` URL.".to_string(),
            },
            BindingExtraConfig {
                name: "level".to_string(),
                type_name: "'debug' | 'warn' | 'error'".to_string(),
                required: false,
                default: Some("'debug'".to_string()),
                comments: "Minimum severity to emit: `debug`, `warn`, or `error`.".to_string(),
            },
            BindingExtraConfig {
                name: "onLog".to_string(),
                type_name: "(event: LogEvent) => void".to_string(),
                required: false,
                default: None,
                comments: "Callback invoked on the Node.js event loop for each structured, redacted operation event.".to_string(),
            },
        ]
    } else {
        Vec::new()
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
        extra_configs,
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
        let required = layer.slug == "timeout";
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
                required: required.then_some(true),
                comments: None,
                default: default.filter(|_| !required),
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
        extra_configs: Vec::new(),
    })
}

const POSITIVE_RETRIES: &str = "Set the maximum number of retries per wrapped I/O method call, excluding the first attempt. The value must be positive.";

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
            "import (\n\t\"log\"\n\n\topendal \"github.com/apache/opendal/bindings/go\"\n)\n\nop, err := opendal.NewOperator(\n\t\"memory\", opendal.OperatorOptions{},\n\topendal.WithRetry(opendal.RetryMaxTimes(3)),\n)\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer op.Close()".to_string(),
        ),
        "timeout" => (
            &[
                ("timeout", "timeout", "time.Duration"),
                ("io_timeout", "ioTimeout", "time.Duration"),
            ],
            "import (\n\t\"log\"\n\t\"time\"\n\n\topendal \"github.com/apache/opendal/bindings/go\"\n)\n\nop, err := opendal.NewOperator(\n\t\"memory\", opendal.OperatorOptions{},\n\topendal.WithTimeout(10*time.Second, 30*time.Second),\n)\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer op.Close()".to_string(),
        ),
        _ => return None,
    };

    let mut configs = BTreeMap::new();
    for &(canonical, go_name, go_type) in supported_options {
        let required = layer.slug == "timeout";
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
                required: required.then_some(true),
                comments: (canonical == "max_times").then_some(POSITIVE_RETRIES),
                default: default.filter(|_| !required),
            },
        );
    }

    let full = if layer.slug == "retry" {
        let mut out = String::from(
            "import (\n\t\"log\"\n\t// \"time\" // Uncomment for RetryMinDelay or RetryMaxDelay.\n\n\topendal \"github.com/apache/opendal/bindings/go\"\n)\n\nop, err := opendal.NewOperator(\n\t\"memory\", opendal.OperatorOptions{},\n\topendal.WithRetry(\n",
        );
        for &(canonical, go_name, _) in supported_options {
            if let Some(f) = layer.configs.iter().find(|c| c.name == canonical) {
                let comments = configs[canonical].comments.unwrap_or(&f.comments);
                out.push_str(&comment_block(comments, "\t\t", "// "));
                if go_name.ends_with("()") {
                    out.push_str(&format!("\t\t// opendal.{go_name},\n"));
                } else {
                    let val = format_typed_value("go", f, sample_value(f));
                    out.push_str(&format!("\t\t// opendal.{go_name}({val}),\n"));
                }
            }
        }
        out.push_str("\t),\n)\nif err != nil {\n\tlog.Fatal(err)\n}\ndefer op.Close()");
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
        extra_configs: Vec::new(),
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
                ..Default::default()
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

    let mut minimal = String::from(
        "#include \"opendal.h\"\n\nopendal_operator_options *opts = opendal_operator_options_new();\n",
    );
    for (k, v) in settings {
        minimal.push_str(&format!(
            "opendal_operator_options_set(opts, {}, {});\n",
            string_literal(&k),
            string_literal(&v),
        ));
    }
    minimal.push_str(concat!(
        "\nopendal_operator *op = NULL;\n",
        "opendal_error *err = opendal_operator_new_with_layers(\"memory\", opts, NULL, &op);\n",
        "opendal_operator_options_free(opts);\n",
        "if (err) {\n",
        "    opendal_error_free(err);\n",
        "    return 1;\n",
        "}\n",
        "// Use op here.\n",
        "opendal_operator_free(op);",
    ));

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
        extra_configs: Vec::new(),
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
            "#include <memory>\n#include <vector>\n#include \"opendal.hpp\"\n\nstd::vector<std::unique_ptr<opendal::OperatorOption>> options;\noptions.push_back(opendal::WithRetry());\nopendal::Operator op(\"memory\", {}, std::move(options));".to_string(),
        ),
        "timeout" => (
            &[
                ("timeout", "timeout", "std::chrono::nanoseconds"),
                ("io_timeout", "io_timeout", "std::chrono::nanoseconds"),
            ],
            "#include <chrono>\n#include <memory>\n#include <vector>\n#include \"opendal.hpp\"\n\nstd::vector<std::unique_ptr<opendal::OperatorOption>> options;\noptions.push_back(opendal::WithTimeout(std::chrono::seconds(10), std::chrono::seconds(30)));\nopendal::Operator op(\"memory\", {}, std::move(options));".to_string(),
        ),
        _ => return None,
    };

    let mut configs = BTreeMap::new();
    for &(canonical, cpp_name, cpp_type) in supported_options {
        let required = layer.slug == "timeout";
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
                required: required.then_some(true),
                comments: (canonical == "max_times").then_some(POSITIVE_RETRIES),
                default: default.filter(|_| !required),
            },
        );
    }

    let full = if layer.slug == "retry" {
        let mut out = String::from(
            "#include <chrono>\n#include <memory>\n#include <vector>\n#include \"opendal.hpp\"\n\nopendal::RetryConfig retry;\n",
        );
        for &(canonical, cpp_name, _) in supported_options {
            if let Some(f) = layer.configs.iter().find(|c| c.name == canonical) {
                let comments = configs[canonical].comments.unwrap_or(&f.comments);
                out.push_str(&comment_block(comments, "", "// "));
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
        extra_configs: Vec::new(),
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
            "using System;\nusing OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new TimeoutLayer {\n    Timeout = TimeSpan.FromSeconds(10),\n    IoTimeout = TimeSpan.FromSeconds(30),\n});".to_string(),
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
                ..Default::default()
            },
        );
    }

    let full = if matches!(layer.slug.as_str(), "retry" | "timeout") {
        let uses_timespan = supported_options.iter().any(|(_, ty)| *ty == "TimeSpan");
        let mut out = String::new();
        if uses_timespan {
            out.push_str("using System;\n");
        }
        out.push_str(&format!(
            "using OpenDAL;\nusing OpenDAL.Layer;\n\nusing var baseOp = new Operator(\"memory\");\nusing var op = baseOp.WithLayer(new {}\n{{\n",
            layer.name
        ));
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
        extra_configs: Vec::new(),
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

    fn parse_rust_body(label: &str, snippet: &str) {
        let wrapped = format!(
            "async fn _check(op: opendal::Operator) -> opendal::Result<()> {{\n{snippet}\nOk(())\n}}"
        );
        syn::parse_str::<syn::ItemFn>(&wrapped)
            .unwrap_or_else(|err| panic!("invalid Rust syntax in {label}: {err}\n{snippet}"));
    }

    /// Uncomment copy-and-trim option lines (e.g. `// .with_foo(...)`, `// layer.insert(...)`,
    /// `// ("layer.foo.bar".to_string(), ...),`) while keeping doc comments commented.
    fn uncomment_rust_options(snippet: &str) -> String {
        snippet
            .lines()
            .map(|line| {
                let trimmed = line.trim_start();
                if let Some(rest) = trimmed.strip_prefix("// ")
                    && (rest.starts_with('.')
                        || rest.starts_with("layer.")
                        || rest.starts_with("(\""))
                {
                    let indent = &line[..line.len() - trimmed.len()];
                    return format!("{indent}{rest}");
                }
                line.to_string()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn all_generated_rust_snippets_parse_with_syn_and_match_ast() {
        let ws = workspace_dir();
        let parsed = layer_parser::parse(&ws).expect("layers parse");
        let output = build_output(&ws, &parsed).expect("build layers output");

        for (raw, doc) in parsed.iter().zip(output.layers.iter()) {
            let rust = doc
                .examples
                .iter()
                .find(|e| e.binding == "rust")
                .expect("rust example");

            parse_rust_body(&format!("{} minimal", doc.slug), &rust.minimal);

            if !raw.ctor.has_new {
                let bad_call = format!("{}::new(", raw.name);
                assert!(
                    !rust.minimal.contains(&bad_call),
                    "{} minimal calls `{bad_call}` but struct has no `pub fn new`",
                    doc.slug
                );
                if let Some(full) = &rust.full {
                    assert!(
                        !full.contains(&bad_call),
                        "{} full calls `{bad_call}` but struct has no `pub fn new`",
                        doc.slug
                    );
                }
            }

            if let Some(full) = &rust.full {
                parse_rust_body(&format!("{} full", doc.slug), full);
                let active = uncomment_rust_options(full);
                parse_rust_body(&format!("{} full (uncommented)", doc.slug), &active);

                // Ensure `&mut self` mutators are never chained with a leading dot.
                for field in raw.configs.iter().filter(|f| f.mut_ref_self) {
                    let chained = format!("// .{}(", field.rust_method);
                    assert!(
                        !full.contains(&chained),
                        "{} full chains `&mut self` method `{}`:\n{full}",
                        doc.slug,
                        field.rust_method
                    );
                }
            }

            if let Some(registry) = &rust.registry {
                parse_rust_body(&format!("{} registry", doc.slug), registry);
                let active = uncomment_rust_options(registry);
                parse_rust_body(&format!("{} registry (uncommented)", doc.slug), &active);

                // Every tuple in `Operator::via_iter` must pass `(String, String)`.
                for line in active.lines() {
                    let t = line.trim();
                    if t.starts_with("(\"") {
                        assert!(
                            t.contains(".to_string(), ") && t.ends_with(".to_string()),"),
                            "{} registry tuple must use `.to_string()` on both elements: {t}",
                            doc.slug
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn generated_binding_snippets_preserve_invariants() {
        let ws = workspace_dir();
        let parsed = layer_parser::parse(&ws).expect("layers parse");
        let output = build_output(&ws, &parsed).expect("build layers output");

        // `capability-override` must never emit the generic `"..."` placeholder.
        let cap = output
            .layers
            .iter()
            .find(|l| l.slug == "capability-override")
            .expect("capability-override");
        for example in &cap.examples {
            for (kind, text) in [
                ("minimal", Some(example.minimal.as_str())),
                ("full", example.full.as_deref()),
                ("registry", example.registry.as_deref()),
            ] {
                if let Some(code) = text {
                    assert!(
                        !code.contains("\"...\""),
                        "capability-override {} {kind} contains placeholder `\"...\"`:\n{code}",
                        example.binding
                    );
                }
            }
        }

        // Verify cross-language snippet completeness invariants.
        for layer in &output.layers {
            for ex in &layer.examples {
                for (kind, code) in [
                    ("minimal", Some(ex.minimal.as_str())),
                    ("full", ex.full.as_deref()),
                    ("registry", ex.registry.as_deref()),
                ] {
                    let Some(code) = code else { continue };
                    match ex.binding.as_str() {
                        "java" if kind == "full" => {
                            assert!(
                                code.contains("AsyncOperator base ="),
                                "{} java full must declare `base`:\n{code}",
                                layer.slug
                            );
                        }
                        "go" => {
                            assert!(
                                code.contains("import "),
                                "{} go {kind} must include imports:\n{code}",
                                layer.slug
                            );
                            let active = code
                                .lines()
                                .map(str::trim)
                                .filter(|line| !line.starts_with("//"));
                            assert_eq!(
                                active.clone().any(|line| line == "\"time\""),
                                active.clone().any(|line| line.contains("time.")),
                                "{} go {kind} time import must match active code:\n{code}",
                                layer.slug
                            );
                            if code.contains("time.") {
                                assert!(
                                    code.contains("\"time\""),
                                    "{} go {kind} uses `time.` without importing `time`:\n{code}",
                                    layer.slug
                                );
                            }
                        }
                        "c" => {
                            assert!(
                                code.contains("#include \"opendal.h\""),
                                "{} c {kind} must include opendal.h:\n{code}",
                                layer.slug
                            );
                        }
                        "cpp" => {
                            assert!(
                                code.contains("#include \"opendal.hpp\""),
                                "{} cpp {kind} must include opendal.hpp:\n{code}",
                                layer.slug
                            );
                        }
                        "dotnet" if code.contains("TimeSpan.") => {
                            assert!(
                                code.contains("using System;") || code.contains("System.TimeSpan."),
                                "{} dotnet {kind} uses `TimeSpan` without `using System;`:\n{code}",
                                layer.slug
                            );
                        }
                        _ => {}
                    }
                }
            }
        }

        // Node.js LoggingLayer exposes binding-specific options and version note.
        let logging = output
            .layers
            .iter()
            .find(|l| l.slug == "logging")
            .expect("logging");
        let node_logging = logging
            .examples
            .iter()
            .find(|e| e.binding == "nodejs")
            .expect("nodejs logging");
        let extra_names: Vec<&str> = node_logging
            .extra_configs
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(extra_names, vec!["output", "level", "onLog"]);
        assert!(
            node_logging
                .note
                .as_deref()
                .is_some_and(|n| n.contains("0.50.0"))
        );
    }

    fn pascal_to_kebab(s: &str) -> String {
        let mut out = String::new();
        for (i, ch) in s.chars().enumerate() {
            if ch.is_ascii_uppercase() {
                if i > 0 {
                    out.push('-');
                }
                out.push(ch.to_ascii_lowercase());
            } else {
                out.push(ch);
            }
        }
        out
    }

    #[test]
    fn binding_layer_lists_match_binding_sources() {
        let ws = workspace_dir();
        let parsed = layer_parser::parse(&ws).expect("layers parse");
        let output = build_output(&ws, &parsed).expect("build layers output");

        let rendered_slugs = |binding: &str| -> Vec<String> {
            let mut slugs: Vec<String> = output
                .layers
                .iter()
                .filter(|l| l.examples.iter().any(|e| e.binding == binding))
                .map(|l| l.slug.clone())
                .collect();
            slugs.sort();
            slugs
        };

        // Java: `bindings/java/src/main/java/org/apache/opendal/layer/*Layer.java`
        let mut java_expected: Vec<String> =
            fs::read_dir(ws.join("bindings/java/src/main/java/org/apache/opendal/layer"))
                .expect("java layer dir")
                .filter_map(|e| e.ok())
                .filter_map(|e| {
                    let name = e.file_name().into_string().ok()?;
                    let stem = name.strip_suffix("Layer.java")?;
                    Some(pascal_to_kebab(stem))
                })
                .collect();
        java_expected.sort();
        assert_eq!(rendered_slugs("java"), java_expected, "java layer drift");

        // Python: `class *Layer(Layer):` in `bindings/python/python/opendal/layers.pyi`
        let py_src = fs::read_to_string(ws.join("bindings/python/python/opendal/layers.pyi"))
            .expect("python layers.pyi");
        let mut py_expected: Vec<String> = py_src
            .lines()
            .filter_map(|l| l.trim().strip_prefix("class "))
            .filter_map(|l| l.strip_suffix("Layer(Layer):"))
            .map(pascal_to_kebab)
            .collect();
        py_expected.sort();
        assert_eq!(rendered_slugs("python"), py_expected, "python layer drift");

        // Node.js: `pub struct *Layer` in `bindings/nodejs/src/layer.rs`
        let node_src =
            fs::read_to_string(ws.join("bindings/nodejs/src/layer.rs")).expect("nodejs layer.rs");
        let mut node_expected: Vec<String> = node_src
            .lines()
            .filter_map(|l| l.trim().strip_prefix("pub struct "))
            .filter_map(|l| l.split([' ', '{', '<']).next())
            .filter_map(|name| name.strip_suffix("Layer"))
            .filter(|stem| !stem.is_empty())
            .map(pascal_to_kebab)
            .collect();
        node_expected.sort();
        assert_eq!(
            rendered_slugs("nodejs"),
            node_expected,
            "nodejs layer drift"
        );

        // Ruby: `middleware_module.define_class("...", ...)` in `bindings/ruby/src/middlewares.rs`
        let ruby_src = fs::read_to_string(ws.join("bindings/ruby/src/middlewares.rs"))
            .expect("ruby middlewares.rs");
        let mut ruby_expected: Vec<String> = ruby_src
            .lines()
            .filter_map(|l| l.split("define_class(\"").nth(1))
            .filter_map(|rest| rest.split('"').next())
            .map(pascal_to_kebab)
            .collect();
        ruby_expected.sort();
        assert_eq!(rendered_slugs("ruby"), ruby_expected, "ruby layer drift");

        // Go: `func With*(...) OperatorOption` in `bindings/go/layer.go`
        let go_src = fs::read_to_string(ws.join("bindings/go/layer.go")).expect("go layer.go");
        let mut go_expected: Vec<String> = go_src
            .lines()
            .filter(|l| l.ends_with("OperatorOption {"))
            .filter_map(|l| l.strip_prefix("func With"))
            .filter_map(|rest| rest.split('(').next())
            .map(pascal_to_kebab)
            .collect();
        go_expected.sort();
        assert_eq!(rendered_slugs("go"), go_expected, "go layer drift");

        // C++: `With*(` returning `OperatorOption` in `bindings/cpp/include/layer.hpp`
        let cpp_src =
            fs::read_to_string(ws.join("bindings/cpp/include/layer.hpp")).expect("cpp layer.hpp");
        let mut cpp_expected: Vec<String> = cpp_src
            .lines()
            .filter_map(|l| {
                l.trim()
                    .strip_prefix("std::unique_ptr<OperatorOption> With")
            })
            .filter_map(|rest| rest.split('(').next())
            .map(pascal_to_kebab)
            .collect();
        cpp_expected.sort();
        assert_eq!(rendered_slugs("cpp"), cpp_expected, "cpp layer drift");

        // .NET: `bindings/dotnet/OpenDAL/Layer/*Layer.cs`
        let mut dotnet_expected: Vec<String> =
            fs::read_dir(ws.join("bindings/dotnet/OpenDAL/Layer"))
                .expect("dotnet layer dir")
                .filter_map(|e| e.ok())
                .filter_map(|e| {
                    let name = e.file_name().into_string().ok()?;
                    let stem = name.strip_suffix("Layer.cs")?;
                    Some(pascal_to_kebab(stem))
                })
                .collect();
        dotnet_expected.sort();
        assert_eq!(
            rendered_slugs("dotnet"),
            dotnet_expected,
            "dotnet layer drift"
        );
    }
}
