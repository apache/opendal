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

//! Generate a single `services.json` that drives the website's per-service
//! configuration documentation.
//!
//! The config fields (keys, types, required, comments) are the universal
//! source of truth shared by every binding, so the data is emitted once per
//! service. On top of that we render ready-to-copy snippets for the bindings
//! whose config-passing API is a plain `String -> String` map, which is the
//! exact shape `via_iter` / `Operator.of(map)` / kwargs / `new Operator(obj)`
//! all expect. Adding a new binding is a matter of adding an entry to
//! [`BINDINGS`] plus a snippet renderer in [`render_examples`].

use crate::generate::parser::{AttrDeprecated, Config, ConfigType, Services, service_feature};
use anyhow::{Context, Result};
use regex::Regex;
use serde::Serialize;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use toml_edit::{DocumentMut, Item};

/// A binding we can render copy-paste snippets for.
struct Binding {
    /// Stable id, also used in the page URL: `/services/<scheme>/<id>`.
    id: &'static str,
    /// Human readable label shown on the language tab.
    label: &'static str,
    /// Prism language id used for syntax highlighting in the code block.
    language: &'static str,
    /// Path (relative to the workspace root) of the binding crate's
    /// `Cargo.toml`, used to learn which services it enables. `None` means the
    /// binding exposes every service (this is the case for the Rust crate
    /// itself, which is the source of all services).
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
];

#[derive(Serialize)]
struct DocsOutput {
    bindings: Vec<BindingMeta>,
    services: Vec<ServiceDoc>,
}

#[derive(Serialize)]
struct BindingMeta {
    id: String,
    label: String,
    language: String,
}

#[derive(Serialize)]
struct ServiceDoc {
    /// Directory name, e.g. `mini_moka`.
    name: String,
    /// The scheme users pass to a binding, e.g. `mini-moka`.
    scheme: String,
    /// Group names in display order (first appearance in the config struct).
    groups: Vec<String>,
    configs: Vec<ConfigDoc>,
    examples: Vec<ServiceExample>,
    #[serde(skip_serializing_if = "Option::is_none")]
    providers: Option<CompatibleProvidersDoc>,
}

#[derive(Serialize)]
struct CompatibleProvidersDoc {
    regional: Vec<RegionalProviderDoc>,
    protocol: Vec<ProtocolProviderDoc>,
    preset_schemes: Vec<String>,
}

#[derive(Serialize)]
struct RegionalProviderDoc {
    provider: String,
    default_host: String,
    addressing: String,
}

#[derive(Serialize)]
struct ProtocolProviderDoc {
    provider: String,
    signing_region: String,
    write_verification: String,
}

#[derive(Serialize)]
struct ConfigDoc {
    name: String,
    /// Friendly type name: `string`, `bool`, `integer`, `duration`, `list`, `map`.
    #[serde(rename = "type")]
    type_name: String,
    required: bool,
    /// Resolved group; defaults to [`DEFAULT_GROUP`] when the field is unmarked.
    group: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    default: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    example: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deprecated: Option<AttrDeprecated>,
    comments: String,
}

/// Group assigned to fields without an explicit `@group` marker.
const DEFAULT_GROUP: &str = "General";

/// Conventional group name for deprecated options; always sorted last.
const DEPRECATED_GROUP: &str = "Deprecated";

#[derive(Serialize)]
struct ServiceExample {
    binding: String,
    language: String,
    minimal: String,
    full: String,
}

pub fn generate(workspace_dir: PathBuf, services: Services) -> Result<()> {
    // Resolve, per binding, the set of `services-*` features it enables.
    let support: Vec<Option<HashSet<String>>> = BINDINGS
        .iter()
        .map(|binding| supported_features(&workspace_dir, binding))
        .collect::<Result<_>>()?;
    let s3_providers = parse_s3_compatible_providers(
        &workspace_dir.join("rust/services/s3/src/compatible_services.md"),
    )?;

    let mut service_docs = Vec::with_capacity(services.len());
    for (name, service) in services {
        let scheme = name.replace('_', "-");
        let feature = service_feature(&name);

        // Preserve source order: the order fields appear in the config struct is
        // the author's logical order (root, bucket, endpoint, credentials, ...),
        // which reads far better than an alphabetical dump.
        let configs = &service.config;

        // Group names in first-appearance order, across all fields (the table
        // shows deprecated fields too, so they participate in group ordering).
        let mut groups: Vec<String> = Vec::new();
        for c in configs {
            let g = c.group.clone().unwrap_or_else(|| DEFAULT_GROUP.to_string());
            if !groups.contains(&g) {
                groups.push(g);
            }
        }
        // Deprecated options are noise for newcomers; always show them last.
        if let Some(pos) = groups.iter().position(|g| g == DEPRECATED_GROUP) {
            let g = groups.remove(pos);
            groups.push(g);
        }

        // Fields usable in a snippet: not deprecated.
        let fields: Vec<Field> = configs
            .iter()
            .filter(|c| c.deprecated.is_none())
            .map(Field::from)
            .collect();
        let grouped = group_fields(&fields, &groups);
        let required: Vec<&Field> = fields.iter().filter(|f| f.required || f.minimal).collect();

        let mut examples = Vec::new();
        for (binding, support) in BINDINGS.iter().zip(support.iter()) {
            if let (Some(set), Some(feature)) = (support, &feature)
                && !set.contains(feature)
            {
                continue;
            }
            let (minimal, full) = render_examples(binding.id, &scheme, &required, &grouped);
            examples.push(ServiceExample {
                binding: binding.id.to_string(),
                language: binding.language.to_string(),
                minimal,
                full,
            });
        }

        let providers = if scheme == "s3" {
            Some(CompatibleProvidersDoc {
                regional: s3_providers
                    .regional
                    .iter()
                    .map(|item| RegionalProviderDoc {
                        provider: item.provider.clone(),
                        default_host: item.default_host.clone(),
                        addressing: item.addressing.clone(),
                    })
                    .collect(),
                protocol: s3_providers
                    .protocol
                    .iter()
                    .map(|item| ProtocolProviderDoc {
                        provider: item.provider.clone(),
                        signing_region: item.signing_region.clone(),
                        write_verification: item.write_verification.clone(),
                    })
                    .collect(),
                preset_schemes: s3_providers.preset_schemes.clone(),
            })
        } else {
            None
        };

        service_docs.push(ServiceDoc {
            name,
            scheme,
            groups,
            configs: configs.iter().map(ConfigDoc::from).collect(),
            examples,
            providers,
        });
    }

    service_docs.sort_by(|a, b| a.scheme.cmp(&b.scheme));

    let output = DocsOutput {
        bindings: BINDINGS
            .iter()
            .map(|b| BindingMeta {
                id: b.id.to_string(),
                label: b.label.to_string(),
                language: b.language.to_string(),
            })
            .collect(),
        services: service_docs,
    };

    let path = workspace_dir.join("website/data/services.json");
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&output)?;
    fs::write(&path, format!("{json}\n"))
        .with_context(|| format!("failed to write {}", path.display()))?;
    log::info!(
        "generated {} with {} services",
        path.display(),
        output.services.len()
    );
    Ok(())
}

/// Collect the `services-*` features a binding crate enables by scanning every
/// `services-*` token in its `Cargo.toml`. Bindings declare services in two
/// places: their own `[features]` table (Python, Node.js) or the `opendal`
/// dependency's `features` list (Java), so a textual scan over non-comment text
/// covers both layouts and naturally skips `# "services-foo"` lines that are
/// turned off. Go examples use the service set shared by all Go companions. The
/// C service examples exclude those companion features.
fn supported_features(workspace: &Path, binding: &Binding) -> Result<Option<HashSet<String>>> {
    let Some(cargo_rel) = binding.cargo else {
        return Ok(None);
    };
    let path = workspace.join(cargo_rel);
    let mut content =
        fs::read_to_string(&path).with_context(|| format!("failed to read {}", path.display()))?;

    if matches!(binding.id, "c" | "go") {
        let mut manifest = content
            .parse::<DocumentMut>()
            .with_context(|| format!("failed to parse {}", path.display()))?;
        if binding.id == "go" {
            let common = manifest
                .get("features")
                .and_then(|features| features.get("services-go-common"))
                .and_then(Item::as_array)
                .context("bindings/c/Cargo.toml is missing the services-go-common feature array")?;
            let mut features = HashSet::new();
            for feature in common {
                if let Some(feature) = feature
                    .as_str()
                    .and_then(|feature| feature.strip_prefix("opendal/"))
                    .filter(|feature| feature.starts_with("services-"))
                {
                    features.insert(feature.to_string());
                }
            }
            return Ok(Some(features));
        }
        if let Some(features) = manifest.get_mut("features").and_then(Item::as_table_mut) {
            features.retain(|name, _| !name.starts_with("services-go-"));
        }
        content = manifest.to_string();
    }

    let re = Regex::new(r"services-([a-z0-9-]+)").expect("valid regex");
    let mut set = HashSet::new();
    for line in content.lines() {
        // Cargo.toml comments run from `#` to end of line; service names never
        // contain `#`, so cutting there is enough to ignore disabled services.
        let code = line.split('#').next().unwrap_or(line);
        for cap in re.captures_iter(code) {
            set.insert(format!("services-{}", &cap[1]));
        }
    }
    Ok(Some(set))
}

fn parse_markdown_table(content: &str, heading: &str) -> Result<Vec<[String; 3]>> {
    let mut in_section = false;
    let mut rows = Vec::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed == heading {
            in_section = true;
            continue;
        }
        if in_section && trimmed.starts_with("### ") {
            break;
        }
        if !in_section || !trimmed.starts_with('|') {
            continue;
        }
        let cells: Vec<&str> = trimmed
            .trim_matches('|')
            .split('|')
            .map(str::trim)
            .collect();
        if cells.len() != 3 {
            continue;
        }
        // Skip header and separator rows.
        if cells[0] == "Provider" || cells[0].chars().all(|c| c == '-' || c == ' ') {
            continue;
        }
        rows.push([
            cells[0].trim_matches('`').to_string(),
            cells[1].to_string(),
            cells[2].to_string(),
        ]);
    }
    anyhow::ensure!(
        !rows.is_empty(),
        "no markdown table rows found under `{heading}`"
    );
    Ok(rows)
}

fn parse_s3_compatible_providers(path: &Path) -> Result<CompatibleProvidersDoc> {
    let content =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let regional = parse_markdown_table(&content, "### Regional endpoints")?
        .into_iter()
        .map(|[provider, default_host, addressing]| RegionalProviderDoc {
            provider,
            default_host,
            addressing,
        })
        .collect();
    let protocol = parse_markdown_table(&content, "### Providers with protocol differences")?
        .into_iter()
        .map(
            |[provider, signing_region, write_verification]| ProtocolProviderDoc {
                provider,
                signing_region,
                write_verification,
            },
        )
        .collect();
    Ok(CompatibleProvidersDoc {
        regional,
        protocol,
        preset_schemes: vec!["r2".to_string(), "oci".to_string(), "supabase".to_string()],
    })
}

/// A single config field reduced to what the renderers need.
struct Field<'a> {
    name: &'a str,
    value: ConfigType,
    required: bool,
    minimal: bool,
    comments: &'a str,
    group: &'a str,
    default: Option<&'a str>,
    example: Option<&'a str>,
}

impl<'a> From<&'a Config> for Field<'a> {
    fn from(c: &'a Config) -> Self {
        Field {
            name: &c.name,
            value: c.value,
            required: !c.optional,
            minimal: c.minimal,
            comments: &c.comments,
            group: c.group.as_deref().unwrap_or(DEFAULT_GROUP),
            default: c.default_value.as_deref(),
            example: c.example.as_deref(),
        }
    }
}

impl From<&Config> for ConfigDoc {
    fn from(c: &Config) -> Self {
        ConfigDoc {
            name: c.name.clone(),
            type_name: friendly_type(c.value).to_string(),
            required: !c.optional,
            group: c.group.clone().unwrap_or_else(|| DEFAULT_GROUP.to_string()),
            default: c.default_value.clone(),
            example: c.example.clone(),
            deprecated: c.deprecated.clone(),
            comments: c.comments.clone(),
        }
    }
}

/// Cluster fields by group, in the given group order, dropping empty groups.
fn group_fields<'a>(
    fields: &'a [Field<'a>],
    groups: &'a [String],
) -> Vec<(&'a str, Vec<&'a Field<'a>>)> {
    groups
        .iter()
        .map(|g| {
            let items: Vec<&Field> = fields.iter().filter(|f| f.group == g).collect();
            (g.as_str(), items)
        })
        .filter(|(_, items)| !items.is_empty())
        .collect()
}

fn friendly_type(ty: ConfigType) -> &'static str {
    match ty {
        ConfigType::Bool => "bool",
        ConfigType::String => "string",
        ConfigType::Duration => "duration",
        ConfigType::Usize
        | ConfigType::U64
        | ConfigType::I64
        | ConfigType::U32
        | ConfigType::U16 => "integer",
        ConfigType::Vec => "list",
        ConfigType::HashMap => "map",
    }
}

/// Example string value for a field. Prefers an explicit `@default`; otherwise
/// falls back to a per-type placeholder. Every binding here passes config as a
/// `String -> String` map, so even non-string types are quoted strings that
/// OpenDAL's `ConfigDeserializer` parses (e.g. `"true"`, `"10s"`, `"a,b"`).
/// Map options take a JSON object string such as `{"key":"value"}`.
fn value_of<'a>(f: &Field<'a>) -> &'a str {
    let placeholder = match f.value {
        ConfigType::Bool => "true",
        ConfigType::String => "...",
        ConfigType::HashMap => r#"{"key":"value"}"#,
        ConfigType::Duration => "10s",
        ConfigType::Usize
        | ConfigType::U64
        | ConfigType::I64
        | ConfigType::U32
        | ConfigType::U16 => "1000",
        ConfigType::Vec => "value1,value2",
    };
    f.default.or(f.example).unwrap_or(placeholder)
}

/// Double-quoted string literal for `value`, escaping `\` and `"`. The result
/// is valid in every binding's double-quoted string syntax.
fn string_literal(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
}

/// Per-binding syntax used by the generic snippet builder.
struct Syntax {
    /// Import lines plus the opening of the call, ready for fields to follow.
    open: String,
    /// Text closing the call.
    close: String,
    /// Indentation for field lines.
    indent: &'static str,
    /// Line-comment marker, e.g. `# ` or `// `.
    comment: &'static str,
    /// Render a single `key = value` assignment (no indent, no comment marker).
    assign: fn(&Field) -> String,
}

/// Build the `(minimal, full)` snippet pair for one binding.
///
/// `minimal` lists only the required fields. `full` walks every group in order,
/// emitting a group header (when there is more than one group), each field's
/// doc comment, and the assignment. Required fields and optional fields chosen
/// for the minimal example stay uncommented so both snippets are valid;
/// everything else is commented out as a copy-and-trim reference.
fn build(required: &[&Field], grouped: &[(&str, Vec<&Field>)], s: &Syntax) -> (String, String) {
    let doc_prefix = format!("{}{}", s.indent, s.comment);

    let comment_block = |comments: &str, out: &mut String| {
        for line in comments.lines() {
            if line.trim().is_empty() {
                out.push_str(doc_prefix.trim_end());
            } else {
                out.push_str(&doc_prefix);
                out.push_str(line);
            }
            out.push('\n');
        }
    };

    let mut minimal = s.open.clone();
    for f in required {
        minimal.push_str(&format!("{}{}\n", s.indent, (s.assign)(f)));
    }
    minimal.push_str(&s.close);

    let multi = grouped.len() > 1;
    let mut full = s.open.clone();
    for (group, fields) in grouped {
        if multi {
            full.push_str(&format!("{}{}--- {group} ---\n", s.indent, s.comment));
        }
        let mut config_options = vec![];
        for field in fields {
            let mut field_comment = String::new();
            comment_block(field.comments, &mut field_comment);
            let assign = (s.assign)(field);
            // field have block indententation
            if field.required || field.minimal {
                config_options.push(format!("{field_comment}{}{assign}", s.indent));
            } else {
                config_options.push(format!("{field_comment}{}{}{assign}", s.indent, s.comment));
            }
        }

        if !config_options.is_empty() {
            full.push_str(config_options.join("\n\n").trim_end());
            full.push('\n');
        }
    }
    full.push_str(&s.close);

    (minimal, full)
}

fn render_examples(
    binding: &str,
    scheme: &str,
    required: &[&Field],
    grouped: &[(&str, Vec<&Field>)],
) -> (String, String) {
    let syntax = match binding {
        "rust" => Syntax {
            open: format!("use opendal::Operator;\n\nlet operator = Operator::via_iter(\"{scheme}\", [\n"),
            close: "])?;".to_string(),
            indent: "    ",
            comment: "// ",
            assign: |f| {
                format!(
                    "(\"{}\".to_string(), {}.to_string()),",
                    f.name,
                    string_literal(value_of(f))
                )
            },
        },
        "python" => Syntax {
            open: format!("import opendal\n\noperator = opendal.Operator(\n    \"{scheme}\",\n"),
            close: ")".to_string(),
            indent: "    ",
            comment: "# ",
            assign: |f| format!("{}={},", f.name, string_literal(value_of(f))),
        },
        "nodejs" => Syntax {
            open: format!(
                "import {{ Operator }} from \"opendal\";\n\nconst operator = new Operator(\"{scheme}\", {{\n"
            ),
            close: "});".to_string(),
            indent: "  ",
            comment: "// ",
            assign: |f| format!("{}: {},", f.name, string_literal(value_of(f))),
        },
        "java" => Syntax {
            open: "import java.util.HashMap;\nimport java.util.Map;\nimport org.apache.opendal.Operator;\n\nMap<String, String> config = new HashMap<>();\n".to_string(),
            close: format!("Operator operator = Operator.of(\"{scheme}\", config);"),
            indent: "",
            comment: "// ",
            assign: |f| format!("config.put(\"{}\", {});", f.name, string_literal(value_of(f))),
        },
        "go" => Syntax {
            open: format!(
                "import opendal \"github.com/apache/opendal/bindings/go\"\n\noperator, err := opendal.NewOperator(\"{scheme}\", opendal.OperatorOptions{{\n",
            ),
            close: "})".to_string(),
            indent: "	",
            comment: "// ",
            assign: |f| format!("\"{}\": {},", f.name, string_literal(value_of(f))),
        },
        "c" => Syntax {
            open: "#include \"opendal.h\"\n\nopendal_operator_options *options = opendal_operator_options_new();\n".to_string(),
            close: format!(
                "opendal_operator *op = NULL;\nopendal_error *error = opendal_operator_new(\"{scheme}\", options, &op);\nopendal_operator_options_free(options);\nif (error != NULL) {{\n    /* ... handle the error ... */\n    opendal_error_free(error);\n}} else {{\n    /* ... use op ... */\n    opendal_operator_free(op);\n}}"
            ),
            indent: "",
            comment: "// ",
            assign: |f| {
                format!(
                    "opendal_operator_options_set(options, \"{}\", {});",
                    f.name,
                    string_literal(value_of(f))
                )
            },
        },
        "cpp" => Syntax {
            open: "#include \"opendal.hpp\"\n\nstd::unordered_map<std::string, std::string> config{\n".to_string(),
            close: format!("}};\nopendal::Operator op(\"{scheme}\", config);"),
            indent: "    ",
            comment: "// ",
            assign: |f| format!("{{\"{}\", {}}},", f.name, string_literal(value_of(f))),
        },
        "ruby" => Syntax {
            open: format!(
                "require \"opendal\"\n\noperator = OpenDal::Operator.new(\"{scheme}\", {{\n"
            ),
            close: "})".to_string(),
            indent: "  ",
            comment: "# ",
            // `\#` is a literal `#` in Ruby and prevents `#{...}` interpolation.
            assign: |f| {
                format!(
                    "\"{}\" => {},",
                    f.name,
                    string_literal(value_of(f)).replace('#', "\\#")
                )
            },
        },
        other => unreachable!("no renderer for binding {other}"),
    };

    build(required, grouped, &syntax)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_examples_use_the_scheme_string() {
        let (minimal, full) = render_examples("go", "aliyun-drive", &[], &[]);

        for example in [minimal, full] {
            assert_eq!(
                example,
                "import opendal \"github.com/apache/opendal/bindings/go\"\n\noperator, err := opendal.NewOperator(\"aliyun-drive\", opendal.OperatorOptions{\n})"
            );
        }
    }

    #[test]
    fn minimal_optional_fields_stay_active_in_full_examples() {
        let field = Field {
            name: "account_id",
            value: ConfigType::String,
            required: false,
            minimal: true,
            comments: "Cloudflare account ID.",
            group: DEFAULT_GROUP,
            default: None,
            example: Some("example-account"),
        };
        let required = vec![&field];
        let grouped = vec![(DEFAULT_GROUP, vec![&field])];

        let (minimal, full) = render_examples("rust", "r2", &required, &grouped);

        let assignment = "(\"account_id\".to_string(), \"example-account\".to_string()),";
        assert!(minimal.contains(assignment));
        assert!(full.contains(&format!("    {assignment}")));
        assert!(!full.contains(&format!("// {assignment}")));
    }

    fn map_field() -> Field<'static> {
        Field {
            name: "options",
            value: ConfigType::HashMap,
            required: false,
            minimal: false,
            comments: "Extra options.",
            group: DEFAULT_GROUP,
            default: None,
            example: None,
        }
    }

    fn render_full(binding: &str, field: &Field) -> String {
        let grouped = vec![(DEFAULT_GROUP, vec![field])];
        render_examples(binding, "demo", &[], &grouped).1
    }

    #[test]
    fn map_fields_render_json_object_literals() {
        let field = map_field();
        let cases = [
            (
                "rust",
                r#"    // ("options".to_string(), "{\"key\":\"value\"}".to_string()),"#,
            ),
            (
                "java",
                r#"// config.put("options", "{\"key\":\"value\"}");"#,
            ),
            ("python", r#"    # options="{\"key\":\"value\"}","#),
            ("nodejs", r#"  // options: "{\"key\":\"value\"}","#),
            ("go", "\t// \"options\": \"{\\\"key\\\":\\\"value\\\"}\","),
            (
                "c",
                r#"// opendal_operator_options_set(options, "options", "{\"key\":\"value\"}");"#,
            ),
            ("cpp", r#"    // {"options", "{\"key\":\"value\"}"},"#),
            ("ruby", r#"  # "options" => "{\"key\":\"value\"}","#),
        ];
        for (binding, line) in cases {
            let full = render_full(binding, &field);
            assert!(
                full.lines().any(|l| l == line),
                "{binding}: expected line {line:?} in:\n{full}"
            );
        }
    }

    #[test]
    fn rust_map_example_is_a_valid_json_object() {
        let full = render_full("rust", &map_field());
        let line = full
            .lines()
            .find(|l| l.contains("\"options\""))
            .expect("options line");
        let start = line.find(", ").expect("value separator") + 2;
        let end = line.rfind(".to_string()").expect("value end");
        let lit: syn::LitStr =
            syn::parse_str(&line[start..end]).expect("valid Rust string literal");
        let value: std::collections::HashMap<String, String> =
            serde_json::from_str(&lit.value()).expect("JSON object of strings");
        assert_eq!(
            value,
            std::collections::HashMap::from([("key".to_string(), "value".to_string())])
        );
    }

    #[test]
    fn parses_s3_compatible_providers_from_docs() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../rust/services/s3/src/compatible_services.md");
        let parsed = parse_s3_compatible_providers(&path).unwrap();
        assert_eq!(parsed.regional.len(), 12);
        assert_eq!(parsed.protocol.len(), 6);
        assert!(parsed.regional.iter().any(|p| p.provider == "oss"));
        assert!(parsed.protocol.iter().any(|p| p.provider == "minio"));
    }

    #[test]
    fn ruby_literal_escapes_interpolation() {
        let field = Field {
            name: "prefix",
            value: ConfigType::String,
            required: true,
            minimal: false,
            comments: "",
            group: DEFAULT_GROUP,
            default: Some("a#{b}"),
            example: None,
        };
        let full = render_full("ruby", &field);
        assert!(
            full.lines().any(|l| l == r#"  "prefix" => "a\#{b}","#),
            "{full}"
        );
    }
}
