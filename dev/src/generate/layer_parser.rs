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

//! Parse OpenDAL layer metadata and configuration options directly from Rust
//! source files and rustdoc comments.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use heck::ToUpperCamelCase;
use serde::{Deserialize, Serialize};
use syn::visit::{self, Visit};
use syn::{
    Attribute, Expr, ExprArray, ExprCall, ExprLit, ExprMethodCall, ExprTuple, Fields, FnArg,
    GenericArgument, GenericParam, ImplItem, ImplItemFn, Item, ItemFn, ItemImpl, ItemStruct, Lit,
    LitStr, Pat, PathArguments, ReceiverKind, ReturnType, Type, TypeParamBound, TypePath,
    Visibility,
};
use toml_edit::{DocumentMut, Item as TomlItem};

use super::parser::AttrDeprecated;
use super::rustdoc::{doc_lines, strip_rust_path_links};

/// Normalized semantic type for a layer configuration option.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LayerConfigType {
    Bool,
    Integer,
    Float,
    String,
    Duration,
    Enum,
    FloatList,
    StringList,
    Operator,
    Custom,
}

impl LayerConfigType {
    pub fn display_name(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Integer => "integer",
            Self::Float => "float",
            Self::String => "string",
            Self::Duration => "duration",
            Self::Enum => "enum",
            Self::FloatList => "list<float>",
            Self::StringList => "list<string>",
            Self::Operator => "operator",
            Self::Custom => "custom",
        }
    }
}

/// One configuration option parsed from a layer's Rust API and doc comments.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct LayerConfigField {
    /// Canonical snake_case option name (e.g. `max_times`, `min_delay`, `read_permits`).
    pub name: String,
    /// Normalized semantic type.
    #[serde(rename = "type")]
    pub value_type: LayerConfigType,
    /// Whether this option is required when constructing the layer.
    pub required: bool,
    /// Display group; `None` defaults to `"General"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// Default value from `<!-- @default ... -->` or inferred for flag methods.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_value: Option<String>,
    /// Example value from `<!-- @example ... -->`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub example: Option<String>,
    /// Allowed enum values from `<!-- @values ... -->`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<String>,
    /// Key accepted under `layer.<registry_name>.<key>` if supported by `register_*_layer`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub registry_key: Option<String>,
    /// Rust constructor or setter method name on the layer/builder.
    pub rust_method: String,
    /// Exact Rust parameter type signature formatted from the AST (e.g. `usize`, `Duration`).
    #[serde(skip)]
    pub rust_type: String,
    /// True when the option is a method on `*LayerBuilder` rather than `*Layer`.
    #[serde(skip)]
    pub is_builder_method: bool,
    /// True when the method takes `&mut self` (mutator returning `()`, not chainable).
    #[serde(skip)]
    pub mut_ref_self: bool,
    /// True when the single parameter is owned `String` (requires `.to_string()` in Rust).
    #[serde(skip)]
    pub takes_owned_string: bool,
    /// True when the option takes a Rust-only trait, closure, or crate type.
    pub rust_only: bool,
    /// Deprecation metadata when the method is marked `#[deprecated]`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deprecated: Option<AttrDeprecated>,
    /// Cleaned human-readable description extracted from rustdoc comments.
    pub comments: String,
}

/// Terminal method discovered on `*LayerBuilder` (e.g. `build`, `register_global`).
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct BuilderTerminal {
    pub method: String,
    pub arg_count: usize,
    pub returns_result: bool,
}

/// Constructor and builder shape extracted directly from a layer's Rust AST.
#[derive(Debug, Clone, Eq, PartialEq, Default)]
pub struct LayerCtor {
    pub is_unit_struct: bool,
    pub has_new: bool,
    pub has_zero_arg_new: bool,
    pub new_returns_result: bool,
    pub has_builder: bool,
    pub builder_terminals: Vec<BuilderTerminal>,
}

/// A layer discovered from `rust/opendal/Cargo.toml` and `rust/core/src/layers/`.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct Layer {
    /// Kebab-case slug used in URLs (`/layers/<slug>`) and Cargo features (`layers-<slug>`).
    pub slug: String,
    /// Public Rust struct name (e.g. `RetryLayer`).
    pub name: String,
    /// Facade Cargo feature (e.g. `Some("layers-retry")`), or `None` for core layers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub feature: Option<String>,
    /// Name registered with `OperatorRegistry::register_layer`, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub registry_name: Option<String>,
    /// Deprecation metadata when the layer struct is marked `#[deprecated]`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deprecated: Option<AttrDeprecated>,
    /// Concise summary extracted from the layer struct's rustdoc comment.
    pub description: String,
    /// Additional behavior / composition notes extracted from the layer struct's rustdoc comment.
    pub note: String,
    /// Configuration options in declaration order.
    pub configs: Vec<LayerConfigField>,
    /// Runtime keys extracted from `register_*_layer` (used to verify zero drift).
    #[serde(skip)]
    pub registry_keys: Vec<String>,
    /// Constructor and builder metadata extracted from the Rust AST.
    #[serde(skip)]
    pub ctor: LayerCtor,
    /// Primary Rust source path for diagnostics.
    #[serde(skip)]
    pub source_path: PathBuf,
}

/// Discover and parse all public OpenDAL layers (facade `layers-*` crates and core layer).
pub fn parse(workspace_dir: &Path) -> Result<Vec<Layer>> {
    let mut sources = discover_facade_layers(workspace_dir)?;
    sources.push(LayerSource {
        slug: "capability-override".to_string(),
        feature: None,
        files: vec![workspace_dir.join("rust/core/src/layers/capability_override.rs")],
    });

    sources.sort_by(|a, b| a.slug.cmp(&b.slug));

    let mut layers = Vec::with_capacity(sources.len());
    for source in sources {
        layers.push(parse_layer_source(&source)?);
    }
    Ok(layers)
}

struct LayerSource {
    slug: String,
    feature: Option<String>,
    files: Vec<PathBuf>,
}

fn discover_facade_layers(workspace_dir: &Path) -> Result<Vec<LayerSource>> {
    let manifest_path = workspace_dir.join("rust/opendal/Cargo.toml");
    let content = fs::read_to_string(&manifest_path)
        .with_context(|| format!("failed to read {}", manifest_path.display()))?;
    let doc = content
        .parse::<DocumentMut>()
        .with_context(|| format!("failed to parse {}", manifest_path.display()))?;

    let features = doc
        .get("features")
        .and_then(TomlItem::as_table)
        .context("rust/opendal/Cargo.toml is missing [features]")?;

    let mut dep_paths: HashMap<String, String> = HashMap::new();
    if let Some(deps) = doc.get("dependencies").and_then(TomlItem::as_table) {
        collect_dep_paths(deps, &mut dep_paths);
    }
    if let Some(targets) = doc.get("target").and_then(TomlItem::as_table) {
        for (_, target_item) in targets.iter() {
            if let Some(deps) = target_item.get("dependencies").and_then(TomlItem::as_table) {
                collect_dep_paths(deps, &mut dep_paths);
            }
        }
    }

    let facade_dir = workspace_dir.join("rust/opendal");
    let mut sources = Vec::new();

    for (feature_name, item) in features.iter() {
        let Some(slug) = feature_name.strip_prefix("layers-") else {
            continue;
        };
        let dep_name = item
            .as_array()
            .and_then(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str())
                    .find_map(|s| s.strip_prefix("dep:"))
            })
            .with_context(|| format!("feature `{feature_name}` has no `dep:` target"))?;

        let rel_path = dep_paths.get(dep_name).with_context(|| {
            format!("dependency `{dep_name}` for `{feature_name}` has no local path")
        })?;

        let crate_dir = facade_dir.join(rel_path);
        let mut files = vec![crate_dir.join("src/lib.rs")];
        let config_rs = crate_dir.join("src/config.rs");
        if config_rs.exists() {
            files.push(config_rs);
        }

        sources.push(LayerSource {
            slug: slug.to_string(),
            feature: Some(feature_name.to_string()),
            files,
        });
    }

    Ok(sources)
}

fn collect_dep_paths(table: &toml_edit::Table, out: &mut HashMap<String, String>) {
    for (name, item) in table.iter() {
        if let Some(path) = item.get("path").and_then(TomlItem::as_str) {
            out.insert(name.to_string(), path.to_string());
        }
    }
}

fn expected_layer_struct_name(slug: &str) -> String {
    format!("{}Layer", slug.to_upper_camel_case())
}

fn parse_layer_source(source: &LayerSource) -> Result<Layer> {
    let expected_struct = expected_layer_struct_name(&source.slug);
    let expected_builder = format!("{expected_struct}Builder");

    let mut asts = Vec::with_capacity(source.files.len());
    for file in &source.files {
        let content = fs::read_to_string(file)
            .with_context(|| format!("failed to read {}", file.display()))?;
        let ast = syn::parse_file(&content)
            .with_context(|| format!("failed to parse {}", file.display()))?;
        asts.push((file.clone(), ast));
    }

    let mut layer_struct: Option<ItemStruct> = None;
    let mut registry_name: Option<String> = None;
    let mut registry_keys: Vec<String> = Vec::new();
    let mut impl_blocks: Vec<ItemImpl> = Vec::new();

    for (_, ast) in &asts {
        for item in &ast.items {
            match item {
                Item::Struct(s)
                    if matches!(s.vis, Visibility::Public(_)) && s.ident == expected_struct =>
                {
                    layer_struct = Some(s.clone());
                }
                Item::Fn(f)
                    if matches!(f.vis, Visibility::Public(_))
                        && f.sig.ident.to_string().starts_with("register_")
                        && f.sig.ident.to_string().ends_with("_layer") =>
                {
                    let reg = extract_registry_info(f);
                    if reg.name.is_some() {
                        registry_name = reg.name;
                    }
                    for key in reg.keys {
                        if !registry_keys.contains(&key) {
                            registry_keys.push(key);
                        }
                    }
                }
                Item::Impl(item_impl) if item_impl.trait_.is_none() => {
                    if let Some(target_name) = impl_target_ident(item_impl)
                        && (target_name == expected_struct || target_name == expected_builder)
                    {
                        impl_blocks.push(item_impl.clone());
                    }
                }
                _ => {}
            }
        }
    }

    let layer_struct = layer_struct.ok_or_else(|| {
        anyhow!(
            "struct `{expected_struct}` not found in {}",
            source.files[0].display()
        )
    })?;

    let deprecated = parse_attr_deprecated(&layer_struct.attrs)?;
    let (description, note) = extract_struct_docs(&layer_struct.attrs, &expected_struct);

    // Parse builder impl blocks before or alongside layer impl blocks.
    // Order: Layer impls first, then Builder impls (matching how users read `new` then options).
    impl_blocks.sort_by_key(|item_impl| {
        if impl_target_ident(item_impl).as_deref() == Some(expected_struct.as_str()) {
            0
        } else {
            1
        }
    });

    let mut configs = Vec::new();
    let mut seen_names = HashSet::new();
    let mut ctor = LayerCtor {
        is_unit_struct: matches!(layer_struct.fields, Fields::Unit),
        ..LayerCtor::default()
    };

    for item_impl in &impl_blocks {
        let is_builder = impl_target_ident(item_impl).as_deref() == Some(expected_builder.as_str());
        let impl_generics = collect_type_params(&item_impl.generics);
        let impl_bounds = collect_generic_bounds(&item_impl.generics);

        for impl_item in &item_impl.items {
            let ImplItem::Fn(method) = impl_item else {
                continue;
            };
            if !matches!(method.vis, Visibility::Public(_)) {
                continue;
            }
            record_ctor_metadata(method, is_builder, &mut ctor);
            let parsed = parse_method_configs(
                method,
                is_builder,
                &impl_generics,
                &impl_bounds,
                &registry_keys,
            )?;
            for field in parsed {
                if seen_names.insert(field.name.clone()) {
                    configs.push(field);
                }
            }
        }
    }

    // Keep portable options ahead of Rust-only hooks/traits while preserving
    // declaration order within each bucket.
    configs.sort_by_key(|c| c.rust_only);

    Ok(Layer {
        slug: source.slug.clone(),
        name: expected_struct,
        feature: source.feature.clone(),
        registry_name,
        deprecated,
        description,
        note,
        configs,
        registry_keys,
        ctor,
        source_path: source.files[0].clone(),
    })
}

fn impl_target_ident(item_impl: &ItemImpl) -> Option<String> {
    if let Type::Path(TypePath { path, .. }) = item_impl.self_ty.as_ref() {
        path.segments.last().map(|seg| seg.ident.to_string())
    } else {
        None
    }
}

fn collect_type_params(generics: &syn::Generics) -> HashSet<String> {
    generics
        .params
        .iter()
        .filter_map(|p| match p {
            GenericParam::Type(t) => Some(t.ident.to_string()),
            _ => None,
        })
        .collect()
}

/// Information extracted from `register_*_layer`.
#[derive(Default)]
struct RegistryInfo {
    name: Option<String>,
    keys: Vec<String>,
}

struct RegistryVisitor {
    info: RegistryInfo,
}

impl RegistryVisitor {
    fn push_key(&mut self, key: String) {
        if !self.info.keys.contains(&key) {
            self.info.keys.push(key);
        }
    }
}

impl<'ast> Visit<'ast> for RegistryVisitor {
    fn visit_expr_method_call(&mut self, node: &'ast ExprMethodCall) {
        let method = node.method.to_string();
        if method == "register_layer"
            && let Some(first) = node.args.first()
            && let Some(lit) = expr_str_lit(first)
        {
            self.info.name = Some(lit);
        } else if method == "get"
            && let Some(first) = node.args.first()
            && let Some(lit) = expr_str_lit(first)
        {
            self.push_key(lit);
        }
        visit::visit_expr_method_call(self, node);
    }

    fn visit_expr_call(&mut self, node: &'ast ExprCall) {
        // Handle local helper calls such as `parse_limit("bandwidth")` in throttle.
        if let Expr::Path(path) = node.func.as_ref()
            && let Some(ident) = path.path.get_ident()
            && ident == "parse_limit"
            && let Some(first) = node.args.first()
            && let Some(lit) = expr_str_lit(first)
        {
            self.push_key(lit);
        }
        visit::visit_expr_call(self, node);
    }

    fn visit_expr_array(&mut self, node: &'ast ExprArray) {
        // Handle loops over `[(option_name, &mut field), ...]` in hedge, checksum, tail_cut.
        for elem in &node.elems {
            if let Expr::Tuple(ExprTuple { elems, .. }) = elem
                && elems.len() == 2
                && let Some(lit) = expr_str_lit(&elems[0])
            {
                self.push_key(lit);
            }
        }
        visit::visit_expr_array(self, node);
    }
}

fn expr_str_lit(expr: &Expr) -> Option<String> {
    if let Expr::Lit(ExprLit {
        lit: Lit::Str(s), ..
    }) = expr
    {
        Some(s.value())
    } else {
        None
    }
}

fn extract_registry_info(func: &ItemFn) -> RegistryInfo {
    let mut visitor = RegistryVisitor {
        info: RegistryInfo::default(),
    };
    visitor.visit_item_fn(func);
    visitor.info
}

#[derive(Default)]
struct MethodMarkers {
    skip: bool,
    option: Option<String>,
    group: Option<String>,
    default_value: Option<String>,
    example: Option<String>,
    param_examples: HashMap<String, String>,
    param_docs: HashMap<String, String>,
    values: Vec<String>,
    registry_key: Option<String>,
    required: Option<bool>,
    rust_only: Option<bool>,
}

fn parse_doc_marker(line: &str) -> Option<(&'static str, String)> {
    let line = line.trim();
    let inner = line
        .strip_prefix("<!--")
        .and_then(|l| l.strip_suffix("-->"))
        .map(str::trim)?;
    let rest = inner.strip_prefix('@')?;
    if rest == "skip" {
        return Some(("skip", String::new()));
    }
    let (key, value) = rest.split_once(char::is_whitespace)?;
    let value = value.trim().to_string();
    match key {
        "option" => Some(("option", value)),
        "group" => Some(("group", value)),
        "default" => Some(("default", value)),
        "example" => Some(("example", value)),
        "param-example" => Some(("param-example", value)),
        "values" => Some(("values", value)),
        "registry-key" => Some(("registry-key", value)),
        "required" => Some(("required", value)),
        "rust-only" => Some(("rust-only", value)),
        "param" => Some(("param", value)),
        "summary" => Some(("summary", value)),
        "note" => Some(("note", value)),
        _ => None,
    }
}

fn parse_method_markers(attrs: &[Attribute]) -> MethodMarkers {
    let mut markers = MethodMarkers::default();
    for line in doc_lines(attrs) {
        let Some((key, value)) = parse_doc_marker(&line) else {
            continue;
        };
        match key {
            "skip" => markers.skip = true,
            "option" => markers.option = Some(value),
            "group" => markers.group = Some(value),
            "default" => markers.default_value = Some(value),
            "example" => markers.example = Some(value),
            "param-example" => {
                if let Some((param, val)) = value.split_once(char::is_whitespace) {
                    markers
                        .param_examples
                        .insert(param.trim().to_string(), val.trim().to_string());
                }
            }
            "values" => {
                markers.values = value
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToString::to_string)
                    .collect();
            }
            "registry-key" => markers.registry_key = Some(value),
            "required" => markers.required = Some(value == "true"),
            "rust-only" => markers.rust_only = Some(value == "true"),
            "param" => {
                if let Some((param, desc)) = value.split_once(':') {
                    markers
                        .param_docs
                        .insert(param.trim().to_string(), desc.trim().to_string());
                }
            }
            _ => {}
        }
    }
    markers
}

/// Extract clean prose from doc comments, dropping hidden `@` markers,
/// fenced code blocks, and `# Examples` / `# Panics` sections.
fn clean_doc_prose(attrs: &[Attribute]) -> String {
    let mut paragraphs: Vec<String> = Vec::new();
    let mut current: Vec<String> = Vec::new();
    let mut in_code_block = false;
    let mut skipping_section = false;

    for raw in doc_lines(attrs) {
        if parse_doc_marker(&raw).is_some() {
            continue;
        }
        let line = raw.trim();
        if line.starts_with("```") {
            in_code_block = !in_code_block;
            continue;
        }
        if in_code_block {
            continue;
        }
        if line.starts_with('#') {
            if !current.is_empty() {
                paragraphs.push(current.join(" "));
                current.clear();
            }
            let heading = line.trim_start_matches('#').trim().to_ascii_lowercase();
            skipping_section = matches!(
                heading.as_str(),
                "example" | "examples" | "panics" | "panic" | "safety" | "operator configuration"
            );
            continue;
        }
        if skipping_section {
            continue;
        }
        if line.is_empty() {
            if !current.is_empty() {
                paragraphs.push(current.join(" "));
                current.clear();
            }
            continue;
        }
        if line.starts_with("Default:") {
            continue;
        }
        current.push(clean_rustdoc_line(line));
    }
    if !current.is_empty() {
        paragraphs.push(current.join(" "));
    }

    paragraphs.join("\n\n").trim().to_string()
}

/// Extract `(description, note)` from a layer struct's doc comments.
fn extract_struct_docs(attrs: &[Attribute], struct_name: &str) -> (String, String) {
    let mut summary_override = None;
    let mut note_override = None;
    for line in doc_lines(attrs) {
        if let Some((key, value)) = parse_doc_marker(&line) {
            match key {
                "summary" => summary_override = Some(value),
                "note" => note_override = Some(value),
                _ => {}
            }
        }
    }

    // Collect top-level prose paragraphs before any `# Heading` or code block.
    let mut intro_paragraphs: Vec<String> = Vec::new();
    let mut current: Vec<String> = Vec::new();
    let mut in_code_block = false;
    let mut after_first_heading = false;
    let mut notes_paragraphs: Vec<String> = Vec::new();
    let mut in_notes_section = false;

    for raw in doc_lines(attrs) {
        if parse_doc_marker(&raw).is_some() {
            continue;
        }
        let line = raw.trim();
        if line.starts_with("```") {
            in_code_block = !in_code_block;
            continue;
        }
        if in_code_block {
            continue;
        }
        if line.starts_with('#') {
            if !current.is_empty() {
                let text = current.join(" ");
                if !after_first_heading {
                    intro_paragraphs.push(text);
                } else if in_notes_section {
                    notes_paragraphs.push(text);
                }
                current.clear();
            }
            after_first_heading = true;
            let heading = line.trim_start_matches('#').trim().to_ascii_lowercase();
            in_notes_section = matches!(heading.as_str(), "note" | "notes");
            continue;
        }
        if line.is_empty() {
            if !current.is_empty() {
                let text = current.join(" ");
                if !after_first_heading {
                    intro_paragraphs.push(text);
                } else if in_notes_section {
                    notes_paragraphs.push(text);
                }
                current.clear();
            }
            continue;
        }
        if !after_first_heading || in_notes_section {
            // Skip bullet lists in summary/note prose extraction so cards stay compact.
            if line.starts_with("- ") || line.starts_with("* ") {
                continue;
            }
            current.push(clean_rustdoc_line(line));
        }
    }
    if !current.is_empty() {
        let text = current.join(" ");
        if !after_first_heading {
            intro_paragraphs.push(text);
        } else if in_notes_section {
            notes_paragraphs.push(text);
        }
    }

    let first_para = intro_paragraphs.first().cloned().unwrap_or_default();
    let description = summary_override.unwrap_or_else(|| {
        let first_sentence = split_first_sentence(&first_para);
        strip_markdown_links(&normalize_summary_sentence(first_sentence, struct_name))
    });

    let note = note_override.unwrap_or_else(|| {
        let mut parts = Vec::new();
        if let Some(rest) = first_para
            .strip_prefix(split_first_sentence(&first_para))
            .map(str::trim)
            && !rest.is_empty()
        {
            parts.push(rest.to_string());
        }
        if let Some(second) = intro_paragraphs.get(1) {
            parts.push(second.clone());
        } else if let Some(first_note) = notes_paragraphs.first() {
            parts.push(first_note.clone());
        }
        parts.join(" ")
    });

    (description, note)
}

fn split_first_sentence(text: &str) -> &str {
    if let Some(pos) = text.find(". ") {
        &text[..=pos]
    } else {
        text
    }
}

/// Remove redundant leading `` `RetryLayer` `` prefix so layer cards read cleanly
/// next to their struct name.
fn normalize_summary_sentence(sentence: &str, struct_name: &str) -> String {
    let trimmed = sentence.trim();
    let backticked = format!("`{struct_name}` ");
    let stripped = trimmed
        .strip_prefix(&backticked)
        .or_else(|| trimmed.strip_prefix(&format!("{struct_name} ")))
        .unwrap_or(trimmed);
    let mut chars = stripped.chars();
    match chars.next() {
        Some(first) => format!("{}{}", first.to_uppercase(), chars.as_str()),
        None => String::new(),
    }
}

/// Clean rustdoc intra-doc link syntax for plain/markdown website rendering,
/// leaving inline `` `...` `` code spans untouched.
pub(crate) fn clean_rustdoc_line(line: &str) -> String {
    let line = strip_rust_path_links(line);
    let mut out = String::with_capacity(line.len());
    let mut rest = line.as_str();

    while let Some(pos) = rest.find(['[', '`']) {
        out.push_str(&rest[..pos]);
        rest = &rest[pos..];

        // Keep inline code spans untouched (e.g. `#[hotpath::main]`).
        if let Some(after_tick) = rest.strip_prefix('`') {
            if let Some(end) = after_tick.find('`') {
                out.push_str(&rest[..=end + 1]);
                rest = &after_tick[end + 1..];
            } else {
                out.push('`');
                rest = after_tick;
            }
            continue;
        }

        let Some(close) = rest.find(']') else {
            out.push_str(rest);
            return out;
        };
        let label = &rest[1..close];
        let after = &rest[close + 1..];

        // Preserve external links `[label](https://...)` / `[label](http://...)`.
        if let Some(target) = after.strip_prefix('(')
            && (target.starts_with("http://") || target.starts_with("https://"))
            && let Some(end) = target.find(')')
        {
            out.push_str(&rest[..=close + 2 + end]);
            rest = &target[end + 1..];
            continue;
        }

        // Rewrite ``[`Foo`](target)`` or ``[`Foo`][target]`` or ``[`Foo`]`` to `` `Foo` ``.
        if let Some(code) = label.strip_prefix('`').and_then(|l| l.strip_suffix('`')) {
            let short = simplify_rust_symbol(code);
            out.push('`');
            out.push_str(short);
            out.push('`');
            rest = skip_link_target(after);
            continue;
        }

        // Rewrite `[label](RustPath)` or `[label][RustPath]` to `label`.
        if after.starts_with('(') || after.starts_with('[') {
            out.push_str(label);
            rest = skip_link_target(after);
            continue;
        }

        // Plain `[opentelemetry::metrics]` rustdoc link without backticks.
        if label.contains("::") {
            out.push('`');
            out.push_str(label);
            out.push('`');
            rest = after;
            continue;
        }

        out.push('[');
        rest = &rest[1..];
    }

    out.push_str(rest);
    out
}

/// Convert markdown links `[label](url)` and inline backticks to plain text for
/// card summaries and HTML `<meta name="description">`.
fn strip_markdown_links(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(pos) = rest.find('[') {
        out.push_str(&rest[..pos]);
        rest = &rest[pos..];
        if let Some(close) = rest.find(']') {
            let label = &rest[1..close];
            let after = &rest[close + 1..];
            if let Some(target) = after.strip_prefix('(')
                && let Some(end) = target.find(')')
            {
                out.push_str(label);
                rest = &target[end + 1..];
                continue;
            }
        }
        out.push('[');
        rest = &rest[1..];
    }
    out.push_str(rest);
    out.replace('`', "")
}

fn skip_link_target(after: &str) -> &str {
    if let Some(inner) = after.strip_prefix('(')
        && let Some(end) = inner.find(')')
    {
        return &inner[end + 1..];
    }
    if let Some(inner) = after.strip_prefix('[')
        && let Some(end) = inner.find(']')
    {
        return &inner[end + 1..];
    }
    after
}

fn simplify_rust_symbol(code: &str) -> &str {
    code.strip_prefix("Self::")
        .or_else(|| code.strip_prefix("opendal_core::"))
        .unwrap_or(code)
}

fn record_ctor_metadata(method: &ImplItemFn, is_builder: bool, ctor: &mut LayerCtor) {
    let name = method.sig.ident.to_string();
    let has_self = method
        .sig
        .inputs
        .iter()
        .any(|arg| matches!(arg, FnArg::Receiver(_)));
    let non_self_args = method
        .sig
        .inputs
        .iter()
        .filter(|arg| matches!(arg, FnArg::Typed(_)))
        .count();
    let returns_result = return_type_is_result(&method.sig.output);

    if !is_builder {
        if name == "new" && !has_self {
            ctor.has_new = true;
            if non_self_args == 0 {
                ctor.has_zero_arg_new = true;
            }
            ctor.new_returns_result = returns_result;
        } else if name == "builder" && !has_self {
            ctor.has_builder = true;
        }
    } else if has_self
        && matches!(
            name.as_str(),
            "build" | "register" | "register_default" | "register_global"
        )
    {
        ctor.builder_terminals.push(BuilderTerminal {
            method: name,
            arg_count: non_self_args,
            returns_result,
        });
    }
}

fn return_type_is_result(output: &ReturnType) -> bool {
    let ReturnType::Type(_, ty) = output else {
        return false;
    };
    if let Type::Path(TypePath { path, .. }) = ty.as_ref()
        && let Some(seg) = path.segments.last()
    {
        return seg.ident == "Result";
    }
    false
}

fn is_owned_string_type(ty: &Type) -> bool {
    matches!(ty, Type::Path(TypePath { path, .. }) if path.segments.last().is_some_and(|s| s.ident == "String"))
}

fn format_path_short(path: &syn::Path, generics: &HashMap<String, String>) -> String {
    let Some(seg) = path.segments.last() else {
        return String::new();
    };
    let ident = seg.ident.to_string();
    if let Some(bound) = generics.get(&ident) {
        return bound.clone();
    }
    match &seg.arguments {
        PathArguments::None => ident,
        PathArguments::AngleBracketed(args) => {
            let inner: Vec<String> = args
                .args
                .iter()
                .filter_map(|a| match a {
                    GenericArgument::Type(t) => Some(format_rust_type(t, generics)),
                    GenericArgument::Lifetime(lt) => Some(lt.to_string()),
                    _ => None,
                })
                .collect();
            if inner.is_empty() {
                ident
            } else {
                format!("{ident}<{}>", inner.join(", "))
            }
        }
        PathArguments::Parenthesized(args) => {
            let inputs: Vec<String> = args
                .inputs
                .iter()
                .map(|arg| format_rust_type(&arg.ty, generics))
                .collect();
            let output = match &args.output {
                ReturnType::Default => String::new(),
                ReturnType::Type(_, ty) => format!(" -> {}", format_rust_type(ty, generics)),
            };
            format!("{ident}({}){output}", inputs.join(", "))
        }
    }
}

fn format_trait_bounds<'a>(
    bounds: impl IntoIterator<Item = &'a TypeParamBound>,
    generics: &HashMap<String, String>,
) -> String {
    let mut parts = Vec::new();
    for bound in bounds {
        match bound {
            TypeParamBound::Trait(tb) => {
                let s = format_path_short(&tb.path, generics);
                // Omit standard marker bounds so the table stays concise.
                if !matches!(s.as_str(), "Send" | "Sync") {
                    parts.push(s);
                }
            }
            TypeParamBound::Lifetime(_) => {}
            _ => {}
        }
    }
    if parts.is_empty() {
        "impl Trait".to_string()
    } else {
        format!("impl {}", parts.join(" + "))
    }
}

fn format_rust_type(ty: &Type, generics: &HashMap<String, String>) -> String {
    match ty {
        Type::Reference(r) => {
            let mutability = if r.mutability.is_some() { "mut " } else { "" };
            format!("&{mutability}{}", format_rust_type(&r.elem, generics))
        }
        Type::ImplTrait(it) => format_trait_bounds(&it.bounds, generics),
        Type::Path(TypePath { path, .. }) => format_path_short(path, generics),
        _ => "custom".to_string(),
    }
}

fn collect_generic_bounds(generics: &syn::Generics) -> HashMap<String, String> {
    let empty = HashMap::new();
    let mut map = HashMap::new();
    for param in &generics.params {
        if let GenericParam::Type(t) = param {
            let ident = t.ident.to_string();
            if t.bounds.is_empty() {
                map.insert(ident.clone(), ident);
            } else {
                map.insert(ident, format_trait_bounds(&t.bounds, &empty));
            }
        }
    }
    if let Some(where_clause) = &generics.where_clause {
        for pred in &where_clause.predicates {
            if let syn::WherePredicate::Type(pt) = pred
                && let Type::Path(TypePath { path, .. }) = &pt.bounded_ty
                && let Some(ident) = path.get_ident()
                && !pt.bounds.is_empty()
            {
                map.insert(ident.to_string(), format_trait_bounds(&pt.bounds, &empty));
            }
        }
    }
    map
}

fn parse_method_configs(
    method: &ImplItemFn,
    is_builder: bool,
    impl_generics: &HashSet<String>,
    impl_bounds: &HashMap<String, String>,
    registry_keys: &[String],
) -> Result<Vec<LayerConfigField>> {
    let method_name = method.sig.ident.to_string();
    let markers = parse_method_markers(&method.attrs);
    if markers.skip {
        return Ok(Vec::new());
    }

    // Collect non-receiver parameters.
    let mut params: Vec<(String, &Type)> = Vec::new();
    let mut has_self = false;
    let mut mut_ref_self = false;
    for arg in &method.sig.inputs {
        match arg {
            FnArg::Receiver(r) => {
                has_self = true;
                mut_ref_self = matches!(r.kind, ReceiverKind::Reference(_, _, Some(_)));
            }
            FnArg::Typed(pat_type) => {
                let param_name = match pat_type.pat.as_ref() {
                    Pat::Ident(ident) => ident.ident.to_string(),
                    _ => "value".to_string(),
                };
                params.push((param_name, pat_type.ty.as_ref()));
            }
        }
    }

    // Skip lifecycle / terminal methods.
    if matches!(
        method_name.as_str(),
        "builder" | "build" | "register" | "register_default" | "register_global" | "default"
    ) {
        return Ok(Vec::new());
    }
    if method_name == "new" && params.is_empty() {
        return Ok(Vec::new());
    }
    // Skip read-only getters (methods taking `&self` with no extra arguments).
    if has_self && params.is_empty() && !method_name.starts_with("with") {
        return Ok(Vec::new());
    }

    let mut method_generics = impl_generics.clone();
    method_generics.extend(collect_type_params(&method.sig.generics));
    let mut generic_bounds = impl_bounds.clone();
    generic_bounds.extend(collect_generic_bounds(&method.sig.generics));

    let deprecated = parse_attr_deprecated(&method.attrs)?;
    let method_doc = clean_doc_prose(&method.attrs);

    // Case 1: constructor `new(a, b, ...)` with one or more required parameters.
    if method_name == "new" && !has_self {
        let mut fields = Vec::with_capacity(params.len());
        for (param_name, ty) in params {
            let name = if markers.option.is_some() && markers.param_docs.is_empty() {
                markers.option.clone().unwrap()
            } else {
                param_name.clone()
            };
            let (value_type, inferred_rust_only) =
                classify_type(ty, &method_generics, !markers.values.is_empty());
            let rust_only = markers.rust_only.unwrap_or(inferred_rust_only);
            let registry_key = resolve_registry_key(&markers, &name, registry_keys);
            let comments = markers
                .param_docs
                .get(&param_name)
                .cloned()
                .unwrap_or_else(|| method_doc.clone());
            let example = markers
                .param_examples
                .get(&param_name)
                .cloned()
                .or_else(|| markers.example.clone());
            fields.push(LayerConfigField {
                name,
                value_type,
                required: markers.required.unwrap_or(true),
                group: markers.group.clone(),
                default_value: markers.default_value.clone(),
                example,
                values: markers.values.clone(),
                registry_key,
                rust_method: method_name.clone(),
                rust_type: format_rust_type(ty, &generic_bounds),
                is_builder_method: is_builder,
                mut_ref_self: false,
                takes_owned_string: is_owned_string_type(ty),
                rust_only,
                deprecated: deprecated.clone(),
                comments,
            });
        }
        return Ok(fields);
    }

    // Case 2: zero-argument boolean toggle (`with_jitter`, `without_stat_hedge`).
    if has_self && params.is_empty() {
        let (default_name, default_val) = if let Some(rest) = method_name.strip_prefix("without_") {
            (rest.to_string(), "true".to_string())
        } else if let Some(rest) = method_name.strip_prefix("with_") {
            (rest.to_string(), "false".to_string())
        } else {
            return Ok(Vec::new());
        };
        let name = markers.option.clone().unwrap_or(default_name);
        let registry_key = resolve_registry_key(&markers, &name, registry_keys);
        return Ok(vec![LayerConfigField {
            name,
            value_type: LayerConfigType::Bool,
            required: markers.required.unwrap_or(false),
            group: markers.group,
            default_value: markers.default_value.or(Some(default_val)),
            example: markers.example,
            values: Vec::new(),
            registry_key,
            rust_method: method_name,
            rust_type: "bool".to_string(),
            is_builder_method: is_builder,
            mut_ref_self,
            takes_owned_string: false,
            rust_only: markers.rust_only.unwrap_or(false),
            deprecated,
            comments: method_doc,
        }]);
    }

    // Case 3: named factory (`from_overrides`) or fluent setter / builder method.
    let is_setter = method_name.starts_with("with_")
        || method_name == "from_overrides"
        || is_builder
        || markers.option.is_some();
    if !is_setter {
        return Ok(Vec::new());
    }

    let default_name = method_name
        .strip_prefix("with_")
        .unwrap_or(&method_name)
        .to_string();
    let name = markers.option.clone().unwrap_or(default_name);

    let (value_type, inferred_rust_only, rust_type, takes_owned_string) = if params.len() == 1 {
        let (vt, ro) = classify_type(params[0].1, &method_generics, !markers.values.is_empty());
        (
            vt,
            ro,
            format_rust_type(params[0].1, &generic_bounds),
            is_owned_string_type(params[0].1),
        )
    } else {
        // Multi-argument builder setters such as `route(pattern, op)` or
        // `with_operation_timeout(operation, timeout)` are structured non-scalar options.
        let sig = params
            .iter()
            .map(|(_, ty)| format_rust_type(ty, &generic_bounds))
            .collect::<Vec<_>>()
            .join(", ");
        (LayerConfigType::Custom, false, sig, false)
    };

    let rust_only = markers.rust_only.unwrap_or(inferred_rust_only);
    let registry_key = resolve_registry_key(&markers, &name, registry_keys);

    Ok(vec![LayerConfigField {
        name,
        value_type,
        required: markers.required.unwrap_or(false),
        group: markers.group,
        default_value: markers.default_value,
        example: markers.example,
        values: markers.values,
        registry_key,
        rust_method: method_name,
        rust_type,
        is_builder_method: is_builder,
        mut_ref_self,
        takes_owned_string,
        rust_only,
        deprecated,
        comments: method_doc,
    }])
}

fn resolve_registry_key(
    markers: &MethodMarkers,
    option_name: &str,
    registry_keys: &[String],
) -> Option<String> {
    if let Some(explicit) = &markers.registry_key {
        return Some(explicit.clone());
    }
    if registry_keys.iter().any(|k| k == option_name) {
        return Some(option_name.to_string());
    }
    None
}

fn classify_type(
    ty: &Type,
    generics: &HashSet<String>,
    has_values: bool,
) -> (LayerConfigType, bool) {
    if has_values {
        return (LayerConfigType::Enum, false);
    }

    match ty {
        Type::Reference(r) => {
            if let Type::Path(p) = r.elem.as_ref()
                && p.path.is_ident("str")
            {
                return (LayerConfigType::String, false);
            }
            (LayerConfigType::Custom, true)
        }
        Type::ImplTrait(_) => (LayerConfigType::Custom, true),
        Type::Path(TypePath { path, .. }) => {
            let Some(segment) = path.segments.last() else {
                return (LayerConfigType::Custom, true);
            };
            let ident = segment.ident.to_string();
            if generics.contains(&ident) {
                return (LayerConfigType::Custom, true);
            }
            match ident.as_str() {
                "bool" => (LayerConfigType::Bool, false),
                "u8" | "u16" | "u32" | "u64" | "usize" | "i32" | "i64" => {
                    (LayerConfigType::Integer, false)
                }
                "f32" | "f64" => (LayerConfigType::Float, false),
                "String" | "str" => (LayerConfigType::String, false),
                "Duration" | "SignedDuration" => (LayerConfigType::Duration, false),
                "Operator" => (LayerConfigType::Operator, false),
                "Vec" => {
                    if let PathArguments::AngleBracketed(args) = &segment.arguments
                        && let Some(GenericArgument::Type(Type::Path(inner))) = args.args.first()
                        && let Some(inner_seg) = inner.path.segments.last()
                    {
                        match inner_seg.ident.to_string().as_str() {
                            "f64" | "f32" => return (LayerConfigType::FloatList, true),
                            "String" => return (LayerConfigType::StringList, false),
                            _ => {}
                        }
                    }
                    (LayerConfigType::Custom, true)
                }
                _ => (LayerConfigType::Custom, true),
            }
        }
        _ => (LayerConfigType::Custom, true),
    }
}

fn parse_attr_deprecated(attrs: &[Attribute]) -> Result<Option<AttrDeprecated>> {
    let deprecated: Vec<_> = attrs
        .iter()
        .filter(|attr| attr.path().is_ident("deprecated"))
        .collect();

    if deprecated.len() > 1 {
        bail!("only one deprecated attribute is allowed");
    }

    let Some(attr) = deprecated.first() else {
        return Ok(None);
    };

    let mut result = AttrDeprecated::default();
    if matches!(attr.meta, syn::Meta::List(_)) {
        attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("since") {
                let s: LitStr = meta.value()?.parse()?;
                result.since = s.value();
            }
            if meta.path.is_ident("note") {
                let s: LitStr = meta.value()?.parse()?;
                result.note = s.value();
            }
            Ok(())
        })?;
    }

    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace_dir;

    #[test]
    fn parses_all_workspace_layers_and_matches_registry_keys() {
        let layers = parse(&workspace_dir()).expect("workspace layers must parse");
        assert!(
            layers.len() >= 28,
            "expected at least 28 layers, got {}",
            layers.len()
        );

        // Every runtime key read inside `register_*_layer` must have a matching
        // documented config option with `registry_key == Some(key)`.
        for layer in &layers {
            assert!(
                !layer.description.is_empty(),
                "layer {} is missing a description",
                layer.slug
            );
            for key in &layer.registry_keys {
                assert!(
                    layer
                        .configs
                        .iter()
                        .any(|c| c.registry_key.as_deref() == Some(key.as_str())),
                    "layer {} registers runtime option `{key}` in register_*_layer, \
                     but no matching parsed config field has registry_key = Some({key:?}); \
                     parsed configs: {:?}",
                    layer.slug,
                    layer
                        .configs
                        .iter()
                        .map(|c| (&c.name, &c.registry_key))
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn retry_layer_extracts_configs_and_defaults() {
        let layers = parse(&workspace_dir()).expect("workspace layers must parse");
        let retry = layers
            .iter()
            .find(|l| l.slug == "retry")
            .expect("retry layer");
        assert_eq!(retry.name, "RetryLayer");
        assert_eq!(retry.feature.as_deref(), Some("layers-retry"));
        assert_eq!(retry.registry_name.as_deref(), Some("retry"));

        let max_times = retry
            .configs
            .iter()
            .find(|c| c.name == "max_times")
            .expect("max_times");
        assert_eq!(max_times.value_type, LayerConfigType::Integer);
        assert_eq!(max_times.default_value.as_deref(), Some("3"));
        assert_eq!(max_times.registry_key.as_deref(), Some("max_times"));
        assert!(!max_times.rust_only);

        let notify = retry
            .configs
            .iter()
            .find(|c| c.name == "notify")
            .expect("notify");
        assert!(notify.rust_only);
        assert_eq!(notify.registry_key, None);
    }

    #[test]
    fn checksum_layer_extracts_enum_values() {
        let layers = parse(&workspace_dir()).expect("workspace layers must parse");
        let checksum = layers
            .iter()
            .find(|l| l.slug == "checksum")
            .expect("checksum layer");
        let write = checksum
            .configs
            .iter()
            .find(|c| c.name == "write")
            .expect("write option");
        assert_eq!(write.value_type, LayerConfigType::Enum);
        assert_eq!(write.default_value.as_deref(), Some("fast"));
        assert_eq!(write.registry_key.as_deref(), Some("write"));
        assert!(write.values.contains(&"crc32c".to_string()));
        assert!(write.values.contains(&"none".to_string()));
    }

    #[test]
    fn parses_examples_with_equals_and_param_examples_and_ctor_shapes() {
        let layers = parse(&workspace_dir()).expect("workspace layers must parse");

        // The parser must not treat `@example` values containing `=` as parameter examples.
        let cap = layers
            .iter()
            .find(|l| l.slug == "capability-override")
            .expect("capability-override layer");
        let overrides = cap
            .configs
            .iter()
            .find(|c| c.name == "overrides")
            .expect("overrides option");
        assert_eq!(
            overrides.example.as_deref(),
            Some("write_with_if_not_exists=false")
        );

        // `@param-example` binds per-parameter examples for multi-arg constructors.
        let throttle = layers
            .iter()
            .find(|l| l.slug == "throttle")
            .expect("throttle layer");
        let bandwidth = throttle
            .configs
            .iter()
            .find(|c| c.name == "bandwidth")
            .expect("bandwidth option");
        let burst = throttle
            .configs
            .iter()
            .find(|c| c.name == "burst")
            .expect("burst option");
        assert_eq!(bandwidth.example.as_deref(), Some("1048576"));
        assert_eq!(burst.example.as_deref(), Some("8388608"));
        assert_eq!(bandwidth.rust_type, "u32");

        // Builder-only layers record `has_builder = true` and `has_new = false`.
        for slug in [
            "fastmetrics",
            "prometheus",
            "prometheus-client",
            "otel-metrics",
        ] {
            let layer = layers
                .iter()
                .find(|l| l.slug == slug)
                .unwrap_or_else(|| panic!("missing {slug}"));
            assert!(layer.ctor.has_builder, "{slug} must record has_builder");
            assert!(!layer.ctor.has_new, "{slug} must not record has_new");
            assert!(
                !layer.ctor.builder_terminals.is_empty(),
                "{slug} must record builder terminal methods"
            );
        }

        // `&mut self` mutator with owned `String` is recorded accurately.
        let imm = layers
            .iter()
            .find(|l| l.slug == "immutable-index")
            .expect("immutable-index layer");
        let keys = imm
            .configs
            .iter()
            .find(|c| c.name == "keys")
            .expect("keys option");
        assert!(keys.mut_ref_self);
        assert!(keys.takes_owned_string);
        assert_eq!(keys.rust_type, "String");
    }
}
