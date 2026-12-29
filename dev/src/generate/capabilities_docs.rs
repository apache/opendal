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

//! Generate the website capability matrix from the manifest and service declarations.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use proc_macro2::Span;
use serde::Serialize;
use syn::spanned::Spanned;
use syn::visit::{self, Visit};
use syn::{
    Attribute, BinOp, Expr, ExprBinary, ExprCall, ExprCast, ExprField, ExprGroup, ExprLit,
    ExprMacro, ExprMethodCall, ExprParen, ExprPath, ExprUnary, Item, ItemConst, ItemMod, Lit,
    Member, Meta, Type, TypePath, UnOp,
};

use super::capability::{self, ManifestEntry, ManifestKind};
use super::parser::Services;

const STANDARD_S3_BUCKETS: &str = "Standard S3 buckets (not S3 Express One Zone)";

const SUMMARY_FIELDS: &[&str] = &[
    "stat",
    "read",
    "write",
    "create_dir",
    "delete",
    "copy",
    "compose",
    "restore",
    "rename",
    "list",
    "presign",
    "shared",
];

const GROUPS: &[CapabilityGroupDoc] = &[
    CapabilityGroupDoc {
        id: "summary",
        label: "Summary",
        description: "Core storage operations and shared storage declared by each service.",
    },
    CapabilityGroupDoc {
        id: "stat",
        label: "Stat",
        description: "Metadata retrieval and conditional stat checks.",
    },
    CapabilityGroupDoc {
        id: "read",
        label: "Read",
        description: "Object reads, suffix ranges, conditional reads, and versioning.",
    },
    CapabilityGroupDoc {
        id: "write",
        label: "Write",
        description: "Single and multipart writes, append, conditional writes, and size limits.",
    },
    CapabilityGroupDoc {
        id: "list",
        label: "List",
        description: "Directory and prefix listing, start-after, native recursion, versions, deleted entries, and native glob.",
    },
    CapabilityGroupDoc {
        id: "delete",
        label: "Delete",
        description: "Object deletion, native recursive deletion, conditional deletes, versioning, and batch size limits.",
    },
    CapabilityGroupDoc {
        id: "copy",
        label: "Copy",
        description: "Server-side copy, segmented multipart copy, conditional copy, and metadata replacement.",
    },
    CapabilityGroupDoc {
        id: "compose",
        label: "Compose",
        description: "Server-side object composition from existing source objects.",
    },
    CapabilityGroupDoc {
        id: "presign",
        label: "Presign",
        description: "Presigned HTTP URL generation for client-side stat, read, write, and delete.",
    },
    CapabilityGroupDoc {
        id: "hints",
        label: "Hints",
        description: "Native directory stat, shared storage, and whether a file and directory can coexist.",
    },
    CapabilityGroupDoc {
        id: "other",
        label: "Other",
        description: "Directory creation, rename, and object restoration.",
    },
];

#[derive(Debug, Serialize)]
pub struct CapabilitiesOutput {
    pub groups: &'static [CapabilityGroupDoc],
    pub fields: Vec<CapabilityFieldDoc>,
    pub services: Vec<ServiceCapabilityDoc>,
}

#[derive(Debug, Serialize)]
pub struct CapabilityGroupDoc {
    pub id: &'static str,
    pub label: &'static str,
    pub description: &'static str,
}

#[derive(Debug, Serialize)]
pub struct CapabilityFieldDoc {
    pub name: String,
    pub short: String,
    pub group: &'static str,
    pub kind: &'static str,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub summary: bool,
    pub doc: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum NativeBoolDoc {
    Supported(bool),
    Conditional(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LimitValueDoc {
    pub display: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub condition: Option<&'static str>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ServiceCapabilityDoc {
    pub name: String,
    pub scheme: String,
    pub native: BTreeMap<String, NativeBoolDoc>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub limits: BTreeMap<String, LimitValueDoc>,
}

struct ConstDef {
    rel_path: String,
    name: String,
    expr: Expr,
}

pub fn generate(workspace_dir: &Path, services: &Services) -> Result<()> {
    let output = extract_all(workspace_dir, services)?;

    let path = workspace_dir.join("website/data/capabilities.json");
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&output)?;
    fs::write(&path, format!("{json}\n"))
        .with_context(|| format!("failed to write {}", path.display()))?;
    log::info!(
        "generated {} with {} services and {} capability fields",
        path.display(),
        output.services.len(),
        output.fields.len()
    );
    Ok(())
}

pub fn extract_all(workspace_dir: &Path, services: &Services) -> Result<CapabilitiesOutput> {
    let manifest =
        capability::parse_core_manifest(&workspace_dir.join("rust/core/src/types/capability.rs"))?;
    let fields = manifest
        .fields
        .iter()
        .chain(&manifest.hints)
        .map(build_field_doc)
        .collect();
    let capabilities: HashMap<&str, &ManifestKind> = manifest
        .fields
        .iter()
        .map(|field| (field.name.as_str(), &field.kind))
        .collect();
    let hints: HashMap<&str, &ManifestKind> = manifest
        .hints
        .iter()
        .map(|field| (field.name.as_str(), &field.kind))
        .collect();

    let mut service_docs = Vec::with_capacity(services.len());
    for (name, service) in services {
        let doc = extract_service_capability(
            workspace_dir,
            name,
            &service.source_dir,
            &capabilities,
            &hints,
        )
        .with_context(|| format!("failed to extract capability for service `{name}`"))?;
        service_docs.push(doc);
    }
    service_docs.sort_by(|a, b| a.scheme.cmp(&b.scheme));

    Ok(CapabilitiesOutput {
        groups: GROUPS,
        fields,
        services: service_docs,
    })
}

fn build_field_doc(field: &ManifestEntry) -> CapabilityFieldDoc {
    let group = GROUPS
        .iter()
        .find(|group| group.id == field.domain)
        .map_or("other", |group| group.id);
    let short = field
        .name
        .strip_prefix(group)
        .and_then(|name| name.strip_prefix('_'))
        .unwrap_or(&field.name);
    let kind = match field.kind {
        ManifestKind::Limit { .. } if field.domain == "delete" => "count",
        ManifestKind::Limit { .. } => "bytes",
        _ => "bool",
    };

    CapabilityFieldDoc {
        summary: SUMMARY_FIELDS.contains(&field.name.as_str()),
        name: field.name.clone(),
        short: short.to_string(),
        group,
        kind,
        doc: sanitize_website_doc(&field.doc),
    }
}

fn sanitize_website_doc(doc: &str) -> String {
    let kept: Vec<&str> = doc
        .split_inclusive(". ")
        .map(str::trim)
        .filter(|sentence| !sentence.contains("::"))
        .collect();
    kept.join(" ")
}

fn extract_service_capability(
    workspace_dir: &Path,
    name: &str,
    src_dir: &Path,
    capabilities: &HashMap<&str, &ManifestKind>,
    hints: &HashMap<&str, &ManifestKind>,
) -> Result<ServiceCapabilityDoc> {
    let mut consts = Vec::new();
    collect_consts_in_dir(workspace_dir, src_dir, &mut consts)?;
    let (cap_path, cap_expr) = find_service_declaration(workspace_dir, src_dir, "Capability")?;
    let (hint_path, hint_expr) = find_service_declaration(workspace_dir, src_dir, "Hints")?;

    let (mut native, limits) = parse_declaration(
        name,
        &cap_path,
        &cap_expr,
        "Capability",
        capabilities,
        &consts,
    )?;
    let (hint_values, _) =
        parse_declaration(name, &hint_path, &hint_expr, "Hints", hints, &consts)?;
    native.extend(hint_values);

    Ok(ServiceCapabilityDoc {
        name: name.to_string(),
        scheme: name.replace('_', "-"),
        native,
        limits,
    })
}

type NativeDeclaration = (
    BTreeMap<String, NativeBoolDoc>,
    BTreeMap<String, LimitValueDoc>,
);

fn parse_declaration(
    service: &str,
    rel_path: &str,
    expr: &Expr,
    ty: &str,
    fields: &HashMap<&str, &ManifestKind>,
    consts: &[ConstDef],
) -> Result<NativeDeclaration> {
    let mut seen = HashSet::new();
    let mut native = BTreeMap::new();
    let mut limits = BTreeMap::new();
    let mut expr = strip_parens(expr);
    while let Expr::MethodCall(call) = expr {
        let method = call.method.to_string();
        let Some(field) = method.strip_prefix("with_") else {
            bail!("{}: expected a {ty} setter", loc(rel_path, call.span()));
        };
        let Some(kind) = fields.get(field) else {
            bail!(
                "{}: unknown {ty} field `{field}`",
                loc(rel_path, call.span())
            );
        };
        if call.args.len() != 1 || !seen.insert(field.to_string()) {
            bail!(
                "{}: expected one call to `{method}` with one value",
                loc(rel_path, call.span())
            );
        }
        let value = &call.args[0];
        match kind {
            ManifestKind::Bit { index } => {
                debug_assert!(*index < 128);
                let doc = match (rel_path, field, service) {
                    ("rust/services/s3/src/backend.rs", _, scheme)
                        if extract_field_or_ident(value).as_deref()
                            == Some("s3_can_target_version") =>
                    {
                        let condition = if scheme == "s3" {
                            "General-purpose S3 buckets except Garage"
                        } else {
                            STANDARD_S3_BUCKETS
                        };
                        Some(NativeBoolDoc::Conditional(condition.to_string()))
                    }
                    (
                        "rust/services/s3/src/backend.rs",
                        "write_with_checksum"
                        | "list_with_resume_token"
                        | "write_with_resume_token",
                        preset,
                    ) if preset != "s3" => None,
                    ("rust/services/s3/src/backend.rs", "file_and_dir_coexist", "s3") => {
                        Some(NativeBoolDoc::Conditional(
                            "General-purpose S3 buckets except MinIO and SeaweedFS".to_string(),
                        ))
                    }
                    ("rust/services/s3/src/backend.rs", "file_and_dir_coexist", _) => {
                        Some(NativeBoolDoc::Supported(true))
                    }
                    _ => eval_bool_field(value, rel_path)?,
                };
                if let Some(doc) = doc {
                    native.insert(field.to_string(), doc);
                }
            }
            ManifestKind::Limit { slot } => {
                debug_assert!(*slot < 6);
                if let Some(doc) = eval_limit(field, value, rel_path, consts)? {
                    limits.insert(field.to_string(), doc);
                }
            }
            ManifestKind::Derived { .. } => bail!(
                "{}: cannot set derived field `{field}`",
                loc(rel_path, call.span())
            ),
        }
        expr = strip_parens(&call.receiver);
    }
    if !is_constructor(expr, ty) {
        bail!(
            "{}: expected `{ty}::new()` at the start of the declaration",
            loc(rel_path, expr.span())
        );
    }

    for (name, kind) in fields {
        if let ManifestKind::Derived { index, inputs } = kind {
            debug_assert!(*index < 128);
            let values: Vec<_> = inputs.iter().filter_map(|name| native.get(name)).collect();
            if values.contains(&&NativeBoolDoc::Supported(true)) {
                native.insert((*name).to_string(), NativeBoolDoc::Supported(true));
                continue;
            }
            let mut conditions = Vec::new();
            for value in values {
                if let NativeBoolDoc::Conditional(condition) = value
                    && !conditions.contains(&condition.as_str())
                {
                    conditions.push(condition.as_str());
                }
            }
            if !conditions.is_empty() {
                native.insert(
                    (*name).to_string(),
                    NativeBoolDoc::Conditional(conditions.join(" or ")),
                );
            }
        }
    }
    Ok((native, limits))
}

fn is_constructor(expr: &Expr, ty: &str) -> bool {
    let Expr::Call(ExprCall { func, args, .. }) = strip_parens(expr) else {
        return false;
    };
    args.is_empty()
        && matches!(
            strip_parens(func),
            Expr::Path(ExprPath { path, .. })
                if path.segments.iter().map(|s| s.ident.to_string()).eq([ty, "new"])
        )
}

fn find_service_declaration(
    workspace_dir: &Path,
    src_dir: &Path,
    ty: &str,
) -> Result<(String, Expr)> {
    for rel in ["backend.rs", "core.rs"] {
        let file_path = src_dir.join(rel);
        if !file_path.is_file() {
            continue;
        }
        let rel_display = file_path
            .strip_prefix(workspace_dir)
            .unwrap_or(&file_path)
            .to_string_lossy()
            .replace('\\', "/");
        let content = fs::read_to_string(&file_path)
            .with_context(|| format!("failed to read {rel_display}"))?;
        let ast =
            syn::parse_file(&content).with_context(|| format!("failed to parse {rel_display}"))?;
        let mut finder = DeclarationFinder {
            ty,
            found: Vec::new(),
        };
        finder.visit_file(&ast);

        if finder.found.len() > 1 {
            bail!(
                "{rel_display}: found {} {ty} declarations; expected 1",
                finder.found.len()
            );
        }
        if let Some(expr) = finder.found.pop() {
            return Ok((rel_display, expr));
        }
    }

    bail!(
        "no {ty} declaration in {}/{{backend.rs,core.rs}}",
        src_dir.display()
    )
}

struct DeclarationFinder<'a> {
    ty: &'a str,
    found: Vec<Expr>,
}

impl<'ast> Visit<'ast> for DeclarationFinder<'_> {
    fn visit_item(&mut self, item: &'ast Item) {
        if !has_cfg_test(item_attrs(item)) {
            visit::visit_item(self, item);
        }
    }

    fn visit_expr(&mut self, expr: &'ast Expr) {
        let mut root = strip_parens(expr);
        while let Expr::MethodCall(call) = root {
            root = strip_parens(&call.receiver);
        }
        if is_constructor(root, self.ty) {
            self.found.push(expr.clone());
        } else {
            visit::visit_expr(self, expr);
        }
    }
}

fn collect_consts_in_dir(workspace_dir: &Path, dir: &Path, out: &mut Vec<ConstDef>) -> Result<()> {
    let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<std::io::Result<_>>()?;
    entries.sort_by_key(|e| e.file_name());

    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            collect_consts_in_dir(workspace_dir, &path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let rel_display = path
                .strip_prefix(workspace_dir)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let ast = syn::parse_file(&fs::read_to_string(&path)?)
                .with_context(|| format!("failed to parse {rel_display}"))?;
            collect_consts_in_items(&ast.items, &rel_display, out)?;
        }
    }
    Ok(())
}

fn collect_consts_in_items(items: &[Item], rel_path: &str, out: &mut Vec<ConstDef>) -> Result<()> {
    for item in items {
        if has_cfg_test(item_attrs(item)) {
            continue;
        }
        match item {
            Item::Mod(ItemMod {
                content: Some((_, inner_items)),
                ..
            }) => {
                collect_consts_in_items(inner_items, rel_path, out)?;
            }
            Item::Const(ItemConst {
                ident, ty, expr, ..
            }) if matches!(&**ty, Type::Path(TypePath { path, .. }) if path.is_ident("usize") || path.is_ident("u64")) =>
            {
                out.push(ConstDef {
                    rel_path: rel_path.to_string(),
                    name: ident.to_string(),
                    expr: (**expr).clone(),
                });
            }
            _ => {}
        }
    }
    Ok(())
}

fn eval_bool_field(expr: &Expr, rel_path: &str) -> Result<Option<NativeBoolDoc>> {
    if let Expr::Lit(ExprLit {
        lit: Lit::Bool(value),
        ..
    }) = strip_parens(expr)
    {
        return Ok(value.value.then_some(NativeBoolDoc::Supported(true)));
    }
    Ok(Some(NativeBoolDoc::Conditional(describe_bool_condition(
        expr, rel_path,
    )?)))
}

fn describe_bool_condition(expr: &Expr, rel_path: &str) -> Result<String> {
    let expr = strip_parens(expr);
    match expr {
        Expr::Binary(ExprBinary {
            left,
            op: BinOp::Or(_),
            right,
            ..
        }) => {
            let left = describe_bool_condition(left, rel_path)?;
            let right = describe_bool_condition(right, rel_path)?;
            if let Some(platform) = right.strip_suffix(" only") {
                Ok(format!("{left} or on {platform}"))
            } else {
                Ok(format!("{left} or {right}"))
            }
        }
        Expr::Macro(ExprMacro { mac, .. }) if mac.path.is_ident("cfg") => {
            match mac
                .tokens
                .to_string()
                .replace(char::is_whitespace, "")
                .as_str()
            {
                "unix" => Ok("Unix only".to_string()),
                r#"target_os="linux""# => Ok("Linux only".to_string()),
                _ => bail!(
                    "{}: unsupported `cfg!({})` in capability boolean field",
                    loc(rel_path, mac.span()),
                    mac.tokens
                ),
            }
        }
        Expr::MethodCall(ExprMethodCall {
            receiver,
            method,
            args,
            ..
        }) if args.is_empty() && (method == "is_some" || method == "is_none") => {
            let Some(ident) = extract_field_or_ident(receiver) else {
                bail!(
                    "{}: unsupported `.{method}()` receiver in capability field",
                    loc(rel_path, receiver.span())
                );
            };
            if method == "is_some" {
                Ok(format!("Requires `{ident}`"))
            } else if ident == "auth" {
                Ok("Anonymous only (no credentials configured)".to_string())
            } else {
                Ok(format!("When `{ident}` is not set"))
            }
        }
        Expr::Unary(ExprUnary {
            op: UnOp::Not(_),
            expr: inner,
            ..
        }) => {
            let Some(ident) = extract_field_or_ident(inner) else {
                bail!(
                    "{}: unsupported negated capability expression",
                    loc(rel_path, inner.span())
                );
            };
            match ident.as_str() {
                "is_s3_express" => Ok(STANDARD_S3_BUCKETS.to_string()),
                "is_bucket" => Ok("Git-backed Hugging Face repositories".to_string()),
                _ => Ok(format!("When `{ident}` is disabled")),
            }
        }
        Expr::Path(ExprPath { path, .. }) => {
            if let Some(ident) = path.get_ident().map(ToString::to_string) {
                if ident == "is_bucket" {
                    return Ok("Hugging Face buckets".to_string());
                }
                if ident == "oss_can_checksum" {
                    return Ok(
                        "Standard OSS regional HTTPS endpoints for signed, non-append Any and Fast writes"
                            .to_string(),
                    );
                }
                if ident == "azblob_can_checksum" {
                    return Ok(
                        "Standard Azure Blob endpoints (`https://<account>.blob.core.windows.net`)"
                            .to_string(),
                    );
                }
                if ident == "azblob_can_presign_read" {
                    return Ok(
                        "Requires `sas_token`, a host-style endpoint with Shared Key, or explicit service principal credentials on a matching HTTPS Blob endpoint for reads, with `skip_signature` disabled"
                            .to_string(),
                    );
                }
                if ident == "azblob_can_presign" {
                    return Ok(
                        "Requires `sas_token` or a host-style endpoint with `account_key` (and `account_name`), with `skip_signature` disabled"
                            .to_string(),
                    );
                }
                if ident == "gcs_can_restore" || ident == "gcs_can_checksum" {
                    return Ok(
                        "Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled"
                            .to_string(),
                    );
                }
                if ident == "gcs_grpc_can_checksum" {
                    return Ok(
                        "Requires authenticated writes to the default gRPC endpoint (`https://storage.googleapis.com`)"
                            .to_string(),
                    );
                }
                if ident == "gcs_can_list_deleted" {
                    return Ok(
                        "Requires a bucket with a soft-delete policy at the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled. Entries requiring a hierarchical namespace restore token are unsupported"
                            .to_string(),
                    );
                }
                if ident == "s3_write_can_multi" {
                    return Ok("When `checksum_algorithm` is not `md5`".to_string());
                }
                if ident == "s3_can_resume_write" {
                    return Ok(
                        "General-purpose S3 buckets without a provider or MD5 configuration"
                            .to_string(),
                    );
                }
                if ident == "s3_can_resume_list" {
                    return Ok("General-purpose S3 buckets without a provider".to_string());
                }
                if ident == "s3_can_checksum" {
                    return Ok(
                        "General-purpose S3 buckets without a provider, Ceph RGW, Garage, MinIO, RustFS, SeaweedFS, Swift S3 API, or signed non-append CRC32C writes to S3 Express One Zone directory buckets"
                            .to_string(),
                    );
                }
                if let Some(rest) = ident.strip_prefix("has_") {
                    return Ok(format!("Requires `{rest}`"));
                }
            }
            bail!(
                "{}: unsupported capability boolean expression; add an explicit mapping in dev/src/generate/capabilities_docs.rs",
                loc(rel_path, expr.span())
            )
        }
        _ => bail!(
            "{}: unsupported capability boolean expression; add an explicit mapping in dev/src/generate/capabilities_docs.rs",
            loc(rel_path, expr.span())
        ),
    }
}

fn eval_limit(
    field: &str,
    expr: &Expr,
    rel_path: &str,
    consts: &[ConstDef],
) -> Result<Option<LimitValueDoc>> {
    let (value, condition) = match strip_parens(expr) {
        Expr::Path(ExprPath { path, .. }) if path.is_ident("None") => return Ok(None),
        Expr::Call(ExprCall { func, args, .. })
            if args.len() == 1
                && matches!(strip_parens(func), Expr::Path(ExprPath { path, .. }) if path.is_ident("Some")) =>
        {
            (&args[0], None)
        }
        Expr::MethodCall(call)
            if rel_path == "rust/services/hf/src/backend.rs"
                && field == "delete_max_size"
                && call.method == "then_some"
                && call.args.len() == 1
                && *strip_parens(&call.receiver) == syn::parse_quote!(repo.is_bucket()) =>
        {
            (
                &call.args[0],
                Some("Buckets only. Git-backed repositories delete each path individually."),
            )
        }
        _ => bail!(
            "{}: unsupported capability limit expression",
            loc(rel_path, expr.span())
        ),
    };
    let value = eval_u64_expr(value, rel_path, consts, &mut HashSet::new())?;
    if value == 0 {
        return Ok(None);
    }
    let display = if field == "delete_max_size" {
        format_with_commas(value)
    } else {
        format_bytes(value)
    };
    Ok(Some(LimitValueDoc { display, condition }))
}

fn eval_u64_expr(
    expr: &Expr,
    rel_path: &str,
    consts: &[ConstDef],
    visiting: &mut HashSet<String>,
) -> Result<u64> {
    let expr = strip_parens(expr);
    match expr {
        Expr::Lit(ExprLit {
            lit: Lit::Int(lit), ..
        }) => Ok(lit.base10_parse::<u64>()?),
        Expr::Cast(ExprCast {
            expr: inner, ty, ..
        }) => {
            if !matches!(&**ty, Type::Path(TypePath { path, .. }) if path.is_ident("u64")) {
                bail!(
                    "{}: unsupported cast in constant expression",
                    loc(rel_path, expr.span())
                );
            }
            eval_u64_expr(inner, rel_path, consts, visiting)
        }
        Expr::Path(ExprPath { path, .. }) => {
            let segments: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
            if segments == ["usize", "MAX"] {
                bail!(
                    "{}: use a platform-independent limit",
                    loc(rel_path, expr.span())
                );
            }
            if segments == ["u64", "MAX"] {
                return Ok(u64::MAX);
            }
            if segments == ["i64", "MAX"] {
                return Ok(i64::MAX as u64);
            }
            let Some(name) = segments.last() else {
                bail!("{}: empty constant path", loc(rel_path, expr.span()));
            };
            let mut matches = consts.iter().filter(|constant| &constant.name == name);
            let Some(def) = matches.next() else {
                bail!(
                    "{}: unknown integer constant `{}`",
                    loc(rel_path, expr.span()),
                    segments.join("::")
                );
            };
            if matches.next().is_some() {
                bail!(
                    "{}: ambiguous integer constant `{name}`",
                    loc(rel_path, expr.span())
                );
            }
            if !visiting.insert(name.clone()) {
                bail!(
                    "{}: cyclic integer constant `{name}`",
                    loc(&def.rel_path, def.expr.span())
                );
            }
            let val = eval_u64_expr(&def.expr, &def.rel_path, consts, visiting)?;
            visiting.remove(name);
            Ok(val)
        }
        Expr::Binary(ExprBinary {
            left, op, right, ..
        }) => {
            let l = eval_u64_expr(left, rel_path, consts, visiting)?;
            let r = eval_u64_expr(right, rel_path, consts, visiting)?;
            match op {
                BinOp::Mul(_) => l.checked_mul(r).ok_or_else(|| {
                    anyhow!("{}: overflow in {l} * {r}", loc(rel_path, expr.span()))
                }),
                BinOp::Div(_) => l.checked_div(r).ok_or_else(|| {
                    anyhow!(
                        "{}: division by zero in {l} / {r}",
                        loc(rel_path, expr.span())
                    )
                }),
                BinOp::Add(_) => l.checked_add(r).ok_or_else(|| {
                    anyhow!("{}: overflow in {l} + {r}", loc(rel_path, expr.span()))
                }),
                BinOp::Sub(_) => l.checked_sub(r).ok_or_else(|| {
                    anyhow!("{}: underflow in {l} - {r}", loc(rel_path, expr.span()))
                }),
                BinOp::Shl(_) => l.checked_shl(r as u32).ok_or_else(|| {
                    anyhow!("{}: overflow in {l} << {r}", loc(rel_path, expr.span()))
                }),
                _ => bail!(
                    "{}: unsupported binary operator in integer expression",
                    loc(rel_path, expr.span())
                ),
            }
        }
        _ => bail!(
            "{}: unsupported integer expression",
            loc(rel_path, expr.span())
        ),
    }
}

fn format_bytes(bytes: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const GIB: u64 = 1024 * MIB;
    const TIB: u64 = 1024 * GIB;
    const PIB: u64 = 1024 * TIB;
    const EIB: u64 = 1024 * PIB;

    if bytes == 0 {
        return "0 B".to_string();
    }
    if bytes >= EIB && !bytes.is_multiple_of(EIB) {
        let rounded = (bytes as f64 / EIB as f64).round() as u64;
        return format!("~{rounded} EiB");
    }
    for (unit_val, unit_name) in [
        (EIB, "EiB"),
        (PIB, "PiB"),
        (TIB, "TiB"),
        (GIB, "GiB"),
        (MIB, "MiB"),
        (KIB, "KiB"),
    ] {
        if bytes >= unit_val && bytes.is_multiple_of(unit_val) {
            return format!("{} {unit_name}", format_with_commas(bytes / unit_val));
        }
    }
    for (unit_val, unit_name) in [
        (1_000_000_000_u64, "GB"),
        (1_000_000_u64, "MB"),
        (1_000_u64, "KB"),
    ] {
        if bytes >= unit_val && bytes.is_multiple_of(unit_val) {
            return format!("{} {unit_name}", format_with_commas(bytes / unit_val));
        }
    }
    format!("{} B", format_with_commas(bytes))
}

fn format_with_commas(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

fn strip_parens(mut expr: &Expr) -> &Expr {
    while let Expr::Paren(ExprParen { expr: inner, .. })
    | Expr::Group(ExprGroup { expr: inner, .. }) = expr
    {
        expr = inner;
    }
    expr
}

fn extract_field_or_ident(expr: &Expr) -> Option<String> {
    match strip_parens(expr) {
        Expr::Path(ExprPath { path, .. }) => path.get_ident().map(ToString::to_string),
        Expr::Field(ExprField {
            base,
            member: Member::Named(ident),
            ..
        }) => {
            extract_field_or_ident(base)?;
            Some(ident.to_string())
        }
        _ => None,
    }
}

fn item_attrs(item: &Item) -> &[Attribute] {
    match item {
        Item::Const(i) => &i.attrs,
        Item::Enum(i) => &i.attrs,
        Item::Fn(i) => &i.attrs,
        Item::Impl(i) => &i.attrs,
        Item::Mod(i) => &i.attrs,
        Item::Static(i) => &i.attrs,
        Item::Struct(i) => &i.attrs,
        Item::Trait(i) => &i.attrs,
        Item::Type(i) => &i.attrs,
        Item::Use(i) => &i.attrs,
        _ => &[],
    }
}

fn has_cfg_test(attrs: &[Attribute]) -> bool {
    fn meta_has_test(meta: &Meta) -> bool {
        match meta {
            Meta::Path(p) => p.is_ident("test"),
            Meta::List(list) if list.path.is_ident("all") => list
                .parse_args_with(
                    syn::punctuated::Punctuated::<Meta, syn::Token![,]>::parse_terminated,
                )
                .is_ok_and(|nested| nested.iter().any(meta_has_test)),
            _ => false,
        }
    }

    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg")
            && matches!(&attr.meta, Meta::List(list) if list.parse_args::<Meta>().is_ok_and(|m| meta_has_test(&m)))
    })
}

fn loc(rel_path: &str, span: Span) -> String {
    format!("{rel_path}:{}", span.start().line)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generate::parser;
    use crate::workspace_dir;

    #[test]
    fn test_extract_all_services_capabilities() {
        let workspace = workspace_dir();
        let mut services = parser::Services::new();
        services.extend(
            parser::parse(&workspace.join("rust/core/src/services").to_string_lossy()).unwrap(),
        );
        services.extend(parser::parse(&workspace.join("rust/services").to_string_lossy()).unwrap());

        let out = extract_all(&workspace, &services).expect("all service capabilities must parse");
        assert_eq!(out.services.len(), services.len());
        let manifest =
            capability::parse_core_manifest(&workspace.join("rust/core/src/types/capability.rs"))
                .unwrap();
        assert_eq!(
            out.fields.len(),
            manifest.fields.len() + manifest.hints.len()
        );
        for f in &out.fields {
            assert!(
                !f.doc.contains("::"),
                "field `{}` doc leaked Rust path syntax: {}",
                f.name,
                f.doc
            );
        }

        let hf = out.services.iter().find(|s| s.scheme == "hf").unwrap();
        assert_eq!(
            hf.limits.get("delete_max_size"),
            Some(&LimitValueDoc {
                display: "100".to_string(),
                condition: Some(
                    "Buckets only. Git-backed repositories delete each path individually."
                ),
            })
        );

        let s3 = out.services.iter().find(|s| s.scheme == "s3").unwrap();
        assert_eq!(s3.native.get("read"), Some(&NativeBoolDoc::Supported(true)));
        assert_eq!(
            s3.native.get("shared"),
            Some(&NativeBoolDoc::Supported(true))
        );
        for field in [
            "stat_with_version",
            "read_with_version",
            "delete_with_version",
        ] {
            assert_eq!(
                s3.native.get(field),
                Some(&NativeBoolDoc::Conditional(
                    "General-purpose S3 buckets except Garage".to_string()
                )),
                "{field}"
            );
        }
        assert_eq!(
            s3.native.get("copy_with_source_version"),
            Some(&NativeBoolDoc::Conditional(
                "Standard S3 buckets (not S3 Express One Zone)".to_string()
            ))
        );
        assert_eq!(
            s3.native.get("write_can_copy_from"),
            Some(&NativeBoolDoc::Conditional(
                "When `checksum_algorithm` is not set".to_string()
            ))
        );
        assert_eq!(
            s3.native.get("write_with_checksum"),
            Some(&NativeBoolDoc::Conditional(
                "General-purpose S3 buckets without a provider, Ceph RGW, Garage, MinIO, RustFS, SeaweedFS, Swift S3 API, or signed non-append CRC32C writes to S3 Express One Zone directory buckets"
                    .to_string()
            ))
        );
        for scheme in ["r2", "oci", "supabase"] {
            let preset = out.services.iter().find(|s| s.scheme == scheme).unwrap();
            assert!(
                !preset.native.contains_key("write_with_checksum"),
                "{scheme}"
            );
            assert_eq!(
                preset.native.get("file_and_dir_coexist"),
                Some(&NativeBoolDoc::Supported(true)),
                "{scheme}"
            );
        }
        assert_eq!(
            s3.native.get("create_dir"),
            Some(&NativeBoolDoc::Supported(true))
        );
        assert_eq!(
            s3.native.get("file_and_dir_coexist"),
            Some(&NativeBoolDoc::Conditional(
                "General-purpose S3 buckets except MinIO and SeaweedFS".to_string()
            ))
        );

        assert_eq!(
            s3.limits.get("write_multi_min_size"),
            Some(&LimitValueDoc {
                display: "5 MiB".to_string(),
                condition: None,
            })
        );
        assert_eq!(
            s3.limits.get("write_multi_max_size"),
            Some(&LimitValueDoc {
                display: "5 GiB".to_string(),
                condition: None,
            })
        );
        assert_eq!(
            s3.limits.get("write_total_max_size"),
            Some(&LimitValueDoc {
                display: "50,000 GiB".to_string(),
                condition: None,
            })
        );
        assert_eq!(
            s3.limits.get("delete_max_size").map(|l| l.display.as_str()),
            Some("1,000")
        );

        let fs_srv = out.services.iter().find(|s| s.scheme == "fs").unwrap();
        for flag in ["create_dir", "dir_stat"] {
            assert_eq!(
                fs_srv.native.get(flag),
                Some(&NativeBoolDoc::Supported(true))
            );
        }
        assert!(!fs_srv.native.contains_key("file_and_dir_coexist"));
        assert_eq!(
            fs_srv.native.get("write_can_append"),
            Some(&NativeBoolDoc::Conditional(
                "When `direct_io` is disabled".to_string()
            ))
        );
        assert_eq!(
            fs_srv.native.get("write_with_if_not_exists"),
            Some(&NativeBoolDoc::Supported(true))
        );
        assert_eq!(
            fs_srv.native.get("write_with_user_metadata"),
            Some(&NativeBoolDoc::Conditional("Unix only".to_string()))
        );
        assert_eq!(
            fs_srv.native.get("rename_with_if_not_exists"),
            Some(&NativeBoolDoc::Conditional("Linux only".to_string()))
        );

        let gcs = out.services.iter().find(|s| s.scheme == "gcs").unwrap();
        let gcs_restore = NativeBoolDoc::Conditional(
            "Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled"
                .to_string(),
        );
        for flag in [
            "restore",
            "restore_with_version",
            "restore_with_if_not_exists",
        ] {
            assert_eq!(gcs.native.get(flag), Some(&gcs_restore), "{flag}");
        }
        assert_eq!(
            gcs.native.get("list_with_deleted"),
            Some(&NativeBoolDoc::Conditional(
                "Requires a bucket with a soft-delete policy at the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled. Entries requiring a hierarchical namespace restore token are unsupported"
                    .to_string(),
            ))
        );
        assert_eq!(
            gcs.limits.get("copy_multi_max_size"),
            Some(&LimitValueDoc {
                display: "~8 EiB".to_string(),
                condition: None,
            })
        );

        let onedrive = out
            .services
            .iter()
            .find(|s| s.scheme == "onedrive")
            .unwrap();
        assert_eq!(
            onedrive.limits.get("write_total_max_size"),
            Some(&LimitValueDoc {
                display: "250 GiB".to_string(),
                condition: None,
            })
        );

        let d1 = out.services.iter().find(|s| s.scheme == "d1").unwrap();
        assert_eq!(
            d1.limits
                .get("write_total_max_size")
                .map(|l| l.display.as_str()),
            Some("1 MB")
        );

        let azblob = out.services.iter().find(|s| s.scheme == "azblob").unwrap();
        let delegation = azblob.native.get("presign_read").unwrap();
        assert!(
            matches!(azblob.native.get("presign"), Some(NativeBoolDoc::Conditional(value)) if value.contains("service principal") && value.contains("account_key"))
        );
        assert!(
            matches!(delegation, NativeBoolDoc::Conditional(value) if value.contains("service principal"))
        );
        for operation in ["presign_stat", "presign_write"] {
            assert_eq!(
                azblob.native.get(operation),
                Some(&NativeBoolDoc::Conditional(
                    "Requires `sas_token` or a host-style endpoint with `account_key` (and `account_name`), with `skip_signature` disabled"
                        .to_string()
                ))
            );
        }
    }

    #[test]
    fn test_rejects_non_constructor_declaration() {
        let expr = syn::parse_str("base_cap.with_read(true)").unwrap();
        let fields = HashMap::from([("read", &ManifestKind::Bit { index: 12 })]);
        let err =
            parse_declaration("mock", "mock.rs", &expr, "Capability", &fields, &[]).unwrap_err();
        assert!(err.to_string().contains("mock.rs:1"));
        assert!(err.to_string().contains("Capability::new()"));
    }

    #[test]
    fn test_rejects_unrecognized_bool_expression() {
        let expr = syn::parse_str("Capability::new()\n    .with_read(can_read())").unwrap();
        let fields = HashMap::from([("read", &ManifestKind::Bit { index: 12 })]);
        let err =
            parse_declaration("mock", "mock.rs", &expr, "Capability", &fields, &[]).unwrap_err();
        assert!(err.to_string().contains("mock.rs:2"));
        assert!(
            err.to_string()
                .contains("unsupported capability boolean expression")
        );
    }

    #[test]
    fn test_rejects_unknown_delete_limit_condition() {
        let expr = syn::parse_str("repo.is_git().then_some(100)").unwrap();
        let err = eval_limit(
            "delete_max_size",
            &expr,
            "rust/services/hf/src/backend.rs",
            &[],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("unsupported capability limit expression")
        );
    }

    #[test]
    fn test_rejects_ambiguous_limit_constants() {
        let file = syn::parse_file("const LIMIT: usize = 10;\nconst LIMIT: u64 = 20;\n").unwrap();
        let mut consts = Vec::new();
        collect_consts_in_items(&file.items, "core.rs", &mut consts).unwrap();
        let expr = syn::parse_str("Some(LIMIT as u64)").unwrap();
        let err = eval_limit("delete_max_size", &expr, "backend.rs", &consts).unwrap_err();
        assert!(err.to_string().contains("backend.rs:1"));
        assert!(
            err.to_string()
                .contains("ambiguous integer constant `LIMIT`")
        );
    }
}
