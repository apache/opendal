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

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use syn::visit::{self, Visit};
use syn::{Attribute, Expr, ExprLit, ExprMethodCall, ImplItem, Item, Lit, Meta, Token};

use super::{Check, Lint, Violation};

// Services whose `endpoint` field uses non-HTTP schemes (e.g., ssh://, tcp://,
// redis+unix:, ftp://) rather than HTTP(S) base endpoints.
const NON_HTTP_ENDPOINT_SERVICES: &[&str] = &["ftp", "git", "memcached", "redis", "sftp"];

const CONFIG_ENDPOINT_FIELDS: &[&str] = &["endpoint", "endpoints", "cluster_endpoints"];

pub(super) const HTTP_ENDPOINT: Lint = Lint {
    name: "service_http_endpoint_via_core",
    summary: "Parse HTTP service endpoints through opendal_core::raw::parse_http_endpoint and redact them in Debug.",
    why: "Hand-rolled endpoint string manipulation diverges on schemes, ports, userinfo, queries, fragments and host validation, while unredacted Debug impls leak credentials.",
    how_to_fix: "Parse HTTP endpoints with opendal_core::raw::parse_http_endpoint (and format_http_endpoint) instead of manual string splitting/replacement, and format Config::Debug endpoint fields with opendal_core::raw::RedactedEndpoint.",
    check: Check::Single(check),
};

fn test_only(meta: &Meta) -> bool {
    if meta.path().is_ident("test") {
        return true;
    }
    let Meta::List(list) = meta else {
        return false;
    };
    let Ok(args) =
        list.parse_args_with(syn::punctuated::Punctuated::<Meta, Token![,]>::parse_terminated)
    else {
        return false;
    };
    if list.path.is_ident("cfg") || list.path.is_ident("all") {
        args.iter().any(test_only)
    } else {
        list.path.is_ident("any") && args.iter().all(test_only)
    }
}

fn is_test_attr(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        test_only(&attr.meta)
            || attr
                .path()
                .segments
                .last()
                .is_some_and(|seg| seg.ident == "test")
    })
}

fn string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Lit(ExprLit {
            lit: Lit::Str(lit), ..
        }) => Some(lit.value()),
        Expr::Group(group) => string_literal(&group.expr),
        Expr::Paren(paren) => string_literal(&paren.expr),
        _ => None,
    }
}

fn receiver_mentions_endpoint(expr: &Expr) -> bool {
    match expr {
        Expr::Path(path) => path.path.segments.iter().any(|seg| {
            seg.ident
                .to_string()
                .to_ascii_lowercase()
                .contains("endpoint")
        }),
        Expr::Field(field) => match &field.member {
            syn::Member::Named(ident) => {
                ident.to_string().to_ascii_lowercase().contains("endpoint")
                    || receiver_mentions_endpoint(&field.base)
            }
            syn::Member::Unnamed(_) => receiver_mentions_endpoint(&field.base),
        },
        Expr::Reference(reference) => receiver_mentions_endpoint(&reference.expr),
        Expr::Paren(paren) => receiver_mentions_endpoint(&paren.expr),
        Expr::Group(group) => receiver_mentions_endpoint(&group.expr),
        Expr::MethodCall(call) => {
            let method = call.method.to_string();
            matches!(
                method.as_str(),
                "as_str" | "as_deref" | "trim" | "trim_end_matches" | "trim_start_matches"
            ) && receiver_mentions_endpoint(&call.receiver)
        }
        _ => false,
    }
}

fn expr_mentions_ident(expr: &Expr, target: &str) -> bool {
    struct Finder<'a> {
        target: &'a str,
        found: bool,
    }
    impl<'ast> Visit<'ast> for Finder<'_> {
        fn visit_path(&mut self, path: &'ast syn::Path) {
            if path.segments.iter().any(|seg| seg.ident == self.target) {
                self.found = true;
            }
            visit::visit_path(self, path);
        }
    }
    let mut finder = Finder {
        target,
        found: false,
    };
    finder.visit_expr(expr);
    finder.found
}

struct FileScan {
    check_http_endpoint_calls: bool,
    uses_parse_http_endpoint: bool,
    has_config_endpoint_field: bool,
    module_dir: PathBuf,
    test_modules: Vec<PathBuf>,
    production_modules: Vec<PathBuf>,
    findings: Vec<(usize, String)>,
}

impl FileScan {
    fn new(check_http_endpoint_calls: bool, module_dir: PathBuf) -> Self {
        Self {
            check_http_endpoint_calls,
            uses_parse_http_endpoint: false,
            has_config_endpoint_field: false,
            module_dir,
            test_modules: Vec::new(),
            production_modules: Vec::new(),
            findings: Vec::new(),
        }
    }

    fn collect_test_modules(&mut self, module: &syn::ItemMod) {
        self.module_dir.push(module.ident.to_string());
        if let Some((_, items)) = &module.content {
            for item in items {
                if let Item::Mod(child) = item {
                    self.collect_test_modules(child);
                }
            }
        } else {
            self.test_modules.push(self.module_dir.clone());
        }
        self.module_dir.pop();
    }

    fn check_debug_impl(&mut self, item: &syn::ItemImpl) {
        let Some((trait_path, _)) = &item.trait_ else {
            return;
        };
        if !trait_path
            .segments
            .last()
            .is_some_and(|seg| seg.ident == "Debug")
        {
            return;
        }
        let syn::Type::Path(self_ty) = item.self_ty.as_ref() else {
            return;
        };
        let is_config = self_ty
            .path
            .segments
            .last()
            .is_some_and(|seg| seg.ident.to_string().ends_with("Config"));
        if !is_config {
            return;
        }

        struct DebugFieldVisitor<'a> {
            findings: &'a mut Vec<(usize, String)>,
        }
        impl<'ast> Visit<'ast> for DebugFieldVisitor<'_> {
            fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
                if call.method == "field"
                    && call.args.len() == 2
                    && let Some(name) = string_literal(&call.args[0])
                    && CONFIG_ENDPOINT_FIELDS.contains(&name.as_str())
                    && !expr_mentions_ident(&call.args[1], "RedactedEndpoint")
                {
                    self.findings.push((
                        call.method.span().start().line,
                        format!("Config::Debug field `{name}` must use RedactedEndpoint"),
                    ));
                }
                visit::visit_expr_method_call(self, call);
            }
        }
        let mut visitor = DebugFieldVisitor {
            findings: &mut self.findings,
        };
        for impl_item in &item.items {
            if let ImplItem::Fn(func) = impl_item
                && !is_test_attr(&func.attrs)
            {
                visitor.visit_impl_item_fn(func);
            }
        }
    }
}

impl<'ast> Visit<'ast> for FileScan {
    fn visit_file(&mut self, file: &'ast syn::File) {
        if is_test_attr(&file.attrs) {
            return;
        }
        visit::visit_file(self, file);
    }

    fn visit_item_mod(&mut self, module: &'ast syn::ItemMod) {
        if is_test_attr(&module.attrs) {
            self.collect_test_modules(module);
            return;
        }
        if module.content.is_none() {
            self.production_modules
                .push(self.module_dir.join(module.ident.to_string()));
            return;
        }
        self.module_dir.push(module.ident.to_string());
        visit::visit_item_mod(self, module);
        self.module_dir.pop();
    }

    fn visit_item_fn(&mut self, func: &'ast syn::ItemFn) {
        if is_test_attr(&func.attrs) {
            return;
        }
        visit::visit_item_fn(self, func);
    }

    fn visit_impl_item_fn(&mut self, func: &'ast syn::ImplItemFn) {
        if is_test_attr(&func.attrs) {
            return;
        }
        visit::visit_impl_item_fn(self, func);
    }

    fn visit_item_struct(&mut self, item: &'ast syn::ItemStruct) {
        if is_test_attr(&item.attrs) {
            return;
        }
        if item.ident.to_string().ends_with("Config")
            && let syn::Fields::Named(fields) = &item.fields
            && fields.named.iter().any(|field| {
                field
                    .ident
                    .as_ref()
                    .is_some_and(|ident| CONFIG_ENDPOINT_FIELDS.iter().any(|name| ident == *name))
            })
        {
            self.has_config_endpoint_field = true;
        }
        visit::visit_item_struct(self, item);
    }

    fn visit_item_impl(&mut self, item: &'ast syn::ItemImpl) {
        if is_test_attr(&item.attrs) {
            return;
        }
        self.check_debug_impl(item);
        visit::visit_item_impl(self, item);
    }

    fn visit_expr_path(&mut self, path: &'ast syn::ExprPath) {
        if path
            .path
            .segments
            .last()
            .is_some_and(|seg| seg.ident == "parse_http_endpoint")
        {
            self.uses_parse_http_endpoint = true;
        }
        visit::visit_expr_path(self, path);
    }

    fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
        if self.check_http_endpoint_calls {
            let method = call.method.to_string();
            let line = call.method.span().start().line;
            if receiver_mentions_endpoint(&call.receiver) {
                match method.as_str() {
                    "replace"
                        if call.args.len() == 2
                            && string_literal(&call.args[0]).as_deref() == Some("//") =>
                    {
                        self.findings.push((
                            line,
                            "manual endpoint rewrite via `.replace(\"//\", ...)` bypasses parse_http_endpoint"
                                .to_string(),
                        ));
                    }
                    "split_once"
                        if call.args.len() == 1
                            && string_literal(&call.args[0]).as_deref() == Some("://") =>
                    {
                        self.findings.push((
                            line,
                            "manual endpoint scheme split via `.split_once(\"://\")` bypasses parse_http_endpoint"
                                .to_string(),
                        ));
                    }
                    "starts_with" | "strip_prefix"
                        if call.args.len() == 1
                            && string_literal(&call.args[0]).is_some_and(|lit| {
                                lit.eq_ignore_ascii_case("http")
                                    || lit.eq_ignore_ascii_case("https")
                                    || lit.eq_ignore_ascii_case("http://")
                                    || lit.eq_ignore_ascii_case("https://")
                            }) =>
                    {
                        self.findings.push((
                            line,
                            format!(
                                "manual HTTP scheme check via `.{method}(...)` on endpoint bypasses parse_http_endpoint"
                            ),
                        ));
                    }
                    _ => {}
                }
            }
        }
        visit::visit_expr_method_call(self, call);
    }
}

fn check_service(
    repo_root: &Path,
    service_name: &str,
    service_root: &Path,
) -> Result<Vec<Violation>> {
    let check_http_endpoint_calls = !NON_HTTP_ENDPOINT_SERVICES.contains(&service_name);
    let src = service_root.join("src");
    let mut files = Vec::new();
    for entry in ignore::WalkBuilder::new(&src)
        .standard_filters(false)
        .build()
    {
        let path = entry?.into_path();
        if path.extension().is_none_or(|ext| ext != "rs") {
            continue;
        }
        let module_dir = match path.file_name().and_then(|name| name.to_str()) {
            Some("lib.rs" | "main.rs") if path.parent() == Some(&src) => src.clone(),
            Some("mod.rs") => path.parent().unwrap().to_path_buf(),
            _ => path.with_extension(""),
        };
        files.push((module_dir, path));
    }
    files.sort_by_key(|(dir, _)| dir.components().count());

    let mut tests = HashSet::new();
    let mut production = HashSet::new();
    let mut violations = Vec::new();
    let mut has_config_endpoint = false;
    let mut uses_parse_http_endpoint = false;

    'files: for (module_dir, path) in files {
        for dir in module_dir.ancestors() {
            if production.contains(dir) {
                break;
            }
            if tests.contains(dir) {
                continue 'files;
            }
        }
        let source = fs::read_to_string(&path)?;
        let parsed = syn::parse_file(&source).with_context(|| path.display().to_string())?;
        let mut scan = FileScan::new(check_http_endpoint_calls, module_dir);
        scan.visit_file(&parsed);
        tests.extend(scan.test_modules);
        production.extend(scan.production_modules);
        has_config_endpoint |= scan.has_config_endpoint_field;
        uses_parse_http_endpoint |= scan.uses_parse_http_endpoint;

        if !scan.findings.is_empty() {
            let rel = path
                .strip_prefix(repo_root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let lines: Vec<_> = source.lines().collect();
            for (line, headline) in scan.findings {
                violations.push(Violation::source(
                    &rel,
                    line,
                    lines.get(line - 1).copied().unwrap_or_default(),
                    headline,
                ));
            }
        }
    }

    if check_http_endpoint_calls && has_config_endpoint && !uses_parse_http_endpoint {
        let backend = service_root.join("src/backend.rs");
        let location = backend
            .strip_prefix(repo_root)
            .unwrap_or(&backend)
            .to_string_lossy()
            .replace('\\', "/");
        violations.push(Violation::new(
            location,
            format!(
                "HTTP service `{service_name}` declares an endpoint field in its config without calling opendal_core::raw::parse_http_endpoint"
            ),
        ));
    }

    Ok(violations)
}

fn check(root: &Path) -> Result<Vec<Violation>> {
    let mut services = Vec::new();
    for entry in fs::read_dir(root.join("rust/services"))? {
        let path = entry?.path();
        if path.join("Cargo.toml").is_file() {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default()
                .to_string();
            services.push((name, path));
        }
    }
    services.sort_by(|a, b| a.0.cmp(&b.0));

    let mut violations = Vec::new();
    for (name, path) in services {
        violations.extend(check_service(root, &name, &path)?);
    }
    Ok(violations)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan_source(source: &str, check_http: bool) -> FileScan {
        let parsed = syn::parse_file(source).unwrap();
        let mut scan = FileScan::new(check_http, PathBuf::new());
        scan.visit_file(&parsed);
        scan
    }

    #[test]
    fn flags_manual_http_endpoint_parsing() {
        let source = r#"
            fn build(endpoint: &str, bucket: &str) -> String {
                let _a = endpoint.replace("//", &format!("//{bucket}."));
                let _b = endpoint.split_once("://");
                if endpoint.starts_with("http") || endpoint.strip_prefix("https://").is_some() {
                    return endpoint.to_string();
                }
                endpoint.to_string()
            }
            #[cfg(test)]
            mod tests {
                fn helper(endpoint: &str) {
                    let _ = endpoint.replace("//", "//x.");
                    let _ = endpoint.starts_with("https://");
                }
            }
        "#;
        let scan = scan_source(source, true);
        assert_eq!(scan.findings.len(), 4);
        assert!(scan.findings[0].1.contains(".replace(\"//\""));
        assert!(scan.findings[1].1.contains(".split_once(\"://\")"));
        assert!(scan.findings[2].1.contains(".starts_with"));
        assert!(scan.findings[3].1.contains(".strip_prefix"));
    }

    #[test]
    fn ignores_non_endpoint_url_checks_and_non_http_services() {
        let source = r#"
            fn parse_response(href: &str, server: &str) -> bool {
                let _ = href.split_once("://");
                let _ = href.replace("//", "/");
                server.starts_with("https://")
            }
            fn build(endpoint: &str) {
                let _ = endpoint.split_once("://");
            }
        "#;
        let http_scan = scan_source(source, true);
        assert_eq!(http_scan.findings.len(), 1);
        assert_eq!(http_scan.findings[0].0, 8);

        let non_http_scan = scan_source(source, false);
        assert!(non_http_scan.findings.is_empty());
    }

    #[test]
    fn requires_shared_parser_for_http_endpoint_lists() -> Result<()> {
        let tmp = crate::lint::TempDir::new()?;
        let root = &tmp.0;
        fs::create_dir(root.join("src"))?;
        let config = root.join("src/config.rs");
        fs::write(&config, "struct EtcdConfig { endpoints: String }")?;
        let violations = check_service(root, "etcd", root)?;
        assert_eq!(violations.len(), 1);
        assert!(violations[0].headline.contains("parse_http_endpoint"));

        fs::write(&config, "struct RedisConfig { cluster_endpoints: String }")?;
        assert_eq!(check_service(root, "demo", root)?.len(), 1);
        assert!(check_service(root, "redis", root)?.is_empty());
        Ok(())
    }

    #[test]
    fn checks_config_debug_redacted_endpoint() {
        let bad = r#"
            pub struct DemoConfig {
                pub endpoint: Option<String>,
            }
            impl std::fmt::Debug for DemoConfig {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.debug_struct("DemoConfig")
                        .field("endpoint", &self.endpoint)
                        .finish()
                }
            }
        "#;
        let bad_scan = scan_source(bad, true);
        assert!(bad_scan.has_config_endpoint_field);
        assert_eq!(bad_scan.findings.len(), 1);
        assert!(bad_scan.findings[0].1.contains("RedactedEndpoint"));

        let good = r#"
            pub struct DemoConfig {
                pub endpoint: Option<String>,
            }
            impl std::fmt::Debug for DemoConfig {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.debug_struct("DemoConfig")
                        .field("endpoint", &self.endpoint.as_deref().map(RedactedEndpoint))
                        .finish()
                }
            }
        "#;
        let good_scan = scan_source(good, true);
        assert!(good_scan.has_config_endpoint_field);
        assert!(good_scan.findings.is_empty());
    }
}
