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

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use proc_macro2::TokenTree;
use syn::parse::{ParseStream, Parser, discouraged::Speculative};
use syn::{Attribute, Meta, Token, UseTree};
use toml_edit::DocumentMut;

use super::{Check, Lint, Violation};

pub(super) const RETRY: Lint = Lint {
    name: "service_no_retry",
    summary: "Keep retries, backoff and operation deadlines out of services.",
    why: "Internal retries can repeat mutations and bypass the caller's retry budget.",
    how_to_fix: "Return the protocol error, mark temporary failures and use RetryLayer or TimeoutLayer.",
    check: Check::Service(Rule::Retry),
};

pub(super) const RATE_LIMIT: Lint = Lint {
    name: "service_no_rate_limit",
    summary: "Keep rate limiting in layers.",
    why: "Service-local limits do not coordinate the caller's request budget.",
    how_to_fix: "Move rate limiting to a layer.",
    check: Check::Service(Rule::RateLimit),
};

pub(super) const CACHE: Lint = Lint {
    name: "service_no_cache",
    summary: "Keep read and metadata caches out of services.",
    why: "Service-local caches can hide changes made by other clients.",
    how_to_fix: "Remove the cache dependency and apply caching above the service.",
    check: Check::Service(Rule::Cache),
};

pub(super) const LOG: Lint = Lint {
    name: "service_no_operational_log",
    summary: "Keep operational logging in layers.",
    why: "Service logs duplicate reports and bypass the caller's logging policy.",
    how_to_fix: "Return errors to the caller and use LoggingLayer. Keep protocol detail at debug or trace level.",
    check: Check::Service(Rule::Log),
};

pub(super) const TRACING: Lint = Lint {
    name: "service_no_tracing",
    summary: "Keep tracing instrumentation in layers.",
    why: "Layers own span lifetimes across storage operations.",
    how_to_fix: "Remove service tracing imports and attributes and apply TracingLayer.",
    check: Check::Service(Rule::Tracing),
};

pub(super) const METRICS: Lint = Lint {
    name: "service_no_metrics",
    summary: "Keep metrics collection in layers.",
    why: "Service metrics bypass consistent operation labels and recording policy.",
    how_to_fix: "Remove metrics instrumentation and use a metrics layer.",
    check: Check::Service(Rule::Metrics),
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Rule {
    Retry,
    RateLimit,
    Cache,
    Log,
    Tracing,
    Metrics,
}

fn dependency(package: &str) -> Option<Rule> {
    match package {
        "backon" => Some(Rule::Retry),
        "governor" => Some(Rule::RateLimit),
        "tracing" => Some(Rule::Tracing),
        "metrics" => Some(Rule::Metrics),
        "lru" | "quick_cache" => Some(Rule::Cache),
        _ => None,
    }
}

#[derive(Clone)]
struct Binding {
    predicates: Vec<String>,
    path: String,
}

type Aliases = HashMap<String, Vec<Binding>>;

// Follow only the alias being used. A matching local binding shadows inherited
// bindings. Without a matching predicate, inspect all alternatives for that name.
fn resolve(path: String, aliases: &Aliases, active: &[String], mut check: impl FnMut(&str)) {
    let mut pending = vec![(path, Vec::new())];
    while let Some((path, mut seen)) = pending.pop() {
        let root = path.split("::").next().unwrap();
        let Some((name, bindings)) = aliases.get_key_value(root) else {
            check(&path);
            continue;
        };
        if seen.contains(&name) {
            continue;
        }
        seen.push(name);
        let selected = bindings
            .iter()
            .rev()
            .find(|binding| binding.predicates.iter().all(|p| active.contains(p)));
        for target in selected.map(std::slice::from_ref).unwrap_or(bindings) {
            pending.push((
                format!("{}{}", target.path, &path[root.len()..]),
                seen.clone(),
            ));
        }
    }
}

fn manifest(
    source: &str,
    workspace_deps: &toml_edit::Table,
    violations: &mut Vec<(Rule, usize, String)>,
) -> Result<Aliases> {
    let doc = toml_edit::Document::parse(source)?;
    let mut aliases = Aliases::default();
    let targets = doc
        .get("target")
        .and_then(|t| t.as_table())
        .into_iter()
        .flat_map(|t| t.iter());
    for (target, table) in std::iter::once(("", doc.as_item())).chain(targets) {
        for section in ["dependencies", "build-dependencies"] {
            let Some(deps) = table.get(section).and_then(|t| t.as_table_like()) else {
                continue;
            };
            for (name, dep) in deps.iter() {
                let dep = if dep.get("workspace").and_then(|v| v.as_bool()) == Some(true) {
                    workspace_deps
                        .get(name)
                        .with_context(|| format!("missing workspace dependency {name}"))?
                } else {
                    dep
                };
                let package = dep.get("package").and_then(|p| p.as_str()).unwrap_or(name);
                if let Some(rule) = dependency(package) {
                    let offset = deps
                        .key(name)
                        .and_then(|k| k.span())
                        .context("missing dependency key span")?
                        .start;
                    let line = 1 + source[..offset].matches('\n').count();
                    violations.push((
                        rule,
                        line,
                        format!("{target}[{section}] {name} ({package})"),
                    ));
                }
                if name != package {
                    aliases.insert(
                        name.replace('-', "_"),
                        vec![Binding {
                            predicates: Vec::new(),
                            path: package.to_string(),
                        }],
                    );
                }
            }
        }
    }
    Ok(aliases)
}

fn policy(path: &str, import: bool, is_macro: bool) -> Option<Rule> {
    if (import || path.contains("::"))
        && let Some(rule) = dependency(path.split("::").next()?)
    {
        return Some(rule);
    }
    for part in path.split("::") {
        if part == "RateLimiter" {
            return Some(Rule::RateLimit);
        }
        if part == "MAX_MONITOR_ATTEMPT" || part.starts_with("MAX_") && part.contains("RETR") {
            return Some(Rule::Retry);
        }
    }
    match path {
        "tokio::time::sleep" | "tokio::time::timeout_at" | "tokio::time::*" => Some(Rule::Retry),
        "log::info" | "log::warn" | "log::error" | "log::*" if import || is_macro => {
            Some(Rule::Log)
        }
        "info" | "warn" | "error" if is_macro => Some(Rule::Log),
        _ => None,
    }
}

fn test_only(meta: &Meta) -> bool {
    if meta.path().is_ident("test") {
        return true;
    }
    let Meta::List(list) = meta else { return false };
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

#[derive(Default)]
struct Source {
    lines: Vec<(Rule, usize)>,
    module_dir: PathBuf,
    test_modules: Vec<PathBuf>,
    production_modules: Vec<PathBuf>,
}

impl Source {
    // Inline test modules can contain out-of-line children. Only exclude those
    // children, since another configuration may use the same directory.
    fn collect_test_modules(&mut self, module: &syn::ItemMod) {
        self.module_dir.push(module.ident.to_string());
        if let Some((_, items)) = &module.content {
            for item in items {
                if let syn::Item::Mod(child) = item {
                    self.collect_test_modules(child);
                }
            }
        } else {
            self.test_modules.push(self.module_dir.clone());
        }
        self.module_dir.pop();
    }

    fn import(tree: &UseTree, prefix: &str, imports: &mut Vec<(String, String, usize)>) {
        let (name, alias, span) = match tree {
            UseTree::Group(group) => {
                for item in &group.items {
                    Self::import(item, prefix, imports);
                }
                return;
            }
            UseTree::Path(path) => {
                return Self::import(&path.tree, &format!("{prefix}{}::", path.ident), imports);
            }
            UseTree::Name(n) => (n.ident.to_string(), n.ident.to_string(), n.ident.span()),
            UseTree::Rename(r) => (r.ident.to_string(), r.rename.to_string(), r.ident.span()),
            UseTree::Glob(g) => ("*".into(), "*".into(), g.star_token.span),
        };
        let path = if name == "self" {
            prefix.trim_end_matches("::").to_string()
        } else {
            format!("{prefix}{name}")
        };
        let alias = if alias == "self" {
            path.rsplit("::").next().unwrap().to_string()
        } else {
            alias
        };
        imports.push((alias, path, span.start().line));
    }

    // Walk token groups so calls inside macros such as tokio::select! stay visible.
    fn scan(
        &mut self,
        input: ParseStream,
        inherited: &Aliases,
        parent_cfg: &[String],
    ) -> syn::Result<()> {
        let mut guarded: Option<(_, Vec<String>)> = None;
        let mut imports = Vec::new();
        let mut paths = Vec::new();
        let mut groups = Vec::new();
        if input.peek(Token![#])
            && input.peek2(Token![!])
            && input
                .call(Attribute::parse_inner)?
                .iter()
                .any(|a| test_only(&a.meta))
        {
            input.parse::<proc_macro2::TokenStream>()?;
            return Ok(());
        }
        while !input.is_empty() {
            if let Some((end, _)) = &guarded
                && input.cursor() >= *end
            {
                guarded = None;
            }
            let cfg = guarded
                .as_ref()
                .map_or(parent_cfg, |(_, predicates)| predicates.as_slice());
            let fork = input.fork();
            if input.peek(Token![#])
                && input.peek2(syn::token::Bracket)
                && let Ok(attrs) = fork.call(Attribute::parse_outer)
            {
                input.advance_to(&fork);
                if attrs.iter().any(|a| {
                    test_only(&a.meta)
                        || a.path().segments.last().is_some_and(|s| s.ident == "test")
                }) {
                    let item_input = input.fork();
                    if let Ok(stmt) = item_input.parse::<syn::Stmt>() {
                        input.advance_to(&item_input);
                        if let syn::Stmt::Item(syn::Item::Mod(module)) = stmt {
                            self.collect_test_modules(&module);
                        }
                        continue;
                    }
                }
                let mut active = parent_cfg.to_vec();
                for attr in attrs {
                    if let Meta::List(list) = &attr.meta
                        && list.path.is_ident("cfg")
                    {
                        active.push(list.tokens.to_string());
                    }
                    if attr.path().segments.len() > 1 {
                        let path = attr
                            .path()
                            .segments
                            .iter()
                            .map(|s| s.ident.to_string())
                            .collect::<Vec<_>>()
                            .join("::");
                        paths.push((
                            path,
                            false,
                            attr.pound_token.span.start().line,
                            active.clone(),
                        ));
                    }
                }
                // A cfg applies to the entire statement, including its nested groups.
                if active.len() > parent_cfg.len() {
                    let stmt = input.fork();
                    if stmt.parse::<syn::Stmt>().is_ok() {
                        guarded = Some((stmt.cursor(), active));
                    }
                }
                continue;
            }
            if input.peek(Token![mod])
                && input.peek2(syn::Ident)
                && (input.peek3(syn::token::Brace) || input.peek3(Token![;]))
            {
                input.parse::<Token![mod]>()?;
                let name = input.parse::<syn::Ident>()?;
                if input.peek(Token![;]) {
                    input.parse::<Token![;]>()?;
                    self.production_modules
                        .push(self.module_dir.join(name.to_string()));
                    continue;
                }
                let body = input.parse::<proc_macro2::Group>()?;
                groups.push((Some(name.to_string()), body, cfg.to_vec()));
                continue;
            }
            if input.peek(Token![use])
                && let Ok(item) = fork.parse::<syn::ItemUse>()
            {
                input.advance_to(&fork);
                let mut bindings = Vec::new();
                Self::import(&item.tree, "", &mut bindings);
                imports.extend(bindings.into_iter().map(|binding| (binding, cfg.to_vec())));
                continue;
            }
            match input.parse::<TokenTree>()? {
                TokenTree::Group(group) => groups.push((None, group, cfg.to_vec())),
                TokenTree::Ident(ident) => {
                    let mut path = ident.to_string();
                    while input.peek(Token![::]) && input.peek3(syn::Ident) {
                        input.parse::<Token![::]>()?;
                        path.push_str("::");
                        path.push_str(&input.parse::<syn::Ident>()?.to_string());
                    }
                    let is_macro = input.peek(Token![!])
                        && (input.peek2(syn::token::Paren)
                            || input.peek2(syn::token::Brace)
                            || input.peek2(syn::token::Bracket));
                    paths.push((path, is_macro, ident.span().start().line, cfg.to_vec()));
                }
                _ => {}
            }
        }

        // Rust imports apply to the whole scope, including earlier uses and imports.
        let mut aliases = std::borrow::Cow::Borrowed(inherited);
        for ((alias, path, _), cfg) in &imports {
            if alias != path && alias != "*" {
                let bindings = aliases.to_mut().entry(alias.clone()).or_default();
                if cfg == parent_cfg {
                    bindings.clear();
                }
                bindings.push(Binding {
                    predicates: cfg.clone(),
                    path: path.clone(),
                });
            }
        }
        for ((_, path, line), cfg) in imports {
            resolve(path, &aliases, &cfg, |path| {
                if let Some(rule) = policy(path, true, false) {
                    self.lines.push((rule, line));
                }
            });
        }
        for (path, is_macro, line, cfg) in paths {
            resolve(path, &aliases, &cfg, |path| {
                if let Some(rule) = policy(path, false, is_macro) {
                    self.lines.push((rule, line));
                }
            });
        }
        for (module, group, cfg) in groups {
            if let Some(name) = &module {
                self.module_dir.push(name);
            }
            (|inner: ParseStream| self.scan(inner, &aliases, &cfg)).parse2(group.stream())?;
            if module.is_some() {
                self.module_dir.pop();
            }
        }
        Ok(())
    }
}

fn check_service(
    repo: &Path,
    root: &Path,
    workspace_deps: &toml_edit::Table,
) -> Result<Vec<(Rule, Violation)>> {
    let mut violations = Vec::new();
    let file = root.join("Cargo.toml");
    let source = fs::read_to_string(&file)?;
    let aliases = manifest(&source, workspace_deps, &mut violations)?;
    let manifest_path = file
        .strip_prefix(repo)?
        .to_string_lossy()
        .replace('\\', "/");
    let mut sites: Vec<_> = violations
        .into_iter()
        .map(|(rule, line, v)| {
            (
                rule,
                Violation::source(
                    &manifest_path,
                    line,
                    source.lines().nth(line - 1).unwrap(),
                    format!("service depends on {v}"),
                ),
            )
        })
        .collect();
    let mut tests = HashSet::new();
    let mut production = HashSet::new();
    let mut files = Vec::new();
    let src = root.join("src");
    for entry in ignore::WalkBuilder::new(&src)
        .standard_filters(false)
        .build()
    {
        let path = entry?.into_path();
        if path.extension().is_none_or(|ext| ext != "rs") {
            continue;
        }
        let module_dir = match path.file_name().unwrap().to_str() {
            Some("lib.rs" | "main.rs") if path.parent() == Some(&src) => src.clone(),
            Some("mod.rs") => path.parent().unwrap().to_path_buf(),
            _ => path.with_extension(""),
        };
        files.push((module_dir, path));
    }
    // Visit parents first so test-only files cannot mark their children as production.
    files.sort_by_key(|(dir, _)| dir.components().count());
    'files: for (module_dir, path) in files {
        // A production inline module can share a directory with a test-only file.
        for dir in module_dir.ancestors() {
            if production.contains(dir) {
                break;
            }
            if tests.contains(dir) {
                continue 'files;
            }
        }
        let source = fs::read_to_string(&path)?;
        let mut scan = Source {
            module_dir,
            ..Source::default()
        };
        (|input: ParseStream| scan.scan(input, &aliases, &[]))
            .parse_str(&source)
            .with_context(|| path.display().to_string())?;
        tests.extend(scan.test_modules);
        production.extend(scan.production_modules);
        if !scan.lines.is_empty() {
            let lines: Vec<_> = source.lines().collect();
            let relative = path
                .strip_prefix(repo)?
                .to_string_lossy()
                .replace('\\', "/");
            for (rule, line) in scan.lines {
                sites.push((
                    rule,
                    Violation::source(
                        &relative,
                        line,
                        lines[line - 1],
                        match rule {
                            Rule::Retry => "retry, backoff or deadline policy in service code",
                            Rule::RateLimit => "rate limiting in service code",
                            Rule::Cache => "cache dependency in service code",
                            Rule::Log => "operational log in service code",
                            Rule::Tracing => "tracing instrumentation in service code",
                            Rule::Metrics => "metrics instrumentation in service code",
                        },
                    ),
                ));
            }
        }
    }
    Ok(sites)
}

pub(super) fn scan(repo: &Path) -> Result<Vec<(Rule, Violation)>> {
    let workspace = fs::read_to_string(repo.join("rust/Cargo.toml"))?.parse::<DocumentMut>()?;
    let deps = workspace
        .get("workspace")
        .and_then(|table| table.get("dependencies"))
        .and_then(|deps| deps.as_table())
        .context("missing workspace dependencies")?;
    let mut sites = Vec::new();
    for entry in fs::read_dir(repo.join("rust/services"))? {
        let root = entry?.path();
        if root.join("Cargo.toml").is_file() {
            sites.extend(check_service(repo, &root, deps)?);
        }
    }
    sites.sort();
    sites.dedup();
    Ok(sites)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_dependencies() -> Result<()> {
        let deps = r#"log = "1"
            inherited = { package = "quick_cache", version = "1" }"#
            .parse::<DocumentMut>()?;
        let mut violations = Vec::new();
        manifest(
            r#"
            [dependencies]
            retry = { package = "backon", version = "1" }
            log.workspace = true
            cache = { package = "lru", version = "1" }
            tracing = "1"
            quick_cache = "1"
            inherited.workspace = true
            [target.'cfg(windows)'.build-dependencies]
            fast = { package = "quick_cache", version = "1" }
            [target.'cfg(unix)'.dependencies.governor]
            version = "1"
            [build-dependencies]
            metrics = "1"
            [dev-dependencies]
            tracing = "1"
            lru = "1"
            cache_dev = { package = "quick_cache", version = "1" }
            [target.'cfg(unix)'.dev-dependencies]
            backon = "1"
        "#,
            deps.as_table(),
            &mut violations,
        )?;
        assert_eq!(
            violations
                .iter()
                .map(|(_, _, s)| s.as_str())
                .collect::<Vec<_>>(),
            [
                "[dependencies] retry (backon)",
                "[dependencies] cache (lru)",
                "[dependencies] tracing (tracing)",
                "[dependencies] quick_cache (quick_cache)",
                "[dependencies] inherited (quick_cache)",
                "[build-dependencies] metrics (metrics)",
                "cfg(windows)[build-dependencies] fast (quick_cache)",
                "cfg(unix)[dependencies] governor (governor)"
            ]
        );
        use Rule::*;
        assert_eq!(
            violations
                .iter()
                .map(|(r, l, _)| (*r, *l))
                .collect::<Vec<_>>(),
            [
                (Retry, 3),
                (Cache, 5),
                (Tracing, 6),
                (Cache, 7),
                (Cache, 8),
                (Metrics, 14),
                (Cache, 10),
                (RateLimit, 11)
            ]
        );
        Ok(())
    }

    #[test]
    fn service_sources() -> Result<()> {
        let tmp = crate::lint::TempDir::new()?;
        let root = &tmp.0;
        let src = root.join("src");
        fs::create_dir_all(src.join("nested"))?;
        fs::create_dir_all(src.join("tests"))?;
        fs::write(
            root.join("Cargo.toml"),
            r#"[dependencies]
            runtime = { package = "tokio", version = "1" }
            logger = { package = "log", version = "1" }"#,
        )?;
        fs::write(
            src.join("lib.rs"),
            r##"
            #[cfg(all(unix, test))]
            mod fixtures;
            #[cfg(test)] mod tests { use backon::Retryable; mod helper; mod shared; }
            #[cfg(not(test))] mod tests { mod shared; }
            mod nested { #[cfg(test)] mod helper; pub mod tests; }
            pub mod helper;
            #[cfg(test)] mod probes;
            #[cfg(not(test))] mod probes { pub mod shared; }
            #[tokio::test] async fn example() { log::error!("test"); }
            // governor::RateLimiter
            const DOC: &str = r#"log::info!("ignored")"#;
            fn ok() {
                #[cfg(test)] let gate = RateLimiter::direct(q);
                log::debug!("ok"); client.timeout(None);
            }
            #[cfg(not(test))]
            fn run() { tokio::time::sleep(delay); }
            #[cfg(any(test, unix))]
            fn shared() { log::error!("production"); }
        "##,
        )?;
        fs::write(src.join("fixtures.rs"), "use tracing::info;")?;
        fs::create_dir(src.join("probes"))?;
        fs::write(src.join("probes.rs"), "mod shared; mod private; warn!();")?;
        fs::write(src.join("probes/private.rs"), "use tracing::info;")?;
        fs::write(
            src.join("probes/shared.rs"),
            "const MAX_RETRIES: usize = 7;",
        )?;
        fs::write(src.join("tests/helper.rs"), "const MAX_RETRIES: usize = 5;")?;
        fs::write(src.join("tests/shared.rs"), "const MAX_RETRIES: usize = 6;")?;
        fs::write(
            src.join("helper.rs"),
            r#"use metrics::counter;
            use rt::time as clock;
            use runtime as rt;
            use logger as diag;
            async fn run() {
                rt::time::sleep(delay).await;
                clock::sleep(delay).await;
                clock::timeout(delay, future).await;
                rt::time::timeout(delay, future).await;
                diag::warn!("warning");
                diag::debug!("ok");
            }"#,
        )?;
        fs::write(src.join("nested/helper.rs"), "use tracing::debug;")?;
        fs::write(
            src.join("nested/tests.rs"),
            r#"
            use runtime::time::{self as clock, timeout as limit};
            use log::{debug, warn as report};
            fn run() {
                tokio::select! { _ = clock::sleep(delay) => {} }
                limit(delay, future);
                clock::timeout_at(deadline, future);
                report!("error");
                debug!("ok");
            }
        "#,
        )?;
        let sites = check_service(root, root, &toml_edit::Table::new())?;
        let mut lines: Vec<_> = sites
            .iter()
            .map(|(_, site)| site.snippet.split_once(" | ").unwrap().1)
            .collect();
        lines.sort_unstable();
        assert_eq!(
            lines,
            [
                "clock::sleep(delay).await;",
                "clock::timeout_at(deadline, future);",
                "const MAX_RETRIES: usize = 6;",
                "const MAX_RETRIES: usize = 7;",
                r#"diag::warn!("warning");"#,
                "fn run() { tokio::time::sleep(delay); }",
                r#"fn shared() { log::error!("production"); }"#,
                r#"report!("error");"#,
                "rt::time::sleep(delay).await;",
                "tokio::select! { _ = clock::sleep(delay) => {} }",
                "use log::{debug, warn as report};",
                "use metrics::counter;",
            ]
        );
        Ok(())
    }

    #[test]
    fn imports_apply_to_the_entire_scope() -> Result<()> {
        let source = r#"async fn run() {
                wait(delay).await;
                #[cfg(test)] use tokio::time as thread;
                #[cfg(not(test))] use std::thread;
                thread::sleep(delay);
            }
            use clock::sleep as wait;
            use rt::time as clock;
            use tokio as rt;"#;
        let mut scan = Source::default();
        (|input: ParseStream| scan.scan(input, &Aliases::default(), &[])).parse_str(source)?;
        scan.lines.sort_unstable();
        assert_eq!(scan.lines, [(Rule::Retry, 2), (Rule::Retry, 7)]);
        Ok(())
    }

    #[test]
    fn conditional_imports_follow_the_call_site() -> Result<()> {
        let unix = "#[cfg(unix)] use tokio::time as clock;";
        let other = "#[cfg(not(unix))] use std::thread as clock;";
        for (first, second) in [(unix, other), (other, unix)] {
            let allowed = format!(
                "{first}\n{second}\n\
                 #[cfg(not(unix))] fn pause(d: std::time::Duration) {{ clock::sleep(d); }}\n\
                 #[cfg(unix)] async fn limit(d: std::time::Duration) {{ clock::timeout(d, async {{}}).await.unwrap(); }}"
            );
            let violation = format!(
                "{allowed}\n#[cfg(unix)] async fn wait(d: std::time::Duration) {{\n    clock::sleep(d).await;\n}}"
            );
            for (source, expected) in [(violation, vec![(Rule::Retry, 6)]), (allowed, vec![])] {
                let mut scan = Source::default();
                (|input: ParseStream| scan.scan(input, &Aliases::default(), &[]))
                    .parse_str(&source)?;
                assert_eq!(scan.lines, expected, "{source}");
            }
        }
        Ok(())
    }

    #[test]
    fn nested_cfg_keeps_outer_imports_visible() -> Result<()> {
        let source = r#"#[cfg(unix)] mod os {
            use tokio::time as clock;
            #[cfg(debug_assertions)] use std::time::Duration;
            #[cfg(debug_assertions)] async fn wait() {
                clock::sleep(Duration::ZERO).await;
            }
        }"#;
        let mut scan = Source::default();
        (|input: ParseStream| scan.scan(input, &Aliases::default(), &[])).parse_str(source)?;
        assert_eq!(scan.lines, [(Rule::Retry, 5)]);
        Ok(())
    }

    #[test]
    fn nested_cfg_respects_platform_and_local_shadowing() -> Result<()> {
        let source = r#"#[cfg(not(unix))] use tokio::time as clock;
            #[cfg(unix)] use std::thread as clock;
            #[cfg(unix)] fn pause(d: std::time::Duration) { #[cfg(debug_assertions)] clock::sleep(d); }
            #[cfg(not(unix))] fn local(d: std::time::Duration) {
                use std::thread as clock;
                #[cfg(debug_assertions)] clock::sleep(d);
            }"#;
        let mut scan = Source::default();
        (|input: ParseStream| scan.scan(input, &Aliases::default(), &[])).parse_str(source)?;
        assert!(scan.lines.is_empty(), "{:?}", scan.lines);
        Ok(())
    }

    #[test]
    fn grouped_self_binds_the_module_name() -> Result<()> {
        let source = r#"use std::thread::{self, Thread};
            use tokio::time::{self, Duration};
            fn f() -> Thread { thread::sleep(Duration::ZERO); thread::current() }
            async fn wait() {
                time::sleep(Duration::ZERO).await;
                time::timeout(Duration::ZERO, async {}).await.unwrap();
            }"#;
        let mut scan = Source::default();
        (|input: ParseStream| scan.scan(input, &Aliases::default(), &[])).parse_str(source)?;
        assert_eq!(scan.lines, [(Rule::Retry, 5)]);
        Ok(())
    }

    #[test]
    fn log_macro_imports_do_not_capture_value_bindings() -> Result<()> {
        let source = r#"use log::warn;
            use log::{error, info};
            use log::info as report;
            fn review_probe(warn: bool) -> bool { warn }
            fn run(error: bool, report: bool, info: bool) {
                warn!("warning");
                if error { error!("error"); }
                if report != error { report!("info"); }
                if info { info!("info"); }
            }"#;
        let mut scan = Source::default();
        (|input: ParseStream| scan.scan(input, &Aliases::default(), &[])).parse_str(source)?;
        assert_eq!(
            scan.lines,
            [1, 2, 2, 3, 6, 7, 8, 9].map(|line| (Rule::Log, line))
        );
        Ok(())
    }

    #[test]
    fn policy_paths() -> Result<()> {
        for (source, rule) in [
            ("backon::Retryable", Rule::Retry),
            ("governor::Quota", Rule::RateLimit),
            ("RateLimiter::direct(q)", Rule::RateLimit),
            ("const MAX_RETRIES: usize = 3;", Rule::Retry),
            ("const MAX_UPLOAD_RETRY_COUNT: u32 = 2;", Rule::Retry),
            ("Self::MAX_MONITOR_ATTEMPT", Rule::Retry),
            ("warn!()", Rule::Log),
            ("info!()", Rule::Log),
            ("error!()", Rule::Log),
            ("log::warn!()", Rule::Log),
            ("log::info!()", Rule::Log),
            ("log::error!()", Rule::Log),
            ("tracing::debug!()", Rule::Tracing),
            ("metrics::counter!()", Rule::Metrics),
            ("#[tracing::instrument] fn f() {}", Rule::Tracing),
            ("use backon;", Rule::Retry),
            ("use quick_cache::sync::Cache;", Rule::Cache),
            ("lru::LruCache::new(capacity)", Rule::Cache),
            ("use governor;", Rule::RateLimit),
            ("use metrics;", Rule::Metrics),
            ("use tracing;", Rule::Tracing),
            ("use log::*;", Rule::Log),
            ("use tokio::time::*;", Rule::Retry),
        ] {
            let mut scan = Source::default();
            (|input: ParseStream| scan.scan(input, &Aliases::default(), &[])).parse_str(source)?;
            assert_eq!(scan.lines, [(rule, 1)], "{source}");
        }
        Ok(())
    }

    #[test]
    fn driver_primitives_are_allowed() -> Result<()> {
        let source = r#"use tokio::{sync::Semaphore, time::timeout};
            use std::thread::sleep;
            const MAX_CONCURRENT_HANDSHAKES: usize = 4;
            const MAX_MONITOR_ATTEMPTS: usize = 2;
            const MIN_RETRY: usize = 1;
            #[cfg(test)] mod nested { const MAX_RETRIES: usize = 2; }
            async fn driver() {
                let permits = Semaphore::new(4);
                timeout(delay, permits.acquire()).await;
                sleep(delay);
                std::thread::sleep(delay);
                tokio::time::timeout(delay, future).await;
            }"#;
        let mut scan = Source::default();
        (|input: ParseStream| scan.scan(input, &Aliases::default(), &[])).parse_str(source)?;
        assert!(scan.lines.is_empty());
        Ok(())
    }
}
