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

use anyhow::{Context, Result, ensure};
use proc_macro2::TokenTree;
use syn::parse::{ParseStream, Parser, discouraged::Speculative};
use syn::{Attribute, Meta, Token, UseTree};
use toml_edit::DocumentMut;

const POLICY_CRATES: &[&str] = &["backon", "governor", "tracing", "metrics"];

#[derive(Clone)]
struct Binding {
    predicates: Vec<String>,
    path: String,
}

type Aliases = HashMap<String, Vec<Binding>>;

// Follow only the alias being used. A matching local binding shadows inherited
// bindings. Without a matching predicate, inspect all alternatives for that name.
fn matches_path(
    path: String,
    aliases: &Aliases,
    active: &[String],
    check: impl Fn(&str) -> bool,
) -> bool {
    let mut pending = vec![(path, Vec::new())];
    while let Some((path, mut seen)) = pending.pop() {
        let root = path.split("::").next().unwrap();
        let Some((name, bindings)) = aliases.get_key_value(root) else {
            if check(&path) {
                return true;
            }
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
    false
}

fn manifest(
    source: &str,
    workspace_deps: &toml_edit::Table,
    violations: &mut Vec<String>,
) -> Result<Aliases> {
    let doc = source.parse::<DocumentMut>()?;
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
                if POLICY_CRATES.contains(&package) || matches!(package, "lru" | "quick_cache") {
                    violations.push(format!("{target}[{section}] {name} ({package})"));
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

fn forbidden(path: &str) -> bool {
    path.split_once("::")
        .is_some_and(|(root, _)| POLICY_CRATES.contains(&root))
        || path.split("::").any(|part| {
            matches!(part, "RateLimiter" | "MAX_MONITOR_ATTEMPT")
                || part.starts_with("MAX_") && part.contains("RETR")
        })
        || matches!(path, "tokio::time::sleep" | "tokio::time::timeout_at")
}

fn log_macro(path: &str) -> bool {
    matches!(path, "log::info" | "log::warn" | "log::error")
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
    lines: Vec<usize>,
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
                    if attr
                        .path()
                        .segments
                        .first()
                        .is_some_and(|s| s.ident == "tracing")
                    {
                        self.lines.push(attr.pound_token.span.start().line);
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
            if matches_path(path, &aliases, &cfg, |path| {
                forbidden(path)
                    || log_macro(path)
                    || POLICY_CRATES.contains(&path)
                    || matches!(path, "tokio::time::*" | "log::*")
            }) {
                self.lines.push(line);
            }
        }
        for (path, is_macro, line, cfg) in paths {
            if matches_path(path, &aliases, &cfg, |path| {
                forbidden(path)
                    || is_macro && (log_macro(path) || matches!(path, "info" | "warn" | "error"))
            }) {
                self.lines.push(line);
            }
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

fn check_service(root: &Path, workspace_deps: &toml_edit::Table) -> Result<Vec<String>> {
    let mut violations = Vec::new();
    let aliases = manifest(
        &fs::read_to_string(root.join("Cargo.toml"))?,
        workspace_deps,
        &mut violations,
    )?;
    let mut sites: Vec<_> = violations
        .into_iter()
        .map(|v| format!("{}/Cargo.toml: {v}", root.display()))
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
            for line in scan.lines {
                sites.push(format!(
                    "{}:{line}: {}",
                    path.display(),
                    lines[line - 1].trim()
                ));
            }
        }
    }
    Ok(sites)
}

pub fn run() -> Result<()> {
    let workspace = fs::read_to_string("rust/Cargo.toml")?.parse::<DocumentMut>()?;
    let deps = workspace
        .get("workspace")
        .and_then(|table| table.get("dependencies"))
        .and_then(|deps| deps.as_table())
        .context("missing workspace dependencies")?;
    let mut sites = Vec::new();
    for entry in fs::read_dir("rust/services")? {
        let root = entry?.path();
        if root.join("Cargo.toml").is_file() {
            sites.extend(check_service(&root, deps)?);
        }
    }
    sites.sort();
    sites.dedup();
    ensure!(
        sites.is_empty(),
        "service policy violations:\n{}",
        sites.join("\n")
    );
    Ok(())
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
            violations,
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
        Ok(())
    }

    #[test]
    fn service_sources() -> Result<()> {
        let root = std::env::temp_dir().join(format!("odev-services-{}", std::process::id()));
        let src = root.join("src");
        fs::create_dir(&root)?;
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
        let sites = check_service(&root, &toml_edit::Table::new())?;
        fs::remove_dir_all(&root)?;
        let mut lines: Vec<_> = sites
            .iter()
            .map(|site| site.split_once(": ").unwrap().1)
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
        assert_eq!(scan.lines, [2, 7]);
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
            for (source, expected) in [(violation, vec![6]), (allowed, vec![])] {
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
        assert_eq!(scan.lines, [5]);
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
        assert_eq!(scan.lines, [5]);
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
        assert_eq!(scan.lines, [1, 2, 2, 3, 6, 7, 8, 9]);
        Ok(())
    }

    #[test]
    fn policy_paths() -> Result<()> {
        for source in [
            "backon::Retryable",
            "governor::Quota",
            "RateLimiter::direct(q)",
            "const MAX_RETRIES: usize = 3;",
            "const MAX_UPLOAD_RETRY_COUNT: u32 = 2;",
            "Self::MAX_MONITOR_ATTEMPT",
            "warn!()",
            "info!()",
            "error!()",
            "log::warn!()",
            "log::info!()",
            "log::error!()",
            "tracing::debug!()",
            "metrics::counter!()",
            "#[tracing::instrument] fn f() {}",
        ] {
            let mut scan = Source::default();
            (|input: ParseStream| scan.scan(input, &Aliases::default(), &[])).parse_str(source)?;
            assert_eq!(scan.lines, [1], "{source}");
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
