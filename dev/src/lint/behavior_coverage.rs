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

//! Check declared positive behavior coverage, independent of any service setup.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use syn::punctuated::Punctuated;
use syn::{Expr, Item, Stmt, Token};

use super::{Check, Lint, Violation};
use crate::generate::capability::{ManifestKind, parse_core_manifest};
use anyhow::{Context, Result, bail, ensure};
use syn::spanned::Spanned;

// Remove a gap when a registered case asserts the successful operation.
const GAPS: &[(&str, &str)] = &[
    (
        "write_with_if_none_match",
        "Both write and writer only reject an equal ETag",
    ),
    (
        "copy_with_if_match",
        "The success case silently returns when the ETag is absent",
    ),
    (
        "compose_with_user_metadata",
        "Content type does not exercise user metadata",
    ),
    (
        "compose_with_if_match",
        "if_not_changed can select a version instead of an ETag",
    ),
    (
        "compose_with_if_none_match",
        "No composition requests an ETag non-match",
    ),
    (
        "compose_with_if_version_not_match",
        "No composition requests a version non-match",
    ),
    (
        "compose_with_if_not_exists",
        "Only an existing destination is tested",
    ),
    (
        "compose_with_source_if_match",
        "Source if_not_changed can select a version instead of an ETag",
    ),
];

pub(super) const COVERAGE: Lint = Lint {
    name: "behavior_capability_coverage",
    summary: "Require declared positive coverage for direct capabilities.",
    why: "A requirement or rejection test alone cannot prove a successful operation.",
    how_to_fix: "Declare covers(...) on a registered success case and remove resolved gaps from dev/src/lint/behavior_coverage.rs.",
    check: Check::Single(check),
};

const SUITE: &str = "rust/opendal/tests/behavior";
const CAPABILITY: &str = "rust/core/src/types/capability.rs";

fn function(source: &str, name: &str) -> Result<syn::ItemFn> {
    syn::parse_file(source)?
        .items
        .into_iter()
        .find_map(|item| match item {
            Item::Fn(f) if f.sig.ident == name => Some(f),
            _ => None,
        })
        .with_context(|| format!("missing function {name}"))
}

fn covers(expr: &Expr) -> Option<&syn::ExprCall> {
    let Expr::Call(call) = expr else {
        return None;
    };
    matches!(&*call.func, Expr::Path(p) if p.path.is_ident("covers")).then_some(call)
}

fn record(case: &Expr) -> Result<Vec<syn::Ident>> {
    let Expr::Macro(case) = case else {
        bail!("expected case!")
    };
    ensure!(case.mac.path.is_ident("case"), "expected case!");
    let args = case
        .mac
        .parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated)?;
    let Some(targets) = args.get(1).and_then(covers) else {
        return Ok(Vec::new());
    };
    let requirement = args.get(2).context("missing case requirements")?;
    ensure!(
        covers(requirement).is_none(),
        "use a single covers(...) group per case"
    );
    ensure!(
        !matches!(requirement, Expr::Lit(lit) if matches!(&lit.lit, syn::Lit::Bool(b) if !b.value)),
        "disabled case cannot declare coverage"
    );
    let mut names = Vec::new();
    for target in &targets.args {
        let Expr::Path(flag) = target else {
            bail!("expected a capability name")
        };
        names.push(flag.path.require_ident()?.clone());
    }
    Ok(names)
}

// Only follow register(operation, module::tests) and direct pushes into the
// returned collection. Helpers and requirement expressions do not prove coverage.
fn targets(
    root: &Path,
    flags: &BTreeMap<String, usize>,
    violations: &mut Vec<Violation>,
) -> Result<BTreeSet<String>> {
    let mut covered = BTreeSet::new();
    let path = format!("{SUITE}/main.rs");
    let source = fs::read_to_string(root.join(&path))?;
    for stmt in function(&source, "main").context(path.clone())?.block.stmts {
        let Stmt::Expr(Expr::Call(call), _) = stmt else {
            continue;
        };
        if !matches!(*call.func, Expr::Path(ref p) if p.path.is_ident("register")) {
            continue;
        }
        let module = match call.args.get(1) {
            Some(Expr::Path(p))
                if p.path.segments.len() == 2 && p.path.segments[1].ident == "tests" =>
            {
                &p.path.segments[0].ident
            }
            _ => {
                let line = call.span().start().line;
                violations.push(Violation::source(
                    &path,
                    line,
                    source.lines().nth(line - 1).unwrap_or_default(),
                    "expected register(operation, module::tests)",
                ));
                continue;
            }
        };
        let file = format!("{SUITE}/{module}.rs");
        let source = fs::read_to_string(root.join(&file)).context(file.clone())?;
        let lines: Vec<_> = source.lines().collect();
        for stmt in function(&source, "tests")
            .context(file.clone())?
            .block
            .stmts
        {
            let Stmt::Expr(Expr::MethodCall(call), _) = stmt else {
                continue;
            };
            if !matches!(*call.receiver, Expr::Path(ref p) if p.path.is_ident("tests")) {
                continue;
            }
            let mut report = |line: usize, message: String| {
                violations.push(Violation::source(&file, line, lines[line - 1], message))
            };
            let mut visit = |case: &Expr| match record(case) {
                Ok(names) => {
                    for name in names {
                        if !flags.contains_key(&name.to_string()) {
                            report(
                                name.span().start().line,
                                format!("unknown direct capability target: {name}"),
                            );
                        }
                        covered.insert(name.to_string());
                    }
                }
                Err(err) => report(case.span().start().line, err.to_string()),
            };
            match (call.method.to_string().as_str(), call.args.first()) {
                ("push", Some(case)) => visit(case),
                ("extend", Some(Expr::Array(cases))) => cases.elems.iter().for_each(visit),
                _ => {
                    report(
                        call.span().start().line,
                        "unrecognized case registration".into(),
                    );
                }
            }
        }
    }
    Ok(covered)
}

fn check(root: &Path) -> Result<Vec<Violation>> {
    let mut violations = Vec::new();
    let manifest = parse_core_manifest(&root.join(CAPABILITY))?;
    let mut flags: BTreeMap<_, _> = manifest
        .fields
        .into_iter()
        .filter(|entry| matches!(entry.kind, ManifestKind::Bit { .. }))
        .map(|entry| (entry.name, entry.line))
        .collect();
    for target in targets(root, &flags, &mut violations)? {
        flags.remove(&target);
    }
    for &(flag, reason) in GAPS {
        if flags.remove(flag).is_none() {
            violations.push(Violation::new(
                "dev/src/lint/behavior_coverage.rs",
                format!("stale or duplicate gap: {flag} ({reason})"),
            ));
        }
    }
    if !flags.is_empty() {
        let source = fs::read_to_string(root.join(CAPABILITY))?;
        let lines: Vec<_> = source.lines().collect();
        for (flag, line) in flags {
            violations.push(Violation::source(
                CAPABILITY,
                line,
                lines[line - 1],
                format!("unclassified direct capability: {flag}"),
            ));
        }
    }
    Ok(violations)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coverage_groups() {
        let repeated = syn::parse_quote!(case!(test_copy, covers(copy), covers(unknown), false));
        assert!(
            record(&repeated)
                .unwrap_err()
                .to_string()
                .contains("use a single covers(...) group")
        );
        let disabled = syn::parse_quote!(case!(test_copy, covers(copy), false, "spec"));
        assert!(record(&disabled).is_err());
        let valid = syn::parse_quote!(case!(test_write, covers(write), cap.write(), "spec"));
        assert_eq!(record(&valid).unwrap(), ["write"]);
    }

    #[test]
    fn direct_capabilities_are_classified() {
        let results = check(&crate::workspace_dir()).unwrap();
        assert!(results.is_empty(), "{results:?}");
    }
}
