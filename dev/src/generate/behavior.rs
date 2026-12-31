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

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use syn::punctuated::Punctuated;
use syn::{Expr, Item, Stmt, Token};

use super::capability::{ManifestKind, parse_core_manifest};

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

fn function(path: &Path, name: &str) -> syn::ItemFn {
    syn::parse_file(&fs::read_to_string(path).unwrap())
        .unwrap()
        .items
        .into_iter()
        .find_map(|item| match item {
            Item::Fn(f) if f.sig.ident == name => Some(f),
            _ => None,
        })
        .unwrap_or_else(|| panic!("missing {name} in {}", path.display()))
}

// Follow the native runner's register(operation, module::tests) calls. Only direct registrations in
// tests.push / tests.extend count. Ignore helpers and requirement expressions.
fn targets(suite: &Path) -> BTreeSet<String> {
    let mut covered = BTreeSet::new();
    for stmt in function(&suite.join("main.rs"), "main").block.stmts {
        let Stmt::Expr(Expr::Call(call), _) = stmt else {
            continue;
        };
        if !matches!(*call.func, Expr::Path(ref p) if p.path.is_ident("register")) {
            continue;
        }
        let Some(Expr::Path(collector)) = call.args.get(1) else {
            panic!("expected register(operation, module::tests)");
        };
        let segments = &collector.path.segments;
        assert!(
            segments.len() == 2 && segments[1].ident == "tests",
            "expected module::tests"
        );
        let file = suite.join(format!("{}.rs", segments[0].ident));
        for stmt in function(&file, "tests").block.stmts {
            let Stmt::Expr(Expr::MethodCall(call), _) = stmt else {
                continue;
            };
            if !matches!(*call.receiver, Expr::Path(ref p) if p.path.is_ident("tests")) {
                continue;
            }
            match (call.method.to_string().as_str(), &call.args[0]) {
                ("push", case) => record(case, &mut covered),
                ("extend", Expr::Array(cases)) => {
                    for case in &cases.elems {
                        record(case, &mut covered);
                    }
                }
                _ => panic!("unrecognized registration in {}", file.display()),
            }
        }
    }
    covered
}

fn covers(expr: &Expr) -> Option<&syn::ExprCall> {
    let Expr::Call(call) = expr else {
        return None;
    };
    matches!(&*call.func, Expr::Path(p) if p.path.is_ident("covers")).then_some(call)
}

fn record(case: &Expr, covered: &mut BTreeSet<String>) {
    let Expr::Macro(case) = case else {
        panic!("expected case!")
    };
    assert!(case.mac.path.is_ident("case"));
    let args = case
        .mac
        .parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated)
        .unwrap();
    let Some(targets) = covers(&args[1]) else {
        return;
    };
    assert!(
        covers(&args[2]).is_none(),
        "use a single covers(...) group per case: {:?}",
        args[0]
    );
    assert!(
        !matches!(&args[2], Expr::Lit(lit) if matches!(&lit.lit, syn::Lit::Bool(b) if !b.value)),
        "disabled case cannot declare coverage: {:?}",
        args[0]
    );
    for target in &targets.args {
        let Expr::Path(flag) = target else {
            panic!("expected a capability name")
        };
        covered.insert(flag.path.require_ident().unwrap().to_string());
    }
}

#[test]
#[should_panic(expected = "use a single covers(...) group")]
fn rejects_repeated_coverage_groups() {
    let case = syn::parse_quote!(case!(test_copy, covers(copy), covers(unknown), false));
    record(&case, &mut BTreeSet::new());
}

#[test]
fn direct_capability_coverage() {
    let rust = crate::workspace_dir().join("rust");
    let manifest = parse_core_manifest(&rust.join("core/src/types/capability.rs")).unwrap();
    let mut flags: BTreeSet<_> = manifest
        .fields
        .into_iter()
        .filter(|entry| matches!(entry.kind, ManifestKind::Bit { .. }))
        .map(|entry| entry.name)
        .collect();
    let covered = targets(&rust.join("opendal/tests/behavior"));
    for target in &covered {
        assert!(
            flags.remove(target),
            "unknown direct capability target: {target}"
        );
    }
    for &(flag, reason) in GAPS {
        assert!(flags.remove(flag), "stale or duplicate gap: {flag}");
        eprintln!("{flag}: {reason}");
    }
    assert!(
        flags.is_empty(),
        "unclassified direct capabilities: {flags:?}"
    );
    eprintln!(
        "{} direct capabilities covered, {} gaps",
        covered.len(),
        GAPS.len()
    );
}
