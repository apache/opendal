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

mod behavior_ci;
mod behavior_coverage;
mod behavior_portability;
mod dependencies;
mod generated;
mod service;

use anyhow::{Result, bail};
use std::cell::LazyCell;
use std::fmt::Write;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

struct Lint {
    name: &'static str,
    summary: &'static str,
    why: &'static str,
    how_to_fix: &'static str,
    check: Check,
}

enum Check {
    Service(service::Rule),
    Portability(behavior_portability::Rule),
    Single(fn(&Path) -> Result<Vec<Violation>>),
}

const LINTS: &[Lint] = &[
    service::RETRY,
    service::RATE_LIMIT,
    service::CACHE,
    service::LOG,
    service::TRACING,
    service::METRICS,
    dependencies::NON_SIGNING,
    dependencies::PROVIDER_FREE,
    dependencies::NATIVE,
    behavior_portability::SERVICE,
    behavior_portability::ENV,
    behavior_portability::SKIP,
    behavior_portability::POLL,
    behavior_coverage::COVERAGE,
    behavior_ci::HARNESS,
    behavior_ci::ISSUE,
    generated::BINDINGS,
    generated::GCS_GRPC,
];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Violation {
    location: String,
    headline: String,
    snippet: String,
}

impl Violation {
    fn new(location: impl Into<String>, headline: impl Into<String>) -> Self {
        Self {
            location: location.into(),
            headline: headline.into(),
            snippet: String::new(),
        }
    }

    fn source(path: &str, line: usize, source: &str, headline: impl Into<String>) -> Self {
        Self {
            location: format!("{path}:{line}"),
            headline: headline.into(),
            snippet: format!("{line:>4} | {}", source.trim()),
        }
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Result<Self> {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path = std::env::temp_dir().join(format!("odev-lint-{}-{nanos}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn diagnostic(lint: &Lint, violations: &[Violation]) -> String {
    let mut out = String::new();
    for v in violations {
        writeln!(out, "error[{}]: {}", lint.name, v.headline).unwrap();
        writeln!(out, "  --> {}", v.location).unwrap();
        if !v.snippet.is_empty() {
            writeln!(out, "{}", v.snippet).unwrap();
        }
    }
    writeln!(out, "   = note: {}", lint.why).unwrap();
    writeln!(out, "   = help: {}", lint.how_to_fix).unwrap();
    out
}

fn select(names: &[String]) -> Result<Vec<&'static Lint>> {
    for name in names {
        if !LINTS.iter().any(|lint| lint.name == name) {
            bail!("unknown lint '{name}'. Run 'just lint --list' to see available lints");
        }
    }
    Ok(LINTS
        .iter()
        .filter(|lint| names.is_empty() || names.iter().any(|name| name == lint.name))
        .collect())
}

pub fn run(names: &[String], list: bool, verbose: bool) -> Result<()> {
    let selected = select(names)?;
    if list {
        for lint in selected {
            println!("{:<36} {}", lint.name, lint.summary);
        }
        return Ok(());
    }

    let root = crate::workspace_dir();
    // Parse each suite once, and only if one of its rules was selected.
    let services = LazyCell::new(|| service::scan(&root));
    let behavior = LazyCell::new(|| behavior_portability::scan(&root));
    let mut failed = 0;
    let mut count = 0;
    for lint in &selected {
        let result =
            match lint.check {
                Check::Single(check) => check(&root),
                Check::Service(rule) => services
                    .as_ref()
                    .map_err(|e| anyhow::anyhow!("{e:#}"))
                    .map(|sites| {
                        sites
                            .iter()
                            .filter(|(r, _)| *r == rule)
                            .map(|(_, v)| v.clone())
                            .collect()
                    }),
                Check::Portability(rule) => behavior
                    .as_ref()
                    .map_err(|e| anyhow::anyhow!("{e:#}"))
                    .and_then(|sites| behavior_portability::check(&root, lint.name, rule, sites)),
            };
        let violations =
            result.unwrap_or_else(|e| vec![Violation::new(lint.name, format!("{e:#}"))]);
        if violations.is_empty() {
            if verbose {
                println!("ok: {}", lint.name);
            }
        } else {
            failed += 1;
            count += violations.len();
            eprint!("{}", diagnostic(lint, &violations));
        }
    }
    let total = selected.len();
    if failed != 0 {
        eprintln!("lint failed: {failed} of {total} lints failed ({count} violations)");
        std::process::exit(1);
    }
    println!("ok: {total} lints passed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn registry() {
        let mut names = HashSet::new();
        for lint in LINTS {
            assert!(names.insert(lint.name));
            assert!(
                lint.name
                    .split('_')
                    .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_lowercase()))
            );
            for field in [lint.summary, lint.why, lint.how_to_fix] {
                assert!(!field.trim().is_empty() && !field.contains('\n'));
            }
        }
        assert_eq!(select(&[]).unwrap().len(), 18);
        let names = [
            "service_no_retry".into(),
            "service_no_cache".into(),
            "service_no_retry".into(),
        ];
        assert_eq!(
            select(&names)
                .unwrap()
                .iter()
                .map(|l| l.name)
                .collect::<Vec<_>>(),
            &names[..2]
        );
        assert!(
            select(&["typo".into()])
                .err()
                .unwrap()
                .to_string()
                .contains("--list")
        );
    }

    #[test]
    fn explain_once_per_rule() {
        let v = Violation::source("src/lib.rs", 42, "  warn!();", "operational log");
        let text = diagnostic(&service::LOG, &[v.clone(), v]);
        assert_eq!(text.matches("error[service_no_operational_log]: operational log\n  --> src/lib.rs:42\n  42 | warn!();").count(), 2);
        assert_eq!(text.matches("   = note: ").count(), 1);
        assert_eq!(text.matches("   = help: ").count(), 1);
    }
}
