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

// utils that used by tests
#[macro_use]
mod utils;

pub use utils::*;

mod async_compose;
mod async_copy;
mod async_create_dir;
mod async_delete;
mod async_list;
mod async_presign;
mod async_read;
mod async_rename;
mod async_restore;
mod async_stat;
mod async_write;
mod blocking_compose;

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use libtest_mimic::Arguments;
use libtest_mimic::Completion;
use libtest_mimic::Failed;
use libtest_mimic::FormatSetting;
use libtest_mimic::Trial;
use opendal::tests::TEST_RUNTIME;
use opendal::tests::init_test_service;
use opendal::*;

struct RegisteredTrial {
    trial: Trial,
    operation: &'static str,
    spec: Option<&'static str>,
    requires: bool,
}

impl<F: Send + 'static> Case<F> {
    fn register(
        self,
        operation: &'static str,
        execute: impl FnOnce(F) -> anyhow::Result<()> + Send + 'static,
    ) -> RegisteredTrial {
        let name = format!("behavior::{}", self.name);
        let trial = if !self.requires {
            // --ignored retries setup exceptions, but cannot supply a missing capability.
            Trial::ignorable_test(name, || Ok(Completion::ignored_with("unmet requirements")))
                .with_ignored_flag(true)
        } else {
            Trial::test(name, move || {
                execute(self.run).map_err(|err| match self.spec {
                    Some(spec) => Failed::from(format!("{spec}: {err}")),
                    None => Failed::from(err.to_string()),
                })
            })
        };
        RegisteredTrial {
            trial,
            operation,
            spec: self.spec,
            requires: self.requires,
        }
    }
}

fn apply_setup_skips(
    args: &Arguments,
    tests: Vec<RegisteredTrial>,
) -> anyhow::Result<Vec<RegisteredTrial>> {
    let Some(value) = std::env::var_os("OPENDAL_TEST_SKIP") else {
        return Ok(tests);
    };
    if value == "__OPENDAL_TEST_UNSET__" {
        return Ok(tests);
    }
    let value = value
        .into_string()
        .map_err(|_| anyhow::anyhow!("OPENDAL_TEST_SKIP must be UTF-8"))?;
    let mut names = BTreeSet::new();
    for name in value.split(',').map(str::trim) {
        let name = name.strip_prefix("behavior::").unwrap_or(name);
        anyhow::ensure!(
            names.insert(format!("behavior::{name}")),
            "duplicate setup skip: {name}"
        );
    }
    let mut skipped = Vec::new();
    let tests = tests
        .into_iter()
        .map(|mut case| {
            if !names.remove(case.trial.name()) {
                return case;
            }
            case.trial = case.trial.with_ignored_flag(true);
            let test = &case.trial;
            // Attribute overlaps to unmet requirements in the summary only.
            if (case.requires || !show_selection(args))
                && !args.is_filtered_out(test)
                && args.is_ignored(test)
            {
                skipped.push(test.name().to_owned());
            }
            case
        })
        .collect::<Vec<_>>();
    anyhow::ensure!(
        names.is_empty(),
        "OPENDAL_TEST_SKIP: unregistered cases: {names:?}"
    );
    if !skipped.is_empty() {
        eprintln!("Setup skips ({}): {}", skipped.len(), skipped.join(", "));
    }
    Ok(tests)
}

fn show_selection(args: &Arguments) -> bool {
    !args.list
        && !args.bench
        && !args.quiet
        && matches!(args.format, None | Some(FormatSetting::Pretty))
        && std::env::var_os("NEXTEST").is_none()
}

#[derive(Default)]
struct Counts {
    runnable: usize,
    unmet: usize,
    setup: usize,
    filtered: usize,
}

impl std::fmt::Display for Counts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:>8} {:>7} {:>7} {:>10}",
            self.runnable, self.unmet, self.setup, self.filtered
        )
    }
}

fn print_selection(args: &Arguments, cases: &[RegisteredTrial]) {
    let mut specs = BTreeMap::new();
    let mut operations = BTreeMap::new();
    let mut total = Counts::default();
    for case in cases {
        let spec = case.spec.unwrap_or("(legacy)");
        let document = spec.split_once('#').map_or(spec, |(doc, _)| doc);
        let filtered = args.is_filtered_out(&case.trial);
        for counts in [
            &mut total,
            specs.entry(document).or_default(),
            operations.entry(case.operation).or_default(),
        ] {
            if filtered {
                counts.filtered += 1;
            } else if !case.requires {
                counts.unmet += 1;
            } else if args.is_ignored(&case.trial) {
                counts.setup += 1;
            } else {
                counts.runnable += 1;
            }
        }
    }
    eprintln!("Behavior selection            runnable   unmet   setup   filtered");
    for (group, rows) in [("spec", specs), ("op", operations)] {
        for (name, counts) in rows {
            eprintln!("{group:4} {name:24} {counts}");
        }
    }
    eprintln!("{:<29} {total}", "Total");
}

fn main() -> anyhow::Result<()> {
    let args = Arguments::from_args();

    let op = if let Some(op) = init_test_service()? {
        op
    } else {
        return Ok(());
    };

    let mut tests = Vec::new();
    let mut register = |operation, collect: fn(&Operator, &mut Vec<Case>)| {
        let mut cases = Vec::new();
        collect(&op, &mut cases);
        tests.extend(cases.into_iter().map(|case| {
            let op = op.clone();
            case.register(operation, move |run| {
                TEST_RUNTIME.block_on(run_case(op, run))
            })
        }));
    };
    register("copy", async_copy::tests);
    register("compose", async_compose::tests);
    register("create_dir", async_create_dir::tests);
    register("delete", async_delete::tests);
    register("list", async_list::tests);
    register("presign", async_presign::tests);
    register("read", async_read::tests);
    register("rename", async_rename::tests);
    register("restore", async_restore::tests);
    register("stat", async_stat::tests);
    register("write", async_write::tests);
    tests.extend(blocking_compose::tests(&op).map(|case| {
        let op = op.clone();
        case.register("compose", move |run| {
            let blocking = {
                let _guard = TEST_RUNTIME.enter();
                blocking::Operator::new(op.clone())?
            };
            let mut fixture = Fixture::default();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                run(blocking, &mut fixture)
            }));
            TEST_RUNTIME.block_on(fixture.finish(&op, result))
        })
    }));

    let tests = apply_setup_skips(&args, tests)?;
    if show_selection(&args) {
        print_selection(&args, &tests);
    }
    let tests = tests.into_iter().map(|case| case.trial).collect();

    // Don't init logging while building operator which may break cargo
    // nextest output
    let _ = logforth::starter_log::testing().try_install();

    let conclusion = libtest_mimic::run(&args, tests);

    drop(op);

    conclusion.exit()
}
