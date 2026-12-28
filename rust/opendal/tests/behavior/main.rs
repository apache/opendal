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

use libtest_mimic::Arguments;
use libtest_mimic::Completion;
use libtest_mimic::Failed;
use libtest_mimic::Trial;
use opendal::tests::TEST_RUNTIME;
use opendal::tests::init_test_service;
use opendal::*;
use tokio::time::{Instant, sleep};

impl<F: Send + 'static> Case<F> {
    fn into_trial(self, execute: impl FnOnce(F) -> anyhow::Result<()> + Send + 'static) -> Trial {
        let name = format!("behavior::{}", self.name);
        if !self.requires {
            // --ignored retries setup exceptions, but cannot supply a missing capability.
            return Trial::ignorable_test(name, || {
                Ok(Completion::ignored_with("unmet requirements"))
            })
            .with_ignored_flag(true);
        }
        Trial::test(name, move || {
            execute(self.run).map_err(|err| match self.spec {
                Some(spec) => Failed::from(format!("{spec}: {err}")),
                None => Failed::from(err.to_string()),
            })
        })
    }
}

fn apply_setup_skips(args: &Arguments, tests: Vec<Trial>) -> anyhow::Result<Vec<Trial>> {
    let Some(value) = std::env::var_os("OPENDAL_TEST_SKIP") else {
        return Ok(tests);
    };
    if value == "__OPENDAL_TEST_UNSET__" {
        return Ok(tests);
    }
    let value = value
        .into_string()
        .map_err(|_| anyhow::anyhow!("OPENDAL_TEST_SKIP must be UTF-8"))?;
    let mut names = std::collections::BTreeSet::new();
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
        .map(|test| {
            if !names.remove(test.name()) {
                return test;
            }
            let test = test.with_ignored_flag(true);
            if !args.is_filtered_out(&test) && args.is_ignored(&test) {
                skipped.push(test.name().to_owned());
            }
            test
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

fn main() -> anyhow::Result<()> {
    let args = Arguments::from_args();

    let op = if let Some(op) = init_test_service()? {
        op
    } else {
        return Ok(());
    };

    let mut tests = Vec::new();

    async_copy::tests(&op, &mut tests);
    async_compose::tests(&op, &mut tests);
    async_create_dir::tests(&op, &mut tests);
    async_delete::tests(&op, &mut tests);
    async_list::tests(&op, &mut tests);
    async_presign::tests(&op, &mut tests);
    async_read::tests(&op, &mut tests);
    async_rename::tests(&op, &mut tests);
    async_restore::tests(&op, &mut tests);
    async_stat::tests(&op, &mut tests);
    async_write::tests(&op, &mut tests);
    let mut tests = tests
        .into_iter()
        .map(|case| {
            let op = op.clone();
            case.into_trial(move |run| TEST_RUNTIME.block_on(run_case(op, run)))
        })
        .collect::<Vec<_>>();
    tests.extend(blocking_compose::tests(&op).map(|case| {
        let op = op.clone();
        case.into_trial(move |run| {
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

    // Don't init logging while building operator which may break cargo
    // nextest output
    let _ = logforth::starter_log::testing().try_install();

    let conclusion = libtest_mimic::run(&args, tests);

    drop(op);

    conclusion.exit()
}
