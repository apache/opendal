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

use std::future::Future;

use libtest_mimic::Arguments;
use libtest_mimic::Failed;
use libtest_mimic::Trial;
use opendal::raw::MaybeSend;
use opendal::tests::TEST_RUNTIME;
use opendal::tests::init_test_service;
use opendal::*;
use tokio::time::{Instant, sleep};

pub static TEST_FIXTURE: Fixture = Fixture::new();

fn build_async_trial<F, Fut>(name: &str, op: &Operator, f: F) -> Trial
where
    F: FnOnce(Operator) -> Fut + MaybeSend + 'static,
    Fut: Future<Output = anyhow::Result<()>>,
{
    let handle = TEST_RUNTIME.handle().clone();
    let op = op.clone();

    Trial::test(format!("behavior::{name}"), move || {
        handle
            .block_on(f(op))
            .map_err(|err| Failed::from(err.to_string()))
    })
}

fn build_blocking_trial<F>(name: &str, op: &Operator, f: F) -> Trial
where
    F: FnOnce(blocking::Operator) -> anyhow::Result<()> + MaybeSend + 'static,
{
    let op = op.clone();

    Trial::test(format!("behavior::{name}"), move || {
        let op = {
            let _guard = TEST_RUNTIME.enter();
            blocking::Operator::new(op).map_err(|err| Failed::from(err.to_string()))?
        };
        f(op).map_err(|err| Failed::from(err.to_string()))
    })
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
    blocking_compose::tests(&op, &mut tests);

    let tests = apply_setup_skips(&args, tests)?;

    // Don't init logging while building operator which may break cargo
    // nextest output
    let _ = logforth::starter_log::testing().try_install();

    let conclusion = libtest_mimic::run(&args, tests);

    // Cleanup the fixtures.
    TEST_RUNTIME.block_on(TEST_FIXTURE.cleanup(op.clone()));
    drop(op);

    conclusion.exit()
}
