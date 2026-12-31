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

use std::env;
use std::panic::AssertUnwindSafe;

use anyhow::{Context, Result, ensure};
use futures_util::FutureExt;
use libtest_mimic::{Arguments, Completion, Trial};
use opendal_core::Operator;
use opendal_service_gcs::{GCS_SCHEME, Gcs};
use uuid::Uuid;

fn main() {
    // Only the plain GCS setup provisions the version-history case. The
    // composite action resets settings between setups with a sentinel.
    let selected = env::var("OPENDAL_TEST").as_deref() == Ok(GCS_SCHEME)
        && !env::vars_os().any(|(key, value)| {
            [
                "OPENDAL_GCS_ENDPOINT",
                "STORAGE_EMULATOR_HOST",
                "OPENDAL_GCS_DEFAULT_STORAGE_CLASS",
            ]
            .iter()
            .any(|name| key.eq_ignore_ascii_case(name))
                && !value.is_empty()
                && value != "__OPENDAL_TEST_UNSET__"
        });
    let test = Trial::ignorable_test("test_delete_with_recursive_preserves_versions", move || {
        if !selected {
            return Ok(Completion::ignored_with(
                "requires the official gcs/gcs setup",
            ));
        }
        opendal_executor_tokio::install_default();
        opendal_http_transport_reqwest::install_default();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(run())?;
        Ok(Completion::Completed)
    })
    .with_ignored_flag(!selected);
    libtest_mimic::run(&Arguments::from_args(), vec![test]).exit();
}

async fn run() -> Result<()> {
    let setting = |name: &str| {
        env::var(name)
            .ok()
            .filter(|v| !v.is_empty() && v != "__OPENDAL_TEST_UNSET__")
    };
    let op = Operator::new(
        Gcs::default()
            .root(&setting("OPENDAL_GCS_ROOT").unwrap_or_default())
            .bucket(&setting("OPENDAL_GCS_BUCKET").context("missing OPENDAL_GCS_BUCKET")?)
            .credential(
                &setting("OPENDAL_GCS_CREDENTIAL").context("missing OPENDAL_GCS_CREDENTIAL")?,
            )
            .disable_config_load()
            .disable_vm_metadata(),
    )?;
    let prefix = format!("delete_recursive_versions_{}/", Uuid::new_v4());
    let path = format!("{prefix}nested/file.txt");
    let checks = AssertUnwindSafe(check_versions(&op, &prefix, &path))
        .catch_unwind()
        .await;
    let cleanup = cleanup_versions(&op, &prefix, &path).await;
    if let Err(err) = &cleanup {
        eprintln!("GCS cleanup failed for {prefix}: {err:#}");
    }
    checks.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
    cleanup
}

async fn check_versions(op: &Operator, prefix: &str, path: &str) -> Result<()> {
    let older_bytes = "older version";
    let live_bytes = "version live before recursive delete";
    let older_metadata = op.write(path, older_bytes).await?;
    let older = older_metadata
        .version()
        .context("the older upload must return its generation")?;
    let live_metadata = op.write(path, live_bytes).await?;
    let live = live_metadata
        .version()
        .context("the live upload must return its generation")?;
    ensure!(older != live, "uploads must have distinct generations");
    ensure!(
        op.stat(path).await?.version() == Some(live),
        "the second upload must be live before deletion"
    );
    let older_before = op
        .read_with(path)
        .version(older)
        .await
        .context("the GCS fixture must retain older generations after overwrite")?;
    ensure!(older_before.to_bytes() == older_bytes, "older bytes differ");

    op.delete_with(prefix).recursive(true).await?;
    ensure!(
        op.list_with(prefix).recursive(true).await?.is_empty(),
        "ordinary listing must be empty after recursive deletion"
    );
    ensure!(!op.exists(path).await?, "the live path must be absent");
    for (version, expected) in [(older, older_bytes), (live, live_bytes)] {
        let body = op
            .read_with(path)
            .version(version)
            .await
            .with_context(|| format!("generation {version} must remain readable"))?;
        ensure!(
            body.to_bytes() == expected,
            "generation {version} changed bytes"
        );
    }
    Ok(())
}

async fn cleanup_versions(op: &Operator, prefix: &str, path: &str) -> Result<()> {
    // A failed write or a retried request can leave generations that the writer
    // did not return. Validate the full owned inventory before deleting any.
    let entries = op.list_with(prefix).recursive(true).versions(true).await?;
    let mut versions = Vec::with_capacity(entries.len());
    for entry in &entries {
        ensure!(
            entry.path() == path
                || entry.path() == prefix
                || entry.path() == format!("{prefix}nested/"),
            "unexpected path in fixture version inventory"
        );
        let version = entry
            .metadata()
            .version()
            .context("fixture entry has no generation")?;
        versions.push((entry.path(), version));
    }

    let mut failures = Vec::new();
    for (path, version) in versions {
        if let Err(err) = op.delete_with(path).version(version).await {
            failures.push(format!("deleting generation {version}: {err:#}"));
        }
    }
    match op.list_with(prefix).recursive(true).versions(true).await {
        Ok(entries) if entries.is_empty() => {}
        Ok(entries) => failures.push(format!(
            "{} entries remain in the fixture version inventory",
            entries.len()
        )),
        Err(err) => failures.push(format!(
            "checking the final fixture version inventory: {err:#}"
        )),
    }
    ensure!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}
