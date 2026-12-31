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
use opendal_core::{ErrorKind, Operator, OperatorRegistry};
use opendal_service_tos::{TOS_SCHEME, register_tos_service};
use uuid::Uuid;

fn main() {
    let selected = env::var("OPENDAL_TEST").as_deref() == Ok(TOS_SCHEME);
    let test = Trial::ignorable_test("test_tos_restore_adjacent_markers", move || {
        if !selected {
            return Ok(Completion::ignored_with("requires OPENDAL_TEST=tos"));
        }
        opendal_executor_tokio::install_default();
        opendal_http_transport_reqwest::install_default();
        register_tos_service(OperatorRegistry::get());
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(run())?;
        Ok(Completion::Completed)
    })
    .with_ignored_flag(!selected);
    libtest_mimic::run(&Arguments::from_args(), vec![test]).exit();
}

fn operator() -> Result<Operator> {
    let setting = |name: &str| {
        env::var(name)
            .ok()
            .filter(|v| !v.is_empty() && v != "__OPENDAL_TEST_UNSET__")
    };
    let root = setting("OPENDAL_TOS_ROOT").unwrap_or_default();
    let mut config = vec![
        ("root", format!("{root}/tos-live-{}/", Uuid::new_v4())),
        ("disable_config_load", "true".to_owned()),
    ];
    for key in [
        "bucket",
        "endpoint",
        "region",
        "access_key_id",
        "secret_access_key",
    ] {
        let name = format!("OPENDAL_TOS_{}", key.to_uppercase());
        config.push((
            key,
            setting(&name).with_context(|| format!("missing {name}"))?,
        ));
    }
    if let Some(token) = setting("OPENDAL_TOS_SECURITY_TOKEN") {
        config.push(("security_token", token));
    }
    Ok(Operator::via_iter(
        TOS_SCHEME,
        config
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value)),
    )?)
}

async fn run() -> Result<()> {
    let op = operator()?;
    let cap = op.info().capability();
    ensure!(
        cap.restore()
            && cap.read()
            && cap.write()
            && cap.delete_with_version()
            && cap.list_with_versions()
            && cap.list_with_deleted(),
        "TOS restore requires read, write, restore, version deletion and listing versions and delete markers"
    );
    let path = "object";
    let result = AssertUnwindSafe(test_tos_restore_adjacent_markers(&op, path))
        .catch_unwind()
        .await;
    let cleanup = cleanup_restore_versions(&op, path).await;
    if let Err(err) = &cleanup {
        eprintln!("TOS cleanup failed for {}: {err:#}", op.info().root());
    }
    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
    cleanup
}

async fn test_tos_restore_adjacent_markers(op: &Operator, path: &str) -> Result<()> {
    let older = op.write(path, "older version").await?;
    op.delete(path).await?;
    let newer = op.write(path, "newer version").await?;
    op.delete(path).await?;
    // TOS reuses a current marker on repeated deletes. Remove the data
    // version between the two markers to exercise adjacent markers.
    op.delete_with(path)
        .version(newer.version().context("missing newer version ID")?)
        .await?;

    op.restore(path).await?;
    ensure!(!op.exists(path).await?, "the older marker must remain");
    op.restore(path).await?;
    ensure!(op.read(path).await?.to_bytes().as_ref() == b"older version");

    op.delete(path).await?;
    op.delete_with(path)
        .version(older.version().context("missing older version ID")?)
        .await?;
    let err = op
        .restore(path)
        .await
        .err()
        .context("restore must fail when only a marker remains")?;
    ensure!(err.kind() == ErrorKind::NotFound);
    Ok(())
}

async fn cleanup_restore_versions(op: &Operator, path: &str) -> Result<()> {
    let mut failures = Vec::new();
    for entry in op
        .list_with(path)
        .recursive(true)
        .versions(true)
        .deleted(true)
        .await?
    {
        if entry.path() != path {
            continue;
        }
        let Some(version) = entry.metadata().version().filter(|v| !v.is_empty()) else {
            failures.push("missing cleanup version ID".to_owned());
            continue;
        };
        if let Err(err) = op.delete_with(path).version(version).await {
            failures.push(format!("{version}: {err}"));
        }
    }
    ensure!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}
