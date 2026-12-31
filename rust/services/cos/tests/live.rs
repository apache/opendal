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

use std::collections::HashSet;
use std::env;
use std::panic::AssertUnwindSafe;
use std::sync::LazyLock;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use futures_util::FutureExt;
use libtest_mimic::{Arguments, Completion, Trial};
use opendal_core::{Entry, EntryMode, Operator, OperatorRegistry};
use opendal_service_cos::{COS_SCHEME, register_cos_service};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

fn main() {
    let selected = env::var("OPENDAL_TEST").as_deref() == Ok(COS_SCHEME);
    if selected {
        opendal_executor_tokio::install_default();
        opendal_http_transport_reqwest::install_default();
        register_cos_service(OperatorRegistry::get());
    }
    let tests = vec![
        live("unicode_prefix", selected, unicode_prefix),
        live("directory_markers", selected, directory_markers),
        live("paginated_listings", selected, paginated_listings),
        live("recursive_delete", selected, recursive_delete),
    ];
    libtest_mimic::run(&Arguments::from_args(), tests).exit();
}

fn live(
    name: &'static str,
    selected: bool,
    case: impl AsyncFnOnce(&Operator, &mut Fixture) -> Result<()> + Send + 'static,
) -> Trial {
    Trial::ignorable_test(name, move || {
        if !selected {
            return Ok(Completion::ignored_with("requires OPENDAL_TEST=cos"));
        }
        // The default reqwest client pools connections across trials. Their drivers
        // must outlive the trial that opened them.
        static RUNTIME: LazyLock<tokio::runtime::Runtime> =
            LazyLock::new(|| tokio::runtime::Runtime::new().unwrap());
        RUNTIME.block_on(async {
            let op = operator()?;
            let mut fixture = Fixture::default();
            let result = AssertUnwindSafe(case(&op, &mut fixture))
                .catch_unwind()
                .await;
            let cleanup = fixture.cleanup(&op).await;
            if let Err(err) = &cleanup {
                eprintln!("COS cleanup failed for {}: {err:#}", op.info().root());
            }
            result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
            cleanup?;
            Ok(Completion::Completed)
        })
    })
    .with_ignored_flag(!selected)
}

fn operator() -> Result<Operator> {
    let setting = |name: &str| {
        env::var(name)
            .ok()
            .filter(|v| !v.is_empty() && v != "__OPENDAL_TEST_UNSET__")
    };
    let root = setting("OPENDAL_COS_ROOT").unwrap_or_default();
    let mut config = vec![
        ("root", format!("{root}/cos-live-{}/", Uuid::new_v4())),
        ("disable_config_load", "true".to_owned()),
    ];
    for key in ["bucket", "endpoint", "secret_id", "secret_key"] {
        let name = format!("OPENDAL_COS_{}", key.to_uppercase());
        config.push((
            key,
            setting(&name).with_context(|| format!("missing {name}"))?,
        ));
    }
    if let Some(token) = setting("OPENDAL_COS_SECURITY_TOKEN") {
        config.push(("security_token", token));
    }
    Ok(Operator::via_iter(
        COS_SCHEME,
        config
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value)),
    )?)
}

// Only a successful but incomplete listing can converge. Never replay a mutation
// or retry a transport, service, or assertion failure.
async fn converge(description: &str, mut observe: impl AsyncFnMut() -> Result<bool>) -> Result<()> {
    timeout(Duration::from_secs(5), async {
        while !observe().await? {
            sleep(Duration::from_millis(250)).await;
        }
        Ok(())
    })
    .await
    .with_context(|| format!("COS did not converge: {description}"))?
}

// Each test owns a random operator root. A stale, empty version listing is not
// proof of cleanup until we have accounted for the mutations in that root.
#[derive(Default)]
struct Fixture {
    pending_objects: Vec<String>,
    pending_markers: Vec<String>,
    versions: HashSet<(String, String)>,
}

impl Fixture {
    async fn put(&mut self, op: &Operator, path: &str, content: &'static str) -> Result<()> {
        self.pending_objects.push(path.to_owned());
        if path.ends_with('/') {
            op.create_dir(path).await?;
        } else if let Some(id) = op.write(path, content).await?.version() {
            self.versions.insert((path.to_owned(), id.to_owned()));
            self.pending_objects.pop();
        }
        Ok(())
    }

    async fn cleanup(mut self, op: &Operator) -> Result<()> {
        let inventory = converge("fixture versions and delete markers", async || {
            for entry in op
                .list_with("/")
                .recursive(true)
                .versions(true)
                .deleted(true)
                .await?
            {
                let id = entry
                    .metadata()
                    .version()
                    .context("missing version in cleanup")?;
                if self
                    .versions
                    .insert((entry.path().to_owned(), id.to_owned()))
                {
                    let pending = if entry.metadata().is_deleted() {
                        &mut self.pending_markers
                    } else {
                        &mut self.pending_objects
                    };
                    if let Some(i) = pending.iter().position(|p| p == entry.path()) {
                        pending.swap_remove(i);
                    }
                }
            }
            Ok(self.pending_objects.is_empty() && self.pending_markers.is_empty())
        })
        .await;

        // Even an incomplete inventory can contain generations we must remove.
        let mut failures = Vec::new();
        if let Err(err) = inventory {
            failures.push(format!("{err:#}"));
        }
        for (path, version) in self.versions {
            if let Err(err) = op.delete_with(&path).version(&version).await {
                failures.push(format!("{path}: {err}"));
            }
        }
        ensure!(failures.is_empty(), "{}", failures.join("\n"));
        converge("empty fixture version inventory", async || {
            Ok(op
                .list_with("/")
                .recursive(true)
                .versions(true)
                .deleted(true)
                .await?
                .is_empty())
        })
        .await
    }
}

async fn listing(op: &Operator, prefix: &str, recursive: bool, expected: &[&str]) -> Result<()> {
    converge(prefix, async || {
        let entries = op.list_with(prefix).recursive(recursive).await?;
        check_entries(&entries, expected)
    })
    .await
}

fn check_entries(entries: &[Entry], expected: &[&str]) -> Result<bool> {
    let mut missing = expected.to_vec();
    for entry in entries {
        let path = entry.path();
        let index = missing
            .iter()
            .position(|p| *p == path)
            .with_context(|| format!("unexpected or duplicate path {path}"))?;
        missing.swap_remove(index);
        let mode = if path.ends_with('/') {
            EntryMode::DIR
        } else {
            EntryMode::FILE
        };
        ensure!(entry.metadata().mode() == mode, "wrong mode for {path}");
    }
    Ok(missing.is_empty())
}

async fn unicode_prefix(op: &Operator, fixture: &mut Fixture) -> Result<()> {
    let path = "测试编码文件/aaaaaa.jpg";
    fixture.put(op, path, "data").await?;
    listing(op, "测试编码文件/", false, &[path]).await
}

async fn directory_markers(op: &Operator, fixture: &mut Fixture) -> Result<()> {
    fixture.put(op, "empty/", "").await?;
    listing(op, "/", false, &["empty/"]).await?;
    ensure!(op.stat("empty/").await?.is_dir());
    for prefix in ["empty/", "empty"] {
        for recursive in [false, true] {
            listing(op, prefix, recursive, &["empty/"]).await?;
        }
    }
    fixture.put(op, ".hidden/", "").await?;
    listing(op, ".hidden/", false, &[".hidden/"]).await?;
    fixture.put(op, "empty/dir/", "").await?;
    fixture.put(op, "empty/dir/sub/", "").await?;
    fixture
        .put(op, "empty/dir/file", "test_list_nested_dir")
        .await?;
    listing(op, "empty/", false, &["empty/", "empty/dir/"]).await?;
    listing(
        op,
        "empty/dir/",
        false,
        &["empty/dir/", "empty/dir/sub/", "empty/dir/file"],
    )
    .await?;
    let meta = op.stat("empty/dir/file").await?;
    ensure!(meta.is_file() && meta.content_length() == 20);
    ensure!(op.stat("empty/dir/sub/").await?.is_dir());
    Ok(())
}

async fn paginated_listings(op: &Operator, fixture: &mut Fixture) -> Result<()> {
    let paths: Vec<_> = (0..11).map(|i| format!("pages/file-{i}")).collect();
    fixture.put(op, "pages/", "").await?;
    let mut expected = vec!["pages/"];
    for versions in [false, true] {
        for path in &paths {
            fixture
                .put(op, path, if versions { "2" } else { "1" })
                .await?;
            expected.push(path);
        }
        converge("paginated listing", async || {
            let entries = op.list_with("pages/").limit(5).versions(versions).await?;
            if versions {
                let mut ids = HashSet::new();
                for entry in &entries {
                    let id = entry.metadata().version().context("missing version")?;
                    ensure!(ids.insert((entry.path(), id)), "duplicate version");
                }
            }
            check_entries(&entries, &expected)
        })
        .await?;
    }
    Ok(())
}

async fn recursive_delete(op: &Operator, fixture: &mut Fixture) -> Result<()> {
    let paths = [
        "x/", "x/x/", "x/x/x/", "x/x/x/x/", "x/x/x/y", "x/x/y", "x/y", "x/yy",
    ];
    for path in paths {
        fixture.put(op, path, "data").await?;
    }
    for prefix in ["x/", "x"] {
        listing(op, prefix, true, &paths).await?;
    }
    fixture.pending_markers.extend(paths.map(str::to_owned));
    op.delete_with("x/").recursive(true).await?;
    for path in paths {
        if path.ends_with('/') {
            converge(path, async || Ok(!op.exists(path).await?)).await?;
        } else {
            ensure!(!op.exists(path).await?, "{path} should be removed");
        }
    }

    let children = ["a/b.txt", "a/c/d.txt"];
    for path in children.into_iter().chain(["ab/e.txt"]) {
        fixture.put(op, path, "recursive delete").await?;
    }
    listing(op, "a/", true, &children).await?;
    converge("created a/", async || Ok(op.exists("a/").await?)).await?;
    fixture.pending_markers.extend(children.map(str::to_owned));
    op.delete_with("a/").recursive(true).await?;
    converge("deleted a/", async || Ok(!op.exists("a/").await?)).await?;
    for path in children {
        ensure!(!op.exists(path).await?, "{path} should be removed");
    }
    ensure!(op.exists("ab/e.txt").await?, "sibling should remain");
    Ok(())
}
