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
use std::panic::{AssertUnwindSafe, catch_unwind};

use libtest_mimic::{Arguments, Completion, Trial};
use opendal_core::{Configurator, EntryMode, Operator, Result};
use opendal_service_redis::{REDIS_SCHEME, RedisConfig};
use uuid::Uuid;

fn main() {
    let selected = env::var("OPENDAL_TEST").as_deref() == Ok(REDIS_SCHEME);
    let test = Trial::ignorable_test("test_redis_list_literal_prefix", move || {
        if !selected {
            return Ok(Completion::ignored_with("requires OPENDAL_TEST=redis"));
        }
        let mut config = RedisConfig::from_iter(env::vars().filter_map(|(key, value)| {
            let key = key.strip_prefix("OPENDAL_REDIS_")?;
            (!value.is_empty() && value != "__OPENDAL_TEST_UNSET__")
                .then(|| (key.to_owned(), value))
        }))?;
        if config.endpoint.is_some() == config.cluster_endpoints.is_some() {
            return Err(
                "set exactly one of OPENDAL_REDIS_ENDPOINT or OPENDAL_REDIS_CLUSTER_ENDPOINTS"
                    .into(),
            );
        }
        let root = config.root.take().unwrap_or_default();
        config.root = Some(format!("{root}/redis-live-{}/", Uuid::new_v4()));
        // Standalone runs lack a provider, while workspace builds can enable several.
        #[cfg(feature = "rustls")]
        let _ = rustls::crypto::ring::default_provider().install_default();
        opendal_executor_tokio::install_default();
        let cluster = config.cluster_endpoints.is_some();
        let op = Operator::new(config.into_builder())?;
        if cluster && !op.info().capability().list() {
            return Ok(Completion::ignored_with(
                "Redis Cluster does not support listing",
            ));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let prefix = "literal[*]?\\/";
        let keys = [
            (format!("{prefix}a.jpg"), "data"),
            (format!("{prefix}empty"), ""),
            (format!("{prefix}nested/猫.jpg"), "data"),
            (format!("{prefix}nested/other.jpg"), "data"),
            ("literal-other/a.jpg".to_owned(), "data"),
        ];
        let result = catch_unwind(AssertUnwindSafe(|| {
            runtime.block_on(async {
                for (path, value) in &keys {
                    op.write(path, *value).await?;
                }
                check_listing(&op, prefix).await
            })
        }));
        // Delete known keys directly even when listing fails.
        let mut cleanup = Ok(());
        for (path, _) in keys {
            if let Err(err) = runtime.block_on(op.delete(&path)) {
                eprintln!("Redis cleanup failed for {}{path}: {err}", op.info().root());
                cleanup = Err(err);
            }
        }
        result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
        cleanup?;
        Ok(Completion::Completed)
    })
    .with_ignored_flag(!selected);
    libtest_mimic::run(&Arguments::from_args(), vec![test]).exit();
}

async fn check_listing(op: &Operator, prefix: &str) -> Result<()> {
    let entries = op.list_with(prefix).limit(1).await?;
    let mut actual: Vec<_> = entries
        .iter()
        .map(|entry| {
            (
                entry.path().strip_prefix(prefix).unwrap(),
                entry.metadata().mode(),
                entry.metadata().content_length(),
            )
        })
        .collect();
    actual.sort_unstable_by_key(|entry| entry.0);
    assert_eq!(
        actual,
        [
            ("a.jpg", EntryMode::FILE, 4),
            ("empty", EntryMode::FILE, 0),
            ("nested/", EntryMode::DIR, 0),
        ]
    );

    let entries = op.list_with(prefix).limit(1).glob("**/?.jpg").await?;
    let mut actual: Vec<_> = entries
        .iter()
        .map(|entry| entry.path().strip_prefix(prefix).unwrap())
        .collect();
    actual.sort_unstable();
    assert_eq!(actual, ["a.jpg", "nested/猫.jpg"]);

    Ok(())
}
