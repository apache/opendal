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
use std::time::Duration;

use libtest_mimic::{Arguments, Completion, Trial};
use opendal_core::{Configurator, EntryMode, ErrorKind, Operator, Result};
use opendal_service_redis::{REDIS_SCHEME, RedisConfig};
use tokio::runtime::Runtime;
use uuid::Uuid;

fn live(
    name: &'static str,
    case: impl FnOnce(RedisConfig, Runtime) -> Result<Completion> + Send + 'static,
) -> Trial {
    let selected = env::var("OPENDAL_TEST").as_deref() == Ok(REDIS_SCHEME);
    Trial::ignorable_test(name, move || {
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
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        Ok(case(config, runtime)?)
    })
    .with_ignored_flag(!selected)
}

fn main() {
    let list = live("test_redis_list_literal_prefix", |config, runtime| {
        let cluster = config.cluster_endpoints.is_some();
        let op = Operator::new(config.into_builder())?;
        if cluster && !op.info().capability().list() {
            return Ok(Completion::ignored_with(
                "Redis Cluster does not support listing",
            ));
        }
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
    });
    let tests = vec![
        list,
        write_test("test_redis_write_if_not_exists", None, conditional_create),
        write_test(
            "test_redis_write_if_not_exists_default_ttl",
            Some(Duration::from_secs(3)),
            conditional_expiration,
        ),
        write_test(
            "test_redis_write_if_not_exists_race",
            None,
            concurrent_create,
        ),
    ];
    libtest_mimic::run(&Arguments::from_args(), tests).exit();
}

fn write_test(
    name: &'static str,
    default_ttl: Option<Duration>,
    case: impl AsyncFnOnce(&Operator) -> Result<()> + Send + 'static,
) -> Trial {
    live(name, move |mut config, runtime| {
        let cluster = config.cluster_endpoints.is_some();
        config.default_ttl = default_ttl;
        let op = Operator::new(config.into_builder())?;
        if cluster && !op.info().capability().write_with_if_not_exists() {
            return Ok(Completion::ignored_with(
                "Redis conditional writes require a standalone connection",
            ));
        }
        let result = catch_unwind(AssertUnwindSafe(|| runtime.block_on(case(&op))));
        let cleanup = runtime.block_on(op.delete("key"));
        result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
        cleanup?;
        Ok(Completion::Completed)
    })
}

async fn conditional_create(op: &Operator) -> Result<()> {
    let mut writer = op.writer_with("key").if_not_exists(true).await?;
    writer.write("buffered").await?;
    op.write_with("key", "original").if_not_exists(true).await?;

    let err = writer.close().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert!(!err.is_temporary());
    let err = op
        .write_with("key", "replacement")
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert!(!err.is_temporary());
    assert_eq!(op.read("key").await?.to_vec(), b"original");
    Ok(())
}

async fn conditional_expiration(op: &Operator) -> Result<()> {
    op.write_with("key", "").if_not_exists(true).await?;
    assert!(op.read("key").await?.is_empty());
    let err = op
        .write_with("key", "replacement")
        .if_not_exists(true)
        .expires(Duration::from_secs(60))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert!(!err.is_temporary());
    assert!(op.read("key").await?.is_empty());

    tokio::time::timeout(Duration::from_secs(10), async {
        while op.exists("key").await? {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    })
    .await
    .expect("the rejected write must preserve the original expiration")
}

async fn concurrent_create(op: &Operator) -> Result<()> {
    let write = async |value: &'static str| op.write_with("key", value).if_not_exists(true).await;
    let (a, b, c) = tokio::join!(write("a"), write("b"), write("c"));
    let mut winners = 0;
    for (value, result) in [("a", a), ("b", b), ("c", c)] {
        match result {
            Ok(_) => {
                winners += 1;
                assert_eq!(op.read("key").await?.to_vec(), value.as_bytes());
            }
            Err(err) => {
                assert_eq!(err.kind(), ErrorKind::ConditionNotMatch, "{err:?}");
                assert!(!err.is_temporary(), "{err:?}");
            }
        }
    }
    assert_eq!(winners, 1);
    Ok(())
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
