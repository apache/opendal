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

use std::collections::HashMap;
use std::env;
use std::panic::AssertUnwindSafe;

use anyhow::{Result, ensure};
use futures_util::FutureExt;
use libtest_mimic::{Arguments, Completion, Trial};
use opendal_core::{Entry, EntryMode, Operator};
use opendal_service_etcd::{ETCD_SCHEME, Etcd};
use uuid::Uuid;

fn main() {
    let selected = env::var("OPENDAL_TEST").as_deref() == Ok(ETCD_SCHEME);
    let test = Trial::ignorable_test("test_etcd_recursive_list_without_simulation", move || {
        if !selected {
            return Ok(Completion::ignored_with("requires OPENDAL_TEST=etcd"));
        }
        test_etcd_recursive_list_without_simulation()?;
        Ok(Completion::Completed)
    })
    .with_ignored_flag(!selected);
    libtest_mimic::run(&Arguments::from_args(), vec![test]).exit();
}

/// Native etcd listings include descendants and stored directory markers.
#[tokio::main(flavor = "current_thread")]
async fn test_etcd_recursive_list_without_simulation() -> Result<()> {
    let config = env::vars()
        .filter_map(|(key, value)| {
            let key = key.strip_prefix("OPENDAL_ETCD_")?;
            (value != "__OPENDAL_TEST_UNSET__" && !value.is_empty())
                .then(|| (key.to_lowercase(), value))
        })
        .collect::<HashMap<_, _>>();
    ensure!(
        config.contains_key("endpoints"),
        "missing OPENDAL_ETCD_ENDPOINTS"
    );
    let op = Operator::from_iter::<Etcd>(config)?;
    let native = Operator::from_parts(op.base_context().clone(), op.base_service().clone());
    let prefix = format!("{}/", Uuid::new_v4());
    let empty_dir = format!("{prefix}empty/");
    let nested_file = format!("{prefix}implicit/file.txt");
    let result = AssertUnwindSafe(async {
        op.create_dir(&empty_dir).await?;
        op.write(&nested_file, "data").await?;

        let mut entries = native.list_with(&prefix).recursive(true).await?;
        entries.sort_unstable_by(|left, right| left.path().cmp(right.path()));
        assert_eq!(
            entries.iter().map(Entry::path).collect::<Vec<_>>(),
            [empty_dir.as_str(), nested_file.as_str()]
        );
        assert_eq!(entries[0].metadata().mode(), EntryMode::DIR);
        assert!(native.info().capability().list_with_recursive());
        Ok::<_, anyhow::Error>(())
    })
    .catch_unwind()
    .await;

    // Cleanup must not depend on the listing under test.
    let mut cleanup = Ok(());
    for path in [&nested_file, &empty_dir] {
        if let Err(err) = op.delete(path).await {
            eprintln!("Failed to delete {path}: {err}");
            cleanup = Err(err);
        }
    }
    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
    cleanup?;
    Ok(())
}
