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

use opendal_core::{ErrorKind, Operator};
use opendal_service_fs::Fs;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn conditional_rename_preserves_existing_filesystem_entries() {
    let root = tempfile::tempdir().unwrap();
    let op = Operator::new(Fs::default().root(root.path().to_str().unwrap())).unwrap();
    assert!(op.info().capability().rename_with_if_not_exists());

    std::fs::write(root.path().join("source"), b"source content").unwrap();
    std::fs::write(root.path().join("existing_file"), b"existing file").unwrap();
    std::fs::create_dir(root.path().join("empty_dir")).unwrap();
    std::fs::create_dir(root.path().join("non_empty_dir")).unwrap();
    std::fs::write(root.path().join("non_empty_dir/child"), b"child content").unwrap();
    std::fs::write(root.path().join("link_target"), b"link target").unwrap();
    std::os::unix::fs::symlink("link_target", root.path().join("valid_symlink")).unwrap();
    std::os::unix::fs::symlink("missing_target", root.path().join("dangling_symlink")).unwrap();
    std::fs::hard_link(root.path().join("source"), root.path().join("hardlink")).unwrap();

    for target in [
        "existing_file",
        "empty_dir",
        "non_empty_dir",
        "valid_symlink",
        "dangling_symlink",
        "hardlink",
    ] {
        let err = op
            .rename_with("source", target)
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(
            err.kind(),
            ErrorKind::ConditionNotMatch,
            "{target}: {err:?}"
        );
        assert!(!err.is_temporary(), "{target}: {err:?}");
        assert_eq!(
            std::fs::read(root.path().join("source")).unwrap(),
            b"source content",
            "{target} must preserve source"
        );
    }

    assert_eq!(
        std::fs::read(root.path().join("existing_file")).unwrap(),
        b"existing file"
    );
    assert!(root.path().join("empty_dir").is_dir());
    assert_eq!(
        std::fs::read(root.path().join("non_empty_dir/child")).unwrap(),
        b"child content"
    );
    assert!(
        std::fs::symlink_metadata(root.path().join("valid_symlink"))
            .unwrap()
            .is_symlink()
    );
    assert_eq!(
        std::fs::read(root.path().join("link_target")).unwrap(),
        b"link target"
    );
    assert!(
        std::fs::symlink_metadata(root.path().join("dangling_symlink"))
            .unwrap()
            .is_symlink()
    );
    assert_eq!(
        std::fs::read(root.path().join("hardlink")).unwrap(),
        b"source content"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test]
async fn conditional_rename_missing_source_does_not_create_destination_parent() {
    let root = tempfile::tempdir().unwrap();
    let op = Operator::new(Fs::default().root(root.path().to_str().unwrap())).unwrap();

    let err = op
        .rename_with("missing", "ghost/dir/dst")
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound, "{err:?}");
    assert!(!err.is_temporary(), "{err:?}");
    assert!(!root.path().join("ghost").exists());
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_rename_concurrent_race_has_single_winner() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const RACERS: usize = 8;
    const ROUNDS: usize = 8;

    let root = tempfile::tempdir().unwrap();
    let op = Operator::new(Fs::default().root(root.path().to_str().unwrap())).unwrap();

    for round in 0..ROUNDS {
        let target = format!("round-{round}/target");
        let sources: Vec<(String, Vec<u8>)> = (0..RACERS)
            .map(|i| {
                (
                    format!("round-{round}/src-{i}"),
                    format!("payload-{round}-{i}").into_bytes(),
                )
            })
            .collect();

        for (src, payload) in &sources {
            op.write(src, payload.clone()).await.unwrap();
        }

        let ready = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::with_capacity(RACERS);
        for (src, _) in &sources {
            let op = op.clone();
            let ready = ready.clone();
            let src = src.clone();
            let target = target.clone();
            handles.push(tokio::spawn(async move {
                ready.fetch_add(1, Ordering::AcqRel);
                while ready.load(Ordering::Acquire) < RACERS {
                    tokio::task::yield_now().await;
                }
                op.rename_with(&src, &target).if_not_exists(true).await
            }));
        }

        let mut winners = Vec::new();
        let mut losers = Vec::new();
        for (i, handle) in handles.into_iter().enumerate() {
            match handle.await.unwrap() {
                Ok(()) => winners.push(i),
                Err(err) => {
                    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch, "{err:?}");
                    assert!(!err.is_temporary(), "{err:?}");
                    losers.push(i);
                }
            }
        }

        assert_eq!(winners.len(), 1, "expected exactly one winner: {winners:?}");
        assert_eq!(losers.len(), RACERS - 1);

        let winner = winners[0];
        assert!(!op.exists(&sources[winner].0).await.unwrap());
        assert_eq!(op.read(&target).await.unwrap().to_vec(), sources[winner].1);
        for loser in losers {
            assert_eq!(
                op.read(&sources[loser].0).await.unwrap().to_vec(),
                sources[loser].1
            );
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
#[tokio::test]
async fn conditional_rename_is_unsupported_on_other_platforms() {
    let root = tempfile::tempdir().unwrap();
    let op = Operator::new(Fs::default().root(root.path().to_str().unwrap())).unwrap();
    assert!(!op.info().capability().rename_with_if_not_exists());

    op.write("source", "data").await.unwrap();
    let err = op
        .rename_with("source", "target")
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported, "{err:?}");
    assert_eq!(op.read("source").await.unwrap().to_bytes(), "data");
    assert!(!op.exists("target").await.unwrap());
}
