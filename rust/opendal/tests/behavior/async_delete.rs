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

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use opendal::layers::CapabilityOverrideLayer;

use crate::*;

pub fn tests(op: &Operator, tests: &mut Vec<Trial>) {
    let cap = op.info().capability();

    if cap.stat() && cap.delete() && cap.write() {
        tests.extend(async_trials!(
            op,
            test_delete_file,
            test_delete_empty_dir,
            test_delete_with_special_chars,
            test_delete_not_existing,
            test_delete_stream,
            test_remove_one_file,
            test_delete_with_version,
            test_delete_with_version_keeps_newer_object,
            test_delete_with_not_existing_version,
            test_batch_delete,
            test_batch_delete_with_version,
            test_batch_delete_with_version_keeps_newer_objects
        ));
        if cap.delete_max_size().unwrap_or(1) > 1 {
            tests.extend(async_trials!(op, test_batch_delete_with_missing_path));
        }
        if cap.delete_with_recursive() {
            tests.extend(async_trials!(
                op,
                test_delete_with_recursive_basic,
                test_delete_recursive_path_boundaries
            ));
            if op.info().scheme() == "gcs"
                && cap.list_with_recursive()
                && cap.list_with_versions()
                && cap.read_with_version()
                && cap.delete_with_version()
                && std::env::var("OPENDAL_TEST_GCS_VERSION_HISTORY").as_deref() == Ok("true")
                && !std::env::vars_os()
                    .any(|(key, _)| key.eq_ignore_ascii_case("OPENDAL_GCS_ENDPOINT"))
            {
                tests.extend(async_trials!(
                    op,
                    test_delete_with_recursive_preserves_versions
                ));
            }
        }
        if cap.list_with_recursive() {
            tests.extend(async_trials!(
                op,
                test_delete_recursive_preserves_sibling_prefixes
            ));
            if op.info().hints().file_and_dir_coexist() {
                tests.extend(async_trials!(
                    op,
                    test_delete_recursive_with_existing_prefix_object
                ));
            }
        }
        if cap.delete_with_if_match() {
            tests.extend(async_trials!(
                op,
                test_delete_with_if_match_match,
                test_delete_with_if_match_mismatch,
                test_delete_with_if_match_missing,
                test_batch_delete_with_if_match
            ));
        }
        if cap.delete_with_if_none_match() {
            tests.extend(async_trials!(
                op,
                test_delete_with_if_none_match,
                test_batch_delete_with_if_none_match
            ));
        }
        if cap.delete_with_if_version_match() {
            tests.extend(async_trials!(op, test_delete_with_if_version_match));
        }
        if cap.delete_with_if_version_not_match() {
            tests.extend(async_trials!(op, test_delete_with_if_version_not_match));
        }
        if cap.delete_with_if_match() || cap.delete_with_if_version_match() {
            tests.extend(async_trials!(
                op,
                test_delete_if_not_changed,
                test_deleter_if_not_changed
            ));
        }
    }
}

/// Delete existing file should succeed.
pub async fn test_delete_file(op: Operator) -> Result<()> {
    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());

    op.write(&path, content).await.expect("write must succeed");

    op.delete(&path).await?;

    // Stat it again to check.
    assert!(!op.exists(&path).await?);

    Ok(())
}

/// Delete empty dir should succeed.
pub async fn test_delete_empty_dir(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }

    let path = TEST_FIXTURE.new_dir_path();

    op.create_dir(&path).await.expect("create must succeed");

    op.delete(&path).await?;

    Ok(())
}

/// Delete file with special chars should succeed.
pub async fn test_delete_with_special_chars(op: Operator) -> Result<()> {
    let path = format!("{} !@#$%^&()_+-=;',.txt", uuid::Uuid::new_v4());
    let (path, content, _) = TEST_FIXTURE.new_file_with_path(op.clone(), &path);

    op.write(&path, content).await.expect("write must succeed");

    op.delete(&path).await?;

    // Stat it again to check.
    assert!(!op.exists(&path).await?);

    Ok(())
}

/// Delete not existing file should also succeed.
pub async fn test_delete_not_existing(op: Operator) -> Result<()> {
    let path = uuid::Uuid::new_v4().to_string();

    op.delete(&path).await?;

    Ok(())
}

/// Remove one file
pub async fn test_remove_one_file(op: Operator) -> Result<()> {
    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());

    op.write(&path, content.clone())
        .await
        .expect("write must succeed");

    op.delete_iter(vec![path.clone()]).await?;

    // Stat it again to check.
    assert!(!op.exists(&path).await?);

    op.write(&format!("/{path}"), content)
        .await
        .expect("write must succeed");

    op.delete_iter(vec![path.clone()]).await?;

    // Stat it again to check.
    assert!(!op.exists(&path).await?);

    Ok(())
}

/// Delete via stream.
pub async fn test_delete_stream(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    // Gdrive think that this test is an abuse of their service and redirect us
    // to an infinite loop. Let's ignore this test for gdrive.
    #[cfg(feature = "services-gdrive")]
    if op.info().scheme() == services::GDRIVE_SCHEME {
        return Ok(());
    }

    let dir = uuid::Uuid::new_v4().to_string();
    op.create_dir(&format!("{dir}/"))
        .await
        .expect("create must succeed");

    let expected: Vec<_> = (0..100).collect();
    for path in expected.iter() {
        op.write(&format!("{dir}/{path}"), "delete_stream").await?;
    }

    let mut deleter = op.deleter().await?;
    deleter
        .delete_iter(expected.iter().map(|v| format!("{dir}/{v}")))
        .await?;
    deleter.close().await?;

    // Stat it again to check.
    for path in expected.iter() {
        assert!(
            !op.exists(&format!("{dir}/{path}")).await?,
            "{path} should be removed"
        )
    }

    Ok(())
}

/// Spec: paths-and-directories#delete_withpathrecursivetrue
pub async fn test_delete_recursive_path_boundaries(op: Operator) -> Result<()> {
    let coexist = op.info().hints().file_and_dir_coexist();
    let marker = op.info().capability().create_dir();
    for target in ["d", "d/"] {
        let base = uuid::Uuid::new_v4();
        let path = |name: &str| format!("{base}/{name}");
        let siblings = ["dd/a", "d0/a", "d_other", "d-foo"];
        let children = ["d/a", "d/sub/b"];
        if marker {
            TEST_FIXTURE.add_path(path("d/"));
            op.create_dir(&path("d/")).await?;
        }
        for name in children
            .into_iter()
            .chain(siblings)
            .chain(coexist.then_some("d"))
        {
            TEST_FIXTURE.add_path(path(name));
            op.write(&path(name), "contents").await?;
        }

        op.delete_with(&path(target)).recursive(true).await?;
        for name in children {
            assert!(!op.exists(&path(name)).await?, "{name} survived {target}");
        }
        if marker {
            assert!(!op.exists(&path("d/")).await?);
        }
        if coexist {
            assert_eq!(op.exists(&path("d")).await?, target == "d/");
        }
        for name in siblings {
            assert!(
                op.stat(&path(name)).await?.is_file(),
                "{name} lost after {target}"
            );
        }
    }

    let base = uuid::Uuid::new_v4();
    let sibling = format!("{base}-other");
    TEST_FIXTURE.add_path(sibling.clone());
    op.write(&sibling, "keep").await?;
    let target = base.to_string();
    op.delete_with(&target).recursive(true).await?;
    assert!(op.exists(&sibling).await?);
    for file in [target.clone(), format!("{target}/child")] {
        TEST_FIXTURE.add_path(file.clone());
        op.write(&file, "remove").await?;
        op.delete_with(&target).recursive(true).await?;
        assert!(!op.exists(&file).await?);
        assert!(op.exists(&sibling).await?);
    }
    Ok(())
}

/// Remove a directory and its descendants without deleting sibling prefixes.
pub async fn test_delete_recursive_preserves_sibling_prefixes(op: Operator) -> Result<()> {
    #[cfg(feature = "services-hf")]
    {
        if op.info().scheme() == services::HF_SCHEME {
            // Hugging Face does not provide a stable recursive delete contract
            // for repository trees under concurrent commits.
            return Ok(());
        }
    }

    let base = uuid::Uuid::new_v4();
    let directory = format!("{base}/a/");
    let descendants = [format!("{directory}b.txt"), format!("{directory}c/d.txt")];
    let sibling_file = format!("{base}/ab/e.txt");

    for path in descendants.iter().chain(std::iter::once(&sibling_file)) {
        TEST_FIXTURE.add_path(path.clone());
        op.write(path, "recursive delete").await?;
    }

    assert!(op.exists(&directory).await?, "{directory} should exist");
    op.delete_with(&directory).recursive(true).await?;

    // COS ListObjects is eventually consistent after deletes, so the removed
    // directory can stay visible to existence checks that list its prefix.
    // See apache/opendal#7502.
    let deadline = Instant::now() + Duration::from_secs(5);
    while op.exists(&directory).await? {
        assert!(Instant::now() < deadline, "{directory} should be removed");
        sleep(Duration::from_millis(250)).await;
    }
    for path in descendants {
        assert!(!op.exists(&path).await?, "{path} should be removed");
    }
    assert!(
        op.exists(&sibling_file).await?,
        "{sibling_file} should remain"
    );

    Ok(())
}

/// Recursively delete descendants when the prefix itself is also an object.
///
/// This test requires flat key storage where a path can be both a file
/// and a directory prefix simultaneously (e.g., S3). Services with real
/// directory semantics (e.g., git-based repos) cannot support this
/// because a path cannot be both a file and a directory.
pub async fn test_delete_recursive_with_existing_prefix_object(op: Operator) -> Result<()> {
    #[cfg(feature = "services-hf")]
    {
        if op.info().scheme() == services::HF_SCHEME {
            // Hugging Face does not provide a stable recursive delete contract
            // for repository trees under concurrent commits.
            return Ok(());
        }
    }

    let parent = uuid::Uuid::new_v4().to_string();
    let (content, _) = gen_bytes(op.info().capability());
    op.write(&parent, content)
        .await
        .expect("write must succeed");

    for child in ["a", "a/b", "a/c", "a/b/e"] {
        let path = format!("{parent}/{child}");
        let (content, _) = gen_bytes(op.info().capability());
        op.write(&path, content).await.expect("write must succeed");
    }

    op.delete_with(&parent).recursive(true).await?;

    let mut lister = op
        .lister_with(&format!("{parent}/"))
        .recursive(true)
        .await?;
    assert!(
        lister.try_next().await?.is_none(),
        "all objects should be removed"
    );

    Ok(())
}

pub async fn test_delete_with_version(op: Operator) -> Result<()> {
    let cap = op.info().capability();
    // This test verifies deleted versions through versioned stat.
    if !cap.delete_with_version() || !cap.stat_with_version() {
        return Ok(());
    }

    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());

    op.write(path.as_str(), content)
        .await
        .expect("write must success");
    let meta = op.stat(path.as_str()).await.expect("stat must success");
    let version = meta.version().expect("must have version");

    op.delete(path.as_str()).await.expect("delete must success");
    assert!(!op.exists(path.as_str()).await?);

    // After a simple delete, the data can still be accessed using its version.
    let meta = op
        .stat_with(path.as_str())
        .version(version)
        .await
        .expect("stat must success");
    assert_eq!(version, meta.version().expect("must have version"));

    // After deleting with the version, the data is removed permanently
    op.delete_with(path.as_str())
        .version(version)
        .await
        .expect("delete must success");
    let ret = op.stat_with(path.as_str()).version(version).await;
    assert!(ret.is_err());
    assert_eq!(ret.unwrap_err().kind(), ErrorKind::NotFound);

    Ok(())
}

pub async fn test_delete_with_version_keeps_newer_object(op: Operator) -> Result<()> {
    if !op.info().capability().delete_with_version() {
        return Ok(());
    }

    let (path, old_content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(path.as_str(), old_content)
        .await
        .expect("write must success");
    let old_version = op
        .stat(path.as_str())
        .await
        .expect("stat must success")
        .version()
        .expect("must have version")
        .to_string();

    let (new_content, _) = gen_bytes(op.info().capability());
    op.write(path.as_str(), new_content.clone())
        .await
        .expect("write must success");
    let new_version = op
        .stat(path.as_str())
        .await
        .expect("stat must success")
        .version()
        .expect("must have version")
        .to_string();
    assert_ne!(old_version, new_version);

    // Deleting an older version must not touch the current object.
    op.delete_with(path.as_str())
        .version(old_version.as_str())
        .await
        .expect("delete must success");
    let bs = op.read(path.as_str()).await.expect("read must success");
    assert_eq!(bs.to_bytes(), new_content);

    // Deleting the current version removes the object.
    op.delete_with(path.as_str())
        .version(new_version.as_str())
        .await
        .expect("delete must success");
    assert!(!op.exists(path.as_str()).await?);

    Ok(())
}

pub async fn test_delete_with_not_existing_version(op: Operator) -> Result<()> {
    if !op.info().capability().delete_with_version() {
        return Ok(());
    }

    // retrieve a valid version
    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(path.as_str(), content)
        .await
        .expect("write must success");
    let version = op
        .stat(path.as_str())
        .await
        .expect("stat must success")
        .version()
        .expect("must have stat")
        .to_string();

    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(path.as_str(), content)
        .await
        .expect("write must success");
    let ret = op
        .delete_with(path.as_str())
        .version(version.as_str())
        .await;
    assert!(ret.is_ok());

    Ok(())
}

pub async fn test_batch_delete_with_version_keeps_newer_objects(op: Operator) -> Result<()> {
    let mut cap = op.info().capability();
    if !cap.delete_with_version() {
        return Ok(());
    }
    if cap.delete_max_size().unwrap_or(1) <= 1 {
        return Ok(());
    }

    cap = cap.with_delete_max_size(Some(2));
    let op = op.layer(CapabilityOverrideLayer::new(move |_| cap));

    let mut files = Vec::new();
    let mut deletes = Vec::new();
    for _ in 0..2 {
        let (path, old_content, _) = TEST_FIXTURE.new_file(op.clone());
        op.write(path.as_str(), old_content)
            .await
            .expect("write must succeed");
        let old_version = op
            .stat(path.as_str())
            .await
            .expect("stat must succeed")
            .version()
            .expect("must have version")
            .to_string();

        let (new_content, _) = gen_bytes(op.info().capability());
        op.write(path.as_str(), new_content.clone())
            .await
            .expect("write must succeed");

        deletes.push((path.clone(), {
            let mut options = options::DeleteOptions::default();
            options.version = Some(old_version);
            options
        }));
        files.push((path, new_content));
    }

    // Deleting older versions in a batch must not touch the current objects.
    op.delete_iter(deletes)
        .await
        .expect("batch delete must succeed");

    for (path, new_content) in files {
        let bs = op.read(path.as_str()).await.expect("read must succeed");
        assert_eq!(bs.to_bytes(), new_content);
    }

    Ok(())
}

pub async fn test_delete_with_recursive_basic(op: Operator) -> Result<()> {
    #[cfg(feature = "services-hf")]
    {
        if op.info().scheme() == services::HF_SCHEME {
            // Hugging Face does not provide a stable recursive delete contract
            // for repository trees under concurrent commits.
            return Ok(());
        }
    }

    let base = format!("delete_recursive_{}/", uuid::Uuid::new_v4());

    let files = [
        format!("{base}file.txt"),
        format!("{base}dir1/file1.txt"),
        format!("{base}dir1/dir2/file2.txt"),
    ];

    for path in &files {
        op.write(path, "delete recursive").await?;
    }

    op.delete_with(&base).recursive(true).await?;

    let mut l = op.lister_with(&base).recursive(true).await?;
    assert!(
        l.try_next().await?.is_none(),
        "all entries should be removed"
    );

    for path in &files {
        assert!(!op.exists(path).await?, "{path} should be removed");
    }

    Ok(())
}

pub async fn test_delete_with_recursive_preserves_versions(op: Operator) -> Result<()> {
    let prefix = format!("delete_recursive_versions_{}/", uuid::Uuid::new_v4());
    let path = format!("{prefix}nested/file.txt");
    let older_bytes = "older version";
    let live_bytes = "version live before recursive delete";
    let checks = async {
        let older_metadata = op.write(&path, older_bytes).await?;
        let older = older_metadata
            .version()
            .context("the older upload must return its generation")?;
        let live_metadata = op.write(&path, live_bytes).await?;
        let live = live_metadata
            .version()
            .context("the live upload must return its generation")?;
        ensure!(older != live, "uploads must have distinct generations");
        ensure!(
            op.stat(&path).await?.version() == Some(live),
            "the second upload must be live before deletion"
        );
        let older_before = op
            .read_with(&path)
            .version(older)
            .await
            .context("the GCS fixture must retain older generations after overwrite")?;
        ensure!(older_before.to_bytes() == older_bytes, "older bytes differ");

        op.delete_with(&prefix).recursive(true).await?;
        ensure!(
            op.list_with(&prefix).recursive(true).await?.is_empty(),
            "ordinary listing must be empty after recursive deletion"
        );
        ensure!(!op.exists(&path).await?, "the live path must be absent");
        for (version, expected) in [(older, older_bytes), (live, live_bytes)] {
            let body = op
                .read_with(&path)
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
    .await;

    let cleanup = cleanup_recursive_delete_versions(&op, &prefix, &path).await;
    match (checks, cleanup) {
        (Err(check), Err(cleanup)) => {
            anyhow::bail!(
                "recursive delete check failed: {check:#}\nfixture cleanup failed: {cleanup:#}"
            )
        }
        (checks, cleanup) => checks.and(cleanup),
    }
}

async fn cleanup_recursive_delete_versions(op: &Operator, prefix: &str, path: &str) -> Result<()> {
    // A failed write or a retried request can leave generations that the writer
    // did not return. Validate the full owned inventory before deleting any.
    let entries = op.list_with(prefix).recursive(true).versions(true).await?;
    let mut versions = Vec::with_capacity(entries.len());
    for entry in &entries {
        ensure!(
            entry.path() == path,
            "unexpected path in fixture version inventory"
        );
        let version = entry
            .metadata()
            .version()
            .context("fixture entry has no generation")?;
        versions.push(version);
    }

    let mut failures = Vec::new();
    for version in versions {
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

/// A missing path must not prevent deletion of another file in the same batch.
pub async fn test_batch_delete_with_missing_path(op: Operator) -> Result<()> {
    let existing = TEST_FIXTURE.new_file_path();
    let missing = TEST_FIXTURE.new_file_path();
    op.write(&existing, "batch delete").await?;
    assert!(op.exists(&existing).await?, "{existing} should exist");
    assert!(!op.exists(&missing).await?, "{missing} should be absent");

    op.delete_iter([existing.as_str(), missing.as_str()])
        .await?;

    assert!(!op.exists(&existing).await?, "{existing} should be removed");
    assert!(
        !op.exists(&missing).await?,
        "{missing} should remain absent"
    );
    Ok(())
}

pub async fn test_batch_delete(op: Operator) -> Result<()> {
    let mut cap = op.info().capability();
    if cap.delete_max_size().unwrap_or(1) <= 1 {
        return Ok(());
    }

    cap = cap.with_delete_max_size(Some(2));
    let op = op.layer(CapabilityOverrideLayer::new(move |_| cap));

    let mut files = Vec::new();
    for _ in 0..5 {
        let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
        op.write(path.as_str(), content)
            .await
            .expect("write must succeed");
        files.push(path);
    }

    op.delete_iter(files.clone())
        .await
        .expect("batch delete must succeed");

    for path in files {
        let stat = op.stat(path.as_str()).await;
        assert!(stat.is_err());
        assert_eq!(stat.unwrap_err().kind(), ErrorKind::NotFound);
    }

    Ok(())
}

pub async fn test_batch_delete_with_version(op: Operator) -> Result<()> {
    let mut cap = op.info().capability();
    if !cap.delete_with_version() {
        return Ok(());
    }
    if cap.delete_max_size().unwrap_or(1) <= 1 {
        return Ok(());
    }

    cap = cap.with_delete_max_size(Some(2));
    let op = op.layer(CapabilityOverrideLayer::new(move |_| cap));

    let mut files = Vec::new();
    for _ in 0..5 {
        let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
        op.write(path.as_str(), content)
            .await
            .expect("write must succeed");
        let meta = op.stat(path.as_str()).await.expect("stat must succeed");
        let version = meta.version().expect("must have version");
        let mut op_args = options::DeleteOptions::default();
        op_args.version = Some(version.to_owned());
        files.push((path, op_args));
    }

    op.delete_iter(files.clone())
        .await
        .expect("batch delete must succeed");

    for (path, args) in files {
        assert!(!op.exists(path.as_str()).await?);
        if !cap.stat_with_version() {
            continue;
        }
        let stat = op
            .stat_with(path.as_str())
            .version(args.version.as_deref().unwrap())
            .await;
        assert!(stat.is_err());
        assert_eq!(stat.unwrap_err().kind(), ErrorKind::NotFound);
    }

    Ok(())
}

/// Delete with a matching `If-Match` ETag should succeed and remove the object.
pub async fn test_delete_with_if_match_match(op: Operator) -> Result<()> {
    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(&path, content).await.expect("write must succeed");

    let meta = op.stat(&path).await.expect("stat must succeed");
    let etag = meta.etag().expect("etag must be present");

    op.delete_with(&path).if_match(etag).await?;

    assert!(!op.exists(&path).await?);

    Ok(())
}

/// Delete with a stale `If-Match` ETag should fail with
/// [`ErrorKind::ConditionNotMatch`] and leave the replacement intact.
pub async fn test_delete_with_if_match_mismatch(op: Operator) -> Result<()> {
    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(&path, content).await.expect("write must succeed");

    let stale_etag = op
        .stat(&path)
        .await
        .expect("stat must succeed")
        .etag()
        .expect("etag must be present")
        .to_string();
    let replacement = "replacement generation";
    op.write(&path, replacement)
        .await
        .expect("replacement write must succeed");

    let err = op
        .delete_with(&path)
        .if_match(&stale_etag)
        .await
        .expect_err("stale ETag must not delete the replacement");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(op.read(&path).await?.to_bytes(), replacement.as_bytes());

    op.delete(&path).await?;

    Ok(())
}

/// Batch delete should apply each entry's `If-Match` condition independently.
pub async fn test_batch_delete_with_if_match(op: Operator) -> Result<()> {
    let mut cap = op.info().capability();
    if cap.delete_max_size().unwrap_or(1) <= 1 {
        return Ok(());
    }

    cap = cap.with_delete_max_size(Some(2));
    let op = op.layer(CapabilityOverrideLayer::new(move |_| cap));

    let (matching_path, matching_content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(&matching_path, matching_content)
        .await
        .expect("write must succeed");
    let matching_etag = op
        .stat(&matching_path)
        .await
        .expect("stat must succeed")
        .etag()
        .expect("etag must be present")
        .to_string();

    let (stale_path, stale_content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(&stale_path, stale_content)
        .await
        .expect("write must succeed");
    let stale_etag = op
        .stat(&stale_path)
        .await
        .expect("stat must succeed")
        .etag()
        .expect("etag must be present")
        .to_string();
    let replacement = "replacement generation";
    op.write(&stale_path, replacement)
        .await
        .expect("replacement write must succeed");

    let err = op
        .delete_iter([
            (matching_path.clone(), {
                let mut options = options::DeleteOptions::default();
                options.if_match = Some(matching_etag.clone());
                options
            }),
            (stale_path.clone(), {
                let mut options = options::DeleteOptions::default();
                options.if_match = Some(stale_etag.clone());
                options
            }),
        ])
        .await
        .expect_err("batch delete must report the stale ETag");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert!(!op.exists(&matching_path).await?);
    assert_eq!(
        op.read(&stale_path).await?.to_bytes(),
        replacement.as_bytes()
    );

    op.delete(&stale_path).await?;

    Ok(())
}

/// A matching delete condition requires a live target.
pub async fn test_delete_with_if_match_missing(op: Operator) -> Result<()> {
    let path = TEST_FIXTURE.new_file_path();
    let err = op
        .delete_with(&path)
        .if_match("\"missing-etag\"")
        .await
        .expect_err("missing target must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    Ok(())
}

/// Delete with `If-None-Match` should reject equality and accept inequality or absence.
pub async fn test_delete_with_if_none_match(op: Operator) -> Result<()> {
    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(&path, content).await?;
    let etag = op
        .stat(&path)
        .await?
        .etag()
        .expect("etag must exist")
        .to_string();

    let err = op
        .delete_with(&path)
        .if_none_match(&etag)
        .await
        .expect_err("equal ETag non-match must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert!(op.exists(&path).await?);

    op.delete_with(&path)
        .if_none_match("\"different-etag\"")
        .await?;
    op.delete_with(&path).if_none_match(&etag).await?;

    Ok(())
}

/// Batch delete should preserve a successful non-match condition on a missing target.
pub async fn test_batch_delete_with_if_none_match(op: Operator) -> Result<()> {
    let mut cap = op.info().capability();
    if cap.delete_max_size().unwrap_or(1) <= 1 {
        return Ok(());
    }

    cap = cap.with_delete_max_size(Some(2));
    let op = op.layer(CapabilityOverrideLayer::new(move |_| cap));

    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(&path, content).await?;
    let missing_path = TEST_FIXTURE.new_file_path();

    op.delete_iter([
        (path.clone(), {
            let mut options = options::DeleteOptions::default();
            options.if_none_match = Some("\"different-etag\"".to_owned());
            options
        }),
        (missing_path, {
            let mut options = options::DeleteOptions::default();
            options.if_none_match = Some("\"different-etag\"".to_owned());
            options
        }),
    ])
    .await?;
    assert!(!op.exists(&path).await?);

    Ok(())
}

/// Version match should require equality with the current live target version.
pub async fn test_delete_with_if_version_match(op: Operator) -> Result<()> {
    let cap = op.info().capability();
    let path = TEST_FIXTURE.new_file_path();
    let (first, _) = gen_bytes(cap);
    let (second, _) = gen_bytes(cap);
    assert_ne!(first, second);

    op.write(&path, first).await?;
    let stale = op
        .stat(&path)
        .await?
        .version()
        .expect("version must exist")
        .to_string();
    op.write(&path, second.clone()).await?;
    let current = op
        .stat(&path)
        .await?
        .version()
        .expect("version must exist")
        .to_string();

    let err = op
        .delete_with(&path)
        .if_version_match(&stale)
        .await
        .expect_err("stale version match must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    op.delete_with(&path).if_version_match(&current).await?;

    let err = op
        .delete_with(&path)
        .if_version_match(&current)
        .await
        .expect_err("version match requires a live target");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// Version non-match should accept a different or missing live target version.
pub async fn test_delete_with_if_version_not_match(op: Operator) -> Result<()> {
    let cap = op.info().capability();
    let path = TEST_FIXTURE.new_file_path();
    let (first, _) = gen_bytes(cap);
    let (second, _) = gen_bytes(cap);
    assert_ne!(first, second);

    op.write(&path, first).await?;
    let stale = op
        .stat(&path)
        .await?
        .version()
        .expect("version must exist")
        .to_string();
    op.write(&path, second).await?;
    let current = op
        .stat(&path)
        .await?
        .version()
        .expect("version must exist")
        .to_string();

    let err = op
        .delete_with(&path)
        .if_version_not_match(&current)
        .await
        .expect_err("equal version non-match must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert!(op.exists(&path).await?);

    op.delete_with(&path).if_version_not_match(&stale).await?;
    op.delete_with(&path).if_version_not_match(&current).await?;

    Ok(())
}

/// `if_not_changed` should reject stale metadata and accept the current state.
pub async fn test_delete_if_not_changed(op: Operator) -> Result<()> {
    let cap = op.info().capability();
    let path = TEST_FIXTURE.new_file_path();
    let (first, _) = gen_bytes(cap);
    let (second, _) = gen_bytes(cap);
    assert_ne!(first, second);

    op.write(&path, first).await?;
    let stale = op.stat(&path).await?;
    op.write(&path, second).await?;

    let err = op
        .delete_with(&path)
        .if_not_changed(&stale)
        .await
        .expect_err("stale metadata must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    let current = op.stat(&path).await?;
    op.delete_with(&path).if_not_changed(&current).await?;

    let err = op
        .delete_with(&path)
        .if_not_changed(&current)
        .await
        .expect_err("unchanged metadata requires a live target");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// `Deleter` should lower `if_not_changed` before passing a delete to the raw queue.
pub async fn test_deleter_if_not_changed(op: Operator) -> Result<()> {
    let (path, content, _) = TEST_FIXTURE.new_file(op.clone());
    op.write(&path, content).await?;
    let expected = op.stat(&path).await?;

    let mut deleter = op.deleter().await?;
    deleter
        .delete((path.clone(), {
            let mut options = options::DeleteOptions::default();
            options.if_not_changed = Some(expected);
            options
        }))
        .await?;
    deleter.close().await?;
    assert!(!op.exists(&path).await?);

    Ok(())
}
