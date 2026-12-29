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
use std::time::Duration;

use anyhow::Result;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use log::debug;

use crate::*;

pub fn tests(op: &Operator, tests: &mut Vec<Trial>) {
    let cap = op.info().capability();

    if cap.read() && cap.write() && cap.list() {
        tests.extend(async_trials!(
            op,
            test_check,
            test_list_dir,
            test_list_prefix,
            test_list_rich_dir,
            test_list_empty_dir,
            test_list_empty_hidden_dir,
            test_list_non_exist_dir,
            test_list_sub_dir,
            test_list_nested_dir,
            test_list_dir_with_file_path,
            test_list_with_start_after,
            test_list_non_exist_dir_with_recursive,
            test_list_dir_with_recursive,
            test_list_dir_with_recursive_no_trailing_slash,
            test_list_file_with_recursive,
            test_list_root_with_recursive,
            test_delete_recursive_removes_nested_files,
            test_list_files_with_versions,
            test_list_with_versions_and_limit,
            test_list_with_versions_and_start_after,
            test_list_files_with_deleted
        ))
    }

    if cap.write() && cap.list() && cap.delete() {
        tests.extend(async_trials!(op, test_list_non_ascii_prefix));
        if cap.list_with_resume_token() {
            tests.extend(async_trials!(op, test_list_with_resume_token));
            if cap.list_with_versions() && cap.delete_with_version() {
                tests.extend(async_trials!(op, test_list_with_resume_token_versions));
            }
        }
    }

    if cap.write() && cap.list_with_glob() && matches!(op.info().scheme(), "memory" | "fs") {
        tests.extend(async_trials!(op, test_list_with_glob));
    }

    if cap.write()
        && cap.delete()
        && cap.list_with_glob()
        && cap.list_with_recursive()
        && cap.list_with_start_after()
    {
        tests.extend(async_trials!(op, test_list_with_glob_at_any_page_size));
    }

    if cap.write() && cap.list() && op.info().scheme() == "redis" {
        tests.extend(async_trials!(op, test_redis_list_literal_prefix));
    }

    if op.info().scheme() == "etcd" {
        tests.extend(async_trials!(
            op,
            test_etcd_recursive_list_without_simulation
        ));
    }

    if cap.read() && !cap.write() && cap.list() {
        tests.extend(async_trials!(op, test_list_only))
    }
}

fn skip_cos_create_dir_list_check(_op: &Operator) -> bool {
    #[cfg(feature = "services-cos")]
    if _op.info().scheme() == services::COS_SCHEME {
        // COS ListObjects is eventually consistent after PUT. See apache/opendal#7502.
        return true;
    }

    false
}

/// Check should be OK.
pub async fn test_check(op: Operator) -> Result<()> {
    op.check().await.expect("operator check is ok");

    Ok(())
}

/// List dir should return newly created file.
pub async fn test_list_dir(op: Operator) -> Result<()> {
    let parent = uuid::Uuid::new_v4().to_string();
    let path = format!("{parent}/{}", uuid::Uuid::new_v4());
    debug!("Generate a random file: {}", path);
    let (content, size) = gen_bytes(op.info().capability());

    op.write(&path, content).await.expect("write must succeed");

    let mut obs = op.lister(&format!("{parent}/")).await?;
    let mut found = false;
    while let Some(de) = obs.try_next().await? {
        if de.path() == path {
            let meta = de.metadata();
            assert_eq!(meta.mode(), EntryMode::FILE);
            assert_eq!(meta.content_length(), size as u64);

            found = true
        }
    }
    assert!(found, "file should be found in list");

    op.delete(&path).await.expect("delete must succeed");
    Ok(())
}

/// List prefix should return newly created file.
pub async fn test_list_prefix(op: Operator) -> Result<()> {
    let path = uuid::Uuid::new_v4().to_string();
    debug!("Generate a random file: {}", path);
    let (content, _) = gen_bytes(op.info().capability());

    op.write(&path, content).await.expect("write must succeed");

    let obs = op.list(&path).await?;
    assert_eq!(obs.len(), 1);
    assert_eq!(obs[0].path(), path);
    assert_eq!(obs[0].metadata().mode(), EntryMode::FILE);

    op.delete(&path).await.expect("delete must succeed");
    Ok(())
}

pub async fn test_list_with_resume_token(op: Operator) -> Result<()> {
    let prefix = format!("{}/part-", uuid::Uuid::new_v4());
    let paths = ["a", "b", "c"].map(|key| format!("{prefix}{key}"));
    for path in &paths {
        op.write(path, "data").await?;
    }

    let mut stream = op.lister_with(&prefix).limit(2).await?;
    let mut actual = Vec::new();
    // Reopen before the first entry, within a page, at its boundary and
    // after the last entry but before the caller has observed EOF.
    for _ in 0..=paths.len() {
        let saved = stream.resume_token()?.expect("checkpoint before EOF");
        drop(stream);
        stream = op
            .lister_with(&prefix)
            .limit(2)
            .resume_token(saved.clone())
            .await?;
        assert!(stream.resume_token()?.as_ref() == Some(&saved));
        match stream.try_next().await? {
            Some(entry) => actual.push(entry.path().to_owned()),
            None => break,
        }
    }
    assert!(stream.resume_token()?.is_none());
    assert!(stream.try_next().await?.is_none());
    actual.sort();
    assert_eq!(actual, paths);
    for path in paths {
        op.delete(&path).await?;
    }
    Ok(())
}

pub async fn test_list_with_resume_token_versions(op: Operator) -> Result<()> {
    let path = format!("{}/é:key", uuid::Uuid::new_v4());
    for value in ["a", "b", "c"] {
        op.write(&path, value).await?;
    }
    let mut stream = op.lister_with(&path).versions(true).limit(1).await?;
    let first = stream.try_next().await?.expect("first version");
    let saved = stream.resume_token()?.expect("checkpoint between versions");
    drop(stream);
    let rest = op
        .list_with(&path)
        .versions(true)
        .limit(1)
        .resume_token(saved)
        .await?;
    let mut versions = std::collections::HashSet::new();
    for entry in std::iter::once(first).chain(rest) {
        assert_eq!(entry.path(), path);
        assert!(versions.insert(entry.metadata().version().expect("version id").to_owned()));
    }
    assert_eq!(versions.len(), 3);
    for version in versions {
        op.delete_with(&path).version(&version).await?;
    }
    Ok(())
}

/// List entries under a directory whose prefix contains non-ASCII characters.
pub async fn test_list_non_ascii_prefix(op: Operator) -> Result<()> {
    let prefix = format!("测试编码文件-{}/", uuid::Uuid::new_v4());
    let path = format!("{prefix}aaaaaa.jpg");
    let listing = async {
        op.write(&path, "data").await?;

        // COS ListObjects can temporarily omit a newly written key. See apache/opendal#7502.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let mut entries = op.list(&prefix).await?;
            entries.retain(|entry| entry.path() != prefix);
            if !entries.is_empty() || tokio::time::Instant::now() >= deadline {
                return Ok::<_, opendal::Error>(entries);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    .await;

    let delete_file = op.delete(&path).await;
    let delete_dir = op.delete(&prefix).await;

    let entries = listing?;
    delete_file?;
    delete_dir?;
    assert_eq!(entries.len(), 1, "expected one file under {prefix:?}");
    assert_eq!(entries[0].path(), path);
    assert_eq!(entries[0].metadata().mode(), EntryMode::FILE);
    Ok(())
}

/// Glob filters a streamed directory tree and preserves the service cursor.
pub async fn test_list_with_glob(op: Operator) -> Result<()> {
    let root = format!("{}/", uuid::Uuid::new_v4());
    let names = ["a.jpg", "b.png", "nested/c.jpg", "nested/猫.jpg"];
    for name in names {
        op.write(&format!("{root}{name}"), "data").await?;
    }

    let expected = ["a.jpg", "nested/c.jpg", "nested/猫.jpg"];
    let entries: Vec<Entry> = op
        .lister_with(&root)
        .glob("**/?.jpg")
        .limit(1)
        .await?
        .try_collect()
        .await?;
    let mut paths: Vec<_> = entries
        .iter()
        .map(|entry| entry.path().strip_prefix(&root).unwrap())
        .collect();
    paths.sort_unstable();
    assert_eq!(paths, expected);

    let entries = op.list_with(&root).recursive(true).glob("?.jpg").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        [format!("{root}a.jpg")]
    );

    let entries = op
        .list_with(&root)
        .glob("**/?.jpg")
        .start_after(&format!("{root}nested/c.jpg"))
        .await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        [format!("{root}nested/猫.jpg")]
    );

    op.delete_with(&root).recursive(true).await?;
    Ok(())
}

/// A glob returns the same entries at any page size.
pub async fn test_list_with_glob_at_any_page_size(op: Operator) -> Result<()> {
    let root = format!("{}/", uuid::Uuid::new_v4());
    let mut names = Vec::new();
    for directory in 0..40 {
        names.push(format!("d{directory:02}/x.jpg"));
        if directory % 20 == 17 {
            names.extend((0..30).map(|key| format!("d{directory:02}/z/{key:02}")));
            names.push(format!("d{directory:02}/za.jpg"));
        }
    }
    names
        .iter()
        .map(|name| {
            let path = format!("{root}{name}");
            let op = &op;
            async move {
                op.write(&path, "data").await.expect("write must succeed");
            }
        })
        .collect::<FuturesUnordered<_>>()
        .collect::<Vec<_>>()
        .await;

    let mut expected: Vec<_> = names
        .iter()
        .filter(|name| !name.contains("/z/"))
        .map(String::as_str)
        .collect();
    expected.sort_unstable();
    for limit in [1, 10, 1000] {
        let entries = op.list_with(&root).glob("*/*.jpg").limit(limit).await?;
        let mut paths: Vec<_> = entries
            .iter()
            .map(|entry| entry.path().strip_prefix(&root).unwrap())
            .collect();
        paths.sort_unstable();
        assert_eq!(paths, expected, "limit {limit}");
    }

    op.delete_with(&root).recursive(true).await?;
    Ok(())
}

/// Listing uses literal prefixes and keeps the same paths across scan pages.
pub async fn test_redis_list_literal_prefix(op: Operator) -> Result<()> {
    let base = format!("{}/", uuid::Uuid::new_v4());
    let prefix = format!("{base}literal[*]?\\/");
    let paths = ["a.jpg", "empty", "nested/猫.jpg", "nested/other.jpg"];
    for path in paths {
        let value = if path == "empty" { "" } else { "data" };
        op.write(&format!("{prefix}{path}"), value).await?;
    }
    let sibling = format!("{base}literal-other/a.jpg");
    op.write(&sibling, "data").await?;

    let entries = op.list_with(&prefix).limit(1).await?;
    let mut actual: Vec<_> = entries
        .iter()
        .map(|entry| {
            (
                entry.path().strip_prefix(&prefix).unwrap(),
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

    let entries = op.list_with(&prefix).limit(1).glob("**/?.jpg").await?;
    let mut actual: Vec<_> = entries
        .iter()
        .map(|entry| entry.path().strip_prefix(&prefix).unwrap())
        .collect();
    actual.sort_unstable();
    assert_eq!(actual, ["a.jpg", "nested/猫.jpg"]);

    op.delete_with(&base).recursive(true).await?;
    Ok(())
}

/// Native etcd listings include descendants and stored directory markers.
pub async fn test_etcd_recursive_list_without_simulation(op: Operator) -> Result<()> {
    let native = Operator::from_parts(op.base_context().clone(), op.base_service().clone());
    let prefix = format!("{}/", uuid::Uuid::new_v4());
    let empty_dir = format!("{prefix}empty/");
    let nested_file = format!("{prefix}implicit/file.txt");
    TEST_FIXTURE.add_path(empty_dir.clone());
    TEST_FIXTURE.add_path(nested_file.clone());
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
    Ok(())
}

/// listing a directory, which contains more objects than a single page can take.
pub async fn test_list_rich_dir(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }
    // Gdrive think that this test is an abuse of their service and redirect us
    // to an infinite loop. Let's ignore this test for gdrive.
    #[cfg(feature = "services-gdrive")]
    if op.info().scheme() == services::GDRIVE_SCHEME {
        return Ok(());
    }

    let parent = "test_list_rich_dir/";
    op.create_dir(parent).await?;

    let mut expected: Vec<String> = (0..=10).map(|num| format!("{parent}file-{num}")).collect();
    for path in expected.iter() {
        op.write(path, "test_list_rich_dir").await?;
    }
    expected.push(parent.to_string());

    let mut objects = op.lister_with(parent).limit(5).await?;
    let mut actual = vec![];
    while let Some(o) = objects.try_next().await? {
        let path = o.path().to_string();
        actual.push(path)
    }
    expected.sort_unstable();
    actual.sort_unstable();

    assert_eq!(actual, expected);

    op.delete_with(parent).recursive(true).await?;
    Ok(())
}

/// List an empty directory whose name starts with a dot should return the
/// directory itself. Some servers hide dot entries from their parent's
/// listing, so the directory must be confirmed without it.
pub async fn test_list_empty_hidden_dir(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }
    let dir = format!(".{}/", uuid::Uuid::new_v4());

    op.create_dir(&dir).await.expect("create dir must succeed");

    let objects: Vec<_> = op.lister(&dir).await?.try_collect().await?;
    assert_eq!(
        objects.iter().map(|e| e.path()).collect::<Vec<_>>(),
        vec![dir.as_str()],
        "only return the dir itself"
    );
    assert_eq!(objects[0].metadata().mode(), EntryMode::DIR);

    op.delete(&dir).await.expect("delete must succeed");
    Ok(())
}

/// List empty dir should return itself.
pub async fn test_list_empty_dir(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }
    let dir = format!("{}/", uuid::Uuid::new_v4());

    op.create_dir(&dir).await.expect("write must succeed");

    let prefix = dir.trim_end_matches('/');
    for (path, recursive) in [
        (&dir[..], false),
        (prefix, false),
        (&dir[..], true),
        (prefix, true),
    ] {
        let mut lister = if recursive {
            op.lister_with(path).recursive(true).await?
        } else {
            op.lister(path).await?
        };
        let mut objects = HashMap::new();
        while let Some(entry) = lister.try_next().await? {
            objects.insert(entry.path().to_string(), entry);
        }
        assert_eq!(
            objects.len(),
            1,
            "listing {path:?} (recursive={recursive}) should return only the directory: {objects:?}"
        );
        assert_eq!(
            objects.get(&dir).map(|entry| entry.metadata().mode()),
            Some(EntryMode::DIR),
            "listing {path:?} (recursive={recursive}) should include {dir:?} as a directory: {objects:?}"
        );
    }

    op.delete(&dir).await.expect("delete must succeed");
    Ok(())
}

/// List non exist dir should return nothing.
pub async fn test_list_non_exist_dir(op: Operator) -> Result<()> {
    let dir = format!("{}/", uuid::Uuid::new_v4());

    let mut obs = op.lister(&dir).await?;
    let mut objects = HashMap::new();
    while let Some(de) = obs.try_next().await? {
        objects.insert(de.path().to_string(), de);
    }
    debug!("got objects: {objects:?}");

    assert_eq!(objects.len(), 0, "dir should only return empty");
    Ok(())
}

/// List dir should return correct sub dir.
pub async fn test_list_sub_dir(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }
    let path = format!("{}/", uuid::Uuid::new_v4());

    op.create_dir(&path).await.expect("create must succeed");

    let mut obs = op.lister("/").await?;
    let mut found = false;
    let mut entries = vec![];
    while let Some(de) = obs.try_next().await? {
        if de.path() == path {
            let meta = op.stat(&path).await?;
            assert_eq!(meta.mode(), EntryMode::DIR);
            assert_eq!(de.name(), path);

            found = true
        }
        entries.push(de)
    }
    assert!(
        found,
        "dir should be found in list, but only got: {entries:?}"
    );

    op.delete(&path).await.expect("delete must succeed");
    Ok(())
}

/// List dir should also to list nested dir.
pub async fn test_list_nested_dir(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }
    let parent = format!("{}/", uuid::Uuid::new_v4());
    op.create_dir(&parent)
        .await
        .expect("create dir must succeed");

    let dir = format!("{parent}{}/", uuid::Uuid::new_v4());
    op.create_dir(&dir).await.expect("create must succeed");

    let file_name = uuid::Uuid::new_v4().to_string();
    let file_path = format!("{dir}{file_name}");
    op.write(&file_path, "test_list_nested_dir")
        .await
        .expect("create must succeed");

    let dir_name = format!("{}/", uuid::Uuid::new_v4());
    let dir_path = format!("{dir}{dir_name}");
    op.create_dir(&dir_path).await.expect("create must succeed");

    let obs = op.list(&parent).await?;
    assert_eq!(obs.len(), 2, "parent should got 2 entry");
    let objects: HashMap<&str, &Entry> = obs.iter().map(|e| (e.path(), e)).collect();
    assert_eq!(
        objects
            .get(parent.as_str())
            .expect("parent should be found in list")
            .metadata()
            .mode(),
        EntryMode::DIR
    );
    assert_eq!(
        objects
            .get(dir.as_str())
            .expect("dir should be found in list")
            .metadata()
            .mode(),
        EntryMode::DIR
    );

    let mut obs = op.lister(&dir).await?;
    let mut objects = HashMap::new();

    while let Some(de) = obs.try_next().await? {
        objects.insert(de.path().to_string(), de);
    }
    debug!("got objects: {objects:?}");

    assert_eq!(objects.len(), 3, "dir should only got 3 objects");

    // Check file
    let meta = op
        .stat(
            objects
                .get(&file_path)
                .expect("file should be found in list")
                .path(),
        )
        .await?;
    assert_eq!(meta.mode(), EntryMode::FILE);
    assert_eq!(meta.content_length(), 20);

    // Check dir
    let meta = op
        .stat(
            objects
                .get(&dir_path)
                .expect("file should be found in list")
                .path(),
        )
        .await?;
    assert_eq!(meta.mode(), EntryMode::DIR);

    op.delete(&file_path).await.expect("delete must succeed");
    op.delete(&dir_path).await.expect("delete must succeed");
    op.delete(&dir).await.expect("delete must succeed");
    Ok(())
}

/// List with path file should auto add / suffix.
pub async fn test_list_dir_with_file_path(op: Operator) -> Result<()> {
    let parent = uuid::Uuid::new_v4().to_string();
    let file = format!("{parent}/{}", uuid::Uuid::new_v4());

    let (content, _) = gen_bytes(op.info().capability());
    op.write(&file, content).await?;

    let obs = op.list(&parent).await?;
    assert_eq!(obs.len(), 1);
    assert_eq!(obs[0].path(), format!("{parent}/"));
    assert_eq!(obs[0].metadata().mode(), EntryMode::DIR);

    op.delete(&file).await?;

    Ok(())
}

/// List with start after should start listing after the specified key
pub async fn test_list_with_start_after(op: Operator) -> Result<()> {
    if !op.info().capability().list_with_start_after() {
        return Ok(());
    }

    let dir = &format!("{}/", uuid::Uuid::new_v4());
    op.create_dir(dir).await?;

    let given: Vec<String> = ["file-0", "file-1", "file-2", "file-3", "file-4", "file-5"]
        .iter()
        .map(|name| format!("{dir}{name}-{}", uuid::Uuid::new_v4()))
        .collect();

    given
        .iter()
        .map(|name| async {
            op.write(name, "content")
                .await
                .expect("create must succeed");
        })
        .collect::<FuturesUnordered<_>>()
        .collect::<Vec<_>>()
        .await;

    let mut objects = op.lister_with(dir).start_after(&given[2]).await?;
    let mut actual = vec![];
    while let Some(o) = objects.try_next().await? {
        if o.path() != dir {
            let path = o.path().to_string();
            actual.push(path)
        }
    }

    let expected: Vec<String> = given.into_iter().skip(3).collect();

    assert_eq!(expected, actual);

    op.delete_with(dir).recursive(true).await?;

    Ok(())
}

pub async fn test_list_non_exist_dir_with_recursive(op: Operator) -> Result<()> {
    let dir = format!("{}/", uuid::Uuid::new_v4());

    let mut obs = op.lister_with(&dir).recursive(true).await?;
    let mut objects = HashMap::new();
    while let Some(de) = obs.try_next().await? {
        objects.insert(de.path().to_string(), de);
    }
    debug!("got objects: {objects:?}");

    assert_eq!(objects.len(), 0, "dir should only return empty");
    Ok(())
}

pub async fn test_list_root_with_recursive(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    op.create_dir("/").await?;

    let file = TEST_FIXTURE.new_file_path();
    op.write(&file, "root listing").await?;

    let mut lister = op.lister_with("").recursive(true).await?;
    let mut found_file = false;
    while let Some(entry) = lister.try_next().await? {
        assert!(!entry.path().is_empty(), "entry path must be normalized");
        if entry.path() == "/" {
            assert!(entry.metadata().is_dir());
        } else if entry.path() == file {
            assert!(entry.metadata().is_file());
            found_file = true;
        }
    }
    assert!(found_file, "recursive root listing should include {file}");
    Ok(())
}

// Walk top down should output as expected
pub async fn test_list_dir_with_recursive(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }
    let parent = uuid::Uuid::new_v4().to_string();

    let paths = [
        "x/", "x/x/", "x/x/x/", "x/x/x/x/", "x/x/x/y", "x/x/y", "x/y", "x/yy",
    ];
    for path in paths.iter() {
        if path.ends_with('/') {
            op.create_dir(&format!("{parent}/{path}")).await?;
        } else {
            op.write(&format!("{parent}/{path}"), "test_scan").await?;
        }
    }
    let w = op
        .lister_with(&format!("{parent}/x/"))
        .recursive(true)
        .await?;
    let mut actual = w
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .map(|v| {
            v.path()
                .strip_prefix(&format!("{parent}/"))
                .unwrap()
                .to_string()
        })
        .collect::<Vec<_>>();
    actual.sort();

    let expected = vec![
        "x/", "x/x/", "x/x/x/", "x/x/x/x/", "x/x/x/y", "x/x/y", "x/y", "x/yy",
    ];
    assert_eq!(actual, expected);
    Ok(())
}

// same as test_list_dir_with_recursive except listing 'x' instead of 'x/'
pub async fn test_list_dir_with_recursive_no_trailing_slash(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }
    let parent = uuid::Uuid::new_v4().to_string();

    let paths = [
        "x/", "x/x/", "x/x/x/", "x/x/x/x/", "x/x/x/y", "x/x/y", "x/y", "x/yy",
    ];
    for path in paths.iter() {
        if path.ends_with('/') {
            op.create_dir(&format!("{parent}/{path}")).await?;
        } else {
            op.write(&format!("{parent}/{path}"), "test_scan").await?;
        }
    }
    let w = op
        .lister_with(&format!("{parent}/x"))
        .recursive(true)
        .await?;
    let mut actual = w
        .try_collect::<Vec<_>>()
        .await?
        .into_iter()
        .map(|v| {
            v.path()
                .strip_prefix(&format!("{parent}/"))
                .unwrap()
                .to_string()
        })
        .collect::<Vec<_>>();
    actual.sort();

    let expected = paths.to_vec();
    assert_eq!(actual, expected);
    Ok(())
}

pub async fn test_list_file_with_recursive(op: Operator) -> Result<()> {
    let parent = uuid::Uuid::new_v4().to_string();
    for path in ["y", "yy", "other"] {
        op.write(&format!("{parent}/{path}"), "test_scan").await?;
    }

    let prefix = format!("{parent}/y");
    if op.info().scheme() == "webdav" {
        let entries = op.list(&prefix).await?;
        let mut paths: Vec<_> = entries.iter().map(Entry::path).collect();
        paths.sort_unstable();
        assert_eq!(paths, [prefix.clone(), format!("{parent}/yy")]);
    }

    let mut actual = op
        .list_with(&prefix)
        .recursive(true)
        .await?
        .into_iter()
        .map(|v| {
            v.path()
                .strip_prefix(&format!("{parent}/"))
                .unwrap()
                .to_string()
        })
        .collect::<Vec<_>>();
    actual.sort();

    let expected = vec!["y", "yy"];
    assert_eq!(actual, expected);
    Ok(())
}

pub async fn test_delete_recursive_removes_nested_files(op: Operator) -> Result<()> {
    if !op.info().capability().create_dir() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }
    let parent = uuid::Uuid::new_v4().to_string();

    let expected = [
        "x/", "x/y", "x/x/", "x/x/y", "x/x/x/", "x/x/x/y", "x/x/x/x/",
    ];
    for path in expected.iter() {
        if path.ends_with('/') {
            op.create_dir(&format!("{parent}/{path}")).await?;
        } else {
            op.write(&format!("{parent}/{path}"), "test_scan").await?;
        }
    }

    op.delete_with(&format!("{parent}/x/"))
        .recursive(true)
        .await?;

    for path in expected.iter() {
        if path.ends_with('/') {
            continue;
        }
        assert!(
            !op.exists(&format!("{parent}/{path}")).await?,
            "{parent}/{path} should be removed"
        )
    }
    Ok(())
}

/// Stat normal file and dir should return metadata
pub async fn test_list_only(op: Operator) -> Result<()> {
    let mut entries = HashMap::new();

    let mut ds = op.lister("/").await?;
    while let Some(de) = ds.try_next().await? {
        entries.insert(de.path().to_string(), op.stat(de.path()).await?.mode());
    }

    assert_eq!(entries["normal_file.txt"], EntryMode::FILE);
    assert_eq!(
        entries["special_file  !@#$%^&()_+-=;',.txt"],
        EntryMode::FILE
    );

    assert_eq!(entries["normal_dir/"], EntryMode::DIR);
    assert_eq!(entries["special_dir  !@#$%^&()_+-=;',/"], EntryMode::DIR);

    Ok(())
}

pub async fn test_list_files_with_versions(op: Operator) -> Result<()> {
    if !op.info().capability().list_with_versions() {
        return Ok(());
    }

    let parent = TEST_FIXTURE.new_dir_path();
    let file_name = TEST_FIXTURE.new_file_path();
    let file_path = format!("{parent}{file_name}");
    op.write(file_path.as_str(), "1").await?;
    op.write(file_path.as_str(), "2").await?;

    let mut ds = op.list_with(parent.as_str()).versions(true).await?;
    ds.retain(|de| de.path() != parent.as_str());

    assert_eq!(ds.len(), 2);
    assert_ne!(ds[0].metadata().version(), ds[1].metadata().version());
    for de in ds {
        assert_eq!(de.name(), file_name);
        let meta = de.metadata();
        assert_eq!(meta.mode(), EntryMode::FILE);
    }

    Ok(())
}

pub async fn test_list_files_with_deleted(op: Operator) -> Result<()> {
    if !op.info().capability().list_with_deleted() {
        return Ok(());
    }

    let parent = TEST_FIXTURE.new_dir_path();
    let file_name = TEST_FIXTURE.new_file_path();
    let file_path = format!("{parent}{file_name}");
    op.write(file_path.as_str(), "1").await?;

    // List with deleted should include self too.
    let ds = op.list_with(&file_path).deleted(true).await?;
    assert_eq!(
        ds.len(),
        1,
        "list with deleted should contain current active file version"
    );

    op.write(file_path.as_str(), "2").await?;
    let gcs_generation = if op.info().scheme() == "gcs" {
        let metadata = op.stat(&file_path).await?;
        Some(metadata.version().expect("GCS generation").to_string())
    } else {
        None
    };
    op.delete(file_path.as_str()).await?;

    let mut gcs_archives = Vec::new();
    if let Some(generation) = &gcs_generation {
        // A versioned GCS bucket archives a name-deleted generation. Delete
        // it explicitly only when the ordinary version listing still finds it.
        for entry in op.list_with(&file_path).versions(true).await? {
            if entry.path() == file_path {
                let version = entry.metadata().version().expect("GCS generation");
                if version == generation {
                    op.delete_with(&file_path).version(version).await?;
                } else {
                    gcs_archives.push(version.to_string());
                }
            }
        }
    }

    let mut ds = op.list_with(&file_path).deleted(true).await?;
    ds.retain(|de| {
        de.path() == file_path
            && de.metadata().is_deleted()
            && gcs_generation
                .as_deref()
                .is_none_or(|generation| de.metadata().version() == Some(generation))
    });

    assert_eq!(
        ds.len(),
        1,
        "deleted file should be found and only have one"
    );
    for version in gcs_archives {
        op.delete_with(&file_path).version(&version).await?;
    }

    Ok(())
}

// listing a directory with version, which contains more object versions than a page can take
pub async fn test_list_with_versions_and_limit(op: Operator) -> Result<()> {
    // Gdrive think that this test is an abuse of their service and redirect us
    // to an infinite loop. Let's ignore this test for gdrive.
    #[cfg(feature = "services-gdrive")]
    if op.info().scheme() == services::GDRIVE_SCHEME {
        return Ok(());
    }
    if !op.info().capability().list_with_versions() {
        return Ok(());
    }
    if skip_cos_create_dir_list_check(&op) {
        return Ok(());
    }

    let parent = "test_list_with_version_and_limit/";
    op.create_dir(parent).await?;

    let expected: Vec<String> = (0..=10).map(|num| format!("{parent}file-{num}")).collect();
    for path in expected.iter() {
        // each file has 2 versions
        op.write(path, "1").await?;
        op.write(path, "2").await?;
    }
    let mut expected: Vec<String> = expected
        .into_iter()
        .flat_map(|v| std::iter::repeat_n(v, 2))
        .collect();
    expected.push(parent.to_string());

    let mut objects = op.lister_with(parent).versions(true).limit(5).await?;
    let mut actual = vec![];
    while let Some(o) = objects.try_next().await? {
        let path = o.path().to_string();
        actual.push(path)
    }
    expected.sort_unstable();
    actual.sort_unstable();

    assert_eq!(actual, expected);

    op.delete_with(parent).recursive(true).await?;
    Ok(())
}

pub async fn test_list_with_versions_and_start_after(op: Operator) -> Result<()> {
    let capability = op.info().capability();
    if !capability.list_with_versions() || !capability.list_with_start_after() {
        return Ok(());
    }

    let dir = &format!("{}/", uuid::Uuid::new_v4());

    let given: Vec<String> = ["file-0", "file-1", "file-2", "file-3", "file-4", "file-5"]
        .iter()
        .map(|name| format!("{dir}{name}-{}", uuid::Uuid::new_v4()))
        .collect();

    given
        .iter()
        .map(|name| async {
            op.write(name, "1").await.expect("write must succeed");
            op.write(name, "2").await.expect("write must succeed");
        })
        .collect::<FuturesUnordered<_>>()
        .collect::<Vec<_>>()
        .await;

    let mut objects = op
        .lister_with(dir)
        .versions(true)
        .start_after(&given[2])
        .await?;
    let mut actual = vec![];
    while let Some(o) = objects.try_next().await? {
        let path = o.path().to_string();
        actual.push(path)
    }

    let expected: Vec<String> = given.into_iter().skip(3).collect();
    let mut expected: Vec<String> = expected
        .into_iter()
        .flat_map(|v| std::iter::repeat_n(v, 2))
        .collect();

    expected.sort_unstable();
    actual.sort_unstable();
    assert_eq!(expected, actual);

    op.delete_with(dir).recursive(true).await?;

    Ok(())
}
