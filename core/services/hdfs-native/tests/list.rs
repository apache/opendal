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

use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use futures::TryStreamExt;
use opendal_core::Entry;
use opendal_core::EntryMode;
use opendal_core::Operator;
use opendal_core::layers::SimulateLayer;
use opendal_service_hdfs_native::HdfsNative;

fn fixture_operator() -> Operator {
    let root = std::env::var("OPENDAL_HDFS_NATIVE_ROOT").unwrap();
    let name_node = std::env::var("OPENDAL_HDFS_NATIVE_NAME_NODE").unwrap();

    Operator::new(HdfsNative::default().root(&root).name_node(&name_node)).unwrap()
}

fn unique_path(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{}-{nanos}", std::process::id())
}

fn sorted_paths(entries: &[Entry], base: &str) -> Vec<(String, EntryMode)> {
    let mut out: Vec<_> = entries
        .iter()
        .map(|entry| {
            (
                entry
                    .path()
                    .strip_prefix(base)
                    .unwrap_or_else(|| panic!("unexpected path {} outside {base}", entry.path()))
                    .to_string(),
                entry.metadata().mode(),
            )
        })
        .collect();
    out.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    out
}

#[test]
fn native_capability_advertises_list_with_recursive() {
    let op = Operator::new(HdfsNative::default().name_node("hdfs://127.0.0.1:9000")).unwrap();
    let native = Operator::from_parts(op.base_context().clone(), op.base_service().clone());
    assert!(native.info().capability().list_with_recursive);
}

#[tokio::test]
#[ignore = "requires the HDFS cluster from fixtures/hdfs/docker-compose-hdfs-cluster.yml"]
async fn native_recursive_list_and_prefix_semantics() {
    let op = fixture_operator();
    let native = Operator::from_parts(op.base_context().clone(), op.base_service().clone());
    let no_sim_recursive =
        Operator::from_parts(op.base_context().clone(), op.base_service().clone())
            .layer(SimulateLayer::default().with_list_recursive(false));

    assert!(native.info().capability().list_with_recursive);
    assert!(no_sim_recursive.info().capability().list_with_recursive);

    let base = format!("{}/", unique_path("list-recursive"));
    op.create_dir(&format!("{base}empty/")).await.unwrap();
    op.create_dir(&format!("{base}x/x/x/")).await.unwrap();
    op.write(&format!("{base}x/a.txt"), "a").await.unwrap();
    op.write(&format!("{base}x/x/b.txt"), "b").await.unwrap();
    op.write(&format!("{base}x2/c.txt"), "c").await.unwrap();
    op.write(&format!("{base}xf"), "f").await.unwrap();
    op.write(&format!("{base}other/d.txt"), "d").await.unwrap();

    // Verify native recursive listing for trailing slash, non-trailing slash,
    // partial prefix, non-recursive prefix, empty dir, missing dir, and file paths.
    for client in [&native, &no_sim_recursive] {
        // Directory with trailing slash (recursive)
        let entries = client
            .list_with(&format!("{base}x/"))
            .recursive(true)
            .await
            .unwrap();
        assert_eq!(
            sorted_paths(&entries, &base),
            vec![
                ("x/".to_string(), EntryMode::DIR),
                ("x/a.txt".to_string(), EntryMode::FILE),
                ("x/x/".to_string(), EntryMode::DIR),
                ("x/x/b.txt".to_string(), EntryMode::FILE),
                ("x/x/x/".to_string(), EntryMode::DIR),
            ]
        );

        // Directory without trailing slash (recursive) matches sibling prefix entries too.
        let entries = client
            .list_with(&format!("{base}x"))
            .recursive(true)
            .await
            .unwrap();
        assert_eq!(
            sorted_paths(&entries, &base),
            vec![
                ("x/".to_string(), EntryMode::DIR),
                ("x/a.txt".to_string(), EntryMode::FILE),
                ("x/x/".to_string(), EntryMode::DIR),
                ("x/x/b.txt".to_string(), EntryMode::FILE),
                ("x/x/x/".to_string(), EntryMode::DIR),
                ("x2/".to_string(), EntryMode::DIR),
                ("x2/c.txt".to_string(), EntryMode::FILE),
                ("xf".to_string(), EntryMode::FILE),
            ]
        );

        // Directory without trailing slash (non-recursive) does NOT descend into directories.
        let entries = client.list(&format!("{base}x")).await.unwrap();
        assert_eq!(
            sorted_paths(&entries, &base),
            vec![
                ("x/".to_string(), EntryMode::DIR),
                ("x2/".to_string(), EntryMode::DIR),
                ("xf".to_string(), EntryMode::FILE),
            ]
        );

        // Partial prefix that does not exist as an exact path (recursive).
        let entries = client
            .list_with(&format!("{base}x/a"))
            .recursive(true)
            .await
            .unwrap();
        assert_eq!(
            sorted_paths(&entries, &base),
            vec![("x/a.txt".to_string(), EntryMode::FILE)]
        );

        // Empty directory (recursive).
        let entries = client
            .list_with(&format!("{base}empty/"))
            .recursive(true)
            .await
            .unwrap();
        assert_eq!(
            sorted_paths(&entries, &base),
            vec![("empty/".to_string(), EntryMode::DIR)]
        );

        // Missing directory and missing prefix.
        assert!(
            client
                .list_with(&format!("{base}missing/"))
                .recursive(true)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            client
                .list_with(&format!("{base}missing/prefix"))
                .recursive(true)
                .await
                .unwrap()
                .is_empty()
        );

        // Regular file addressed with trailing slash or as parent directory.
        for file_as_dir in [
            format!("{base}xf/"),
            format!("{base}xf/child/"),
            format!("{base}xf/child"),
        ] {
            for recursive in [false, true] {
                let entries = client
                    .list_with(&file_as_dir)
                    .recursive(recursive)
                    .await
                    .unwrap();
                assert!(
                    entries.is_empty(),
                    "expected empty listing for {file_as_dir} (recursive={recursive}), got {entries:?}"
                );
            }
        }
    }

    // Verify glob listing with SimulateLayer (uses native recursive list for `**`
    // and guided single-level listing for non-`**` patterns).
    let simulated = op.clone().layer(SimulateLayer::default());
    let entries = simulated.list_with(&base).glob("**/*.txt").await.unwrap();
    assert_eq!(
        sorted_paths(&entries, &base),
        vec![
            ("other/d.txt".to_string(), EntryMode::FILE),
            ("x/a.txt".to_string(), EntryMode::FILE),
            ("x/x/b.txt".to_string(), EntryMode::FILE),
            ("x2/c.txt".to_string(), EntryMode::FILE),
        ]
    );

    let entries = simulated.list_with(&base).glob("*/*.txt").await.unwrap();
    assert_eq!(
        sorted_paths(&entries, &base),
        vec![
            ("other/d.txt".to_string(), EntryMode::FILE),
            ("x/a.txt".to_string(), EntryMode::FILE),
            ("x2/c.txt".to_string(), EntryMode::FILE),
        ]
    );

    let entries = simulated
        .list_with(&format!("{base}x"))
        .glob("**/*.txt")
        .await
        .unwrap();
    assert_eq!(
        sorted_paths(&entries, &base),
        vec![
            ("x/a.txt".to_string(), EntryMode::FILE),
            ("x/x/b.txt".to_string(), EntryMode::FILE),
            ("x2/c.txt".to_string(), EntryMode::FILE),
        ]
    );

    let entries = simulated.list_with(&base).glob("**/*/").await.unwrap();
    assert_eq!(
        sorted_paths(&entries, &base),
        vec![
            ("empty/".to_string(), EntryMode::DIR),
            ("other/".to_string(), EntryMode::DIR),
            ("x/".to_string(), EntryMode::DIR),
            ("x/x/".to_string(), EntryMode::DIR),
            ("x/x/x/".to_string(), EntryMode::DIR),
            ("x2/".to_string(), EntryMode::DIR),
        ]
    );

    // Verify listing an isolated operator root `/` (both non-empty and empty)
    // and that polling a finished lister continues returning `None`.
    let name_node = std::env::var("OPENDAL_HDFS_NATIVE_NAME_NODE").unwrap();
    let base_root = format!(
        "{}/{}",
        std::env::var("OPENDAL_HDFS_NATIVE_ROOT")
            .unwrap()
            .trim_end_matches('/'),
        base.trim_end_matches('/')
    );
    let scoped_root_op =
        Operator::new(HdfsNative::default().root(&base_root).name_node(&name_node)).unwrap();
    let mut lister = scoped_root_op
        .lister_with("/")
        .recursive(true)
        .await
        .unwrap();
    let mut root_entries = Vec::new();
    while let Some(entry) = lister.try_next().await.unwrap() {
        root_entries.push(entry);
    }
    assert!(lister.try_next().await.unwrap().is_none());
    let mut root_paths: Vec<_> = root_entries
        .iter()
        .map(|entry| (entry.path().to_string(), entry.metadata().mode()))
        .collect();
    root_paths.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        root_paths,
        vec![
            ("/".to_string(), EntryMode::DIR),
            ("empty/".to_string(), EntryMode::DIR),
            ("other/".to_string(), EntryMode::DIR),
            ("other/d.txt".to_string(), EntryMode::FILE),
            ("x/".to_string(), EntryMode::DIR),
            ("x/a.txt".to_string(), EntryMode::FILE),
            ("x/x/".to_string(), EntryMode::DIR),
            ("x/x/b.txt".to_string(), EntryMode::FILE),
            ("x/x/x/".to_string(), EntryMode::DIR),
            ("x2/".to_string(), EntryMode::DIR),
            ("x2/c.txt".to_string(), EntryMode::FILE),
            ("xf".to_string(), EntryMode::FILE),
        ]
    );

    // Verify HDFS filesystem root `/` as operator root.
    let fs_root_op = Operator::new(HdfsNative::default().root("/").name_node(&name_node)).unwrap();
    let fs_root_base = format!("{}/", base_root.trim_start_matches('/'));
    let entries = fs_root_op
        .list_with(&format!("{fs_root_base}x/"))
        .recursive(true)
        .await
        .unwrap();
    assert_eq!(
        sorted_paths(&entries, &fs_root_base),
        vec![
            ("x/".to_string(), EntryMode::DIR),
            ("x/a.txt".to_string(), EntryMode::FILE),
            ("x/x/".to_string(), EntryMode::DIR),
            ("x/x/b.txt".to_string(), EntryMode::FILE),
            ("x/x/x/".to_string(), EntryMode::DIR),
        ]
    );

    op.delete_with(&base).recursive(true).await.unwrap();
}
