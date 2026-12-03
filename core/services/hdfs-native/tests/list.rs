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
use opendal_core::Result;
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

#[tokio::test]
#[ignore = "requires the HDFS cluster from fixtures/hdfs/docker-compose-hdfs-cluster.yml"]
async fn native_recursive_list_and_prefix_semantics() {
    let op = fixture_operator();
    let native = Operator::from_parts(op.base_context().clone(), op.base_service().clone());
    let no_sim_recursive =
        Operator::from_parts(op.base_context().clone(), op.base_service().clone())
            .layer(SimulateLayer::default().with_list_recursive(false));

    let base = format!("{}/", unique_path("list-recursive"));
    let result: Result<()> = async {
        op.create_dir(&format!("{base}empty/")).await?;
        op.create_dir(&format!("{base}x/x/x/")).await?;
        op.write(&format!("{base}x/a.txt"), "a").await?;
        op.write(&format!("{base}x/x/b.txt"), "b").await?;
        op.write(&format!("{base}x2/c.txt"), "c").await?;
        op.write(&format!("{base}xf"), "f").await?;
        op.write(&format!("{base}other/d.txt"), "d").await?;

        for client in [&native, &no_sim_recursive] {
            // Recursive listing yields children before their parent directory so
            // streaming deletes can remove directories bottom-up.
            let entries = client.list_with(&format!("{base}x/")).recursive(true).await?;
            let ordered: Vec<_> = entries
                .iter()
                .map(|entry| entry.path().strip_prefix(&base).unwrap())
                .collect();
            let pos = |p: &str| ordered.iter().position(|&item| item == p).unwrap();
            assert!(pos("x/x/x/") < pos("x/x/"), "ordered: {ordered:?}");
            assert!(pos("x/x/b.txt") < pos("x/x/"), "ordered: {ordered:?}");
            assert!(pos("x/x/") < pos("x/"), "ordered: {ordered:?}");
            assert!(pos("x/a.txt") < pos("x/"), "ordered: {ordered:?}");

            // Non-trailing-slash prefix matches sibling directories and files,
            // and only descends when recursive is true.
            let entries = client.list_with(&format!("{base}x")).recursive(true).await?;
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

            let entries = client.list(&format!("{base}x")).await?;
            assert_eq!(
                sorted_paths(&entries, &base),
                vec![
                    ("x/".to_string(), EntryMode::DIR),
                    ("x2/".to_string(), EntryMode::DIR),
                    ("xf".to_string(), EntryMode::FILE),
                ]
            );

            // Regular file addressed with trailing slash or as a parent directory.
            for file_as_dir in [
                format!("{base}xf/"),
                format!("{base}xf/child/"),
                format!("{base}xf/child"),
            ] {
                for recursive in [false, true] {
                    let entries = client
                        .list_with(&file_as_dir)
                        .recursive(recursive)
                        .await?;
                    assert!(
                        entries.is_empty(),
                        "expected empty listing for {file_as_dir} (recursive={recursive}), got {entries:?}"
                    );
                }
            }
        }

        // Glob listing via SimulateLayer (uses native recursive listing for `**`
        // and guided listing for single-level patterns).
        let simulated = op.clone().layer(SimulateLayer::default());
        let entries = simulated.list_with(&base).glob("**/*.txt").await?;
        assert_eq!(
            sorted_paths(&entries, &base),
            vec![
                ("other/d.txt".to_string(), EntryMode::FILE),
                ("x/a.txt".to_string(), EntryMode::FILE),
                ("x/x/b.txt".to_string(), EntryMode::FILE),
                ("x2/c.txt".to_string(), EntryMode::FILE),
            ]
        );
        let entries = simulated.list_with(&base).glob("*/*.txt").await?;
        assert_eq!(
            sorted_paths(&entries, &base),
            vec![
                ("other/d.txt".to_string(), EntryMode::FILE),
                ("x/a.txt".to_string(), EntryMode::FILE),
                ("x2/c.txt".to_string(), EntryMode::FILE),
            ]
        );
        let entries = simulated.list_with(&base).glob("**/*/").await?;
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

        // Subdirectory root listing with `/` + post-EOF polling.
        let name_node = std::env::var("OPENDAL_HDFS_NATIVE_NAME_NODE").unwrap();
        let base_root = format!(
            "{}/{}",
            std::env::var("OPENDAL_HDFS_NATIVE_ROOT")
                .unwrap()
                .trim_end_matches('/'),
            base.trim_end_matches('/')
        );
        let scoped_root_op =
            Operator::new(HdfsNative::default().root(&base_root).name_node(&name_node))?;
        let mut lister = scoped_root_op.lister_with("/").recursive(true).await?;
        let mut root_entries = Vec::new();
        while let Some(entry) = lister.try_next().await? {
            root_entries.push(entry);
        }
        assert!(lister.try_next().await?.is_none());
        assert_eq!(root_entries.last().map(Entry::path), Some("/"));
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

        // HDFS filesystem root `/` as operator root.
        let fs_root_op = Operator::new(HdfsNative::default().root("/").name_node(&name_node))?;
        let fs_root_base = format!("{}/", base_root.trim_start_matches('/'));
        let entries = fs_root_op
            .list_with(&format!("{fs_root_base}x/"))
            .recursive(true)
            .await?;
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

        // Streaming delete over a native recursive lister succeeds because children
        // are yielded before their parent directories.
        let lister = native.lister_with(&format!("{base}x/")).recursive(true).await?;
        native.delete_try_stream(lister).await?;
        assert!(!native.exists(&format!("{base}x/")).await?);

        Ok(())
    }
    .await;

    let cleanup = op.delete_with(&base).recursive(true).await;
    result.unwrap();
    cleanup.unwrap();
}
