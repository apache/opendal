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

use std::collections::VecDeque;
use std::sync::Mutex;

use futures::TryStreamExt;

use super::*;
use crate::layers::SimulateLayer;
use crate::services::Memory;

mod paging;

#[tokio::test]
async fn glob_simulation_can_be_disabled_and_reenabled() -> Result<()> {
    let service = Arc::new(Memory::default().build()?) as Servicer;
    let op = Operator::from_parts(OperationContext::default(), service)
        .layer(SimulateLayer::default().with_list_glob(false));
    assert!(!op.info().capability().list_with_glob());
    op.write("a.jpg", "jpg").await?;
    op.write("b.png", "png").await?;
    let err = op.list_with("/").glob("*.jpg").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.message().contains("glob"));
    assert_eq!(op.list("/").await?.len(), 2);

    let op = op.layer(SimulateLayer::default());
    assert!(op.info().capability().list_with_glob());
    let entries = op.list_with("/").glob("*.jpg").await?;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].path(), "a.jpg");
    Ok(())
}

#[tokio::test]
async fn guided_listing_with_overlapping_recursive_segments() -> Result<()> {
    let op = Operator::new(Memory::default())?.layer(SimulateLayer::default());
    for path in ["a/b/c", "a/b/b/c", "a/b/x/c", "a/x/b/c", "a/c", "b/b/c"] {
        op.write(path, "data").await?;
    }
    let entries = op.list_with("/").glob("a/**/**/b/**/c").await?;
    let mut paths: Vec<_> = entries.iter().map(Entry::path).collect();
    paths.sort_unstable();
    assert_eq!(paths, ["a/b/b/c", "a/b/c", "a/b/x/c", "a/x/b/c"]);
    Ok(())
}

#[tokio::test]
async fn literal_patterns_preserve_list_prefix_semantics() -> Result<()> {
    let op = Operator::new(Memory::default())?.layer(SimulateLayer::default());
    op.write("a/b/é.jpg", "data").await?;
    assert_eq!(
        op.list_with("/").glob("a/b/é.jpg").await?[0].path(),
        "a/b/é.jpg"
    );
    assert!(op.list_with("/").glob("a/b/missing.jpg").await?.is_empty());
    assert_eq!(
        op.list_with("a/b/é").glob("?.jpg").await?[0].path(),
        "a/b/é.jpg"
    );
    assert_eq!(op.list_with("a/").glob("b/").await?[0].path(), "a/b/");
    assert!(op.list_with("/").glob("a/b/é.jpg/").await?.is_empty());
    let entries = op.list_with("/").glob("a/b/**").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["a/b/", "a/b/é.jpg"]
    );
    for pattern in [String::new(), "*".repeat(usize::from(u16::MAX))] {
        let error = op.list_with("/").glob(&pattern).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
    }
    Ok(())
}

#[tokio::test]
async fn guided_listing_skips_literal_parents_and_keeps_page_size() -> Result<()> {
    let inner = Arc::new(ListFixture::new(&[
        "a/b/猫.jpg",
        "a/b/bad.png",
        "a/b/é.jpg",
    ]));
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("a/b/?.jpg").limit(1).await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["a/b/猫.jpg", "a/b/é.jpg"]
    );
    let requests = inner.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let (path, args) = &requests[0];
    assert_eq!(path, "a/b/");
    assert_eq!(args.limit(), Some(1));
    assert_eq!(args.glob(), None);
    Ok(())
}

#[tokio::test]
async fn guided_listing_skips_unreadable_discovered_directories() -> Result<()> {
    let inner = Arc::new(ListFixture {
        entries: vec![
            oio::Entry::new("locked/", MetadataBuilder::dir().build()),
            oio::Entry::new("open/", MetadataBuilder::dir().build()),
            oio::Entry::new("open/a.jpg", MetadataBuilder::file(0).build()),
        ],
        denied: Some("locked/"),
        ..ListFixture::new(&[])
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("*/*.jpg").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["open/a.jpg"]
    );
    // The directory the caller asked for still reports the error.
    let err = op.list_with("locked/").glob("*.jpg").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    Ok(())
}

struct EagerExecutor;

impl Execute for EagerExecutor {
    fn execute(&self, f: BoxedStaticFuture<()>) {
        assert!(f.now_or_never().is_some());
    }
}

/// Accepts tasks but never runs them, like a current-thread runtime that no
/// thread drives.
struct IdleExecutor(Mutex<Vec<BoxedStaticFuture<()>>>);

impl Execute for IdleExecutor {
    fn execute(&self, f: BoxedStaticFuture<()>) {
        self.0.lock().unwrap().push(f);
    }
}

/// List `pattern` without an executor, with an eager one, and with an idle one.
/// Return the listed paths, or the error kind, and the listed directories.
async fn list_with_executors(
    fixture: impl Fn() -> ListFixture,
    pattern: &str,
) -> [(Result<Vec<String>, ErrorKind>, Vec<String>); 3] {
    let executors = [
        Executor::with(()),
        Executor::with(EagerExecutor),
        Executor::with(IdleExecutor(Mutex::default())),
    ];
    let mut results = Vec::new();
    for executor in executors {
        let inner = Arc::new(fixture());
        let ctx = OperationContext::default().with_executor(executor);
        let op = Operator::from_parts(ctx, inner.clone()).layer(SimulateLayer::default());
        let paths = match op.list_with("/").glob(pattern).await {
            Ok(entries) => Ok(entries.iter().map(|e| e.path().to_owned()).collect()),
            Err(err) => Err(err.kind()),
        };
        let requests = inner.requests.lock().unwrap();
        results.push((paths, requests.iter().map(|(p, _)| p.clone()).collect()));
    }
    results.try_into().unwrap()
}

#[tokio::test]
async fn background_listing_keeps_entries_order_and_requests() {
    let fixture = || {
        ListFixture::tree(&[
            "b/",
            "b/2/",
            "b/2/x.jpg",
            "b/1/",
            "b/1/x.jpg",
            "a/",
            "a/x.png",
            "a/3/",
            "a/3/x.jpg",
            "a/1/",
            "a/1/x.jpg",
            "c.jpg",
        ])
    };
    let [sequential, eager, idle] = list_with_executors(fixture, "*/*/*.jpg").await;
    let paths = ["b/2/x.jpg", "b/1/x.jpg", "a/3/x.jpg", "a/1/x.jpg"];
    assert_eq!(sequential.0, Ok(paths.map(String::from).to_vec()));
    assert_eq!(
        sequential.1,
        ["/", "b/", "b/2/", "b/1/", "a/", "a/3/", "a/1/"]
    );
    assert_eq!(eager.0, sequential.0);
    let mut eager_requests = eager.1.clone();
    let mut sequential_requests = sequential.1.clone();
    eager_requests.sort_unstable();
    sequential_requests.sort_unstable();
    assert_eq!(eager_requests, sequential_requests);
    // The walk lists each directory itself if a background listing does not start.
    assert_eq!(idle, sequential);

    // Below each top directory, a recursive service filters one recursive listing.
    let recursive = || ListFixture {
        recursive: true,
        ..fixture()
    };
    let [sequential, eager, idle] = list_with_executors(recursive, "?/**/*.jpg").await;
    assert_eq!(sequential.0, Ok(paths.map(String::from).to_vec()));
    assert_eq!(sequential.1, ["/", "b/", "a/"]);
    assert_eq!(eager.0, sequential.0);
    assert_eq!(eager.1, ["/", "a/", "b/"]);
    assert_eq!(idle, sequential);
}

#[tokio::test]
async fn background_listing_returns_entries_before_an_error() -> Result<()> {
    let fixture = || ListFixture {
        fail_after: Some(("b/", 1)),
        ..ListFixture::tree(&["a/", "a/1.jpg", "b/", "b/1.jpg", "b/2.jpg"])
    };
    for (paths, _) in list_with_executors(fixture, "*/*.jpg").await {
        assert_eq!(paths, Err(ErrorKind::Unexpected));
    }
    let ctx = OperationContext::default().with_executor(Executor::with(EagerExecutor));
    let op = Operator::from_parts(ctx, Arc::new(fixture())).layer(SimulateLayer::default());
    let mut lister = op.lister_with("/").glob("*/*.jpg").await?;
    assert_eq!(lister.try_next().await?.unwrap().path(), "a/1.jpg");
    assert_eq!(lister.try_next().await?.unwrap().path(), "b/1.jpg");
    assert!(lister.try_next().await.is_err());
    Ok(())
}

#[tokio::test]
async fn background_listing_skips_unreadable_discovered_directories() {
    let fixture = || ListFixture {
        denied: Some("b/"),
        ..ListFixture::tree(&["a/", "a/1.jpg", "b/"])
    };
    for (paths, _) in list_with_executors(fixture, "*/*.jpg").await {
        assert_eq!(paths, Ok(vec!["a/1.jpg".to_owned()]));
    }
}

#[tokio::test]
async fn background_listing_uses_the_executor_timeout() {
    /// Runs each task at submit and times it out at once.
    struct TimeoutExecutor;

    impl Execute for TimeoutExecutor {
        fn execute(&self, f: BoxedStaticFuture<()>) {
            assert!(f.now_or_never().is_some());
        }

        fn timeout(&self) -> Option<BoxedStaticFuture<()>> {
            Some(Box::pin(std::future::ready(())))
        }
    }

    let inner = Arc::new(ListFixture {
        stalled: Some("b/"),
        ..ListFixture::tree(&["a/", "a/1.jpg", "b/", "b/1.jpg"])
    });
    let ctx = OperationContext::default().with_executor(Executor::with(TimeoutExecutor));
    let op = Operator::from_parts(ctx, inner).layer(SimulateLayer::default());
    let err = op.list_with("/").glob("*/*.jpg").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    assert!(err.is_temporary());
}

#[tokio::test]
async fn filtering_preserves_versions_and_delete_markers_at_the_same_path() -> Result<()> {
    let entries = [
        ("a/b.jpg", "new", false),
        ("a/b.jpg", "old", false),
        ("a/b.jpg", "deleted", true),
        ("a/c.png", "other", false),
    ]
    .map(|(path, version, deleted)| {
        let mut metadata = MetadataBuilder::file(0);
        metadata.version(version).is_deleted(deleted);
        oio::Entry::new(path, metadata.build())
    });
    let inner = Arc::new(ListFixture {
        recursive: true,
        entries: entries.to_vec(),
        ..ListFixture::new(&[])
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default());
    let got = op
        .list_with("/")
        .glob("a/**/*.jpg")
        .versions(true)
        .deleted(true)
        .await?;
    assert_eq!(
        got.iter()
            .map(|entry| (
                entry.path(),
                entry.metadata().version(),
                entry.metadata().is_deleted()
            ))
            .collect::<Vec<_>>(),
        [
            ("a/b.jpg", Some("new"), false),
            ("a/b.jpg", Some("old"), false),
            ("a/b.jpg", Some("deleted"), true),
        ]
    );
    let requests = inner.requests.lock().unwrap();
    let (_, args) = &requests[0];
    assert!(args.recursive() && args.versions() && args.deleted());
    assert_eq!(args.glob(), None);
    Ok(())
}

#[tokio::test]
async fn native_glob_receives_the_original_list_options() -> Result<()> {
    let inner = Arc::new(ListFixture {
        native_glob: true,
        ..ListFixture::new(&[])
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default());
    op.list_with("prefix")
        .glob("**/*.jpg")
        .recursive(true)
        .limit(1)
        .start_after("prefix.jpg")
        .await?;
    let requests = inner.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let (path, args) = &requests[0];
    assert_eq!(path, "prefix");
    assert_eq!(args.glob(), Some("**/*.jpg"));
    assert!(args.recursive());
    assert_eq!(args.limit(), Some(1));
    assert_eq!(args.start_after(), Some("prefix.jpg"));
    Ok(())
}

#[tokio::test]
async fn recursive_services_filter_one_listing() -> Result<()> {
    let inner = Arc::new(ListFixture {
        recursive: true,
        ..ListFixture::new(&[
            "t/p=1/a.parquet",
            "t/p=1/b.json",
            "t/p=2/x/c.parquet",
            "t/q=3/d.parquet",
        ])
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default());

    let entries = op.list_with("/").glob("t/*/**/*.parquet").limit(2).await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["t/p=1/a.parquet", "t/p=2/x/c.parquet", "t/q=3/d.parquet"]
    );
    let entries = op.list_with("/").glob("*/**/").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["t/", "t/p=1/", "t/p=2/", "t/p=2/x/", "t/q=3/"]
    );
    let entries = op.list_with("t/").glob("**").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        [
            "t/p=1/",
            "t/p=1/a.parquet",
            "t/p=1/b.json",
            "t/p=2/",
            "t/p=2/x/",
            "t/p=2/x/c.parquet",
            "t/q=3/",
            "t/q=3/d.parquet",
        ]
    );

    let requests = inner.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    for ((path, args), expected) in requests.iter().zip(["t/", "/", "t/"]) {
        assert_eq!(path, expected);
        assert!(args.recursive());
        assert_eq!(args.glob(), None);
    }
    assert_eq!(requests[0].1.limit(), Some(2));
    Ok(())
}

#[tokio::test]
async fn recursive_listing_returns_each_directory_once() -> Result<()> {
    let inner = Arc::new(ListFixture {
        recursive: true,
        entries: vec![
            oio::Entry::new("t/a/x", MetadataBuilder::file(0).build()),
            oio::Entry::new("t/a/", MetadataBuilder::dir().build()),
            oio::Entry::new("t/", MetadataBuilder::dir().build()),
        ],
        ..ListFixture::new(&[])
    });
    let op =
        Operator::from_parts(OperationContext::default(), inner).layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("**/").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["t/", "t/a/"]
    );
    Ok(())
}

#[tokio::test]
async fn services_without_recursive_listing_keep_the_walk() -> Result<()> {
    let inner = Arc::new(ListFixture {
        recursive: true,
        entries: vec![
            oio::Entry::new("t/", MetadataBuilder::dir().build()),
            oio::Entry::new("t/a.parquet", MetadataBuilder::file(0).build()),
        ],
        ..ListFixture::new(&[])
    });
    let no_recursion = crate::layers::CapabilityOverrideLayer::new(|mut capability| {
        capability = capability.with_list_with_recursive(false);
        capability
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(no_recursion)
        .layer(SimulateLayer::default());
    op.list_with("/").glob("t/**/*.parquet").await?;
    op.list_with("/").glob("t/**").await?;
    let requests = inner.requests.lock().unwrap();
    assert!(requests.iter().all(|(_, args)| !args.recursive()));
    Ok(())
}

#[tokio::test]
async fn walk_filters_one_recursive_listing_below_a_matched_directory() -> Result<()> {
    let inner = Arc::new(ListFixture {
        recursive: true,
        entries: vec![
            oio::Entry::new("logs/", MetadataBuilder::dir().build()),
            oio::Entry::new("logs/a/x.json", MetadataBuilder::file(0).build()),
            oio::Entry::new("t/", MetadataBuilder::dir().build()),
        ],
        ..ListFixture::new(&[])
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("logs/**").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["logs/", "logs/a/", "logs/a/x.json"]
    );
    let requests = inner.requests.lock().unwrap();
    let requests: Vec<_> = requests
        .iter()
        .map(|(path, args)| (path.as_str(), args.recursive()))
        .collect();
    assert_eq!(requests, [("/", false), ("logs/", true)]);
    Ok(())
}

#[tokio::test]
async fn recursive_services_walk_patterns_that_skip_directories() -> Result<()> {
    let inner = Arc::new(ListFixture {
        recursive: true,
        ..ListFixture::new(&["t/a.parquet", "t/b.json"])
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default());
    let entries = op.list_with("t/").glob("*.parquet").await?;
    assert_eq!(entries[0].path(), "t/a.parquet");
    for pattern in ["t/*", "t/*/*.parquet", "t/p=*/**", "t/*/x/**"] {
        op.list_with("/").glob(pattern).await?;
    }
    let requests = inner.requests.lock().unwrap();
    assert_eq!(requests.len(), 5);
    assert!(
        requests
            .iter()
            .all(|(path, args)| path == "t/" && !args.recursive())
    );
    Ok(())
}

#[tokio::test]
async fn recursive_listing_keeps_the_entry_named_by_a_prefix() -> Result<()> {
    let op = Operator::new(Memory::default())?.layer(SimulateLayer::default());
    for path in ["t/a", "t/ab/c", "v/a/b"] {
        op.write(path, "data").await?;
    }
    let entries = op.list_with("t/a").glob("**").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["t/a", "t/ab/", "t/ab/c"]
    );
    let entries = op.list_with("v/a/b").glob("**").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["v/a/b"]
    );
    Ok(())
}

#[tokio::test]
async fn start_after_preserves_implied_directories_for_recursive_globs() -> Result<()> {
    let op = Operator::new(Memory::default())?.layer(SimulateLayer::default());
    for path in [
        "t/a/1.txt",
        "t/a/x/1.txt",
        "t/a/y/1.txt",
        "t/b/2.txt",
        "t/c/3.txt",
    ] {
        op.write(path, "data").await?;
    }

    let full_all: Vec<String> = op
        .list_with("t/")
        .glob("**")
        .await?
        .into_iter()
        .map(|entry| entry.path().to_owned())
        .collect();
    assert_eq!(
        full_all,
        [
            "t/a/",
            "t/a/1.txt",
            "t/a/x/",
            "t/a/x/1.txt",
            "t/a/y/",
            "t/a/y/1.txt",
            "t/b/",
            "t/b/2.txt",
            "t/c/",
            "t/c/3.txt",
        ]
    );

    for marker in ["t/a/", "t/a/1.txt", "t/a/x/", "t/a/x/1.txt", "t/b/"] {
        let got: Vec<String> = op
            .list_with("t/")
            .glob("**")
            .start_after(marker)
            .await?
            .into_iter()
            .map(|entry| entry.path().to_owned())
            .collect();
        let expected: Vec<String> = full_all
            .iter()
            .filter(|path| path.as_str() > marker)
            .cloned()
            .collect();
        assert_eq!(got, expected, "glob ** with start_after={marker:?}");
    }

    let got_dirs: Vec<String> = op
        .list_with("t/")
        .glob("**/")
        .start_after("t/a/x/1.txt")
        .await?
        .into_iter()
        .map(|entry| entry.path().to_owned())
        .collect();
    assert_eq!(got_dirs, ["t/a/y/", "t/b/", "t/c/"]);

    let got_one_level_dirs: Vec<String> = op
        .list_with("/")
        .glob("t/*/")
        .start_after("t/a/")
        .await?
        .into_iter()
        .map(|entry| entry.path().to_owned())
        .collect();
    assert_eq!(got_one_level_dirs, ["t/b/", "t/c/"]);

    // Non-trailing-slash prefix with start_after also emits implied directories after the cursor.
    op.write("p/a", "data").await?;
    op.write("p/ab/c", "data").await?;
    let got_prefix: Vec<String> = op
        .list_with("p/a")
        .glob("**")
        .start_after("p/a")
        .await?
        .into_iter()
        .map(|entry| entry.path().to_owned())
        .collect();
    assert_eq!(got_prefix, ["p/ab/", "p/ab/c"]);

    Ok(())
}

#[tokio::test]
async fn start_after_with_explicit_directory_markers_returns_each_directory_once() -> Result<()> {
    let inner = Arc::new(ListFixture {
        recursive: true,
        entries: vec![
            oio::Entry::new("t/b/", MetadataBuilder::dir().build()),
            oio::Entry::new("t/b/1.txt", MetadataBuilder::file(0).build()),
            oio::Entry::new("t/c/2.txt", MetadataBuilder::file(0).build()),
            oio::Entry::new("t/c/", MetadataBuilder::dir().build()),
        ],
        ..ListFixture::new(&[])
    });
    let op =
        Operator::from_parts(OperationContext::default(), inner).layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("**/").start_after("t/a/").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["t/b/", "t/c/"]
    );
    Ok(())
}

#[tokio::test]
async fn start_after_with_versions_does_not_synthesize_implied_directories() -> Result<()> {
    let mut meta = MetadataBuilder::file(0);
    meta.version("v1");
    let inner = Arc::new(ListFixture {
        recursive: true,
        entries: vec![oio::Entry::new("t/b/1.txt", meta.build())],
        ..ListFixture::new(&[])
    });
    let op =
        Operator::from_parts(OperationContext::default(), inner).layer(SimulateLayer::default());
    let entries = op
        .list_with("/")
        .glob("**")
        .start_after("t/a/")
        .versions(true)
        .await?;
    assert_eq!(
        entries
            .iter()
            .map(|entry| (entry.path(), entry.metadata().version()))
            .collect::<Vec<_>>(),
        [("t/b/1.txt", Some("v1"))]
    );
    Ok(())
}

#[tokio::test]
async fn start_after_glob_uses_simulated_recursive_listing_on_non_recursive_service() -> Result<()>
{
    let inner = Arc::new(ListFixture {
        recursive: false,
        entries: vec![
            oio::Entry::new("a/", MetadataBuilder::dir().build()),
            oio::Entry::new("a/1.jpg", MetadataBuilder::file(0).build()),
            oio::Entry::new("b/", MetadataBuilder::dir().build()),
            oio::Entry::new("b/2.jpg", MetadataBuilder::file(0).build()),
        ],
        ..ListFixture::new(&[])
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("*/*.jpg").start_after("a/").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["a/1.jpg", "b/2.jpg"]
    );
    let requests = inner.requests.lock().unwrap();
    assert!(!requests.is_empty());
    assert!(requests.iter().all(|(_, args)| !args.recursive()));
    Ok(())
}

#[tokio::test]
async fn filtered_recursive_glob_rejects_non_recursive_service_when_list_recursive_disabled()
-> Result<()> {
    let inner = Arc::new(ListFixture {
        recursive: false,
        entries: vec![
            oio::Entry::new("a.jpg", MetadataBuilder::file(0).build()),
            oio::Entry::new("sub/", MetadataBuilder::dir().build()),
            oio::Entry::new("sub/b.jpg", MetadataBuilder::file(0).build()),
        ],
        ..ListFixture::new(&[])
    });
    let op = Operator::from_parts(OperationContext::default(), inner.clone())
        .layer(SimulateLayer::default().with_list_recursive(false));

    for err in [
        op.list_with("/")
            .glob("**/*.jpg")
            .start_after("a.jpg")
            .await
            .unwrap_err(),
        op.list_with("/")
            .glob("**/*.jpg")
            .versions(true)
            .await
            .unwrap_err(),
        op.list_with("/")
            .glob("**/*.jpg")
            .deleted(true)
            .await
            .unwrap_err(),
    ] {
        assert_eq!(err.kind(), ErrorKind::Unsupported);
    }
    assert!(inner.requests.lock().unwrap().is_empty());

    // Single-level glob with start_after and uncursorized multi-level glob still work non-recursively.
    let shallow = op.list_with("/").glob("*.jpg").start_after("").await?;
    assert_eq!(
        shallow.iter().map(Entry::path).collect::<Vec<_>>(),
        ["a.jpg"]
    );
    let walked = op.list_with("/").glob("**/*.jpg").await?;
    assert_eq!(
        walked.iter().map(Entry::path).collect::<Vec<_>>(),
        ["a.jpg", "sub/b.jpg"]
    );
    assert!(
        inner
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(_, args)| !args.recursive())
    );
    Ok(())
}

#[derive(Debug)]
struct UnknownEntryService {
    entries: Vec<oio::Entry>,
    recursive: bool,
    support_stat: bool,
    support_stat_version: bool,
    stat_results: std::collections::HashMap<String, Result<EntryMode, ErrorKind>>,
    stat_os_errors: std::collections::HashMap<String, i32>,
    fail_once_stat: Mutex<HashSet<String>>,
    stat_calls: Mutex<Vec<String>>,
    list_requests: Mutex<Vec<String>>,
}

impl UnknownEntryService {
    fn new(recursive: bool) -> Self {
        let mut deleted_meta = MetadataBuilder::unknown();
        deleted_meta.is_deleted(true);
        let entries = vec![
            oio::Entry::new("dir/", MetadataBuilder::dir().build()),
            oio::Entry::new("dir/inside.txt", MetadataBuilder::file(0).build()),
            oio::Entry::new("alias", MetadataBuilder::unknown().build()).with_symlink(true),
            oio::Entry::new("alias/inside.txt", MetadataBuilder::file(0).build()),
            oio::Entry::new("link_file", MetadataBuilder::unknown().build()).with_symlink(true),
            oio::Entry::new("dangling", MetadataBuilder::unknown().build()).with_symlink(true),
            oio::Entry::new("deleted_unknown", deleted_meta.build()).with_symlink(true),
            oio::Entry::new("nested/", MetadataBuilder::dir().build()),
            oio::Entry::new("nested/sub_alias", MetadataBuilder::unknown().build())
                .with_symlink(true),
            oio::Entry::new(
                "nested/sub_alias/deep.txt",
                MetadataBuilder::file(0).build(),
            ),
            oio::Entry::new("only_unknown/file_link", MetadataBuilder::unknown().build())
                .with_symlink(true),
        ];
        let stat_results = std::collections::HashMap::from([
            ("alias".to_owned(), Ok(EntryMode::DIR)),
            ("link_file".to_owned(), Ok(EntryMode::FILE)),
            ("dangling".to_owned(), Err(ErrorKind::NotFound)),
            ("nested/sub_alias".to_owned(), Ok(EntryMode::DIR)),
            ("only_unknown/file_link".to_owned(), Ok(EntryMode::FILE)),
        ]);
        Self {
            entries,
            recursive,
            support_stat: true,
            support_stat_version: true,
            stat_results,
            stat_os_errors: std::collections::HashMap::new(),
            fail_once_stat: Mutex::default(),
            stat_calls: Mutex::default(),
            list_requests: Mutex::default(),
        }
    }
}

impl Service for UnknownEntryService {
    type Reader = ();
    type Writer = ();
    type Lister = oio::Lister;
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("test")
    }

    fn capability(&self) -> Capability {
        Capability::new()
            .with_list(true)
            .with_list_with_recursive(self.recursive)
            .with_list_with_start_after(true)
            .with_list_with_versions(true)
            .with_list_with_deleted(true)
            .with_stat(self.support_stat)
            .with_stat_with_version(self.support_stat_version)
    }

    fn hints(&self) -> Hints {
        Hints::new()
    }

    fn list(&self, _: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let recursive = args.recursive();
        self.list_requests.lock().unwrap().push(path.to_owned());
        let entries: VecDeque<_> = self
            .entries
            .iter()
            .filter(|entry| {
                if recursive {
                    // Simulate a filesystem-style recursive listing that does not
                    // descend into unknown (symlink) paths.
                    if entry.path().starts_with("alias/")
                        || entry.path().starts_with("nested/sub_alias/")
                    {
                        return false;
                    }
                    relative_child(entry.path(), path).is_some()
                } else {
                    relative_child(entry.path(), path)
                        .is_some_and(|rel| !rel.trim_end_matches('/').contains('/'))
                }
            })
            .cloned()
            .collect();
        Ok(Box::new(TestLister {
            entries,
            fail_after: None,
            stalled: false,
        }))
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        unreachable!()
    }

    async fn stat(&self, _: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        assert!(self.support_stat, "stat called when capability is false");
        self.stat_calls.lock().unwrap().push(path.to_owned());
        if self.fail_once_stat.lock().unwrap().remove(path) {
            return Err(Error::new(ErrorKind::Unexpected, "retry stat").set_temporary());
        }
        if let Some(&code) = self.stat_os_errors.get(path) {
            return Err(new_std_io_error(std::io::Error::from_raw_os_error(code)));
        }
        match self.stat_results.get(path) {
            Some(Ok(EntryMode::DIR)) => Ok(RpStat::new(MetadataBuilder::dir().build())),
            Some(Ok(EntryMode::FILE)) => Ok(RpStat::new(MetadataBuilder::file(4).build())),
            Some(Ok(EntryMode::Unknown)) => Ok(RpStat::new(MetadataBuilder::unknown().build())),
            Some(Err(kind)) => Err(Error::new(*kind, "stat error")),
            None => Err(Error::new(ErrorKind::NotFound, "not found")),
        }
    }

    fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
        unreachable!()
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        unreachable!()
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        unreachable!()
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        unreachable!()
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        unreachable!()
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        unreachable!()
    }
}

#[tokio::test]
async fn glob_resolves_unknown_directory_entries_without_descending() -> Result<()> {
    for recursive in [false, true] {
        let inner = Arc::new(UnknownEntryService::new(recursive));
        let op = Operator::from_parts(OperationContext::default(), inner.clone())
            .layer(SimulateLayer::default());

        let mut top_dirs: Vec<_> = op
            .list_with("/")
            .glob("*/")
            .await?
            .into_iter()
            .map(|e| (e.path().to_owned(), e.metadata().mode()))
            .collect();
        top_dirs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            top_dirs,
            [
                ("alias/".to_owned(), EntryMode::DIR),
                ("dir/".to_owned(), EntryMode::DIR),
                ("nested/".to_owned(), EntryMode::DIR),
            ],
            "recursive={recursive}"
        );
        assert!(
            !inner
                .stat_calls
                .lock()
                .unwrap()
                .iter()
                .any(|p| p == "deleted_unknown"),
            "deleted unknown entries must not be statted"
        );

        let exact: Vec<_> = op
            .list_with("/")
            .glob("alias/")
            .await?
            .into_iter()
            .map(|e| (e.path().to_owned(), e.metadata().mode()))
            .collect();
        assert_eq!(
            exact,
            [("alias/".to_owned(), EntryMode::DIR)],
            "recursive={recursive}"
        );

        inner.list_requests.lock().unwrap().clear();
        let recursive_alias: Vec<_> = op
            .list_with("/")
            .glob("alias/**")
            .await?
            .into_iter()
            .map(|e| (e.path().to_owned(), e.metadata().mode()))
            .collect();
        assert_eq!(
            recursive_alias,
            [("alias/".to_owned(), EntryMode::DIR)],
            "recursive={recursive}"
        );
        assert!(
            !inner
                .list_requests
                .lock()
                .unwrap()
                .iter()
                .any(|p| p == "alias/"),
            "must not descend into resolved unknown directory (recursive={recursive})"
        );

        inner.stat_calls.lock().unwrap().clear();
        let mut all_dirs: Vec<_> = op
            .list_with("/")
            .glob("**/")
            .await?
            .into_iter()
            .map(|e| (e.path().to_owned(), e.metadata().mode()))
            .collect();
        all_dirs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut expected_all_dirs = vec![
            ("alias/".to_owned(), EntryMode::DIR),
            ("dir/".to_owned(), EntryMode::DIR),
            ("nested/".to_owned(), EntryMode::DIR),
            ("nested/sub_alias/".to_owned(), EntryMode::DIR),
        ];
        if recursive {
            // FilteredLister must still emit implied parent directories above
            // non-directory unknown entries, without statting the pending entry twice.
            expected_all_dirs.push(("only_unknown/".to_owned(), EntryMode::DIR));
            let file_link_stats = inner
                .stat_calls
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == "only_unknown/file_link")
                .count();
            assert_eq!(
                file_link_stats, 1,
                "pending unknown entry must only be statted once"
            );
        }
        expected_all_dirs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(all_dirs, expected_all_dirs, "recursive={recursive}");
    }
    Ok(())
}

#[tokio::test]
async fn glob_respects_stat_capabilities_and_errors_for_unknown_entries() -> Result<()> {
    // Without stat capability, unknown entries are not statted and never panic.
    let no_stat = Arc::new(UnknownEntryService {
        support_stat: false,
        ..UnknownEntryService::new(false)
    });
    let op = Operator::from_parts(OperationContext::default(), no_stat.clone())
        .layer(SimulateLayer::default());
    let mut dirs: Vec<_> = op
        .list_with("/")
        .glob("*/")
        .await?
        .into_iter()
        .map(|e| e.path().to_owned())
        .collect();
    dirs.sort_unstable();
    assert_eq!(dirs, ["dir/", "nested/"]);
    assert!(no_stat.stat_calls.lock().unwrap().is_empty());

    // Without stat_with_version, versioned unknown entries are not statted.
    let mut versioned_meta = MetadataBuilder::unknown();
    versioned_meta.version("v1");
    let no_stat_version = Arc::new(UnknownEntryService {
        entries: vec![oio::Entry::new("alias", versioned_meta.build()).with_symlink(true)],
        support_stat_version: false,
        ..UnknownEntryService::new(true)
    });
    let op = Operator::from_parts(OperationContext::default(), no_stat_version.clone())
        .layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("*/").versions(true).await?;
    assert!(entries.is_empty());
    assert!(no_stat_version.stat_calls.lock().unwrap().is_empty());

    // Non-NotFound stat errors propagate cleanly.
    let mut failing = UnknownEntryService::new(false);
    failing
        .stat_results
        .insert("alias".to_owned(), Err(ErrorKind::PermissionDenied));
    let op = Operator::from_parts(OperationContext::default(), Arc::new(failing))
        .layer(SimulateLayer::default());
    let err = op.list_with("/").glob("alias/").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    Ok(())
}

#[tokio::test]
async fn glob_resolve_dir_preserves_order_across_executors_and_skips_returned_dirs() -> Result<()> {
    // Unsorted traversal order must remain identical across sequential, eager, and idle executors
    // when unknown dir/file/dangling entries interleave with real directories.
    let executors = [
        Executor::with(()),
        Executor::with(EagerExecutor),
        Executor::with(IdleExecutor(Mutex::default())),
    ];
    let mut observed = Vec::new();
    for executor in executors {
        let inner = Arc::new(UnknownEntryService {
            entries: vec![
                oio::Entry::new("b/", MetadataBuilder::dir().build()),
                oio::Entry::new("b/x.jpg", MetadataBuilder::file(0).build()),
                oio::Entry::new("dangling", MetadataBuilder::unknown().build()).with_symlink(true),
                oio::Entry::new("alias", MetadataBuilder::unknown().build()).with_symlink(true),
                oio::Entry::new("link_file", MetadataBuilder::unknown().build()).with_symlink(true),
                oio::Entry::new("a/", MetadataBuilder::dir().build()),
                oio::Entry::new("a/y.jpg", MetadataBuilder::file(0).build()),
            ],
            ..UnknownEntryService::new(false)
        });
        let ctx = OperationContext::default().with_executor(executor);
        let op = Operator::from_parts(ctx, inner).layer(SimulateLayer::default());
        let paths: Vec<_> = op
            .list_with("/")
            .glob("*/**")
            .await?
            .into_iter()
            .map(|e| e.path().to_owned())
            .collect();
        observed.push(paths);
    }
    let expected = ["b/", "b/x.jpg", "alias/", "a/", "a/y.jpg"];
    for paths in observed {
        assert_eq!(paths, expected);
    }

    // If an implied directory was already emitted from an earlier child key,
    // a subsequent Unknown entry at the same path must not trigger a redundant stat.
    let dedup = Arc::new(UnknownEntryService {
        entries: vec![
            oio::Entry::new("t/child.txt", MetadataBuilder::file(0).build()),
            oio::Entry::new("t", MetadataBuilder::unknown().build()).with_symlink(true),
        ],
        stat_results: std::collections::HashMap::from([("t".to_owned(), Ok(EntryMode::DIR))]),
        ..UnknownEntryService::new(true)
    });
    let op = Operator::from_parts(OperationContext::default(), dedup.clone())
        .layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("**/").await?;
    assert_eq!(entries.iter().map(Entry::path).collect::<Vec<_>>(), ["t/"]);
    assert!(
        dedup.stat_calls.lock().unwrap().is_empty(),
        "already-returned implied directory should not be statted"
    );

    // Pre-resolved directory symlinks (e.g. start_after listings) match as
    // directories without descending into symlink targets.
    let pre_resolved = Arc::new(UnknownEntryService {
        entries: vec![
            oio::Entry::new("alias/", MetadataBuilder::dir().build()).with_symlink(true),
            oio::Entry::new("alias/inside.txt", MetadataBuilder::file(0).build()),
        ],
        ..UnknownEntryService::new(false)
    });
    let op = Operator::from_parts(OperationContext::default(), pre_resolved.clone())
        .layer(SimulateLayer::default());
    let entries = op.list_with("/").glob("alias/**").await?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["alias/"]
    );
    assert_eq!(
        *pre_resolved.list_requests.lock().unwrap(),
        ["/"].as_slice()
    );
    assert!(pre_resolved.stat_calls.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn directory_glob_skips_stat_for_ordinary_keys() -> Result<()> {
    let mut service = UnknownEntryService::new(false);
    service.entries = vec![oio::Entry::new("key", MetadataBuilder::unknown().build())];
    service
        .stat_results
        .insert("key".to_owned(), Ok(EntryMode::FILE));
    let service = Arc::new(service);
    let op = Operator::from_parts(OperationContext::default(), service.clone())
        .layer(SimulateLayer::default());

    assert!(op.list_with("/").glob("*/").await?.is_empty());
    assert_eq!(*service.stat_calls.lock().unwrap(), Vec::<String>::new());

    // Conversely, a symlink-flagged Unknown entry matching `*/` resolves via one `stat`.
    let mut symlink_service = UnknownEntryService::new(false);
    symlink_service.entries =
        vec![oio::Entry::new("alias", MetadataBuilder::unknown().build()).with_symlink(true)];
    symlink_service.stat_results =
        std::collections::HashMap::from([("alias".to_owned(), Ok(EntryMode::DIR))]);
    let symlink_service = Arc::new(symlink_service);
    let symlink_op = Operator::from_parts(OperationContext::default(), symlink_service.clone())
        .layer(SimulateLayer::default());
    let matched = symlink_op.list_with("/").glob("*/").await?;
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].path(), "alias/");
    assert_eq!(matched[0].metadata().mode(), EntryMode::DIR);
    assert_eq!(*symlink_service.stat_calls.lock().unwrap(), vec!["alias"]);

    for recursive in [false, true] {
        let mut many = UnknownEntryService::new(recursive);
        many.entries = (0..32)
            .map(|i| oio::Entry::new(&format!("key_{i}"), MetadataBuilder::unknown().build()))
            .collect();
        many.stat_results = (0..32)
            .map(|i| (format!("key_{i}"), Ok(EntryMode::FILE)))
            .collect();
        let many = Arc::new(many);
        let op = Operator::from_parts(OperationContext::default(), many.clone())
            .layer(SimulateLayer::default());

        for pattern in ["*/", "**/"] {
            assert!(op.list_with("/").glob(pattern).await?.is_empty());
            assert_eq!(
                *many.stat_calls.lock().unwrap(),
                Vec::<String>::new(),
                "recursive={recursive}, pattern={pattern}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn retry_directory_symlink_stat() -> Result<()> {
    for (recursive, pattern) in [(false, "*/"), (true, "**/")] {
        let mut fixture = UnknownEntryService::new(recursive);
        fixture.entries = vec![
            oio::Entry::new("retry_alias", MetadataBuilder::unknown().build()).with_symlink(true),
            oio::Entry::new("real/", MetadataBuilder::dir().build()),
        ];
        fixture
            .stat_results
            .insert("retry_alias".into(), Ok(EntryMode::DIR));
        fixture
            .fail_once_stat
            .lock()
            .unwrap()
            .insert("retry_alias".into());
        let fixture = Arc::new(fixture);
        let service = SimulateLayer::default().apply_service(fixture.clone());
        let args = options::ListOptions {
            glob: Some(pattern.into()),
            ..Default::default()
        };
        let mut lister = service.list(&OperationContext::default(), "/", args.into())?;
        assert!(lister.next().await.unwrap_err().is_temporary());
        assert_eq!(
            lister.next().await?.as_ref().map(|e| e.path()),
            Some("retry_alias/")
        );
        assert_eq!(
            lister.next().await?.as_ref().map(|e| e.path()),
            Some("real/")
        );
        assert!(lister.next().await?.is_none());
        assert_eq!(
            *fixture.stat_calls.lock().unwrap(),
            vec!["retry_alias", "retry_alias"],
            "recursive={recursive}, pattern={pattern}"
        );
    }

    // FilteredLister must also retain a symlink candidate with an implied parent
    // across a temporary stat failure without emitting the parent early or
    // statting again after promotion.
    let mut nested = UnknownEntryService::new(true);
    nested.entries = vec![
        oio::Entry::new(
            "only_unknown/retry_alias",
            MetadataBuilder::unknown().build(),
        )
        .with_symlink(true),
    ];
    nested
        .stat_results
        .insert("only_unknown/retry_alias".into(), Ok(EntryMode::DIR));
    nested
        .fail_once_stat
        .lock()
        .unwrap()
        .insert("only_unknown/retry_alias".into());
    let nested = Arc::new(nested);
    let service = SimulateLayer::default().apply_service(nested.clone());
    let args = options::ListOptions {
        glob: Some("**/".into()),
        ..Default::default()
    };
    let mut lister = service.list(&OperationContext::default(), "/", args.into())?;
    assert!(lister.next().await.unwrap_err().is_temporary());
    assert_eq!(
        lister.next().await?.as_ref().map(|e| e.path()),
        Some("only_unknown/")
    );
    assert_eq!(
        lister.next().await?.as_ref().map(|e| e.path()),
        Some("only_unknown/retry_alias/")
    );
    assert!(lister.next().await?.is_none());
    assert_eq!(
        *nested.stat_calls.lock().unwrap(),
        vec!["only_unknown/retry_alias", "only_unknown/retry_alias"]
    );
    Ok(())
}

#[tokio::test]
async fn glob_skips_unresolvable_symlink_stat_errors() -> Result<()> {
    for (recursive, pattern) in [(false, "*/"), (true, "**/")] {
        let mut fixture = UnknownEntryService::new(recursive);
        fixture.entries = vec![
            oio::Entry::new("dangling", MetadataBuilder::unknown().build()).with_symlink(true),
            oio::Entry::new("not_dir", MetadataBuilder::unknown().build()).with_symlink(true),
            oio::Entry::new("loop_link", MetadataBuilder::unknown().build()).with_symlink(true),
            oio::Entry::new("real/", MetadataBuilder::dir().build()),
        ];
        fixture
            .stat_results
            .insert("dangling".into(), Err(ErrorKind::NotFound));
        fixture
            .stat_results
            .insert("not_dir".into(), Err(ErrorKind::NotADirectory));
        if let Some(code) = SYMLINK_LOOP_OS_ERROR {
            fixture.stat_os_errors.insert("loop_link".into(), code);
        } else {
            fixture
                .stat_results
                .insert("loop_link".into(), Err(ErrorKind::NotFound));
        }

        let op = Operator::from_parts(OperationContext::default(), Arc::new(fixture))
            .layer(SimulateLayer::default());
        let paths: Vec<_> = op
            .list_with("/")
            .glob(pattern)
            .await?
            .into_iter()
            .map(|e| e.path().to_owned())
            .collect();
        assert_eq!(paths, ["real/"], "recursive={recursive}, pattern={pattern}");

        // PermissionDenied and non-loop Unexpected errors must still propagate.
        for kind in [ErrorKind::PermissionDenied, ErrorKind::Unexpected] {
            let mut failing = UnknownEntryService::new(recursive);
            failing.entries = vec![
                oio::Entry::new("broken", MetadataBuilder::unknown().build()).with_symlink(true),
            ];
            failing.stat_results.insert("broken".into(), Err(kind));
            let op = Operator::from_parts(OperationContext::default(), Arc::new(failing))
                .layer(SimulateLayer::default());
            let err = op.list_with("/").glob(pattern).await.unwrap_err();
            assert_eq!(err.kind(), kind);
        }
    }
    Ok(())
}

#[derive(Debug)]
struct ListFixture {
    requests: Mutex<Vec<(String, OpList)>>,
    entries: Vec<oio::Entry>,
    native_glob: bool,
    denied: Option<&'static str>,
    recursive: bool,
    tree: bool,
    fail_after: Option<(&'static str, usize)>,
    stalled: Option<&'static str>,
    pages: Option<paging::FixturePages>,
}

impl ListFixture {
    fn new(paths: &[&str]) -> Self {
        Self {
            requests: Mutex::default(),
            entries: paths
                .iter()
                .map(|path| oio::Entry::new(path, MetadataBuilder::file(0).build()))
                .collect(),
            native_glob: false,
            denied: None,
            recursive: false,
            tree: false,
            fail_after: None,
            stalled: None,
            pages: None,
        }
    }

    fn tree(paths: &[&str]) -> Self {
        let entries = paths
            .iter()
            .map(|path| {
                let metadata = if path.ends_with('/') {
                    MetadataBuilder::dir()
                } else {
                    MetadataBuilder::file(0)
                };
                oio::Entry::new(path, metadata.build())
            })
            .collect();
        Self {
            entries,
            tree: true,
            ..Self::new(&[])
        }
    }
}

impl Service for ListFixture {
    type Reader = ();
    type Writer = ();
    type Lister = oio::Lister;
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("test")
    }

    fn capability(&self) -> Capability {
        Capability::new()
            .with_list(true)
            .with_list_with_glob(self.native_glob)
            .with_list_with_recursive(self.recursive)
            .with_list_with_start_after(true)
            .with_list_with_versions(true)
            .with_list_with_deleted(true)
    }

    fn hints(&self) -> Hints {
        Hints::new()
    }

    fn list(&self, _: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let recursive = args.recursive();
        self.requests.lock().unwrap().push((path.to_owned(), args));
        if self.denied == Some(path) {
            return Err(Error::new(ErrorKind::PermissionDenied, "denied"));
        }
        let entries = self.entries.iter().filter(|entry| {
            (recursive && !self.tree)
                || relative_child(entry.path(), path)
                    .is_some_and(|rel| recursive || !rel.trim_end_matches('/').contains('/'))
        });
        if let Some(pages) = &self.pages {
            return Ok(pages.lister(path, entries.cloned().collect()));
        }
        let failure = self
            .fail_after
            .filter(|(directory, _)| *directory == path)
            .map(|(_, count)| count);
        Ok(Box::new(TestLister {
            entries: entries.cloned().collect(),
            fail_after: failure,
            stalled: self.stalled == Some(path),
        }))
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        unreachable!()
    }

    async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
        unreachable!()
    }

    fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
        unreachable!()
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        unreachable!()
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        unreachable!()
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        unreachable!()
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        unreachable!()
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        unreachable!()
    }
}

struct TestLister {
    entries: VecDeque<oio::Entry>,
    fail_after: Option<usize>,
    stalled: bool,
}

impl List for TestLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if self.stalled {
            return std::future::pending().await;
        }
        if self.fail_after == Some(0) {
            return Err(Error::new(ErrorKind::Unexpected, "list failed"));
        }
        Ok(self.next_buffered(oio::BufferedEntries))
    }

    fn next_buffered(&mut self, _: oio::BufferedEntries) -> Option<oio::Entry> {
        if self.stalled || self.fail_after == Some(0) {
            return None;
        }
        let entry = self.entries.pop_front()?;
        if let Some(remaining) = &mut self.fail_after {
            *remaining -= 1;
        }
        Some(entry)
    }
}
