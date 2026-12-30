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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use opendal_core::ErrorKind;
use opendal_core::Operator;
use opendal_service_persy::Persy;
use tokio::sync::Barrier;
use tokio::sync::oneshot;

/// Temporary directory removed together with its contents when dropped.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);

        let path = std::env::temp_dir().join(format!(
            "opendal-persy-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("create temporary directory");

        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn build_operator(datafile: &Path, segment: &str, index: &str) -> Operator {
    Operator::new(
        Persy::default()
            .datafile(datafile.to_str().expect("datafile path is UTF-8"))
            .segment(segment)
            .index(index),
    )
    .expect("build operator")
}

#[tokio::test]
async fn overwrite_replaces_record_instead_of_leaking() {
    let dir = TempDir::new();
    let datafile = dir.path().join("db.persy");
    let op = build_operator(&datafile, "data", "index");

    for round in 0..20 {
        op.write("k", format!("value-{round}")).await.unwrap();
    }
    assert_eq!(op.read("k").await.unwrap().to_vec(), b"value-19");

    drop(op);

    let persy = persy::OpenOptions::new().open(&datafile).unwrap();
    assert_eq!(persy.scan("data").unwrap().count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_delete_is_idempotent() {
    let dir = TempDir::new();
    let datafile = dir.path().join("db.persy");
    let op = Arc::new(build_operator(&datafile, "data", "index"));

    for round in 0..8 {
        op.write("k", format!("value-{round}")).await.unwrap();

        let mut deletes = Vec::new();
        for _ in 0..16 {
            let op = op.clone();
            deletes.push(tokio::spawn(async move { op.delete("k").await }));
        }
        for delete in deletes {
            delete.await.unwrap().unwrap();
        }
    }
}

#[tokio::test]
async fn overwriting_rename_persists_without_leaking_records() {
    let dir = TempDir::new();
    let datafile = dir.path().join("db.persy");
    let op = build_operator(&datafile, "data", "index");

    op.write("to", "original").await.unwrap();
    for round in 0..20 {
        op.write("from", format!("value-{round}")).await.unwrap();
        op.rename("from", "to").await.unwrap();
        assert!(!op.exists("from").await.unwrap());
    }
    let err = op.rename("from", "to").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);
    drop(op);

    let persy = persy::OpenOptions::new().open(&datafile).unwrap();
    assert_eq!(persy.scan("data").unwrap().count(), 1);
    drop(persy);

    let op = build_operator(&datafile, "data", "index");
    assert!(!op.exists("from").await.unwrap());
    assert_eq!(op.read("to").await.unwrap().to_vec(), b"value-19");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_rename_if_not_exists_preserves_losing_sources() {
    let dir = TempDir::new();
    let datafile = dir.path().join("db.persy");
    let op = build_operator(&datafile, "data", "index");

    for round in 0..8 {
        let sources = ["a", "b", "c", "d"];
        let start = Arc::new(Barrier::new(sources.len()));
        let mut renames = Vec::new();
        for from in sources {
            op.write(from, format!("{from}-{round}")).await.unwrap();
            let op = op.clone();
            let start = start.clone();
            renames.push(tokio::spawn(async move {
                start.wait().await;
                let result = op.rename_with(from, "to").if_not_exists(true).await;
                (from, result)
            }));
        }

        let mut winner = None;
        for rename in renames {
            let (from, result) = rename.await.unwrap();
            match result {
                Ok(()) => {
                    assert!(winner.is_none(), "multiple renames succeeded");
                    winner = Some(from);
                    assert!(!op.exists(from).await.unwrap());
                }
                Err(err) => {
                    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
                    assert_eq!(
                        op.read(from).await.unwrap().to_vec(),
                        format!("{from}-{round}").as_bytes()
                    );
                }
            }
        }
        let winner = winner.expect("one rename must succeed");
        assert_eq!(
            op.read("to").await.unwrap().to_vec(),
            format!("{winner}-{round}").as_bytes()
        );
        op.delete("to").await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_reads_during_overwriting_rename() {
    let dir = TempDir::new();
    let datafile = dir.path().join("db.persy");
    let op = build_operator(&datafile, "data", "index");

    op.write("to", "destination").await.unwrap();
    for round in 0..32 {
        let source = format!("source-{round}");
        op.write("from", source.clone()).await.unwrap();
        let (ready, started) = oneshot::channel();
        let done = Arc::new(AtomicBool::new(false));
        let writer_done = done.clone();
        let reader = op.clone();
        let reads = tokio::spawn(async move {
            assert_eq!(reader.read("to").await.unwrap().to_vec(), b"destination");
            ready.send(()).unwrap();
            while !writer_done.load(Ordering::Acquire) {
                let to = reader.read("to").await.unwrap().to_vec();
                assert!(to == b"destination" || to == source.as_bytes());
                match reader.read("from").await {
                    Ok(from) => {
                        assert_eq!(from.to_vec(), source.as_bytes());
                        assert_eq!(to, b"destination");
                    }
                    Err(err) => assert_eq!(err.kind(), ErrorKind::NotFound),
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(reader.read("to").await.unwrap().to_vec(), b"destination");
            assert_eq!(
                reader.read("from").await.unwrap_err().kind(),
                ErrorKind::NotFound
            );
        });

        started.await.unwrap();
        op.rename("from", "to").await.unwrap();
        // A stale source ID must never expose a subsequent write to the destination.
        op.write("to", "destination").await.unwrap();
        done.store(true, Ordering::Release);
        reads.await.unwrap();
    }
}

#[tokio::test]
async fn build_initializes_new_segment_and_index_in_existing_datafile() {
    let dir = TempDir::new();
    let datafile = dir.path().join("db.persy");

    {
        let op = build_operator(&datafile, "s1", "i1");
        op.write("k", "value-1").await.unwrap();
        assert_eq!(op.read("k").await.unwrap().to_vec(), b"value-1");
    }

    {
        let op = build_operator(&datafile, "s2", "i2");
        op.write("k", "value-2").await.unwrap();
        assert_eq!(op.read("k").await.unwrap().to_vec(), b"value-2");
    }
}
