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

use opendal_core::ErrorKind;
use opendal_core::Operator;
use opendal_core::raw::oio::List;
use opendal_service_sftp::Sftp;

fn fixture_operator() -> Option<Operator> {
    if std::env::var("OPENDAL_TEST").as_deref() != Ok("sftp") {
        eprintln!("requires the OpenSSH SFTP behavior fixture");
        return None;
    }
    let options = std::env::vars().filter_map(|(key, value)| {
        let key = key.strip_prefix("OPENDAL_SFTP_")?;
        (value != "__OPENDAL_TEST_UNSET__").then(|| (key.to_ascii_lowercase(), value))
    });
    Some(Operator::from_iter::<Sftp>(options).unwrap())
}

fn unique_path(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{}-{nanos}", std::process::id())
}

#[tokio::test]
async fn reader_writes_honor_exclusive_create_and_empty_truncation() {
    let Some(op) = fixture_operator() else {
        return;
    };
    let path = unique_path("reader-write");
    let source = Operator::new(opendal_core::services::Memory::default()).unwrap();
    source.write("input", "_abcdef_").await.unwrap();
    let reader = source.reader("input").await.unwrap();

    op.write_with(&path, (reader.clone(), 1..7))
        .chunk(2)
        .if_not_exists(true)
        .await
        .unwrap();
    let err = op
        .write_with(&path, (reader.clone(), 3..3))
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(op.read(&path).await.unwrap().to_vec(), b"abcdef");

    op.write(&path, (reader, 3..3)).await.unwrap();
    assert_eq!(op.stat(&path).await.unwrap().content_length(), 0);
    op.delete(&path).await.unwrap();
}

#[tokio::test]
async fn conditional_rename_distinguishes_file_and_directory_collisions() {
    let Some(op) = fixture_operator() else {
        return;
    };
    let src = unique_path("rename-src");
    let dir = unique_path("rename-dir");
    let dst = format!("{dir}/file");
    op.write(&src, "new").await.unwrap();
    op.write(&dst, "old").await.unwrap();

    for (path, kind) in [
        (&dst, ErrorKind::ConditionNotMatch),
        (&dir, ErrorKind::IsADirectory),
    ] {
        let err = op
            .rename_with(&src, path)
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), kind, "{err:?}");
        assert_eq!(op.read(&src).await.unwrap().to_vec(), b"new");
        assert_eq!(op.read(&dst).await.unwrap().to_vec(), b"old");
    }

    // Ordinary rename still uses the OpenSSH replacement extension.
    op.rename(&src, &dst).await.unwrap();
    assert_eq!(op.read(&dst).await.unwrap().to_vec(), b"new");
    op.delete(&dst).await.unwrap();
    op.delete(&format!("{dir}/")).await.unwrap();
}

#[tokio::test]
async fn directory_load_releases_the_checkout_before_yielding() {
    let Some(op) = fixture_operator() else {
        return;
    };
    let dir = format!("{}/", unique_path("batch"));
    // OpenSSH returns at most 100 names per READDIR.
    let mut expected = vec![dir.clone()];
    for i in 0..150 {
        let path = format!("{dir}{i}");
        op.write(&path, "data").await.unwrap();
        expected.push(path);
    }
    let new_listing = || {
        op.base_service()
            .list_dyn(op.base_context(), &dir, Default::default())
            .unwrap()
    };
    let mut listing = new_listing();
    // The current-thread runtime cannot deliver a reply during the first
    // poll. Cancel the load and retry on the same service lister.
    assert!(futures::poll!(Box::pin(listing.next())).is_pending());
    let mut actual = Vec::new();
    while let Some(entry) = listing.next().await.unwrap() {
        actual.push(entry.path().to_owned());
    }
    // A walker can keep a parent lister at every depth. Holding as many
    // listers as pool slots must still leave room for another operation.
    let mut held = Vec::new();
    for _ in 0..64 {
        let mut listing = new_listing();
        assert!(listing.next().await.unwrap().is_some());
        held.push(listing);
    }
    let meta = tokio::time::timeout(std::time::Duration::from_secs(5), op.stat(&expected[1]))
        .await
        .expect("paused listers exhausted the pool")
        .unwrap();
    assert!(meta.is_file());
    drop(held);
    for path in expected.iter().rev() {
        op.delete(path).await.unwrap();
    }
    expected.sort();
    actual.sort();
    assert_eq!(actual, expected);
}
