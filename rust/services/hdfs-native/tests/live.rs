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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use opendal_core::raw::oio::ReadStream;
use opendal_core::raw::{OpWrite, RpRead, oio};
use opendal_core::{Buffer, BytesRange, Error, ErrorKind, Operator, Result};
use opendal_service_hdfs_native::HdfsNative;

fn fixture_operator() -> Option<Operator> {
    if !matches!(
        std::env::var("OPENDAL_TEST").as_deref(),
        Ok("hdfs_native" | "hdfs-native")
    ) {
        eprintln!("requires the HDFS Native behavior fixture");
        return None;
    }
    let options = std::env::vars().filter_map(|(key, value)| {
        let key = key.strip_prefix("OPENDAL_HDFS_NATIVE_")?;
        (value != "__OPENDAL_TEST_UNSET__").then(|| (key.to_ascii_lowercase(), value))
    });
    Some(Operator::from_iter::<HdfsNative>(options).unwrap())
}

fn unique_path(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{}-{nanos}", std::process::id())
}

async fn source(content: Vec<u8>) -> Operator {
    let op = Operator::new(opendal_core::services::Memory::default()).unwrap();
    op.write("input", content).await.unwrap();
    op
}

struct InterruptedSource(Arc<AtomicBool>);

impl oio::StreamRead for InterruptedSource {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let data = Buffer::from("_abcdef_");
        let body = data.slice(range.to_content_range(data.len())?);
        Ok((
            RpRead::default(),
            Box::new(FailOnce {
                body,
                sent: false,
                failed: self.0.clone(),
            }),
        ))
    }
}

/// Yields one byte, then fails with a temporary error the first time.
struct FailOnce {
    body: Buffer,
    sent: bool,
    failed: Arc<AtomicBool>,
}

impl ReadStream for FailOnce {
    async fn read(&mut self) -> Result<Buffer> {
        if self.failed.load(Ordering::SeqCst) {
            return self.body.read().await;
        }
        if self.sent {
            self.failed.store(true, Ordering::SeqCst);
            return Err(Error::new(ErrorKind::Unexpected, "source interrupted").set_temporary());
        }
        self.sent = true;
        Ok(self.body.read().await?.slice(..1))
    }
}

#[tokio::test]
async fn reader_writes_stream_the_exact_range() {
    let Some(op) = fixture_operator() else {
        return;
    };
    let content: Vec<u8> = (0..3 * 1024 * 1024 + 7).map(|i| (i % 251) as u8).collect();
    let reader = source(content.clone()).await.reader("input").await.unwrap();
    let path = unique_path("reader-write");
    let copy_path = unique_path("reader-write-copy");
    let range = 5..content.len() as u64 - 3;
    let expected = &content[5..content.len() - 3];

    op.write_with(&path, (reader.clone(), range.clone()))
        .if_not_exists(true)
        .await
        .unwrap();
    assert!(op.read(&path).await.unwrap().to_vec() == expected);

    // Conditional create rejects an existing destination (both non-empty and empty ranges).
    let err = op
        .write_with(&path, (reader.clone(), 0..10))
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    let err = op
        .write_with(&path, (reader.clone(), 3..3))
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert!(op.read(&path).await.unwrap().to_vec() == expected);

    // Chunked streaming overwrites cleanly.
    op.write_with(&path, (reader.clone(), range))
        .chunk(1024 * 1024)
        .await
        .unwrap();
    assert!(op.read(&path).await.unwrap().to_vec() == expected);

    // Streaming from an HDFS Native reader into another HDFS Native path.
    let hdfs_reader = op.reader(&path).await.unwrap();
    op.write(&copy_path, (hdfs_reader, 10..1024)).await.unwrap();
    assert_eq!(
        op.read(&copy_path).await.unwrap().to_vec(),
        expected[10..1024]
    );

    // Empty range creates an empty file.
    op.write(&path, (reader, 3..3)).await.unwrap();
    assert_eq!(op.stat(&path).await.unwrap().content_length(), 0);

    op.delete(&path).await.unwrap();
    op.delete(&copy_path).await.unwrap();
}

#[tokio::test]
async fn interrupted_source_resumes_without_repeating_bytes() {
    let Some(op) = fixture_operator() else {
        return;
    };
    let path = unique_path("reader-resume");

    let failed = Arc::new(AtomicBool::new(false));
    let reader = Arc::new(oio::StreamReader::new(InterruptedSource(failed.clone())));
    let mut writer = op
        .base_service()
        .write_dyn(op.base_context(), &path, OpWrite::new())
        .unwrap();

    let err = writer
        .write_source_dyn(reader.clone(), 1..7)
        .await
        .unwrap_err();
    assert!(err.is_temporary(), "{err:?}");
    assert!(failed.load(Ordering::SeqCst));

    // Nothing may commit or follow a partly sent range except its retry.
    writer.close_dyn().await.unwrap_err();
    writer.write_dyn(Buffer::from("x")).await.unwrap_err();
    writer
        .write_source_dyn(reader.clone(), 1..6)
        .await
        .unwrap_err();

    writer.write_source_dyn(reader, 1..7).await.unwrap();
    writer.write_dyn(Buffer::from("!")).await.unwrap();
    writer.close_dyn().await.unwrap();
    assert_eq!(op.read(&path).await.unwrap().to_vec(), b"abcdef!");
    op.delete(&path).await.unwrap();
}

#[tokio::test]
async fn failed_source_before_open_preserves_existing_file() {
    let Some(op) = fixture_operator() else {
        return;
    };
    let path = unique_path("reader-preserve");
    op.write(&path, "original").await.unwrap();

    let missing_reader = Operator::new(opendal_core::services::Memory::default())
        .unwrap()
        .reader("missing")
        .await
        .unwrap();
    let err = op.write(&path, (missing_reader, 0..4)).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);
    assert_eq!(op.read(&path).await.unwrap().to_vec(), b"original");

    op.delete(&path).await.unwrap();
}
