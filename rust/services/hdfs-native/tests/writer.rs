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
use std::ops::Range;
use std::sync::Arc;

use opendal_core::options::WriteOptions;
use opendal_core::raw::oio::ReadStream;
use opendal_core::raw::{OpWrite, RpRead, oio};
use opendal_core::{Buffer, BytesRange, Error, ErrorKind, Operator, Result};
use opendal_service_hdfs_native::HdfsNative;

struct Source<R>(fn() -> R);

impl<R: ReadStream + 'static> oio::StreamRead for Source<R> {
    async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        Ok((RpRead::default(), Box::new((self.0)())))
    }
}

fn source<R: ReadStream + 'static>(open: fn() -> R) -> Arc<dyn oio::ReadDyn> {
    Arc::new(oio::StreamReader::new(Source(open)))
}

struct FixedChunks(Vec<Buffer>);

impl ReadStream for FixedChunks {
    async fn read(&mut self) -> Result<Buffer> {
        if self.0.is_empty() {
            Ok(Buffer::new())
        } else {
            Ok(self.0.remove(0))
        }
    }
}

struct FailOnEof(Option<Buffer>);

impl ReadStream for FailOnEof {
    async fn read(&mut self) -> Result<Buffer> {
        if let Some(bs) = self.0.take() {
            Ok(bs)
        } else {
            Err(Error::new(ErrorKind::Unexpected, "eof verification failed"))
        }
    }
}

fn unreachable_operator() -> Operator {
    // Bind and drop a listener so any connection attempt is refused locally
    // instead of reaching a real HDFS cluster.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("hdfs://{}", listener.local_addr().unwrap());
    drop(listener);

    // Keep a failed connection attempt short so this test fails fast if
    // any operation starts initializing the writer unexpectedly.
    let options = HashMap::from([
        (
            "dfs.client.failover.max.attempts".to_string(),
            "0".to_string(),
        ),
        (
            "dfs.client.failover.sleep.base.millis".to_string(),
            "0".to_string(),
        ),
    ]);

    Operator::new(
        HdfsNative::default()
            .name_node(&endpoint)
            .root("/tmp/opendal")
            .options(options),
    )
    .unwrap()
}

#[tokio::test]
async fn abort_unused_writer_does_not_connect() {
    let op = unreachable_operator();
    let mut writer = op.writer("new-dir/nested/file.txt").await.unwrap();

    let err = writer.abort().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    // Aborting an unused writer also poisons it so a later close does not connect.
    let err = writer.close().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected);
}

#[tokio::test]
async fn write_source_validation_and_missing_source_do_not_connect() {
    let op = unreachable_operator();

    let mem = Operator::new(opendal_core::services::Memory::default()).unwrap();
    mem.write("input", "abcdef").await.unwrap();
    let reader = mem.reader("input").await.unwrap();

    // Exercise HdfsNativeLazyWriter::write_source directly for append and inverted range.
    let mut append_opts = WriteOptions::default();
    append_opts.append = true;
    let (append_args, _) = OpWrite::from_options(&op.info().capability(), append_opts).unwrap();
    let mut append_writer = op
        .base_service()
        .write_dyn(op.base_context(), "dest", append_args)
        .unwrap();
    let err = append_writer
        .write_source_dyn(Arc::new(()), 0..6)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    let mut raw_writer = op
        .base_service()
        .write_dyn(op.base_context(), "dest", OpWrite::new())
        .unwrap();
    let err = raw_writer
        .write_source_dyn(Arc::new(()), Range { start: 4, end: 2 })
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

    // Out-of-bounds source range fails before opening the HDFS destination.
    let err = op.write("dest", (reader, 10..20)).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);

    // Missing source file fails with NotFound before opening the HDFS destination.
    let missing_reader = mem.reader("missing").await.unwrap();
    let err = op.write("dest", (missing_reader, 0..4)).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::NotFound);

    // Single-chunk oversized, empty-EOF, and trailing-EOF-error sources fail and poison
    // before touching HDFS.
    let short_reader = source(|| FixedChunks(vec![]));
    let mut w = op
        .base_service()
        .write_dyn(op.base_context(), "dest", OpWrite::new())
        .unwrap();
    assert_eq!(
        w.write_source_dyn(short_reader, 0..4)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Unexpected
    );
    assert_eq!(
        w.close_dyn().await.unwrap_err().kind(),
        ErrorKind::Unexpected
    );

    let overlong_reader = source(|| FixedChunks(vec![Buffer::from("abcd"), Buffer::from("extra")]));
    let mut w = op
        .base_service()
        .write_dyn(op.base_context(), "dest", OpWrite::new())
        .unwrap();
    assert_eq!(
        w.write_source_dyn(overlong_reader, 0..4)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Unexpected
    );
    assert_eq!(
        w.close_dyn().await.unwrap_err().kind(),
        ErrorKind::Unexpected
    );

    let eof_err_reader = source(|| FailOnEof(Some(Buffer::from("abcd"))));
    let mut w = op
        .base_service()
        .write_dyn(op.base_context(), "dest", OpWrite::new())
        .unwrap();
    assert_eq!(
        w.write_source_dyn(eof_err_reader, 0..4)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::Unexpected
    );
    assert_eq!(
        w.close_dyn().await.unwrap_err().kind(),
        ErrorKind::Unexpected
    );
}

fn fixture_operator() -> Operator {
    let root = std::env::var("OPENDAL_HDFS_NATIVE_ROOT").unwrap();
    let name_node = std::env::var("OPENDAL_HDFS_NATIVE_NAME_NODE").unwrap();

    Operator::new(HdfsNative::default().root(&root).name_node(&name_node)).unwrap()
}

fn unique_path(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{}-{nanos}", std::process::id())
}

#[tokio::test]
#[ignore = "requires the HDFS cluster from fixtures/hdfs/docker-compose-hdfs-cluster.yml"]
async fn abort_unused_writer_preserves_existing_file() {
    let op = fixture_operator();
    let dir = unique_path("abort-unused-existing");
    let path = format!("{dir}/file.txt");
    op.create_dir(&format!("{dir}/")).await.unwrap();
    op.write(&path, "original").await.unwrap();

    let mut writer = op.writer(&path).await.unwrap();

    let err = writer.abort().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert_eq!(op.read(&path).await.unwrap().to_vec(), b"original");

    op.delete_with(&dir).recursive(true).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the HDFS cluster from fixtures/hdfs/docker-compose-hdfs-cluster.yml"]
async fn abort_unused_writer_does_not_create_path() {
    let op = fixture_operator();
    let dir = unique_path("abort-unused-missing");
    let path = format!("{dir}/new-dir/nested/file.txt");

    let mut writer = op.writer(&path).await.unwrap();

    let err = writer.abort().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(!op.exists(&dir).await.unwrap());
}
