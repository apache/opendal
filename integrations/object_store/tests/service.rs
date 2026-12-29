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

use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures::channel::{mpsc, oneshot};
use futures::future::join_all;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, UploadPart,
};
use object_store_opendal::{ObjectStoreBuilder, OpendalStore};
use opendal::layers::CapabilityOverrideLayer;
use opendal::options::{ReadOptions, StatOptions};
use opendal::raw::BoxedStaticFuture;
use opendal::{ErrorKind, Execute, Executor, Operator};
use tempfile::TempDir;

fn object_stores(root: &TempDir) -> [Arc<dyn ObjectStore>; 2] {
    [
        Arc::new(InMemory::new()),
        Arc::new(LocalFileSystem::new_with_prefix(root.path()).unwrap()),
    ]
}

/// Build an operator that uploads each write as a part, whatever its size.
fn unbuffered_operator(store: Arc<dyn ObjectStore>) -> opendal::Result<Operator> {
    let layer = CapabilityOverrideLayer::from_overrides("write_multi_min_size=none")?;
    Ok(Operator::new(ObjectStoreBuilder::new(store))?.layer(layer))
}

#[tokio::test]
async fn test_read_and_stat_preserve_sdk_attributes() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let op = Operator::new(ObjectStoreBuilder::new(store.clone()))?;
    let path = Path::from("file.txt");
    let attributes = Attributes::from_iter([
        (Attribute::CacheControl, "no-cache"),
        (Attribute::ContentDisposition, "attachment"),
        (Attribute::ContentEncoding, "identity"),
        (Attribute::ContentLanguage, "fr-CA, en"),
        (Attribute::ContentType, "text/plain"),
        (Attribute::StorageClass, "STANDARD"),
        (Attribute::Metadata("Owner".into()), "OpenDAL"),
        (Attribute::Metadata("empty".into()), ""),
    ]);
    store
        .put_opts(&path, "abcdef".into(), attributes.into())
        .await?;

    let sdk_head = store
        .get_opts(&path, GetOptions::new().with_head(true))
        .await?;
    let sdk_read = store
        .get_opts(&path, GetOptions::new().with_range(Some(1..4)))
        .await?;
    let stat = op.stat(path.as_ref()).await?;
    let reader = op.reader(path.as_ref()).await?;
    let mut stream = reader.into_bytes_stream(1..4).await?;
    let read = stream.metadata().await?;
    let bytes = stream.try_collect::<Vec<_>>().await?.concat();
    assert_eq!(bytes, b"bcd");
    for (metadata, sdk) in [(stat, sdk_head), (read, sdk_read)] {
        assert_eq!(metadata.content_length(), sdk.meta.size);
        assert_eq!(metadata.etag(), sdk.meta.e_tag.as_deref());
        assert_eq!(metadata.version(), sdk.meta.version.as_deref());
        for (attribute, value) in [
            (Attribute::CacheControl, metadata.cache_control()),
            (
                Attribute::ContentDisposition,
                metadata.content_disposition(),
            ),
            (Attribute::ContentEncoding, metadata.content_encoding()),
            (Attribute::ContentLanguage, metadata.content_language()),
            (Attribute::ContentType, metadata.content_type()),
        ] {
            let expected = sdk.attributes.get(&attribute).unwrap();
            assert_eq!(value, Some(expected.as_ref()), "{attribute:?}");
        }
        let user_metadata = metadata.user_metadata().unwrap();
        assert_eq!(user_metadata.len(), 2);
        assert_eq!(user_metadata.get("Owner"), Some("OpenDAL"));
        assert_eq!(user_metadata.get("empty"), Some(""));
    }
    Ok(())
}

#[tokio::test]
async fn test_read_and_stat_with_oversized_attributes() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let op = Operator::new(ObjectStoreBuilder::new(store.clone()))?;
    let path = Path::from("file.txt");
    let attributes = Attributes::from_iter([
        (Attribute::ContentType, "text/plain".to_owned()),
        (Attribute::ContentDisposition, "x".repeat(64 * 1024)),
        (Attribute::Metadata("first".into()), "x".repeat(32 * 1024)),
        (Attribute::Metadata("second".into()), "y".repeat(32 * 1024)),
    ]);
    let put = store
        .put_opts(&path, "data".into(), attributes.into())
        .await?;

    let stat = op.stat(path.as_ref()).await?;
    let reader = op.reader(path.as_ref()).await?;
    assert_eq!(reader.read(..).await?.to_bytes(), "data");
    for metadata in [&stat, reader.metadata().unwrap()] {
        assert_eq!(metadata.content_length(), 4);
        assert_eq!(metadata.etag(), put.e_tag.as_deref());
        assert_eq!(metadata.content_type(), Some("text/plain"));
        assert!(metadata.content_disposition().is_none());
        assert!(metadata.user_metadata().is_none());
    }
    Ok(())
}

#[tokio::test]
async fn test_write_content_headers() -> anyhow::Result<()> {
    let store = Arc::new(InMemory::new());
    let op = unbuffered_operator(store.clone())?;
    op.write_with("single", "data")
        .content_encoding("identity")
        .content_language("fr-CA, en")
        .await?;

    let mut writer = op
        .writer_with("multipart")
        .content_encoding("identity")
        .content_language("fr-CA, en")
        .await?;
    writer.write("first").await?;
    writer.write("second").await?;
    writer.close().await?;

    let expected = Attributes::from_iter([
        (Attribute::ContentEncoding, "identity"),
        (Attribute::ContentLanguage, "fr-CA, en"),
    ]);
    for path in ["multipart", "single"] {
        let sdk = store.get_opts(&Path::from(path), GetOptions::new()).await?;
        assert_eq!(sdk.attributes, expected, "{path}");
        let stat = op.stat(path).await?;
        assert_eq!(stat.content_encoding(), Some("identity"), "{path}");
        assert_eq!(stat.content_language(), Some("fr-CA, en"), "{path}");
    }
    Ok(())
}

#[tokio::test]
async fn test_local_rejects_write_content_headers() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    let store = LocalFileSystem::new_with_prefix(root.path())?;
    let op = Operator::new(ObjectStoreBuilder::new(Arc::new(store)))?;
    for write in [
        op.write_with("file", "data").content_language("fr-CA, en"),
        op.write_with("file", "data").content_encoding("identity"),
    ] {
        let error = write.await.unwrap_err();
        assert!(matches!(
            std::error::Error::source(&error).and_then(|e| e.downcast_ref::<object_store::Error>()),
            Some(object_store::Error::NotImplemented { .. })
        ));
        assert!(!op.exists("file").await?);
    }
    Ok(())
}

#[tokio::test]
async fn test_empty_and_serial_multipart_writes() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    for store in object_stores(&root) {
        let op = unbuffered_operator(store.clone())?;
        let ctx = op.context().with_executor(Executor::with(()));
        let op = op.with_context(ctx);
        let mut empty = op.writer("empty.txt").await?;
        empty.close().await?;
        assert_eq!(op.stat("empty.txt").await?.content_length(), 0);
        assert_eq!(store.head(&Path::from("empty.txt")).await?.size, 0);

        let default = op.writer("default.txt").await?;
        let zero = op.writer_with("zero.txt").concurrent(0).await?;
        for (path, mut writer) in [("default.txt", default), ("zero.txt", zero)] {
            writer.write("first").await?;
            writer.write("second").await?;
            writer.close().await?;
            assert_eq!(op.stat(path).await?.content_length(), 11);
            assert_eq!(op.read(path).await?.to_bytes(), "firstsecond");
        }
        assert!(op.info().capability().write_can_multi());
    }
    Ok(())
}

struct PartExecutor(mpsc::UnboundedSender<BoxedStaticFuture<()>>);

impl Execute for PartExecutor {
    fn execute(&self, task: BoxedStaticFuture<()>) {
        self.0.unbounded_send(task).expect("part receiver closed");
    }
}

async fn scheduled_parts(
    store: Arc<dyn ObjectStore>,
    limit: usize,
    upload: impl AsyncFnOnce(Operator) -> anyhow::Result<()>,
) -> anyhow::Result<usize> {
    let scenario = async {
        let (sender, mut tasks) = mpsc::unbounded();
        let op = unbuffered_operator(store)?;
        let ctx = op
            .context()
            .with_executor(Executor::with(PartExecutor(sender)));
        let mut upload = pin!(upload(op.with_context(ctx)));
        let mut held = Vec::with_capacity(limit);
        for _ in 0..limit {
            tokio::select! {
                biased;
                result = &mut upload => {
                    panic!("upload completed before scheduling {limit} parts: {result:?}");
                }
                task = tasks.next() => held.push(task.expect("part sender closed")),
            }
        }
        // Keep every part pending until the writer reaches the scheduling limit.
        assert!(futures::poll!(&mut upload).is_pending());
        held.extend(std::iter::from_fn(|| tasks.next().now_or_never().flatten()));
        let scheduled = held.len();

        let finish_parts = async move {
            join_all(held).await;
            while let Some(task) = tasks.next().await {
                task.await;
            }
        };
        tokio::select! {
            biased;
            result = &mut upload => result?,
            () = finish_parts => panic!("part sender closed before the upload completed"),
        }
        Ok(scheduled)
    };
    tokio::time::timeout(Duration::from_secs(10), scenario).await?
}

#[tokio::test]
async fn test_multipart_part_scheduling() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    let body = b"0123456789ab";
    for store in object_stores(&root) {
        let scheduled = scheduled_parts(store.clone(), 3, async |op| {
            let mut writer = op.writer_with("direct.txt").concurrent(3).await?;
            for part in body.chunks(1) {
                writer.write(part).await?;
            }
            writer.close().await?;
            assert_eq!(op.read("direct.txt").await?.to_vec(), body);
            Ok(())
        })
        .await?;
        assert_eq!(scheduled, 3, "{store}");
    }
    Ok(())
}

#[tokio::test]
async fn test_reverse_multipart_part_scheduling() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    let body = b"0123456789ab";
    for store in object_stores(&root) {
        let mut observed = Vec::new();
        for (override_limit, expected) in [(None, 8), (Some(2), 2)] {
            observed.push(
                scheduled_parts(store.clone(), expected, async |op| {
                    let mut reverse = OpendalStore::new(op);
                    if let Some(limit) = override_limit {
                        reverse = reverse.with_multipart_concurrency(limit);
                    }
                    let path = Path::from("reverse.txt");
                    let mut upload = reverse.put_multipart(&path).await?;
                    for part in body.chunks(1) {
                        upload.put_part(part.into()).await?;
                    }
                    upload.complete().await?;
                    assert_eq!(reverse.get(&path).await?.bytes().await?.as_ref(), body);
                    Ok(())
                })
                .await?,
            );
        }
        assert_eq!(observed, [8, 2], "{store}");
    }
    Ok(())
}

const MIB: usize = 1024 * 1024;

/// Rejects an upload whose parts, except the last, are under 5 MiB, like S3.
#[derive(Debug)]
struct MinPartSizeStore(InMemory);

impl std::fmt::Display for MinPartSizeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MinPartSizeStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for MinPartSizeStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(MinPartSizeUpload {
            inner: self.0.put_multipart_opts(location, opts).await?,
            part_sizes: Vec::new(),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

#[derive(Debug)]
struct MinPartSizeUpload {
    inner: Box<dyn MultipartUpload>,
    part_sizes: Vec<usize>,
}

#[async_trait::async_trait]
impl MultipartUpload for MinPartSizeUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.part_sizes.push(data.content_length());
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let (_, parts) = self.part_sizes.split_last().expect("an upload has parts");
        if parts.iter().any(|size| *size < 5 * MIB) {
            return Err(object_store::Error::Generic {
                store: "MinPartSizeStore",
                source: format!("EntityTooSmall: {:?}", self.part_sizes).into(),
            });
        }
        self.inner.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.inner.abort().await
    }
}

#[tokio::test]
async fn test_small_writes_meet_minimum_part_size() -> anyhow::Result<()> {
    let store = Arc::new(MinPartSizeStore(InMemory::new()));
    let op = Operator::new(ObjectStoreBuilder::new(store))?;

    for (path, chunk, concurrent) in [
        ("default", None, 1),
        ("concurrent", None, 3),
        ("small-chunk", Some(MIB), 1),
    ] {
        let mut writer = op.writer_with(path).concurrent(concurrent);
        if let Some(chunk) = chunk {
            writer = writer.chunk(chunk);
        }
        let mut writer = writer.await?;
        let mut expected = Vec::new();
        for i in 0..12 {
            let body = vec![i; MIB];
            expected.extend_from_slice(&body);
            writer.write(body).await?;
        }
        writer.close().await?;
        assert!(op.read(path).await?.to_vec() == expected, "{path}");
    }
    Ok(())
}

async fn check_conditions(
    op: &Operator,
    path: &str,
    options: StatOptions,
    expected: Result<(), ErrorKind>,
) {
    let mut read_options = ReadOptions::default();
    read_options.range = (1..4).into();
    read_options.if_match = options.if_match.clone();
    read_options.if_none_match = options.if_none_match.clone();
    read_options.if_modified_since = options.if_modified_since;
    read_options.if_unmodified_since = options.if_unmodified_since;
    let stat = op.stat_options(path, options.clone()).await.map(|meta| {
        assert!(meta.is_file());
        assert_eq!(meta.content_length(), 6);
    });
    let read = op.read_options(path, read_options).await.map(|body| {
        assert_eq!(body.to_bytes(), "bcd");
    });
    assert_eq!(
        stat.map_err(|err| err.kind()),
        expected,
        "stat {path} with {options:?}"
    );
    assert_eq!(
        read.map_err(|err| err.kind()),
        expected,
        "read {path} with {options:?}"
    );
}

#[tokio::test]
async fn test_stat_and_read_conditions() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    for store in object_stores(&root) {
        let op = Operator::new(ObjectStoreBuilder::new(store))?;
        op.write("present", "abcdef").await?;
        let meta = op.stat("present").await?;
        let etag = meta.etag().unwrap().to_string();
        let modified = meta.last_modified().unwrap();
        let before = modified - Duration::from_secs(1);
        let if_match = |tag: &str| {
            let mut options = StatOptions::default();
            options.if_match = Some(tag.to_string());
            options
        };
        let if_none_match = |tag: &str| {
            let mut options = StatOptions::default();
            options.if_none_match = Some(tag.to_string());
            options
        };
        let if_modified_since = |time| {
            let mut options = StatOptions::default();
            options.if_modified_since = Some(time);
            options
        };
        let if_unmodified_since = |time| {
            let mut options = StatOptions::default();
            options.if_unmodified_since = Some(time);
            options
        };
        let cases = [
            (if_match(&etag), if_match("other")),
            (if_none_match("other"), if_none_match(&etag)),
            (if_modified_since(before), if_modified_since(modified)),
            (if_unmodified_since(modified), if_unmodified_since(before)),
        ];
        for (satisfied, unsatisfied) in cases {
            check_conditions(&op, "present", satisfied, Ok(())).await;
            check_conditions(
                &op,
                "present",
                unsatisfied.clone(),
                Err(ErrorKind::ConditionNotMatch),
            )
            .await;
            check_conditions(&op, "missing", unsatisfied, Err(ErrorKind::NotFound)).await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_stat_and_read_condition_combinations() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    for store in object_stores(&root) {
        let op = Operator::new(ObjectStoreBuilder::new(store))?;
        op.write("present", "abcdef").await?;
        let meta = op.stat("present").await?;
        let etag = meta.etag().unwrap().to_string();
        let modified = meta.last_modified().unwrap();
        let before = modified - Duration::from_secs(1);

        for options in [
            {
                let mut options = StatOptions::default();
                options.if_match = Some(etag.clone());
                options.if_unmodified_since = Some(before);
                options
            },
            {
                let mut options = StatOptions::default();
                options.if_none_match = Some("other".to_string());
                options.if_modified_since = Some(modified);
                options
            },
        ] {
            check_conditions(&op, "present", options, Err(ErrorKind::Unsupported)).await;
        }

        let err = op
            .read_with("present")
            .range(0..0)
            .if_match(&etag)
            .if_unmodified_since(before)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        for (tag, time, expected) in [
            (etag.as_str(), before, Ok(())),
            ("other", before, Err(ErrorKind::ConditionNotMatch)),
            (etag.as_str(), modified, Err(ErrorKind::ConditionNotMatch)),
        ] {
            let mut options = StatOptions::default();
            options.if_match = Some(tag.to_string());
            options.if_modified_since = Some(time);
            check_conditions(&op, "present", options, expected).await;
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_delete_batch_limit() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    for store in object_stores(&root) {
        let op = Operator::new(ObjectStoreBuilder::new(store))?;
        op.write("first", "first batch").await?;
        op.write("last", "next batch").await?;
        let mut deleter = op.deleter().await?;
        deleter.delete("first").await?;
        for index in 0..998 {
            deleter.delete(format!("missing-{index}")).await?;
        }
        assert!(op.stat("first").await?.is_file());
        deleter.delete("missing-998").await?;
        assert_eq!(
            op.stat("first").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );

        deleter.delete("last").await?;
        deleter.delete("missing-tail").await?;
        assert!(op.stat("last").await?.is_file());
        deleter.close().await?;
        assert_eq!(
            op.stat("last").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );
        assert_eq!(op.info().capability().delete_max_size(), Some(1000));
    }
    Ok(())
}

#[tokio::test]
async fn test_reverse_delete_stream_is_incremental() -> anyhow::Result<()> {
    let root = TempDir::new()?;
    for store in object_stores(&root) {
        let op = Operator::new(ObjectStoreBuilder::new(store))?;
        op.write("first space#1", "first").await?;
        op.write("last", "last").await?;
        op.write("nested/file", "protected").await?;
        let reverse = OpendalStore::new(op.clone());
        let first = Path::from("first space#1");
        let last = Path::from("last");
        let (release, wait) = oneshot::channel::<()>();
        let input = stream::iter([Ok(first.clone())])
            .chain(stream::once(async move {
                wait.await.unwrap();
                Err(object_store::Error::PermissionDenied {
                    path: "upstream path".to_string(),
                    source: "upstream error".into(),
                })
            }))
            .chain(stream::iter([
                Ok(first.clone()),
                Ok(["nested/file"].into_iter().collect::<Path>()),
                Ok(last.clone()),
            ]));
        let mut deleted = reverse.delete_stream(input.boxed());
        let result = tokio::time::timeout(Duration::from_secs(5), deleted.next()).await?;
        assert_eq!(result.unwrap()?, first);
        assert_eq!(
            op.stat("first space#1").await.unwrap_err().kind(),
            ErrorKind::NotFound
        );

        release.send(()).unwrap();
        assert!(matches!(
            deleted.next().await.unwrap(),
            Err(object_store::Error::PermissionDenied { path, .. }) if path == "upstream path"
        ));
        assert_eq!(deleted.next().await.unwrap()?, first);
        assert!(matches!(
            deleted.next().await.unwrap(),
            Err(object_store::Error::NotSupported { .. })
        ));
        drop(deleted);
        assert_eq!(op.read("nested/file").await?.to_bytes(), "protected");
        assert_eq!(op.read("last").await?.to_bytes(), "last");
    }
    Ok(())
}
