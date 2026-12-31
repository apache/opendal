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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use opendal_core::options::ReadOptions;
use opendal_core::raw::oio::{self, Copy as _, Read, ReadStream, Write};
use opendal_core::raw::*;
use opendal_core::services::Memory;
use opendal_core::*;
use opendal_executor_tokio::TokioExecutor;
use opendal_layer_cache::{CacheDecision, CacheLayer, CacheReadRequest};
use opendal_layer_checksum::ChecksumLayer;
use opendal_layer_concurrent_limit::ConcurrentLimitLayer;
use opendal_layer_throttle::ThrottleLayer;
use opendal_service_fs::Fs;
use tokio::sync::Semaphore;

fn memory() -> Result<Operator> {
    Operator::new(Memory::default())
}

#[derive(Debug, Default)]
struct Observations {
    reads: AtomicUsize,
    stats: AtomicUsize,
    pinned: AtomicUsize,
    overrides: AtomicUsize,
    failed_reads: AtomicUsize,
    failed_writes: AtomicUsize,
    failed_deletes: AtomicUsize,
}

#[derive(Debug, Default, Clone)]
struct Probe {
    observed: Arc<Observations>,
    gate: Option<Arc<Gate>>,
    stat_gate: Option<Arc<Gate>>,
    version: Option<Arc<AtomicUsize>>,
    etag: Option<Arc<AtomicUsize>>,
    faults: Option<Arc<AtomicUsize>>,
    expose_version: bool,
    max_write_size: Option<usize>,
    checksums: Option<Arc<ChecksumProbe>>,
}

#[derive(Debug, Default)]
struct ChecksumProbe {
    read: Mutex<Option<Checksum>>,
    stat: Mutex<Option<Checksum>>,
    read_hints: Mutex<Vec<(BytesRange, bool)>>,
    stat_hints: Mutex<Vec<bool>>,
}

impl Probe {
    fn verifiable() -> Self {
        Self {
            etag: Some(Arc::new(AtomicUsize::new(1))),
            ..Self::default()
        }
    }

    fn checksum(&self, range: Option<BytesRange>, requested: bool) -> Option<Checksum> {
        let Some(probe) = &self.checksums else {
            return Some(Checksum::new(
                ChecksumAlgo::Crc32c,
                [0x12, 0x34, 0x56, 0x78],
            ));
        };
        let checksum = if let Some(range) = range {
            probe.read_hints.lock().unwrap().push((range, requested));
            &probe.read
        } else {
            probe.stat_hints.lock().unwrap().push(requested);
            &probe.stat
        };
        if requested {
            checksum.lock().unwrap().clone()
        } else {
            None
        }
    }
}

const FAIL_READ: usize = 1;
const FAIL_WRITE: usize = 2;
const FAIL_DELETE: usize = 4;
const READ_ONLY: usize = 8;
const FAIL_AFTER_WRITE: usize = 16;
const STALL_AFTER_WRITE: usize = 32;

#[derive(Debug)]
struct Gate {
    entered: Semaphore,
    release: Semaphore,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }
}

#[derive(Debug)]
struct ObservedService {
    inner: Servicer,
    probe: Probe,
}

impl Layer for Probe {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(ObservedService {
            inner,
            probe: self.clone(),
        })
    }
}

impl ObservedService {
    fn faults(&self) -> usize {
        self.probe
            .faults
            .as_ref()
            .map_or(0, |flags| flags.load(Ordering::Relaxed))
    }

    fn selection(&self, path: &str, explicit: Option<&str>) -> (String, Option<String>) {
        match &self.probe.version {
            Some(current) => {
                let version = explicit
                    .map(str::to_owned)
                    .unwrap_or_else(|| current.load(Ordering::Relaxed).to_string());
                (format!("{version}/{path}"), Some(version))
            }
            None => (path.to_owned(), None),
        }
    }
    fn current_etag(&self, version: Option<&str>) -> Option<String> {
        version.map(str::to_owned).or_else(|| {
            self.probe
                .etag
                .as_ref()
                .map(|counter| format!("e-{}", counter.load(Ordering::Relaxed)))
        })
    }

    fn bump_etag(&self) {
        if let Some(counter) = &self.probe.etag {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Service for ObservedService {
    type Reader = ObservedReader;
    type Writer = ObservedWriter;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        let mut capability = self.inner.capability();
        if self.probe.version.is_some() || self.probe.checksums.is_some() {
            capability = capability.with_read_with_if_match(true);
        }
        if self.probe.expose_version {
            capability = capability.with_read_with_version(true);
            capability = capability.with_stat_with_version(true);
        }
        if self.faults() & READ_ONLY != 0 {
            capability = capability.with_write(false);
        }
        capability =
            capability.with_write_total_max_size(self.probe.max_write_size.map(|size| size as u64));
        capability
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.probe.observed.stats.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = &self.probe.stat_gate {
            gate.entered.add_permits(1);
            let _ = gate.release.acquire().await.unwrap();
        }
        let (path, version) = self.selection(path, args.version());
        let etag = self.current_etag(version.as_deref());
        Ok(self
            .inner
            .stat(ctx, &path, OpStat::new())
            .await?
            .map_metadata(|metadata| {
                observed_metadata(
                    metadata,
                    etag.as_deref(),
                    version.as_deref(),
                    self.probe.expose_version,
                    self.probe.checksum(None, args.checksum()),
                )
            }))
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        if self.faults() & FAIL_READ != 0 {
            self.probe
                .observed
                .failed_reads
                .fetch_add(1, Ordering::Relaxed);
            return Err(Error::new(ErrorKind::PermissionDenied, "read fault"));
        }
        Ok(ObservedReader {
            origin: self.inner.clone(),
            context: ctx.clone(),
            path: path.to_owned(),
            args,
            probe: self.probe.clone(),
        })
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        if self.faults() & FAIL_WRITE != 0 {
            self.probe
                .observed
                .failed_writes
                .fetch_add(1, Ordering::Relaxed);
            return Err(Error::new(ErrorKind::PermissionDenied, "write fault"));
        }
        Ok(ObservedWriter {
            inner: self.inner.write(ctx, path, args)?,
            stall_close: self.faults() & STALL_AFTER_WRITE != 0,
            fail_close: self.faults() & FAIL_AFTER_WRITE != 0,
            etag: self.probe.etag.clone(),
        })
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        if self.faults() & FAIL_DELETE != 0 {
            self.probe
                .observed
                .failed_deletes
                .fetch_add(1, Ordering::Relaxed);
            return Err(Error::new(ErrorKind::PermissionDenied, "delete fault"));
        }
        self.inner.delete(ctx)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }
    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }
    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.bump_etag();
        self.inner.copy(ctx, from, to, args)
    }
    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.bump_etag();
        self.inner.compose(ctx, to, args)
    }
    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.bump_etag();
        self.inner.rename(ctx, from, to, args).await
    }
    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

fn observed_metadata(
    metadata: Metadata,
    etag: Option<&str>,
    version: Option<&str>,
    expose_version: bool,
    checksum: Option<Checksum>,
) -> Metadata {
    let Some(etag) = etag else {
        return metadata;
    };
    let mut builder = metadata.into_builder();
    builder.etag(format!("\"{etag}\""));
    if let Some(checksum) = checksum {
        builder.checksum(checksum);
    }
    if expose_version && let Some(version) = version {
        builder.version(version);
    }
    builder.build()
}

struct ObservedReader {
    origin: Servicer,
    context: OperationContext,
    path: String,
    args: OpRead,
    probe: Probe,
}

impl Read for ObservedReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let index = self.probe.observed.reads.fetch_add(1, Ordering::Relaxed);
        let version = self.probe.version.as_ref().map(|current| {
            self.args
                .version()
                .map(str::to_owned)
                .unwrap_or_else(|| current.load(Ordering::Relaxed).to_string())
        });
        let etag = version.clone().or_else(|| {
            self.probe
                .etag
                .as_ref()
                .map(|counter| format!("e-{}", counter.load(Ordering::Relaxed)))
        });
        if let Some(if_match) = self.args.if_match() {
            self.probe.observed.pinned.fetch_add(1, Ordering::Relaxed);
            if etag.as_ref().map(|tag| format!("\"{tag}\"")).as_deref() != Some(if_match) {
                return Err(Error::new(ErrorKind::ConditionNotMatch, "changed ETag"));
            }
        }
        let path = version
            .as_ref()
            .map_or_else(|| self.path.clone(), |v| format!("{v}/{}", self.path));
        let (response, stream) = self
            .origin
            .read(&self.context, &path, OpRead::new())?
            .open(range)
            .await?;
        let response = match response.into_metadata() {
            Some(metadata) => {
                let mut metadata = observed_metadata(
                    metadata,
                    etag.as_deref(),
                    version.as_deref(),
                    self.probe.expose_version,
                    self.probe
                        .checksum(Some(range), self.args.checksum_for_range(range)),
                );
                if let Some(content_type) = self.args.override_content_type() {
                    self.probe
                        .observed
                        .overrides
                        .fetch_add(1, Ordering::Relaxed);
                    let mut builder = metadata.into_builder();
                    builder.content_type(content_type);
                    metadata = builder.build();
                }
                RpRead::new(metadata)
            }
            None => RpRead::default(),
        };
        if index == 0
            && let Some(gate) = &self.probe.gate
        {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        Ok((response, stream))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let (response, mut stream) = self.open(range).await?;
        let data = stream.read_all().await?;
        if Some(data.len() as u64) != range.size() {
            return Err(Error::new(ErrorKind::Unexpected, "short exact read"));
        }
        Ok((response, data))
    }
}

struct ObservedWriter {
    inner: oio::Writer,
    stall_close: bool,
    fail_close: bool,
    etag: Option<Arc<AtomicUsize>>,
}

impl oio::Write for ObservedWriter {
    async fn write(&mut self, data: Buffer) -> Result<()> {
        self.inner.write(data).await
    }
    async fn close(&mut self) -> Result<Metadata> {
        if self.stall_close {
            tokio::task::yield_now().await;
        }
        let metadata = self.inner.close().await?;
        if let Some(counter) = &self.etag {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        if self.stall_close {
            std::future::pending::<()>().await;
        }
        if self.fail_close {
            return Err(
                Error::new(ErrorKind::Unexpected, "response lost after commit").set_temporary(),
            );
        }
        Ok(metadata)
    }
    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[tokio::test]
async fn memory_ranges_and_policy_use_cached_chunks() -> Result<()> {
    let probe = Probe::verifiable();
    let origin = memory()?.layer(probe.clone());
    let cache = memory()?;
    for path in ["cache", "bypass"] {
        origin.write(path, "abcdefghij").await?;
    }
    origin.write("empty", "").await?;
    let policies = Arc::new(AtomicUsize::new(0));
    let called = policies.clone();
    let op = origin.layer(
        CacheLayer::new(cache.clone())?
            .with_chunk_size(4)
            .with_policy(move |request: &CacheReadRequest<'_>| {
                let copy = *request;
                assert!(!format!("{copy:?}").is_empty());
                called.fetch_add(1, Ordering::Relaxed);
                if request.path() == "bypass" {
                    CacheDecision::Bypass
                } else {
                    CacheDecision::Cache
                }
            }),
    );
    let reader = op.service().read(op.context(), "cache", OpRead::new())?;
    let (_, mut stream) = reader.open(BytesRange::from(1..13)).await?;
    assert_eq!(stream.read_all().await?.to_vec(), b"bcdefghij");
    let reads = probe.observed.reads.load(Ordering::Relaxed);
    assert_eq!(reads, 1, "contiguous cold chunks share one aligned open");
    assert_eq!(cache.list("v1/data/").await?.len(), 1);
    let data = cache.list_with("v1/data/").recursive(true).await?;
    assert_eq!(data.len(), 3);
    assert!(
        data.iter()
            .any(|entry| entry.path().ends_with("/4/2") && entry.metadata().content_length() == 2)
    );
    for (range, expected) in [
        (BytesRange::from(2..5), b"cde".as_slice()),
        (BytesRange::suffix(3), b"hij".as_slice()),
        (BytesRange::from(4..8), b"efgh".as_slice()),
    ] {
        assert_eq!(reader.read(range).await?.1.to_vec(), expected);
    }
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), reads);
    assert_eq!(policies.load(Ordering::Relaxed), 1);
    assert_eq!(
        reader
            .open(BytesRange::from(11..12))
            .await
            .err()
            .unwrap()
            .kind(),
        ErrorKind::RangeNotSatisfied
    );
    for range in [BytesRange::from(10..), BytesRange::from(2..2)] {
        let (_, mut stream) = reader.open(range).await?;
        assert!(stream.read_all().await?.is_empty());
    }
    assert!(op.read("empty").await?.is_empty());
    assert!(
        op.read_with("empty")
            .range(BytesRange::suffix(1))
            .await?
            .is_empty()
    );
    assert_eq!(cache.list("v1/meta/").await?.len(), 2);
    assert!(op.read("empty").await?.is_empty());
    let error = op.read_with("empty").range(0..1).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RangeNotSatisfied);
    let reads = probe.observed.reads.load(Ordering::Relaxed);
    for _ in 0..2 {
        assert_eq!(op.read("bypass").await?.to_vec(), b"abcdefghij");
    }
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed) - reads, 2);
    Ok(())
}

#[tokio::test]
async fn chunk_size_controls_range_alignment_and_cache_keys() -> Result<()> {
    const DEFAULT_SIZE: usize = 1024 * 1024;
    const D1_MAX_WRITE_SIZE: usize = 1_000_000;

    for (limit, sizes, expected_size) in [
        (None, &[0][..], DEFAULT_SIZE),
        (Some(0), &[0][..], DEFAULT_SIZE),
        (None, &[3, 0][..], DEFAULT_SIZE),
        (None, &[3][..], 3),
        (Some(D1_MAX_WRITE_SIZE), &[][..], D1_MAX_WRITE_SIZE),
        (Some(D1_MAX_WRITE_SIZE), &[3, 0][..], D1_MAX_WRITE_SIZE),
        (
            Some(D1_MAX_WRITE_SIZE),
            &[DEFAULT_SIZE][..],
            D1_MAX_WRITE_SIZE,
        ),
    ] {
        let origin = memory()?.layer(Probe::verifiable());
        let cache_storage = memory()?;
        let cache = cache_storage.clone().layer(Probe {
            max_write_size: limit,
            ..Probe::default()
        });
        let mut layer = CacheLayer::new(cache)?;
        for &size in sizes {
            layer = layer.with_chunk_size(size);
        }
        let op = origin.clone().layer(layer);
        origin
            .write("object", vec![b'a'; expected_size + 1])
            .await?;

        let boundary = expected_size as u64;
        assert_eq!(
            op.read_with("object")
                .range(boundary - 1..boundary + 1)
                .await?
                .to_vec(),
            b"aa"
        );

        let chunks = cache_storage.list_with("v1/data/").recursive(true).await?;
        assert_eq!(chunks.len(), 2, "limit={limit:?}, sizes={sizes:?}");
        for (index, length) in [(0, boundary), (1, 1)] {
            let suffix = format!("/{expected_size:x}/{index}");
            assert!(
                chunks.iter().any(|entry| {
                    entry.path().ends_with(&suffix) && entry.metadata().content_length() == length
                }),
                "expected a {length}-byte chunk with suffix {suffix} for limit={limit:?}, sizes={sizes:?}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn bounded_cache_configuration_and_backend_failures() -> Result<()> {
    let probe = Probe {
        faults: Some(Arc::new(AtomicUsize::new(READ_ONLY))),
        max_write_size: Some(2),
        ..Probe::default()
    };
    let cache_storage = memory()?;
    let cache = cache_storage.clone().layer(probe.clone());
    assert_eq!(
        CacheLayer::new(cache.clone()).unwrap_err().kind(),
        ErrorKind::ConfigInvalid
    );
    let flags = probe.faults.as_ref().unwrap();
    flags.store(0, Ordering::Relaxed);
    let origin = memory()?.layer(Probe::verifiable());
    let op = origin
        .clone()
        .layer(CacheLayer::new(cache.clone())?.with_chunk_size(50));
    origin.write("object", "abcde").await?;
    assert_eq!(op.read("object").await?.to_vec(), b"abcde");
    assert_eq!(
        cache_storage
            .list_with("v1/data/")
            .recursive(true)
            .await?
            .len(),
        3
    );

    flags.store(FAIL_READ | FAIL_WRITE | FAIL_DELETE, Ordering::Relaxed);
    op.write("object", "fghij").await?;
    assert_eq!(op.read("object").await?.to_vec(), b"fghij");
    assert_eq!(
        op.read("missing").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert!(probe.observed.failed_reads.load(Ordering::Relaxed) > 0);
    assert!(probe.observed.failed_writes.load(Ordering::Relaxed) > 0);
    assert!(probe.observed.failed_deletes.load(Ordering::Relaxed) > 0);
    Ok(())
}

#[tokio::test]
async fn throttled_disk_cache_reuses_persisted_metadata_and_chunks() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let open_cache = || -> Result<Operator> {
        let cache = Operator::new(Fs::default().root(directory.path().to_str().unwrap()))?;
        Ok(cache.layer(ThrottleLayer::new(1024 * 1024, 32 * 1024)))
    };
    let probe = Probe::verifiable();
    let origin = memory()?.layer(probe.clone());
    origin
        .write_with("object", "abcdefg")
        .content_type("text/plain")
        .await?;
    let range = BytesRange::from(2..7);
    for _ in 0..2 {
        let op = origin
            .clone()
            .layer(CacheLayer::new(open_cache()?)?.with_chunk_size(3));
        let reader = op.service().read(op.context(), "object", OpRead::new())?;
        let (response, mut stream) = reader.open(range).await?;
        let metadata = response.into_metadata().unwrap();
        assert_eq!(metadata.content_length(), 7);
        assert_eq!(metadata.content_type(), Some("text/plain"));
        assert_eq!(
            metadata.checksum(),
            Some(Checksum::new(
                ChecksumAlgo::Crc32c,
                [0x12, 0x34, 0x56, 0x78]
            ))
        );
        assert_eq!(stream.read_all().await?.to_vec(), b"cdefg");
    }
    assert_eq!(
        probe.observed.reads.load(Ordering::Relaxed),
        1,
        "the persisted pointer must let the reopened cache serve the read without contacting the source"
    );
    Ok(())
}

#[tokio::test]
async fn single_permit_fs_origin_supports_cold_full_read() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let origin = Operator::new(Fs::default().root(directory.path().to_str().unwrap()))?;
    origin.write("file", "abcdefghij").await?;
    let op = origin
        .clone()
        .layer(ConcurrentLimitLayer::new(1))
        .layer(CacheLayer::new(memory()?)?.with_chunk_size(4));

    let data = tokio::time::timeout(Duration::from_secs(5), op.read("file"))
        .await
        .expect("cold full read must complete with one origin permit")?;
    assert_eq!(data.to_vec(), b"abcdefghij");

    // Verify the cold read populated the cache rather than bypassing to origin.
    origin.delete("file").await?;
    assert_eq!(op.read("file").await?.to_vec(), b"abcdefghij");
    Ok(())
}

#[tokio::test]
async fn single_permit_fs_origin_supports_cold_suffix_read() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let origin = Operator::new(Fs::default().root(directory.path().to_str().unwrap()))?;
    origin.write("file", "abcdefghij").await?;
    let op = origin
        .clone()
        .layer(ConcurrentLimitLayer::new(1))
        .layer(CacheLayer::new(memory()?)?.with_chunk_size(4));

    let data = tokio::time::timeout(Duration::from_secs(5), async {
        op.read_with("file").range(BytesRange::suffix(2)).await
    })
    .await
    .expect("cold suffix read must complete with one origin permit")?;
    assert_eq!(data.to_vec(), b"ij");

    // Verify the cold suffix read populated the cache rather than bypassing to origin.
    origin.delete("file").await?;
    assert_eq!(
        op.read_with("file")
            .range(BytesRange::suffix(2))
            .await?
            .to_vec(),
        b"ij"
    );
    Ok(())
}

#[tokio::test]
async fn fs_origin_handles_missing_read_metadata_and_mutations() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let origin = Operator::new(Fs::default().root(directory.path().to_str().unwrap()))?;
    let cache = memory()?;
    origin.write("dir/file", "abcdefg").await?;
    origin.write("other", "independent").await?;
    let op = origin
        .clone()
        .layer(CacheLayer::new(cache.clone())?.with_chunk_size(3));
    assert_eq!(
        op.read_with("dir/file")
            .range(BytesRange::suffix(4))
            .await?
            .to_vec(),
        b"defg"
    );
    assert_eq!(op.read("other").await?.to_vec(), b"independent");
    op.write_with("dir/file", "hi").append(true).await?;
    assert_eq!(op.read("dir/file").await?.to_vec(), b"abcdefghi");
    op.copy("dir/file", "other").await?;
    assert_eq!(op.read("other").await?.to_vec(), b"abcdefghi");
    op.write("dir/replacement", "new").await?;
    op.rename("dir/replacement", "dir/file").await?;
    assert_eq!(op.read("dir/file").await?.to_vec(), b"new");
    assert_eq!(
        op.read("dir/replacement").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    op.write("batch", "remove").await?;
    assert_eq!(op.read("batch").await?.to_vec(), b"remove");
    op.delete_iter(["batch", "other"]).await?;
    for path in ["batch", "other"] {
        assert_eq!(op.read(path).await.unwrap_err().kind(), ErrorKind::NotFound);
    }
    op.write("other", "independent").await?;
    assert_eq!(op.read("other").await?.to_vec(), b"independent");
    op.delete_with("dir/").recursive(true).await?;
    assert_eq!(
        cache.read("v1/gen").await.unwrap_err().kind(),
        ErrorKind::NotFound,
        "deterministic v1 keys do not maintain a v1/gen key"
    );
    assert_eq!(
        origin.read("dir/file").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    Ok(())
}

#[tokio::test]
async fn etag_revalidation_and_stat_discard_old_chunks() -> Result<()> {
    let probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/object", "abcdefgh").await?;
    source.write("2/object", "ABCDEFGH").await?;
    let origin = source.layer(probe.clone());
    let cache = memory()?;
    let op = origin.clone().layer(
        CacheLayer::new(cache.clone())?
            .with_chunk_size(4)
            .with_policy(|_: &CacheReadRequest<'_>| CacheDecision::CacheFor(Duration::ZERO)),
    );
    assert_eq!(op.read("object").await?.to_vec(), b"abcdefgh");
    assert_eq!(op.read("object").await?.to_vec(), b"abcdefgh");
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 1);
    assert_eq!(probe.observed.stats.load(Ordering::Relaxed), 1);
    probe.version.as_ref().unwrap().store(2, Ordering::Relaxed);
    assert_eq!(op.read("object").await?.to_vec(), b"ABCDEFGH");
    let keys = cache.list_with("v1/data/").recursive(true).await?;
    assert_eq!(keys.len(), 4, "the two ETags use distinct chunk keys");
    let op = origin.layer(
        CacheLayer::new(cache)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );
    probe.version.as_ref().unwrap().store(1, Ordering::Relaxed);
    assert_eq!(op.stat("object").await?.etag(), Some("\"1\""));
    assert_eq!(op.read("object").await?.to_vec(), b"abcdefgh");
    Ok(())
}

fn opt_in_checksum_probe() -> (Probe, Arc<ChecksumProbe>) {
    // CRC32C check value for "123456789".
    let checksum = Checksum::new(ChecksumAlgo::Crc32c, [0xe3, 0x06, 0x92, 0x83]);
    let checksums = Arc::new(ChecksumProbe {
        read: Mutex::new(Some(checksum.clone())),
        stat: Mutex::new(Some(checksum)),
        ..Default::default()
    });
    let probe = Probe {
        checksums: Some(checksums.clone()),
        ..Probe::verifiable()
    };
    (probe, checksums)
}

#[tokio::test]
async fn automatic_checksum_hint_preserves_a_fresh_cache_hit() -> Result<()> {
    let root = tempfile::tempdir().unwrap();
    let origin =
        Operator::new(opendal_service_fs::Fs::default().root(root.path().to_str().unwrap()))?;
    origin.write("object", "cached bytes").await?;
    assert_eq!(origin.stat("object").await?.checksum(), None);

    let reader = origin
        .clone()
        .layer(CacheLayer::new(memory()?)?.with_ttl(Duration::MAX))
        .layer(ChecksumLayer::new());
    assert_eq!(reader.read("object").await?.to_bytes(), "cached bytes");
    origin.delete("object").await?;
    assert_eq!(reader.read("object").await?.to_bytes(), "cached bytes");
    assert_eq!(
        reader
            .read_with("object")
            .checksum(true)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound,
    );
    Ok(())
}

#[tokio::test]
async fn checksum_hint_reaches_stat_for_stale_and_fresh_pointers() -> Result<()> {
    for ttl in [Duration::ZERO, Duration::MAX] {
        let (probe, checksums) = opt_in_checksum_probe();
        let origin = memory()?.layer(probe);
        origin.write("object", "123456789").await?;
        let cached = origin.layer(CacheLayer::new(memory()?)?.with_ttl(ttl));
        assert_eq!(cached.read("object").await?.to_bytes(), "123456789");

        let verified = cached.layer(ChecksumLayer::new().with_require_read(true));
        assert_eq!(verified.read("object").await?.to_bytes(), "123456789");
        assert_eq!(*checksums.stat_hints.lock().unwrap(), [true]);
        assert_eq!(checksums.read_hints.lock().unwrap().len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn revalidation_keeps_checksum_only_for_the_same_object() -> Result<()> {
    let (probe, checksums) = opt_in_checksum_probe();
    let origin = memory()?.layer(probe);
    origin.write("object", "123456789").await?;
    let cache = memory()?;
    let layer = CacheLayer::new(cache.clone())?;
    let strict = ChecksumLayer::new().with_require_read(true);
    let verified = origin
        .clone()
        .layer(layer.clone().with_ttl(Duration::ZERO))
        .layer(strict.clone());
    assert_eq!(verified.read("object").await?.to_bytes(), "123456789");

    // Stat can confirm the identity without returning a checksum. Damage the
    // cache without changing the chunk length so only verification can catch it.
    *checksums.stat.lock().unwrap() = None;
    *checksums.read.lock().unwrap() = None;
    let chunks = cache.list_with("v1/data/").recursive(true).await?;
    assert_eq!(chunks.len(), 1);
    cache.write(chunks[0].path(), "12345678X").await?;
    let error = verified.read("object").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ChecksumMismatch);
    assert!(!error.is_temporary());

    // A new operator reopens the persisted pointer after revalidation.
    let warm = origin
        .clone()
        .layer(layer.with_ttl(Duration::MAX))
        .layer(strict);
    let error = warm.read("object").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ChecksumMismatch);

    // Updating through the origin changes the ETag, even at the same length.
    origin.write("object", "abcdefghi").await?;
    let error = verified.read("object").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert_eq!(
        verified.read_with("object").range(2..5).await?.to_bytes(),
        "cde"
    );
    Ok(())
}

#[tokio::test]
async fn fresh_pointer_without_checksum_cannot_reuse_chunks_for_a_new_identity() -> Result<()> {
    for stat_returns_checksum in [true, false] {
        let (probe, checksums) = opt_in_checksum_probe();
        let origin = memory()?.layer(probe);
        origin.write("object", "abcdefghi").await?;
        let cached = origin
            .clone()
            .layer(CacheLayer::new(memory()?)?.with_ttl(Duration::MAX));
        assert_eq!(cached.read("object").await?.to_bytes(), "abcdefghi");

        // The source checksum now describes a different, equal-length object.
        origin.write("object", "123456789").await?;
        if !stat_returns_checksum {
            *checksums.stat.lock().unwrap() = None;
        }
        let verified = cached.layer(ChecksumLayer::new().with_require_read(true));
        assert_eq!(verified.read("object").await?.to_bytes(), "123456789");
        assert_eq!(*checksums.stat_hints.lock().unwrap(), [true]);
        let expected_range = if stat_returns_checksum {
            (0..9).into()
        } else {
            BytesRange::default()
        };
        assert_eq!(
            checksums.read_hints.lock().unwrap().last(),
            Some(&(expected_range, true))
        );
    }
    Ok(())
}

#[tokio::test]
async fn checksum_hints_keep_their_scope_when_cache_ranges_are_aligned() -> Result<()> {
    for (range, explicit, aligned, expected_hint) in [
        (0..2, false, 0..4, true),
        (1..3, false, 0..4, false),
        (4..6, false, 4..8, false),
        (4..6, true, 4..8, true),
    ] {
        let (probe, checksums) = opt_in_checksum_probe();
        let observations = probe.observed.clone();
        let origin = memory()?.layer(probe);
        origin.write("object", "123456789").await?;
        let verified = origin
            .layer(
                CacheLayer::new(memory()?)?
                    .with_chunk_size(4)
                    .with_ttl(Duration::ZERO),
            )
            .layer(ChecksumLayer::new().with_require_read(true));

        // Discover a pointer with a digest and cache only the last chunk.
        assert_eq!(
            verified
                .read_with("object")
                .range(8..9)
                .checksum(true)
                .await?
                .to_bytes(),
            "9"
        );
        checksums.read_hints.lock().unwrap().clear();
        let expected = &b"123456789"[range.start as usize..range.end as usize];
        assert_eq!(
            verified
                .read_with("object")
                .range(range)
                .checksum(explicit)
                .await?
                .to_vec(),
            expected
        );
        assert_eq!(observations.pinned.load(Ordering::Relaxed), 1);
        assert_eq!(
            *checksums.read_hints.lock().unwrap(),
            [(aligned.into(), expected_hint)]
        );
        assert_eq!(*checksums.stat_hints.lock().unwrap(), [expected_hint]);
    }

    // A cold nonzero request can also align down to zero during discovery.
    let (probe, checksums) = opt_in_checksum_probe();
    let origin = memory()?.layer(probe);
    origin.write("object", "123456789").await?;
    let verified = origin
        .layer(CacheLayer::new(memory()?)?.with_chunk_size(4))
        .layer(ChecksumLayer::new().with_require_read(true));
    assert_eq!(
        verified.read_with("object").range(1..3).await?.to_bytes(),
        "23"
    );
    assert_eq!(
        *checksums.read_hints.lock().unwrap(),
        [((0..4).into(), false)]
    );
    Ok(())
}

#[tokio::test]
async fn versions_are_immutable_and_overrides_and_conditions_pass_through() -> Result<()> {
    let probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        expose_version: true,
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/object", "first").await?;
    source.write("2/object", "other").await?;
    let op = source.layer(probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(3)
            .with_ttl(Duration::ZERO),
    );
    for _ in 0..2 {
        assert_eq!(
            op.read_with("object").version("1").await?.to_vec(),
            b"first"
        );
        assert_eq!(
            op.read_with("object").version("2").await?.to_vec(),
            b"other"
        );
    }
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 2);
    assert_eq!(probe.observed.stats.load(Ordering::Relaxed), 0);
    assert_eq!(
        op.read_with("object")
            .if_match("\"2\"")
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::ConditionNotMatch
    );
    let mut options = ReadOptions::default();
    options.override_content_type = Some("application/octet-stream".into());
    let (_, args, _) = options.into();
    let reader = op.service().read(op.context(), "object", args)?;
    let (response, _) = reader.open(BytesRange::default()).await?;
    assert_eq!(
        response.metadata().unwrap().content_type(),
        Some("application/octet-stream")
    );
    assert_eq!(probe.observed.overrides.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn verified_stream_retries_before_output_and_never_splices_after_output() -> Result<()> {
    let probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/object", vec![b'a'; 80]).await?;
    source.write("2/object", vec![b'b'; 80]).await?;
    let op = source.layer(probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );
    assert_eq!(op.read_with("object").range(0..4).await?.to_vec(), b"aaaa");
    let current = probe.version.as_ref().unwrap();
    current.store(2, Ordering::Relaxed);
    assert_eq!(op.read_with("object").range(4..8).await?.to_vec(), b"bbbb");
    let reader = op.service().read(op.context(), "object", OpRead::new())?;
    let (response, mut stream) = reader.open(BytesRange::default()).await?;
    assert_eq!(response.metadata().unwrap().etag(), Some("\"2\""));
    assert!(
        stream
            .read()
            .await?
            .to_vec()
            .iter()
            .all(|&byte| byte == b'b')
    );
    current.store(1, Ordering::Relaxed);
    loop {
        match stream.read().await {
            Ok(data) => {
                assert!(!data.is_empty(), "the stream must report the overwrite");
                assert!(data.to_vec().iter().all(|&byte| byte == b'b'));
            }
            Err(error) => {
                assert!(error.is_temporary());
                assert!(stream.read().await.unwrap_err().is_temporary());
                break;
            }
        }
    }
    assert!(probe.observed.pinned.load(Ordering::Relaxed) >= 2);
    Ok(())
}

#[tokio::test]
async fn canceled_reader_does_not_cancel_shared_fill() -> Result<()> {
    let gate = Gate::new();
    let probe = Probe {
        gate: Some(gate.clone()),
        ..Probe::verifiable()
    };
    let origin = memory()?.layer(probe.clone());
    origin.write("object", "shared").await?;
    let op = origin.layer(CacheLayer::new(memory()?)?.with_chunk_size(4));
    let first = tokio::spawn({
        let op = op.clone();
        async move { op.read("object").await }
    });
    gate.entered.acquire().await.unwrap().forget();
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let second = tokio::spawn({
        let op = op.clone();
        async move { op.read("object").await }
    });
    gate.release.add_permits(1);
    assert_eq!(second.await.unwrap()?.to_vec(), b"shared");
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 1);
    Ok(())
}

#[tokio::test]
async fn mutation_discards_inflight_pointer_even_after_ambiguous_close_failure() -> Result<()> {
    let gate = Gate::new();
    let probe = Probe {
        gate: Some(gate.clone()),
        faults: Some(Arc::new(AtomicUsize::new(0))),
        ..Probe::verifiable()
    };
    let origin = memory()?.layer(probe.clone());
    origin.write("object", "old").await?;
    let op = origin.layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(3)
            .with_ttl(Duration::MAX),
    );
    let pending = tokio::spawn({
        let op = op.clone();
        async move { op.read("object").await }
    });
    gate.entered.acquire().await.unwrap().forget();
    op.write("object", "new").await?;
    gate.release.add_permits(1);
    assert_eq!(pending.await.unwrap()?.to_vec(), b"old");
    assert_eq!(op.read("object").await?.to_vec(), b"new");
    probe
        .faults
        .as_ref()
        .unwrap()
        .store(FAIL_AFTER_WRITE, Ordering::Relaxed);
    let error = op.write("object", "now").await.unwrap_err();
    assert_eq!(error.message(), "response lost after commit");
    assert!(error.is_temporary());
    assert_eq!(op.read("object").await?.to_vec(), b"now");
    Ok(())
}

#[tokio::test]
async fn cancelled_close_discards_cached_pointer() -> Result<()> {
    let faults = Arc::new(AtomicUsize::new(0));
    let origin = memory()?.layer(Probe {
        faults: Some(faults.clone()),
        ..Probe::verifiable()
    });
    let op = origin
        .clone()
        .layer(CacheLayer::new(memory()?)?.with_ttl(Duration::MAX));
    op.write("object", "old").await?;
    let reader = op.reader("object").await?;
    assert_eq!(reader.read(..).await?.to_vec(), b"old");
    faults.store(STALL_AFTER_WRITE, Ordering::Relaxed);
    let mut writer = op.writer("object").await?;
    writer.write("new").await?;
    // Refill after write invalidation, while the buffered data is still pending.
    assert_eq!(reader.read(..).await?.to_vec(), b"old");
    let mut close = Box::pin(writer.close());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(close.as_mut().poll(&mut cx).is_pending());
    // An overlapping read can see old bytes, but must not republish them.
    assert_eq!(reader.read(..).await?.to_vec(), b"old");
    assert!(close.as_mut().poll(&mut cx).is_pending());
    drop(close);
    assert_eq!(origin.read("object").await?.to_vec(), b"new");
    assert_eq!(reader.read(..).await?.to_vec(), b"new");
    Ok(())
}

#[tokio::test]
async fn deleter_delete_invalidates_cache_before_close() -> Result<()> {
    let cache = memory()?;
    let op = memory()?
        .layer(Probe::verifiable())
        .layer(CacheLayer::new(cache.clone())?.with_ttl(Duration::MAX));

    op.write("object", "value").await?;
    assert_eq!(op.read("object").await?.to_vec(), b"value");

    let mut deleter = op.deleter().await?;
    deleter.delete("object").await?;
    assert_eq!(
        op.read("object").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    deleter.close().await?;
    assert_eq!(
        op.read("object").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    Ok(())
}

#[tokio::test]
async fn buffered_deleter_invalidates_again_on_close() -> Result<()> {
    struct BufferedDeleter {
        inner: oio::Deleter,
        pending: Vec<(String, OpDelete)>,
        fail_next_delete: Arc<AtomicUsize>,
    }

    #[derive(Debug, Clone, Default)]
    struct BufferedDeleteLayer {
        fail_next_delete: Arc<AtomicUsize>,
    }

    #[derive(Debug)]
    struct BufferedDeleteService {
        inner: Servicer,
        fail_next_delete: Arc<AtomicUsize>,
    }

    impl Layer for BufferedDeleteLayer {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(BufferedDeleteService {
                inner,
                fail_next_delete: self.fail_next_delete.clone(),
            })
        }
    }

    impl Service for BufferedDeleteService {
        type Reader = oio::Reader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = BufferedDeleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;

        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }

        fn capability(&self) -> Capability {
            self.inner.capability()
        }

        fn hints(&self) -> Hints {
            self.inner.hints()
        }

        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }

        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            self.inner.stat(ctx, path, args).await
        }

        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            self.inner.read(ctx, path, args)
        }

        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
            self.inner.write(ctx, path, args)
        }

        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
            self.inner.list(ctx, path, args)
        }

        fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
            Ok(BufferedDeleter {
                inner: self.inner.delete(ctx)?,
                pending: Vec::new(),
                fail_next_delete: self.fail_next_delete.clone(),
            })
        }

        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            self.inner.copy(ctx, from, to, args)
        }

        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }

        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }

    impl oio::Delete for BufferedDeleter {
        async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
            self.pending.push((path.to_owned(), args));
            if self.fail_next_delete.swap(0, Ordering::Relaxed) != 0 {
                return Err(
                    Error::new(ErrorKind::Unexpected, "transient flush error").set_temporary()
                );
            }
            Ok(())
        }

        async fn close(&mut self) -> Result<()> {
            for (path, args) in self.pending.drain(..) {
                self.inner.delete(&path, args).await?;
            }
            self.inner.close().await
        }
    }

    let buffered = BufferedDeleteLayer::default();
    let op = memory()?
        .layer(Probe::verifiable())
        .layer(buffered.clone())
        .layer(CacheLayer::new(memory()?)?.with_ttl(Duration::MAX));

    op.write("object", "value").await?;
    assert_eq!(op.read("object").await?.to_vec(), b"value");
    let mut deleter = op.deleter().await?;
    deleter.delete("object").await?;
    // Buffered delete has not hit origin yet; reading re-populates the cache.
    assert_eq!(op.read("object").await?.to_vec(), b"value");
    deleter.close().await?;
    assert_eq!(
        op.read("object").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );

    // A buffered deleter that returns an error from `delete` while keeping the
    // path queued for retry on `close` must still invalidate that path on `close`.
    op.write("retry-target", "still-here").await?;
    assert_eq!(op.read("retry-target").await?.to_vec(), b"still-here");
    let mut deleter = op.deleter().await?;
    buffered.fail_next_delete.store(1, Ordering::Relaxed);
    assert!(deleter.delete("retry-target").await.is_err());
    // Re-populate cache before `close` retries the buffered delete.
    assert_eq!(op.read("retry-target").await?.to_vec(), b"still-here");
    deleter.close().await?;
    assert_eq!(
        op.read("retry-target").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    Ok(())
}

#[tokio::test]
async fn unverifiable_source_bypasses_cache() -> Result<()> {
    let probe = Probe::default();
    let origin = memory()?.layer(probe.clone());
    origin.write("object", "abcdefgh").await?;
    let cache = memory()?;
    let op = origin.layer(
        CacheLayer::new(cache.clone())?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );

    for _ in 0..2 {
        assert_eq!(op.read("object").await?.to_vec(), b"abcdefgh");
    }
    assert!(
        cache.list_with("").recursive(true).await?.is_empty(),
        "sources without version, strong ETag, or last_modified must bypass the cache"
    );
    assert!(
        probe.observed.reads.load(Ordering::Relaxed) >= 2,
        "unverifiable reads must pass through to origin"
    );
    Ok(())
}

#[tokio::test]
async fn cached_reader_read_serves_short_suffix_from_cache() -> Result<()> {
    let probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/short", "hello").await?;
    let op = source.layer(probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );

    let reader = op.service().read(op.context(), "short", OpRead::new())?;
    let (rp1, buf1) = reader.read(BytesRange::suffix(100)).await?;
    assert_eq!(buf1.to_vec(), b"hello");
    assert_eq!(rp1.metadata().unwrap().content_length(), 5);
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 1);

    let (rp2, buf2) = reader.read(BytesRange::suffix(100)).await?;
    assert_eq!(buf2.to_vec(), b"hello");
    assert_eq!(rp2.metadata().unwrap().content_length(), 5);
    assert_eq!(
        probe.observed.reads.load(Ordering::Relaxed),
        1,
        "hot short suffix read must be served from cache"
    );

    // Unbounded raw `oio::Read::read` stays delegated to the source contract.
    assert!(reader.read(BytesRange::default()).await.is_err());
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn cold_suffix_and_fs_chunk_miss_avoid_extra_opens_and_stats() -> Result<()> {
    // Verifiable backend: cold Suffix read uses 1 stat + 1 aligned read (not 2 reads).
    let probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/object", "0123456789").await?;
    let op = source.layer(probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );
    assert_eq!(
        op.read_with("object")
            .range(BytesRange::suffix(3))
            .await?
            .to_vec(),
        b"789"
    );
    assert_eq!(probe.observed.stats.load(Ordering::Relaxed), 1);
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 1);

    // Fs backend (empty RpRead): cold suffix uses 1 open + 2 stats (pre-stat + post-stat),
    // and a subsequent chunk miss uses 1 open + 1 post-stat (not 2 opens + 2 stats).
    let directory = tempfile::tempdir().unwrap();
    let fs_probe = Probe::default();
    let origin = Operator::new(Fs::default().root(directory.path().to_str().unwrap()))?
        .layer(fs_probe.clone());
    origin.write("file", "abcdefghij").await?;
    let op = origin.layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );
    assert_eq!(
        op.read_with("file")
            .range(BytesRange::suffix(2))
            .await?
            .to_vec(),
        b"ij"
    );
    assert_eq!(fs_probe.observed.reads.load(Ordering::Relaxed), 1);
    assert_eq!(fs_probe.observed.stats.load(Ordering::Relaxed), 2);

    assert_eq!(op.read_with("file").range(0..4).await?.to_vec(), b"abcd");
    assert_eq!(
        fs_probe.observed.reads.load(Ordering::Relaxed),
        2,
        "chunk miss on Fs must open once, not twice"
    );
    assert_eq!(
        fs_probe.observed.stats.load(Ordering::Relaxed),
        3,
        "chunk miss on Fs must run only post-read verify_stat"
    );
    Ok(())
}

#[tokio::test]
async fn discover_retries_condition_not_match_and_does_not_cache_on_stat_error() -> Result<()> {
    // Case A: stream.read() fails with ConditionNotMatch before any byte is yielded;
    // discover() must map it to FillError::Changed and retry once transparently.
    #[derive(Debug)]
    struct FailFirstStreamLayer {
        opens: Arc<AtomicUsize>,
    }
    #[derive(Debug)]
    struct FailFirstStreamService {
        inner: Servicer,
        opens: Arc<AtomicUsize>,
    }
    struct FailFirstStreamReader {
        inner: oio::Reader,
        opens: Arc<AtomicUsize>,
    }
    struct ConditionMismatchStream;

    impl ReadStream for ConditionMismatchStream {
        async fn read(&mut self) -> Result<Buffer> {
            Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "object changed during inner retry",
            ))
        }
    }

    impl Layer for FailFirstStreamLayer {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(FailFirstStreamService {
                inner,
                opens: self.opens.clone(),
            })
        }
    }

    impl Service for FailFirstStreamService {
        type Reader = FailFirstStreamReader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;

        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }
        fn capability(&self) -> Capability {
            self.inner.capability()
        }

        fn hints(&self) -> Hints {
            self.inner.hints()
        }
        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }
        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            self.inner.stat(ctx, path, args).await
        }
        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            Ok(FailFirstStreamReader {
                inner: self.inner.read(ctx, path, args)?,
                opens: self.opens.clone(),
            })
        }
        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
            self.inner.write(ctx, path, args)
        }
        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
            self.inner.list(ctx, path, args)
        }
        fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
            self.inner.delete(ctx)
        }
        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            self.inner.copy(ctx, from, to, args)
        }
        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }
        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }

    impl Read for FailFirstStreamReader {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let attempt = self.opens.fetch_add(1, Ordering::Relaxed);
            if attempt == 0 {
                let mut meta = MetadataBuilder::file(4);
                meta.etag("\"v1\"");
                return Ok((RpRead::new(meta.build()), Box::new(ConditionMismatchStream)));
            }
            let (rp, stream) = self.inner.open(range).await?;
            let meta = rp
                .into_metadata()
                .map(|m| {
                    let mut b = m.into_builder();
                    b.etag("\"v2\"");
                    b.build()
                })
                .unwrap();
            Ok((RpRead::new(meta), stream))
        }
        async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
            self.inner.read(range).await
        }
    }

    let opens = Arc::new(AtomicUsize::new(0));
    let source = memory()?;
    source.write("obj", "v222").await?;
    let op = source
        .layer(FailFirstStreamLayer {
            opens: opens.clone(),
        })
        .layer(CacheLayer::new(memory()?)?.with_chunk_size(4));
    assert_eq!(op.read("obj").await?.to_vec(), b"v222");
    assert_eq!(opens.load(Ordering::Relaxed), 2);

    // Case B: length-only RpRead followed by stat error must not publish a stale pointer.
    #[derive(Debug)]
    struct FailingStatLayer(ErrorKind);
    #[derive(Debug)]
    struct FailingStatService {
        inner: Servicer,
        kind: ErrorKind,
    }
    impl Layer for FailingStatLayer {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(FailingStatService {
                inner,
                kind: self.0,
            })
        }
    }
    impl Service for FailingStatService {
        type Reader = oio::Reader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;

        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }
        fn capability(&self) -> Capability {
            self.inner.capability()
        }

        fn hints(&self) -> Hints {
            self.inner.hints()
        }
        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }
        async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
            Err(Error::new(self.kind, "injected stat failure"))
        }
        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            self.inner.read(ctx, path, args)
        }
        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
            self.inner.write(ctx, path, args)
        }
        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
            self.inner.list(ctx, path, args)
        }
        fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
            self.inner.delete(ctx)
        }
        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            self.inner.copy(ctx, from, to, args)
        }
        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }
        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }

    let source = memory()?;
    source.write("obj", "data").await?;
    let cache = memory()?;
    let op = source
        .layer(FailingStatLayer(ErrorKind::PermissionDenied))
        .layer(CacheLayer::new(cache.clone())?.with_chunk_size(4));
    assert_eq!(op.read("obj").await?.to_vec(), b"data");
    assert!(
        cache
            .list_with("v1/meta/")
            .recursive(true)
            .await?
            .is_empty(),
        "stat failure during discovery must not publish a pointer"
    );
    Ok(())
}

#[tokio::test]
async fn singleflight_uses_operation_context_executor() -> Result<()> {
    struct CountingExecutor {
        spawns: Arc<AtomicUsize>,
    }

    impl Execute for CountingExecutor {
        fn execute(&self, f: BoxedStaticFuture<()>) {
            self.spawns.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(f);
        }
    }

    let spawns = Arc::new(AtomicUsize::new(0));
    let gate = Gate::new();
    let probe = Probe {
        gate: Some(gate.clone()),
        ..Probe::verifiable()
    };
    let origin = memory()?.layer(probe.clone());
    origin.write("obj", "payload").await?;
    let op = origin
        .layer(CacheLayer::new(memory()?)?.with_chunk_size(4))
        .with_context(
            OperationContext::new().with_executor(Executor::with(CountingExecutor {
                spawns: spawns.clone(),
            })),
        );

    let first = tokio::spawn({
        let op = op.clone();
        async move { op.read("obj").await }
    });
    gate.entered.acquire().await.unwrap().forget();
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());

    let second = tokio::spawn({
        let op = op.clone();
        async move { op.read("obj").await }
    });
    gate.release.add_permits(1);
    assert_eq!(second.await.unwrap()?.to_vec(), b"payload");
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 1);
    assert!(
        spawns.load(Ordering::Relaxed) >= 1,
        "singleflight must submit fill tasks through OperationContext::executor"
    );
    Ok(())
}

#[tokio::test]
async fn abandoning_executor_does_not_hang_or_leak_flight_reservations() -> Result<()> {
    struct AbandoningExecutor;

    impl Execute for AbandoningExecutor {
        fn execute(&self, _f: BoxedStaticFuture<()>) {}
    }

    let probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/obj", "abcdefgh").await?;
    let layer = CacheLayer::new(memory()?)?
        .with_chunk_size(4)
        .with_ttl(Duration::MAX);
    let working = source.clone().layer(probe.clone()).layer(layer.clone());
    let abandoning = working
        .clone()
        .with_context(OperationContext::new().with_executor(Executor::with(AbandoningExecutor)));

    // Cold read: discovery flight is abandoned by the executor; read falls back
    // cleanly to origin without hanging or reporting "object changed".
    let cold = tokio::time::timeout(Duration::from_secs(1), abandoning.read("obj"))
        .await
        .expect("cold read with abandoning executor must not hang")?;
    assert_eq!(cold.to_vec(), b"abcdefgh");

    // Warm pointer + chunk 0 using a working executor so flight map is proven clear.
    assert_eq!(
        working.read_with("obj").range(0..4).await?.to_vec(),
        b"abcd"
    );

    // Warm pointer + chunk 1 miss via abandoning executor (both exact range and
    // streaming read spanning cached chunk 0 and missing chunk 1).
    let partial = tokio::time::timeout(
        Duration::from_secs(1),
        abandoning.read_with("obj").range(4..8),
    )
    .await
    .expect("chunk miss with abandoning executor must not hang")?;
    assert_eq!(partial.to_vec(), b"efgh");

    // Verify another uncached object works end-to-end across chunk 0 (cached) and
    // chunk 1 (missed during streaming) with the abandoning executor.
    source.write("1/stream", "01234567").await?;
    assert_eq!(
        working.read_with("stream").range(0..4).await?.to_vec(),
        b"0123"
    );
    let full = tokio::time::timeout(Duration::from_secs(1), abandoning.read("stream"))
        .await
        .expect("streaming chunk miss with abandoning executor must not hang")?;
    assert_eq!(full.to_vec(), b"01234567");

    // Working executor must still hit cache cleanly afterwards.
    let reads_before = probe.observed.reads.load(Ordering::Relaxed);
    assert_eq!(working.read("stream").await?.to_vec(), b"01234567");
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), reads_before);
    Ok(())
}

#[test]
fn tokio_executor_falls_back_inline_outside_tokio_runtime() -> Result<()> {
    struct Caller(thread::Thread);
    impl Wake for Caller {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    let mut read = std::pin::pin!(async {
        let probe = Probe {
            version: Some(Arc::new(AtomicUsize::new(1))),
            ..Probe::default()
        };
        let source = memory()?;
        source.write("1/obj", "inline-ok").await?;
        let op = source
            .layer(probe.clone())
            .layer(
                CacheLayer::new(memory()?)?
                    .with_chunk_size(4)
                    .with_ttl(Duration::MAX),
            )
            .with_context(
                OperationContext::new().with_executor(Executor::with(TokioExecutor::default())),
            );

        assert_eq!(op.read("obj").await?.to_vec(), b"inline-ok");
        let reads_after_cold = probe.observed.reads.load(Ordering::Relaxed);
        assert_eq!(reads_after_cold, 1);

        assert_eq!(op.read("obj").await?.to_vec(), b"inline-ok");
        assert_eq!(
            probe.observed.reads.load(Ordering::Relaxed),
            reads_after_cold,
            "inline fallback outside Tokio runtime must still populate cache"
        );
        Ok(())
    });

    let waker = Waker::from(Arc::new(Caller(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        match read.as_mut().poll(&mut cx) {
            Poll::Ready(result) => return result,
            Poll::Pending => thread::park(),
        }
    }
}

#[tokio::test]
async fn mutation_invalidation_covers_copy_from_compose_restore_and_versioned_delete() -> Result<()>
{
    #[derive(Debug)]
    struct MutationHarness {
        inner: Servicer,
        current_version: Arc<AtomicUsize>,
        restored: Arc<AtomicUsize>,
    }

    impl Layer for MutationHarness {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(MutationHarness {
                inner,
                current_version: self.current_version.clone(),
                restored: self.restored.clone(),
            })
        }
    }

    struct HarnessComposer {
        inner: Servicer,
        ctx: OperationContext,
        to: String,
        parts: Vec<String>,
    }

    impl oio::Compose for HarnessComposer {
        async fn compose(&mut self, path: &str, _: OpRead) -> Result<()> {
            self.parts.push(path.to_owned());
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            let mut combined = Vec::new();
            for part in &self.parts {
                let (_, mut stream) = self
                    .inner
                    .read(&self.ctx, part, OpRead::new())?
                    .open(BytesRange::default())
                    .await?;
                combined.extend_from_slice(&stream.read_all().await?.to_bytes());
            }
            let mut writer = self.inner.write(&self.ctx, &self.to, OpWrite::new())?;
            writer.write(Buffer::from(combined)).await?;
            writer.close().await
        }
    }

    struct HarnessDeleter {
        inner: Servicer,
        ctx: OperationContext,
        current_version: Arc<AtomicUsize>,
    }

    impl oio::Delete for HarnessDeleter {
        async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
            let mut deleter = self.inner.delete(&self.ctx)?;
            if let Some(version) = args.version() {
                deleter
                    .delete(&format!("{version}/{path}"), OpDelete::new())
                    .await?;
                if self.current_version.load(Ordering::Relaxed).to_string() == version {
                    self.current_version.store(2, Ordering::Relaxed);
                }
            } else {
                deleter.delete(path, args).await?;
            }
            deleter.close().await
        }

        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    struct HarnessReader {
        inner: Servicer,
        ctx: OperationContext,
        path: String,
        version: Option<String>,
    }

    impl Read for HarnessReader {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let target = self
                .version
                .as_ref()
                .map_or_else(|| self.path.clone(), |v| format!("{v}/{}", self.path));
            let (rp, stream) = self
                .inner
                .read(&self.ctx, &target, OpRead::new())?
                .open(range)
                .await?;
            let rp = match (rp.into_metadata(), &self.version) {
                (Some(meta), Some(v)) => {
                    let mut b = meta.into_builder();
                    b.etag(format!("\"{v}\"")).version(v);
                    RpRead::new(b.build())
                }
                (Some(meta), None) => RpRead::new(meta),
                (None, _) => RpRead::default(),
            };
            Ok((rp, stream))
        }

        async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
            let target = self
                .version
                .as_ref()
                .map_or_else(|| self.path.clone(), |v| format!("{v}/{}", self.path));
            self.inner
                .read(&self.ctx, &target, OpRead::new())?
                .read(range)
                .await
        }
    }

    impl Service for MutationHarness {
        type Reader = HarnessReader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = HarnessDeleter;
        type Copier = oio::Copier;
        type Composer = HarnessComposer;

        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }
        fn capability(&self) -> Capability {
            let mut cap = self.inner.capability();
            cap = cap.with_compose(true);
            cap = cap.with_restore(true);
            cap = cap.with_restore_with_version(true);
            cap = cap.with_read_with_version(true);
            cap = cap.with_delete_with_version(true);
            cap = cap.with_write_can_copy_from(true);
            cap
        }

        fn hints(&self) -> Hints {
            self.inner.hints()
        }
        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }
        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            if path == "ver" {
                let v = args
                    .version()
                    .map(str::to_owned)
                    .unwrap_or_else(|| self.current_version.load(Ordering::Relaxed).to_string());
                return Ok(self
                    .inner
                    .stat(ctx, &format!("{v}/{path}"), OpStat::new())
                    .await?
                    .map_metadata(|m| {
                        let mut b = m.into_builder();
                        b.etag(format!("\"{v}\"")).version(v);
                        b.build()
                    }));
            }
            self.inner.stat(ctx, path, args).await
        }
        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            let version =
                if path == "ver" {
                    Some(args.version().map(str::to_owned).unwrap_or_else(|| {
                        self.current_version.load(Ordering::Relaxed).to_string()
                    }))
                } else {
                    None
                };
            Ok(HarnessReader {
                inner: self.inner.clone(),
                ctx: ctx.clone(),
                path: path.to_owned(),
                version,
            })
        }
        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
            self.inner.write(ctx, path, args)
        }
        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
            self.inner.list(ctx, path, args)
        }
        fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
            Ok(HarnessDeleter {
                inner: self.inner.clone(),
                ctx: ctx.clone(),
                current_version: self.current_version.clone(),
            })
        }
        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            self.inner.copy(ctx, from, to, args)
        }
        fn compose(
            &self,
            ctx: &OperationContext,
            to: &str,
            _: OpCompose,
        ) -> Result<Self::Composer> {
            Ok(HarnessComposer {
                inner: self.inner.clone(),
                ctx: ctx.clone(),
                to: to.to_owned(),
                parts: Vec::new(),
            })
        }
        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }
        async fn restore(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpRestore,
        ) -> Result<RpRestore> {
            self.restored.fetch_add(1, Ordering::Relaxed);
            let target = args
                .version()
                .map_or_else(|| path.to_owned(), |v| format!("{v}/{path}"));
            let mut w = self.inner.write(ctx, &target, OpWrite::new())?;
            w.write(Buffer::from("restored")).await?;
            w.close().await?;
            Ok(RpRestore::default())
        }
        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }

    let source = memory()?;
    source.write("src", "copied").await?;
    source.write("dest", "old").await?;
    source.write("p1", "hel").await?;
    source.write("p2", "lo").await?;
    source.write("composed", "stale").await?;
    source.write("archived", "cold").await?;
    source.write("1/ver", "v1data").await?;
    source.write("2/ver", "v2data").await?;

    let current_version = Arc::new(AtomicUsize::new(1));
    let restored = Arc::new(AtomicUsize::new(0));
    let harness = MutationHarness {
        inner: source.service().clone(),
        current_version: current_version.clone(),
        restored: restored.clone(),
    };
    let op = source
        .layer(harness)
        .layer(CacheLayer::new(memory()?)?.with_ttl(Duration::MAX));

    // 1. Writer::copy_from invalidates destination.
    assert_eq!(op.read("dest").await?.to_vec(), b"old");
    let mut writer = op.writer("dest").await?;
    writer.copy_from("src", ..).await?;
    writer.close().await?;
    assert_eq!(op.read("dest").await?.to_vec(), b"copied");

    // 2. compose invalidates destination.
    assert_eq!(op.read("composed").await?.to_vec(), b"stale");
    op.compose(["p1", "p2"], "composed").await?;
    assert_eq!(op.read("composed").await?.to_vec(), b"hello");

    // 3. restore invalidates target.
    assert_eq!(op.read("archived").await?.to_vec(), b"cold");
    op.restore("archived").await?;
    assert_eq!(restored.load(Ordering::Relaxed), 1);
    assert_eq!(op.read("archived").await?.to_vec(), b"restored");

    // 4. Versioned delete invalidates both the versioned subject and unversioned current subject.
    assert_eq!(op.read("ver").await?.to_vec(), b"v1data");
    assert_eq!(op.read_with("ver").version("1").await?.to_vec(), b"v1data");
    op.delete_with("ver").version("1").await?;
    assert_eq!(
        op.read_with("ver").version("1").await.unwrap_err().kind(),
        ErrorKind::NotFound
    );
    assert_eq!(op.read("ver").await?.to_vec(), b"v2data");

    Ok(())
}

#[tokio::test]
async fn expired_revalidation_and_cold_suffix_stat_coalesce_via_singleflight() -> Result<()> {
    // 1. Expired TTL revalidation coalesces concurrent readers into a single origin stat.
    let stat_gate = Gate::new();
    let probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        stat_gate: Some(stat_gate.clone()),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/hot", "abcdefgh").await?;
    let op = source.layer(probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::ZERO),
    );
    // Initial cold read populates pointer and chunks without calling stat.
    assert_eq!(op.read("hot").await?.to_vec(), b"abcdefgh");
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 1);
    assert_eq!(probe.observed.stats.load(Ordering::Relaxed), 0);

    // Fire 8 concurrent reads against the expired pointer.
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let op = op.clone();
        tasks.push(tokio::spawn(async move { op.read("hot").await }));
    }
    let _ = stat_gate.entered.acquire().await.unwrap();
    // Give sibling tasks a turn to join the in-flight revalidation before releasing.
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    stat_gate.release.add_permits(8);
    for task in tasks {
        assert_eq!(task.await.unwrap()?.to_vec(), b"abcdefgh");
    }
    assert_eq!(
        probe.observed.stats.load(Ordering::Relaxed),
        1,
        "concurrent expired-TTL readers must coalesce into one origin stat"
    );
    assert_eq!(
        probe.observed.reads.load(Ordering::Relaxed),
        1,
        "revalidated readers must reuse cached chunks without extra origin reads"
    );

    // 2. Cold Suffix reads coalesce their initial length-discovery stat into one origin stat.
    let suffix_gate = Gate::new();
    let suffix_probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        stat_gate: Some(suffix_gate.clone()),
        ..Probe::default()
    };
    let suffix_source = memory()?;
    suffix_source.write("1/parquet", "0123456789abcdef").await?;
    let suffix_op = suffix_source.layer(suffix_probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );

    let mut suffix_tasks = Vec::new();
    for _ in 0..8 {
        let op = suffix_op.clone();
        suffix_tasks.push(tokio::spawn(async move {
            op.read_with("parquet").range(BytesRange::suffix(4)).await
        }));
    }
    let _ = suffix_gate.entered.acquire().await.unwrap();
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    suffix_gate.release.add_permits(8);
    for task in suffix_tasks {
        assert_eq!(task.await.unwrap()?.to_vec(), b"cdef");
    }
    assert_eq!(
        suffix_probe.observed.stats.load(Ordering::Relaxed),
        1,
        "concurrent cold suffix readers must coalesce into one origin stat"
    );
    assert_eq!(
        suffix_probe.observed.reads.load(Ordering::Relaxed),
        1,
        "concurrent cold suffix readers must coalesce chunk fills"
    );
    Ok(())
}

#[tokio::test]
async fn observe_stat_preserves_matching_and_unrelated_cold_publish_but_blocks_stale() -> Result<()>
{
    let gate = Gate::new();
    let version = Arc::new(AtomicUsize::new(1));
    let probe = Probe {
        gate: Some(gate.clone()),
        version: Some(version.clone()),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/target", "v1target").await?;
    source.write("1/stale", "v1stale!").await?;
    source.write("2/stale", "v2stale!").await?;

    let op = source.clone().layer(probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );

    // Part 1: Concurrent unrelated `stat` (including misses across all shards) and a
    // matching same-subject `stat` must NOT cancel cold-read pointer publication.
    let cold_task = tokio::spawn({
        let op = op.clone();
        async move { op.read("target").await }
    });
    let _ = gate.entered.acquire().await.unwrap();
    // Run missing stats across many paths to hit every shard, plus a matching stat on `target`.
    for i in 0..300 {
        let _ = op.stat(&format!("unrelated-{i}")).await;
    }
    assert_eq!(op.stat("target").await?.etag(), Some("\"1\""));
    gate.release.add_permits(1);
    assert_eq!(cold_task.await.unwrap()?.to_vec(), b"v1target");
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 1);

    // Pointer must have been published so the next read hits cache.
    assert_eq!(op.read("target").await?.to_vec(), b"v1target");
    assert_eq!(
        probe.observed.reads.load(Ordering::Relaxed),
        1,
        "unrelated or matching stat must not cancel cold-read pointer publish"
    );

    // Part 2: `discard` after `FillError::Changed` increments the shard epoch so
    // another reused Reader's local pointer cache invalidates immediately.
    let sibling_version = Arc::new(AtomicUsize::new(1));
    let sibling_probe = Probe {
        version: Some(sibling_version.clone()),
        ..Probe::default()
    };
    let sibling_op = source.layer(sibling_probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );
    let reader_a = sibling_op.reader("stale").await?;
    let reader_b = sibling_op.reader("stale").await?;
    // Both readers warm chunk 0 and remember the V1 pointer locally.
    assert_eq!(reader_a.read(0..4).await?.to_vec(), b"v1st");
    assert_eq!(reader_b.read(0..4).await?.to_vec(), b"v1st");
    assert_eq!(sibling_probe.observed.reads.load(Ordering::Relaxed), 1);

    // Flip origin to version 2. Reading uncached chunk 1 on `reader_a` triggers
    // `ConditionNotMatch` -> `discard()` -> retry with V2.
    sibling_version.store(2, Ordering::Relaxed);
    assert_eq!(reader_a.read(4..8).await?.to_vec(), b"ale!");
    // Because `discard()` bumped the shard epoch, `reader_b` must immediately
    // drop its local V1 pointer and observe V2 on chunk 0.
    assert_eq!(reader_b.read(0..4).await?.to_vec(), b"v2st");
    Ok(())
}

#[tokio::test]
async fn partial_chunk_miss_reuses_cached_trailing_chunks_without_rereading() -> Result<()> {
    use std::collections::HashMap;
    use std::sync::Mutex;

    #[derive(Debug, Clone, Default)]
    struct KeyCounter {
        reads: Arc<Mutex<HashMap<String, usize>>>,
        writes: Arc<Mutex<HashMap<String, usize>>>,
    }
    impl KeyCounter {
        fn read_prefix(&self, prefix: &str) -> usize {
            self.reads
                .lock()
                .unwrap()
                .iter()
                .filter(|(k, _)| k.starts_with(prefix))
                .map(|(_, v)| *v)
                .sum()
        }
        fn read_chunk(&self, index: u64) -> usize {
            let suffix = format!("{index:x}");
            self.reads
                .lock()
                .unwrap()
                .iter()
                .filter(|(k, _)| k.starts_with("v1/data/") && k.rsplit('/').next() == Some(&suffix))
                .map(|(_, v)| *v)
                .sum()
        }
        fn write_chunk(&self, index: u64) -> usize {
            let suffix = format!("{index:x}");
            self.writes
                .lock()
                .unwrap()
                .iter()
                .filter(|(k, _)| k.starts_with("v1/data/") && k.rsplit('/').next() == Some(&suffix))
                .map(|(_, v)| *v)
                .sum()
        }
        fn clear(&self) {
            self.reads.lock().unwrap().clear();
            self.writes.lock().unwrap().clear();
        }
    }
    impl Layer for KeyCounter {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(KeyCounterService {
                inner,
                reads: self.reads.clone(),
                writes: self.writes.clone(),
            })
        }
    }
    #[derive(Debug)]
    struct KeyCounterService {
        inner: Servicer,
        reads: Arc<Mutex<HashMap<String, usize>>>,
        writes: Arc<Mutex<HashMap<String, usize>>>,
    }
    impl Service for KeyCounterService {
        type Reader = oio::Reader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;
        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }
        fn capability(&self) -> Capability {
            self.inner.capability()
        }

        fn hints(&self) -> Hints {
            self.inner.hints()
        }
        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }
        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            self.inner.stat(ctx, path, args).await
        }
        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            *self
                .reads
                .lock()
                .unwrap()
                .entry(path.to_owned())
                .or_default() += 1;
            self.inner.read(ctx, path, args)
        }
        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
            *self
                .writes
                .lock()
                .unwrap()
                .entry(path.to_owned())
                .or_default() += 1;
            self.inner.write(ctx, path, args)
        }
        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
            self.inner.list(ctx, path, args)
        }
        fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
            self.inner.delete(ctx)
        }
        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            self.inner.copy(ctx, from, to, args)
        }
        fn compose(
            &self,
            ctx: &OperationContext,
            to: &str,
            args: OpCompose,
        ) -> Result<Self::Composer> {
            self.inner.compose(ctx, to, args)
        }
        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }
        async fn restore(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpRestore,
        ) -> Result<RpRestore> {
            self.inner.restore(ctx, path, args).await
        }
        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }

    let probe = Probe {
        version: Some(Arc::new(AtomicUsize::new(1))),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/obj", "aaaabbbbcccc").await?;

    let counter = KeyCounter::default();
    let cache = memory()?.layer(counter.clone());
    let op = source.layer(probe.clone()).layer(
        CacheLayer::new(cache.clone())?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );

    // Warm only chunks 1 and 2 (`4..12`), leaving chunk 0 uncached.
    assert_eq!(
        op.read_with("obj").range(4..12).await?.to_vec(),
        b"bbbbcccc"
    );
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 1);
    assert_eq!(counter.write_chunk(0), 0);
    assert_eq!(counter.write_chunk(1), 1);
    assert_eq!(counter.write_chunk(2), 1);

    // Now read the full object (`0..12`). Chunk 0 misses and is filled from origin,
    // while chunks 1 and 2 must each be read from cache only once (never discarded & re-read).
    counter.clear();
    assert_eq!(op.read("obj").await?.to_vec(), b"aaaabbbbcccc");
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 2);
    assert_eq!(
        counter.write_chunk(0),
        1,
        "only missing chunk 0 must be written during partial miss fill"
    );
    assert_eq!(
        counter.write_chunk(1),
        0,
        "cached chunk 1 must not be rewritten during partial miss fill"
    );
    assert_eq!(
        counter.write_chunk(2),
        0,
        "cached chunk 2 must not be rewritten during partial miss fill"
    );
    assert_eq!(
        counter.read_chunk(1),
        1,
        "chunk 1 must be read from cache once"
    );
    assert_eq!(
        counter.read_chunk(2),
        1,
        "chunk 2 must be read from cache once"
    );

    // The reader resolves the metadata pointer once and reads only the requested chunks.
    counter.clear();
    let reader = op.reader("obj").await?;
    for (offset, expected) in [
        (0, b"aaaa"),
        (4, b"bbbb"),
        (8, b"cccc"),
        (0, b"aaaa"),
        (4, b"bbbb"),
    ] {
        assert_eq!(reader.read(offset..offset + 4).await?.to_vec(), expected);
    }
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 2);
    let chunk_reads = [0, 1, 2].map(|index| counter.read_chunk(index));
    assert!(chunk_reads[0] <= 2);
    assert!(chunk_reads[1] <= 2);
    assert!(chunk_reads[2] <= 1);
    assert_eq!(
        counter.read_prefix(""),
        1 + chunk_reads.iter().sum::<usize>(),
        "only metadata and requested chunks may be read"
    );
    assert_eq!(
        counter.read_prefix("v1/meta/"),
        1,
        "reused Reader must resolve v1/meta once across multiple range reads"
    );

    // Mutating through the operator invalidates the reused Reader's cached pointer.
    let origin_mem = memory()?.layer(Probe::verifiable());
    origin_mem.write("mut", "old-data").await?;
    let mut_op = origin_mem.layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );
    let mut_reader = mut_op.reader("mut").await?;
    assert_eq!(mut_reader.read(0..8).await?.to_vec(), b"old-data");
    mut_op.write("mut", "new-data").await?;
    assert_eq!(mut_reader.read(0..8).await?.to_vec(), b"new-data");

    Ok(())
}

#[tokio::test]
async fn singleflight_truncation_discards_non_contiguous_prefetched_chunks() -> Result<()> {
    let gate = Gate::new();
    let probe = Probe {
        gate: Some(gate.clone()),
        version: Some(Arc::new(AtomicUsize::new(1))),
        ..Probe::default()
    };
    let source = memory()?;
    source.write("1/obj", "aaaabbbbcccc").await?;

    let op = source.layer(probe.clone()).layer(
        CacheLayer::new(memory()?)?
            .with_chunk_size(4)
            .with_ttl(Duration::MAX),
    );

    // Warm only chunk 2 (`8..12`), leaving chunks 0 and 1 uncached.
    gate.release.add_permits(1);
    assert_eq!(op.read_with("obj").range(8..12).await?.to_vec(), b"cccc");
    let _ = gate.entered.acquire().await.unwrap();

    // Hold an in-flight fill of chunk 1 (`4..8`) so a concurrent `0..12` reader's
    // singleflight `[chunk 0, chunk 1]` is truncated to `[chunk 0]` while chunk 2
    // was prefetched from cache.
    let chunk1_task = tokio::spawn({
        let op = op.clone();
        async move { op.read_with("obj").range(4..8).await }
    });
    let _ = gate.entered.acquire().await.unwrap();

    let full_task = tokio::spawn({
        let op = op.clone();
        async move { op.read("obj").await }
    });
    // Wait until `full_task` enters origin for truncated chunk 0, then release both.
    let _ = gate.entered.acquire().await.unwrap();
    gate.release.add_permits(2);

    assert_eq!(chunk1_task.await.unwrap()?.to_vec(), b"bbbb");
    assert_eq!(full_task.await.unwrap()?.to_vec(), b"aaaabbbbcccc");
    assert_eq!(probe.observed.reads.load(Ordering::Relaxed), 3);
    Ok(())
}

#[tokio::test]
async fn copier_next_invalidates_cache_before_close_and_blocks_inflight_publish() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        // 1. Pre-close read and drop-without-close after `OneShotCopier::next()` on `Fs`.
        let dir = tempfile::tempdir().expect("tempdir");
        let fs_origin = Operator::new(Fs::default().root(&dir.path().to_string_lossy()))?;
        let op = fs_origin.layer(CacheLayer::new(memory()?)?.with_ttl(Duration::MAX));
        op.write("src", "copied-new").await?;
        op.write("dst", "old").await?;
        assert_eq!(op.read("dst").await?.to_vec(), b"old");

        let mut copier = op
            .service()
            .copy(op.context(), "src", "dst", OpCopy::new())?;
        assert_eq!(copier.next().await?, None);
        // `OneShotCopier::next()` already committed on storage before `close()`.
        assert_eq!(op.read("dst").await?.to_vec(), b"copied-new");
        copier.close().await?;
        assert_eq!(op.read("dst").await?.to_vec(), b"copied-new");

        op.write("dst-drop", "old").await?;
        assert_eq!(op.read("dst-drop").await?.to_vec(), b"old");
        let mut copier = op
            .service()
            .copy(op.context(), "src", "dst-drop", OpCopy::new())?;
        assert_eq!(copier.next().await?, None);
        drop(copier);
        assert_eq!(op.read("dst-drop").await?.to_vec(), b"copied-new");

        // 2. Concurrent in-flight read during `Copier::next()` must not deadlock or
        // publish a stale pointer after `next()` commits (same-length overwrite forces
        // `begin_mutation` to be the barrier that discards the in-flight publish).
        #[derive(Clone, Debug)]
        struct OneShotCopyLayer;

        #[derive(Debug)]
        struct OneShotCopyService {
            inner: Servicer,
        }

        impl Layer for OneShotCopyLayer {
            fn apply_service(&self, inner: Servicer) -> Servicer {
                Arc::new(OneShotCopyService { inner })
            }
        }

        impl Service for OneShotCopyService {
            type Reader = oio::Reader;
            type Writer = oio::Writer;
            type Lister = oio::Lister;
            type Deleter = oio::Deleter;
            type Copier = oio::OneShotCopier;
            type Composer = oio::Composer;

            fn info(&self) -> ServiceInfo {
                self.inner.info()
            }

            fn capability(&self) -> Capability {
                let mut cap = self.inner.capability();
                cap = cap.with_copy(true);
                cap
            }

            fn hints(&self) -> Hints {
                self.inner.hints()
            }

            async fn create_dir(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpCreateDir,
            ) -> Result<RpCreateDir> {
                self.inner.create_dir(ctx, path, args).await
            }

            async fn stat(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpStat,
            ) -> Result<RpStat> {
                self.inner.stat(ctx, path, args).await
            }

            fn read(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpRead,
            ) -> Result<Self::Reader> {
                self.inner.read(ctx, path, args)
            }

            fn write(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpWrite,
            ) -> Result<Self::Writer> {
                self.inner.write(ctx, path, args)
            }

            fn list(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpList,
            ) -> Result<Self::Lister> {
                self.inner.list(ctx, path, args)
            }

            fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
                self.inner.delete(ctx)
            }

            fn copy(
                &self,
                ctx: &OperationContext,
                from: &str,
                to: &str,
                _args: OpCopy,
            ) -> Result<Self::Copier> {
                let inner = self.inner.clone();
                let ctx = ctx.clone();
                let from = from.to_owned();
                let to = to.to_owned();
                Ok(oio::OneShotCopier::new(async move {
                    let (_, mut stream) = inner
                        .read(&ctx, &from, OpRead::new())?
                        .open(BytesRange::from(..))
                        .await?;
                    let data = stream.read_all().await?;
                    let mut w = inner.write(&ctx, &to, OpWrite::new())?;
                    w.write(data).await?;
                    w.close().await
                }))
            }

            fn compose(
                &self,
                ctx: &OperationContext,
                to: &str,
                args: OpCompose,
            ) -> Result<Self::Composer> {
                self.inner.compose(ctx, to, args)
            }

            async fn rename(
                &self,
                ctx: &OperationContext,
                from: &str,
                to: &str,
                args: OpRename,
            ) -> Result<RpRename> {
                self.inner.rename(ctx, from, to, args).await
            }

            async fn presign(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpPresign,
            ) -> Result<RpPresign> {
                self.inner.presign(ctx, path, args).await
            }
        }

        let gate = Gate::new();
        let probe = Probe {
            gate: Some(gate.clone()),
            ..Probe::verifiable()
        };
        let origin = memory()?.layer(probe).layer(OneShotCopyLayer);
        origin.write("src", "fresh").await?;
        origin.write("gated", "stale").await?;
        let op = origin.layer(
            CacheLayer::new(memory()?)?
                .with_chunk_size(5)
                .with_ttl(Duration::MAX),
        );

        let inflight = tokio::spawn({
            let op = op.clone();
            async move { op.read("gated").await }
        });
        gate.entered.acquire().await.unwrap().forget();

        let mut copier = op
            .service()
            .copy(op.context(), "src", "gated", OpCopy::new())?;
        assert_eq!(copier.next().await?, None);
        drop(copier);

        gate.release.add_permits(1);
        assert_eq!(inflight.await.unwrap()?.to_vec(), b"stale");
        assert_eq!(op.read("gated").await?.to_vec(), b"fresh");

        Ok::<(), Error>(())
    })
    .await
    .expect("copier_next_invalidates_cache_before_close test timed out")
}

#[tokio::test]
async fn writer_pre_close_write_invalidates_cache_and_blocks_inflight_publish() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        // 1. Real `Fs` append writer mutates the file during `write()` before `close()`.
        let dir = tempfile::tempdir().expect("tempdir");
        let origin = Operator::new(Fs::default().root(&dir.path().to_string_lossy()))?;
        let op = origin.layer(CacheLayer::new(memory()?)?.with_ttl(Duration::MAX));

        op.write("fs-file", "old").await?;
        assert_eq!(op.read("fs-file").await?.to_vec(), b"old");

        let mut writer = op.writer_with("fs-file").append(true).await?;
        writer.write("-new1").await?;
        // Read before `close()` observes `"old-new1"` and populates the cache with it.
        assert_eq!(op.read("fs-file").await?.to_vec(), b"old-new1");
        // Second pre-close `write()` mutates again; dropping without `close()` must not leave `"old-new1"` cached.
        writer.write("-new2").await?;
        drop(writer);
        assert_eq!(op.read("fs-file").await?.to_vec(), b"old-new1-new2");

        // 2. Race an in-place `write()` against a concurrent gated read.
        #[derive(Clone, Debug)]
        struct InPlaceWriteLayer;

        #[derive(Debug)]
        struct InPlaceWriteService {
            inner: Servicer,
        }

        struct InPlaceWriter {
            inner: Servicer,
            ctx: OperationContext,
            path: String,
            data: Vec<u8>,
        }

        impl Layer for InPlaceWriteLayer {
            fn apply_service(&self, inner: Servicer) -> Servicer {
                Arc::new(InPlaceWriteService { inner })
            }
        }

        impl Service for InPlaceWriteService {
            type Reader = oio::Reader;
            type Writer = InPlaceWriter;
            type Lister = oio::Lister;
            type Deleter = oio::Deleter;
            type Copier = oio::Copier;
            type Composer = oio::Composer;

            fn info(&self) -> ServiceInfo {
                self.inner.info()
            }

            fn capability(&self) -> Capability {
                let mut cap = self.inner.capability();
                cap = cap.with_write(true);
                cap = cap.with_write_can_multi(true);
                cap
            }

            fn hints(&self) -> Hints {
                self.inner.hints()
            }

            async fn create_dir(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpCreateDir,
            ) -> Result<RpCreateDir> {
                self.inner.create_dir(ctx, path, args).await
            }

            async fn stat(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpStat,
            ) -> Result<RpStat> {
                self.inner.stat(ctx, path, args).await
            }

            fn read(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpRead,
            ) -> Result<Self::Reader> {
                self.inner.read(ctx, path, args)
            }

            fn write(
                &self,
                ctx: &OperationContext,
                path: &str,
                _args: OpWrite,
            ) -> Result<Self::Writer> {
                Ok(InPlaceWriter {
                    inner: self.inner.clone(),
                    ctx: ctx.clone(),
                    path: path.to_owned(),
                    data: Vec::new(),
                })
            }

            fn list(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpList,
            ) -> Result<Self::Lister> {
                self.inner.list(ctx, path, args)
            }

            fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
                self.inner.delete(ctx)
            }

            fn copy(
                &self,
                ctx: &OperationContext,
                from: &str,
                to: &str,
                args: OpCopy,
            ) -> Result<Self::Copier> {
                self.inner.copy(ctx, from, to, args)
            }

            fn compose(
                &self,
                ctx: &OperationContext,
                to: &str,
                args: OpCompose,
            ) -> Result<Self::Composer> {
                self.inner.compose(ctx, to, args)
            }

            async fn rename(
                &self,
                ctx: &OperationContext,
                from: &str,
                to: &str,
                args: OpRename,
            ) -> Result<RpRename> {
                self.inner.rename(ctx, from, to, args).await
            }

            async fn presign(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpPresign,
            ) -> Result<RpPresign> {
                self.inner.presign(ctx, path, args).await
            }
        }

        impl InPlaceWriter {
            async fn commit(&self) -> Result<Metadata> {
                let mut w = self.inner.write(&self.ctx, &self.path, OpWrite::new())?;
                w.write(Buffer::from(self.data.clone())).await?;
                w.close().await
            }
        }

        impl oio::Write for InPlaceWriter {
            async fn write(&mut self, data: Buffer) -> Result<()> {
                self.data.extend_from_slice(&data.to_vec());
                self.commit().await?;
                Ok(())
            }

            async fn close(&mut self) -> Result<Metadata> {
                self.commit().await
            }

            async fn abort(&mut self) -> Result<()> {
                Ok(())
            }
        }

        // A same-length overwrite verifies `begin_mutation` discards the in-flight publish.
        let gate = Gate::new();
        let probe = Probe {
            gate: Some(gate.clone()),
            ..Probe::verifiable()
        };
        let origin = memory()?.layer(probe).layer(InPlaceWriteLayer);
        origin.write("doc", "old00").await?;
        let op = origin.layer(
            CacheLayer::new(memory()?)?
                .with_chunk_size(5)
                .with_ttl(Duration::MAX),
        );

        let inflight = tokio::spawn({
            let op = op.clone();
            async move { op.read("doc").await }
        });
        gate.entered.acquire().await.unwrap().forget();

        let mut writer = op.writer("doc").await?;
        writer.write("first").await?;
        gate.release.add_permits(1);
        assert_eq!(inflight.await.unwrap()?.to_vec(), b"old00");
        assert_eq!(op.read("doc").await?.to_vec(), b"first");
        writer.write("second").await?;
        drop(writer);
        assert_eq!(op.read("doc").await?.to_vec(), b"firstsecond");

        Ok::<(), Error>(())
    })
    .await
    .expect("writer_pre_close_write test timed out")
}

#[tokio::test]
async fn full_read_falls_back_when_http_source_rejects_or_ignores_range_probe() -> Result<()> {
    use http::{Request, Response, StatusCode};
    use opendal_core::{HttpBody, HttpTransport, HttpTransporter};
    use opendal_service_http::Http;

    #[derive(Debug)]
    struct StaticHttpTransport {
        requests: Arc<AtomicUsize>,
        temporary_status: Arc<AtomicUsize>,
        empty_ranges: Arc<Mutex<Vec<Option<http::HeaderValue>>>>,
    }

    impl HttpTransport for StaticHttpTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.requests.fetch_add(1, Ordering::Relaxed);
            let status = self.temporary_status.load(Ordering::Relaxed);
            if status != 0 {
                return Ok(Response::builder()
                    .status(StatusCode::from_u16(status as u16).unwrap())
                    .body(HttpBody::from_buffer(Buffer::from("unavailable")))
                    .unwrap());
            }
            // Ignore `Range` and respond 200 OK like an HTTP endpoint without range support.
            let body: &'static [u8] = match req.uri().path() {
                "/empty" => b"",
                "/empty-416" => {
                    let range = req.headers().get(http::header::RANGE);
                    self.empty_ranges.lock().unwrap().push(range.cloned());
                    if range.is_some() {
                        return Ok(Response::builder()
                            .status(StatusCode::RANGE_NOT_SATISFIABLE)
                            .header(http::header::CONTENT_RANGE, "bytes */0")
                            .body(HttpBody::empty())
                            .unwrap());
                    }
                    b""
                }
                "/hello" => b"hello world",
                _ => {
                    return Ok(Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(HttpBody::empty())
                        .unwrap());
                }
            };
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header(http::header::CONTENT_LENGTH, body.len().to_string())
                .header(http::header::ETAG, "\"v1\"")
                .body(HttpBody::from_buffer(Buffer::from(body)))
                .unwrap())
        }
    }

    let requests = Arc::new(AtomicUsize::new(0));
    let temporary_status = Arc::new(AtomicUsize::new(0));
    let empty_ranges = Arc::default();
    let origin = Operator::new(Http::default().endpoint("http://example.invalid"))?.with_context(
        OperationContext::new().with_http_transport(HttpTransporter::new(StaticHttpTransport {
            requests: requests.clone(),
            temporary_status: temporary_status.clone(),
            empty_ranges: Arc::clone(&empty_ranges),
        })),
    );
    let op = origin
        .clone()
        .layer(CacheLayer::new(memory()?)?.with_chunk_size(4));

    // Full reads succeed on both non-empty and empty objects despite 200 OK to ranged probe.
    assert_eq!(origin.read("hello").await?.to_vec(), b"hello world");
    assert_eq!(op.read("hello").await?.to_vec(), b"hello world");
    assert!(origin.read("empty").await?.is_empty());
    assert!(op.read("empty").await?.is_empty());

    // A 416 from the synthetic range probe also falls back to an unbounded GET.
    assert!(op.read("empty-416").await?.is_empty());
    assert!(matches!(
        empty_ranges.lock().unwrap().as_slice(),
        [Some(_), None]
    ));
    let error = op.read_with("empty-416").range(0..1).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RangeNotSatisfied);

    // Explicit ranged reads preserve the source's Unexpected error without a duplicate request.
    requests.store(0, Ordering::Relaxed);
    let err = op.read_with("hello").range(0..5).await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    assert_eq!(requests.load(Ordering::Relaxed), 1);

    // Temporary source errors (503) propagate without issuing a fallback request.
    temporary_status.store(503, Ordering::Relaxed);
    requests.store(0, Ordering::Relaxed);
    let err = op.read("hello").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    assert!(err.is_temporary());
    assert_eq!(requests.load(Ordering::Relaxed), 1);

    Ok(())
}
