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
use std::env;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures_util::FutureExt;
use http::{HeaderValue, Request, Response, StatusCode};
use libtest_mimic::{Arguments, Completion, Trial};
use opendal_core::raw::ServiceOperation;
use opendal_core::{
    Buffer, Checksum, ChecksumAlgo, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Metadata,
    Operator, OperatorRegistry, WriteChecksum, Writer,
};
use opendal_layer_retry::RetryLayer;
use opendal_service_s3::{S3_SCHEME, register_s3_service};
use rand::prelude::*;
use tokio::runtime::Runtime;
use uuid::Uuid;

// Cases run in parallel and share the default HTTP client. Its pooled connections
// belong to the runtime that opened them, so that runtime must outlive every case.
static RUNTIME: LazyLock<Runtime> =
    LazyLock::new(|| Runtime::new().expect("failed to build the Tokio runtime"));

#[derive(Clone, Copy, PartialEq, Eq)]
enum Setup {
    Standard,
    Express,
    Aws,
    AwsVersioned,
    SiloVersioned,
    SiloAnonymous,
    CephRgw,
    Minio,
    MinioAnonymous,
}

fn main() -> Result<()> {
    let setup = if env::var("OPENDAL_TEST").as_deref() == Ok(S3_SCHEME) {
        let name = env::var("OPENDAL_TEST_SETUP")
            .context("set OPENDAL_TEST_SETUP to the S3 setup name")?;
        let setup = match name.as_str() {
            "aws_s3_express" => Setup::Express,
            "aws_s3_with_versioning" => Setup::AwsVersioned,
            "silo_s3_with_versioning" => Setup::SiloVersioned,
            "silo_s3_with_anonymous" => Setup::SiloAnonymous,
            "ceph_rados_s3" => Setup::CephRgw,
            "minio_s3" => Setup::Minio,
            "minio_s3_with_anonymous" => Setup::MinioAnonymous,
            "aws_s3"
            | "aws_s3_with_list_objects_v1"
            | "aws_s3_with_sse_c"
            | "aws_s3_with_virtual_host" => Setup::Aws,
            "0_silo_s3" | "silo_s3_with_list_objects_v1" | "seaweedfs_s3" => Setup::Standard,
            _ => anyhow::bail!("unknown S3 setup {name:?}"),
        };
        opendal_executor_tokio::install_default();
        opendal_http_transport_reqwest::install_default();
        register_s3_service(OperatorRegistry::get());
        Some(setup)
    } else {
        None
    };
    let mut tests = Vec::new();
    macro_rules! case {
        ($test:ident) => {
            tests.push(live(stringify!($test), setup, $test))
        };
    }
    let minio = matches!(setup, Some(Setup::Minio | Setup::MinioAnonymous));
    if setup.is_none() || minio {
        case!(test_minio_write_without_crc64nvme_receipt);
    }
    if setup.is_none() || setup == Some(Setup::CephRgw) {
        case!(test_ceph_rgw_writer_copy_checks_source_etag);
    }
    if !minio {
        case!(test_write_with_unsupported_checksum);
        case!(test_s3_writer_rejects_sha256_checksum);
        case!(test_write_with_checksum);
        case!(test_write_with_checksum_mismatch);
        case!(test_writer_with_checksum_multipart);
        case!(test_writer_with_checksum_multipart_mismatch);
        case!(test_writer_with_any_checksum_multipart);
    }
    if setup.is_none() || setup == Some(Setup::AwsVersioned) {
        case!(test_s3_read_and_stat_with_checksum);
        for (name, intent, algo) in [
            ("fast", WriteChecksum::Fast, ChecksumAlgo::Crc64Nvme),
            (
                "crc32c",
                WriteChecksum::Algo(ChecksumAlgo::Crc32c),
                ChecksumAlgo::Crc32c,
            ),
            (
                "crc64nvme",
                WriteChecksum::Algo(ChecksumAlgo::Crc64Nvme),
                ChecksumAlgo::Crc64Nvme,
            ),
        ] {
            let write_intent = intent.clone();
            tests.push(live(
                format!("test_s3_write_with_{name}_checksum"),
                setup,
                async move |op, fixture| {
                    test_s3_write_with_checksum_intent(op, fixture, write_intent, algo).await
                },
            ));
            tests.push(live(
                format!("test_s3_writer_with_{name}_checksum_multipart"),
                setup,
                async move |op, fixture| {
                    test_s3_writer_with_checksum_intent(op, fixture, intent, algo).await
                },
            ));
        }
    }
    libtest_mimic::run(&Arguments::from_args(), tests).exit();
}

fn live(
    name: impl Into<String>,
    setup: Option<Setup>,
    case: impl AsyncFnOnce(Operator, &mut Fixture) -> Result<()> + Send + 'static,
) -> Trial {
    Trial::ignorable_test(name, move || {
        let Some(setup) = setup else {
            return Ok(Completion::ignored_with("requires OPENDAL_TEST=s3"));
        };
        RUNTIME.block_on(async {
            let mut fixture = Fixture::new(setup)?;
            let op = Operator::via_iter(S3_SCHEME, fixture.config.clone())?
                .layer(RetryLayer::new().with_max_times(4).with_jitter());
            let cap = op.info().capability();
            ensure!(
                cap.write_with_checksum() && cap.write_can_multi(),
                "S3 setup requires multipart checksums"
            );
            ensure!(
                cap.stat_with_version() != (setup == Setup::Express),
                "S3 Express configuration does not match setup"
            );
            let result = AssertUnwindSafe(case(op.clone(), &mut fixture))
                .catch_unwind()
                .await;
            let cleanup = fixture.cleanup(&op).await;
            if let Err(err) = &cleanup {
                eprintln!("S3 cleanup failed for {}: {err:#}", op.info().root());
            }
            result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
            cleanup
        })?;
        Ok(Completion::Completed)
    })
    .with_ignored_flag(setup.is_none())
}

struct Fixture {
    config: HashMap<String, String>,
    paths: Vec<String>,
    default_algo: ChecksumAlgo,
    versioned: bool,
}

impl Fixture {
    fn new(setup: Setup) -> Result<Self> {
        let mut config: HashMap<_, _> = env::vars()
            .filter_map(|(key, value)| {
                let key = key.strip_prefix("OPENDAL_S3_")?;
                (!value.is_empty() && value != "__OPENDAL_TEST_UNSET__")
                    .then(|| (key.to_ascii_lowercase(), value))
            })
            .collect();
        ensure!(config.contains_key("bucket"), "missing OPENDAL_S3_BUCKET");
        let express = setup == Setup::Express;
        if !express {
            ensure!(
                config.contains_key("endpoint"),
                "missing OPENDAL_S3_ENDPOINT"
            );
        }
        let minio = matches!(setup, Setup::Minio | Setup::MinioAnonymous);
        ensure!(
            (config.get("provider").map(String::as_str) == Some("minio")) == minio,
            "MinIO provider does not match setup"
        );
        if !minio {
            ensure!(config.contains_key("region"), "missing OPENDAL_S3_REGION");
        }
        let anonymous = matches!(setup, Setup::MinioAnonymous | Setup::SiloAnonymous);
        if anonymous {
            ensure!(
                ["skip_signature", "allow_anonymous"]
                    .iter()
                    .any(|key| matches!(config.get(*key).map(String::as_str), Some("true" | "on"))),
                "anonymous S3 setup requires unsigned requests"
            );
        } else {
            ensure!(
                config.contains_key("access_key_id") && config.contains_key("secret_access_key"),
                "missing S3 credentials"
            );
        }
        config.insert("disable_config_load".into(), "true".into());
        config.insert("disable_ec2_metadata".into(), "true".into());
        let root = config.entry("root".into()).or_default();
        *root = format!("{root}/s3-live-{}/", Uuid::new_v4());
        Ok(Self {
            config,
            paths: Vec::new(),
            // The `ceph-rgw` provider uses CRC32C and rejects CRC64NVME.
            default_algo: if matches!(setup, Setup::Express | Setup::CephRgw) {
                ChecksumAlgo::Crc32c
            } else {
                ChecksumAlgo::Crc64Nvme
            },
            // All general-purpose AWS setups use the same versioned bucket, even
            // when the portable suite disables version operations for that setup.
            versioned: matches!(
                setup,
                Setup::Aws | Setup::AwsVersioned | Setup::SiloVersioned
            ),
        })
    }

    fn new_file_path(&mut self) -> String {
        let path = Uuid::new_v4().to_string();
        self.paths.push(path.clone());
        path
    }

    async fn cleanup(self, op: &Operator) -> Result<()> {
        let mut failures = Vec::new();
        if self.versioned {
            // A retry or failed receipt check can leave versions the writer never returned.
            for entry in op.list_with("/").recursive(true).versions(true).await? {
                let Some(version) = entry.metadata().version().filter(|v| !v.is_empty()) else {
                    failures.push(format!("missing version for {}", entry.path()));
                    continue;
                };
                if !self.paths.iter().any(|path| path == entry.path()) {
                    failures.push(format!("unexpected path {}", entry.path()));
                    continue;
                }
                if let Err(err) = op.delete_with(entry.path()).version(version).await {
                    failures.push(format!("{} version {version}: {err:#}", entry.path()));
                }
            }
        } else {
            for path in self.paths {
                if let Err(err) = op.delete(&path).await {
                    failures.push(format!("{path}: {err:#}"));
                }
            }
        }
        ensure!(failures.is_empty(), "{}", failures.join(", "));
        Ok(())
    }
}

// Keep close errors distinct from write and abort errors: only close can satisfy
// the multipart mismatch assertion.
async fn upload(
    mut writer: Writer,
    parts: impl IntoIterator<Item = Bytes>,
) -> Result<opendal_core::Result<Metadata>> {
    let result = AssertUnwindSafe(async {
        for part in parts {
            writer.write(part).await?;
        }
        Ok::<_, anyhow::Error>(writer.close().await)
    })
    .catch_unwind()
    .await;
    if !matches!(result, Ok(Ok(Ok(_)))) {
        writer.abort().await.context("abort multipart upload")?;
    }
    result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

fn random_content() -> Vec<u8> {
    let mut rng = rand::rng();
    let mut content = vec![0; rng.random_range(1..4 * 1024 * 1024)];
    rng.fill_bytes(&mut content);
    content
}

fn s3_crc_checksum(algo: ChecksumAlgo, content: &[u8]) -> Checksum {
    match algo {
        ChecksumAlgo::Crc32c => {
            let crc = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, content) as u32;
            Checksum::new(algo, crc.to_be_bytes())
        }
        ChecksumAlgo::Crc64Nvme => {
            let crc = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc64Nvme, content);
            Checksum::new(algo, crc.to_be_bytes())
        }
        _ => unreachable!("S3 full-object write checksums use CRC32C or CRC64NVME"),
    }
}

fn s3_crc_checksums(default_algo: ChecksumAlgo, content: &[u8]) -> Vec<Checksum> {
    let mut checksums = vec![s3_crc_checksum(ChecksumAlgo::Crc32c, content)];
    if default_algo == ChecksumAlgo::Crc64Nvme {
        checksums.push(s3_crc_checksum(ChecksumAlgo::Crc64Nvme, content));
    }
    checksums
}

/// Return a checksum of the same algorithm and length that does not match.
fn corrupt_checksum(checksum: &Checksum) -> Checksum {
    let mut value = checksum.value.clone();
    value[0] ^= 0xff;
    Checksum::new(checksum.algo, value)
}

/// An unsupported checksum intent fails before writing anything.
async fn test_write_with_unsupported_checksum(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let intent = WriteChecksum::Expected(Checksum::new(ChecksumAlgo::Md5, [0; 16]));

    let path = fixture.new_file_path();
    let err = op
        .write_with(&path, "content")
        .checksum(intent)
        .await
        .expect_err("write with an unsupported checksum must fail");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert_eq!(
        op.stat(&path)
            .await
            .expect_err("file must not exist")
            .kind(),
        ErrorKind::NotFound
    );
    Ok(())
}

async fn test_s3_writer_rejects_sha256_checksum(op: Operator, fixture: &mut Fixture) -> Result<()> {
    for intent in [
        WriteChecksum::Algo(ChecksumAlgo::Sha256),
        WriteChecksum::Expected(Checksum::new(ChecksumAlgo::Sha256, [0; 32])),
    ] {
        let err = op
            .writer_with(&fixture.new_file_path())
            .checksum(intent.clone())
            .await
            .expect_err("S3 must reject SHA-256 before opening a writer");
        assert_eq!(err.kind(), ErrorKind::Unsupported, "{intent:?}: {err}");
    }
    Ok(())
}

/// Write with a matching checksum should succeed and return the checksum.
async fn test_write_with_checksum(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let content = random_content();

    for checksum in s3_crc_checksums(fixture.default_algo, &content) {
        let path = fixture.new_file_path();
        let meta = op
            .write_with(&path, content.clone())
            .checksum(checksum.clone())
            .await?;
        assert_eq!(meta.checksum(), Some(checksum));
        assert_eq!(
            op.read(&path).await?.to_bytes(),
            Bytes::from(content.clone())
        );
    }
    Ok(())
}

#[derive(Default)]
struct WriteAttempts {
    completed: AtomicUsize,
    puts_without_crc64nvme: AtomicUsize,
}

struct S3ChecksumWriteAttempts {
    inner: HttpTransporter,
    operation: ServiceOperation,
    attempts: Arc<WriteAttempts>,
}

impl HttpTransport for S3ChecksumWriteAttempts {
    async fn fetch(&self, request: Request<Buffer>) -> opendal_core::Result<Response<HttpBody>> {
        let target = request.extensions().get::<ServiceOperation>() == Some(&self.operation);
        let response = self.inner.fetch(request).await?;
        let status = response.status();
        if target
            && !status.is_server_error()
            && status != StatusCode::REQUEST_TIMEOUT
            && status != StatusCode::TOO_MANY_REQUESTS
        {
            self.attempts.completed.fetch_add(1, Ordering::Relaxed);
            if self.operation == ServiceOperation("PutObject")
                && status.is_success()
                && !response.headers().contains_key("x-amz-checksum-crc64nvme")
            {
                self.attempts
                    .puts_without_crc64nvme
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(response)
    }
}

// RetryLayer makes exhausted errors persistent. Observe the completed requests
// to distinguish a terminal checksum failure from retries of that failure.
fn observe_s3_checksum_write(
    op: &Operator,
    operation: ServiceOperation,
) -> (Operator, Arc<WriteAttempts>) {
    let attempts = Arc::new(WriteAttempts::default());
    let context = op.context();
    let transport = HttpTransporter::new(S3ChecksumWriteAttempts {
        inner: context.http_transport().clone(),
        operation,
        attempts: attempts.clone(),
    });
    (
        op.clone()
            .with_context(context.with_http_transport(transport)),
        attempts,
    )
}

/// The pinned MinIO fixture stores a PUT but omits the requested CRC-64/NVME receipt.
async fn test_minio_write_without_crc64nvme_receipt(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let content = Bytes::from_static(b"123456789");
    for intent in [
        WriteChecksum::Any,
        WriteChecksum::Expected(Checksum::new(ChecksumAlgo::Crc64Nvme, [0; 8])),
    ] {
        let (op, attempts) = observe_s3_checksum_write(&op, ServiceOperation("PutObject"));
        let path = fixture.new_file_path();
        let err = op
            .write_with(&path, content.clone())
            .checksum(intent)
            .await
            .expect_err("a PUT without a checksum receipt must fail");
        assert_eq!(err.kind(), ErrorKind::Unexpected, "{err}");
        assert!(!err.is_temporary(), "{err}");
        assert_eq!(attempts.completed.load(Ordering::Relaxed), 1);
        assert_eq!(
            attempts.puts_without_crc64nvme.load(Ordering::Relaxed),
            1,
            "expected a successful PutObject without x-amz-checksum-crc64nvme"
        );
        assert_eq!(op.read(&path).await?.to_bytes(), content);
    }
    Ok(())
}

// The portable source-condition test requires native writer copies. Verify
// the same protection on RGW when OpenDAL streams the source range instead.
async fn test_ceph_rgw_writer_copy_checks_source_etag(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let source = fixture.new_file_path();
    let target = fixture.new_file_path();
    let chunk = 5 * 1024 * 1024;
    let mut content = vec![1; chunk + 1];
    content[0] = 0;
    let content = Bytes::from(content);
    let meta = op.write(&source, content.clone()).await?;
    let mut options = opendal_core::options::ReadOptions::default();
    options.range = (1..1 + chunk as u64).into();
    options.if_match = Some(meta.etag().context("missing source ETag")?.to_owned());

    let mut writer = op.writer_with(&target).chunk(chunk).await?;
    writer.copy_from_options(&source, options.clone()).await?;
    writer.close().await?;
    assert!(op.read(&target).await?.to_bytes() == content[1..]);

    op.write(&source, vec![2; chunk + 1]).await?;
    let mut writer = op.writer_with(&target).chunk(chunk).await?;
    // Start the multipart upload before the source condition fails.
    let part = Bytes::from(vec![3; chunk]);
    for _ in 0..3 {
        writer.write(part.clone()).await?;
    }
    let err = match writer.copy_from_options(&source, options).await {
        Err(err) => err,
        Ok(()) => writer
            .close()
            .await
            .expect_err("stale source ETag accepted"),
    };
    writer.abort().await?;
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    assert!(op.read(&target).await?.to_bytes() == content[1..]);
    Ok(())
}

/// Write with a mismatching checksum should fail without creating the file.
async fn test_write_with_checksum_mismatch(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let content = random_content();

    for checksum in s3_crc_checksums(fixture.default_algo, &content) {
        let (op, attempts) = observe_s3_checksum_write(&op, ServiceOperation("PutObject"));
        let path = fixture.new_file_path();
        let err = op
            .write_with(&path, content.clone())
            .checksum(corrupt_checksum(&checksum))
            .await
            .expect_err("write with a mismatching checksum must fail");
        assert_eq!(err.kind(), ErrorKind::ChecksumMismatch, "{err}");
        assert_eq!(
            attempts.completed.load(Ordering::Relaxed),
            1,
            "must not retry BadDigest"
        );
        assert_eq!(
            op.stat(&path)
                .await
                .expect_err("file must not exist")
                .kind(),
            ErrorKind::NotFound
        );
    }
    Ok(())
}

/// S3 returns the verified digest of the exact bytes written by PutObject.
async fn test_s3_write_with_checksum_intent(
    op: Operator,
    fixture: &mut Fixture,
    intent: WriteChecksum,
    algo: ChecksumAlgo,
) -> Result<()> {
    let path = fixture.new_file_path();
    let content = Bytes::from_static(b"123456789");
    let meta = op
        .write_with(&path, content.clone())
        .checksum(intent)
        .await?;
    assert_eq!(meta.checksum(), Some(s3_crc_checksum(algo, &content)));
    let version = meta
        .version()
        .filter(|version| !version.is_empty() && *version != "null")
        .expect("AWS fixture must return a version");
    assert_eq!(
        op.read_with(&path).version(version).await?.to_bytes(),
        content
    );
    Ok(())
}

fn multipart_checksum_content(op: &Operator) -> Result<(usize, Vec<u8>)> {
    let chunk = usize::try_from(
        op.info()
            .capability()
            .write_multi_min_size()
            .unwrap_or(1024),
    )?;
    let mut content = Vec::with_capacity(chunk * 2 + 1);
    content.extend(std::iter::repeat_n(1, chunk));
    content.extend(std::iter::repeat_n(2, chunk));
    content.push(3);
    Ok((chunk, content))
}

/// S3 returns the verified digest across concurrent parts and the short final part.
async fn test_s3_writer_with_checksum_intent(
    op: Operator,
    fixture: &mut Fixture,
    intent: WriteChecksum,
    algo: ChecksumAlgo,
) -> Result<()> {
    let path = fixture.new_file_path();
    let (chunk, content) = multipart_checksum_content(&op)?;
    let content = Bytes::from(content);
    let writer = op
        .writer_with(&path)
        .chunk(chunk)
        .concurrent(3)
        .checksum(intent)
        .await?;
    let meta = upload(writer, [content.clone()]).await??;
    assert_eq!(meta.checksum(), Some(s3_crc_checksum(algo, &content)));
    let version = meta
        .version()
        .filter(|version| !version.is_empty() && *version != "null")
        .expect("AWS fixture must return a version");
    let stored = op.read_with(&path).version(version).await?.to_bytes();
    assert!(
        stored == content,
        "exact-version read differs from the uploaded data"
    );
    Ok(())
}

/// A checksum covers the whole file when a writer splits it into parts.
async fn test_writer_with_checksum_multipart(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (chunk, content) = multipart_checksum_content(&op)?;

    for checksum in s3_crc_checksums(fixture.default_algo, &content) {
        let path = fixture.new_file_path();
        let writer = op
            .writer_with(&path)
            .chunk(chunk)
            .concurrent(3)
            .checksum(checksum.clone())
            .await?;
        let meta = upload(writer, content.chunks(chunk).map(Bytes::copy_from_slice)).await??;
        assert_eq!(meta.checksum(), Some(checksum));
        assert_eq!(
            op.read(&path).await?.to_bytes(),
            Bytes::from(content.clone())
        );
    }
    Ok(())
}

/// S3 verifies and returns the whole-object CRC for a concurrent checksum write.
async fn test_writer_with_any_checksum_multipart(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let (chunk, content) = multipart_checksum_content(&op)?;
    let path = fixture.new_file_path();
    let writer = op
        .writer_with(&path)
        .chunk(chunk)
        .concurrent(3)
        .checksum(WriteChecksum::Any)
        .await?;
    let meta = upload(writer, content.chunks(chunk).map(Bytes::copy_from_slice)).await??;
    assert_eq!(
        meta.checksum(),
        Some(s3_crc_checksum(fixture.default_algo, &content))
    );
    assert_eq!(op.read(&path).await?.to_bytes(), Bytes::from(content));
    Ok(())
}

/// A mismatching full-file checksum fails a multipart write on close.
async fn test_writer_with_checksum_multipart_mismatch(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let (chunk, content) = multipart_checksum_content(&op)?;

    for checksum in s3_crc_checksums(fixture.default_algo, &content) {
        let (op, attempts) =
            observe_s3_checksum_write(&op, ServiceOperation("CompleteMultipartUpload"));
        let path = fixture.new_file_path();
        let writer = op
            .writer_with(&path)
            .chunk(chunk)
            .concurrent(3)
            .checksum(corrupt_checksum(&checksum))
            .await?;
        let err = upload(writer, content.chunks(chunk).map(Bytes::copy_from_slice))
            .await?
            .expect_err("close with a mismatching checksum must fail");
        assert_eq!(err.kind(), ErrorKind::ChecksumMismatch, "{err}");
        assert_eq!(
            attempts.completed.load(Ordering::Relaxed),
            1,
            "must not retry BadDigest"
        );
        assert_eq!(
            op.stat(&path)
                .await
                .expect_err("file must not exist")
                .kind(),
            ErrorKind::NotFound
        );
    }
    Ok(())
}

struct S3ReadChecksumTransport {
    inner: HttpTransporter,
    checksum_type: Option<&'static str>,
}

impl HttpTransport for S3ReadChecksumTransport {
    async fn fetch(&self, request: Request<Buffer>) -> opendal_core::Result<Response<HttpBody>> {
        let mode = self
            .checksum_type
            .map(|_| HeaderValue::from_static("ENABLED"));
        assert_eq!(request.headers().get("x-amz-checksum-mode"), mode.as_ref());
        let response = self.inner.fetch(request).await?;
        if response.status().is_success()
            && let Some(checksum_type) = self.checksum_type
        {
            // In particular, only a response carrying a composite checksum can
            // test that OpenDAL omits it from public metadata.
            assert_eq!(
                response.headers().get("x-amz-checksum-type"),
                Some(&HeaderValue::from_static(checksum_type))
            );
            assert!(response.headers().contains_key("x-amz-checksum-crc32c"));
        }
        Ok(response)
    }
}

async fn assert_s3_read_and_stat_checksum(
    op: &Operator,
    path: &str,
    metadata: Metadata,
    content: &[u8],
    checksum_type: &'static str,
    checksum: Option<Checksum>,
) -> anyhow::Result<()> {
    let version = metadata
        .version()
        .filter(|version| !version.is_empty() && *version != "null")
        .expect("AWS fixture must return a version");
    for (wire_type, expected) in [(None, None), (Some(checksum_type), checksum)] {
        let context = op.context();
        let op = op
            .clone()
            .with_context(context.with_http_transport(HttpTransporter::new(
                S3ReadChecksumTransport {
                    inner: context.http_transport().clone(),
                    checksum_type: wire_type,
                },
            )));
        let mut stat = op.stat_with(path).version(version);
        let mut reader = op.reader_with(path).version(version);
        if wire_type.is_some() {
            stat = stat.checksum(true);
            reader = reader.checksum(true);
        }
        assert_eq!(stat.await?.checksum(), expected);
        let reader = reader.await?;
        assert!(reader.read(..).await?.to_bytes().as_ref() == content);
        assert_eq!(
            reader.metadata().expect("read metadata").checksum(),
            expected
        );
    }
    Ok(())
}

/// The checksum hint exposes only stored full-object digests on AWS S3.
async fn test_s3_read_and_stat_with_checksum(
    op: Operator,
    fixture: &mut Fixture,
) -> anyhow::Result<()> {
    let path = &fixture.new_file_path();
    let content = Bytes::from_static(b"123456789");
    let meta = op
        .write_with(path, content.clone())
        .checksum(ChecksumAlgo::Crc32c)
        .await?;
    let checksum = Checksum::new(ChecksumAlgo::Crc32c, [0xe3, 0x06, 0x92, 0x83]);
    assert_s3_read_and_stat_checksum(&op, path, meta, &content, "FULL_OBJECT", Some(checksum))
        .await?;

    // The legacy CRC32C configuration creates composite multipart checksums.
    // Keep that configuration local to the operator that seeds this object.
    let mut config = fixture.config.clone();
    config.insert("checksum_algorithm".to_string(), "crc32c".to_string());
    let composite = Operator::via_iter("s3", config)?.with_context(op.context().clone());
    let path = &fixture.new_file_path();
    let chunk = usize::try_from(
        op.info()
            .capability()
            .write_multi_min_size()
            .expect("S3 multipart minimum"),
    )?;
    let mut content = vec![1; chunk + 1];
    content[chunk] = 2;
    let content = Bytes::from(content);
    let writer = composite.writer_with(path).chunk(chunk).await?;
    let meta = upload(writer, [content.clone()]).await??;
    assert_s3_read_and_stat_checksum(&op, path, meta, &content, "COMPOSITE", None).await
}
