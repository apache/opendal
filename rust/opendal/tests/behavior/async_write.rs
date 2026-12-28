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
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use futures::AsyncWriteExt;
use futures::SinkExt;
use futures::StreamExt;
use futures::io::BufReader;
use futures::io::Cursor;
use futures::stream;
use http::{Request, Response, StatusCode};
use opendal::raw::ServiceOperation;

use crate::*;

pub fn tests(op: &Operator, tests: &mut Vec<Case>) {
    let cap = op.info().capability();
    let write = cap.read() && cap.write() && cap.stat();
    let multipart = write && cap.write_can_multi();
    let checksum = cap.read() && cap.write() && cap.write_with_checksum();
    let scheme = op.info().scheme();
    let minio = scheme == "s3" && std::env::var("OPENDAL_S3_PROVIDER").as_deref() == Ok("minio");
    let test_s3_checksums = scheme == "s3" && !minio;
    let minio_without_crc64nvme =
        minio && std::env::var("OPENDAL_TEST_MINIO_WITHOUT_CRC64NVME").as_deref() == Ok("true");

    tests.extend([
        case!(
            test_writer_with_resume_token,
            cap.read() && cap.write() && cap.write_can_multi() && cap.write_with_resume_token(),
            "write-resumption#restarting-a-transfer"
        ),
        case!(
            test_write_with_empty_content,
            write && cap.write_can_empty()
        ),
        case!(test_write_with_dir_path, write),
        case!(test_write_with_special_chars, write),
        case!(
            test_write_with_cache_control,
            write,
            "metadata#presentation-headers"
        ),
        case!(
            test_write_with_content_type,
            write,
            "metadata#presentation-headers"
        ),
        case!(
            test_write_with_content_disposition,
            write,
            "metadata#presentation-headers"
        ),
        case!(
            test_write_with_content_encoding,
            write,
            "metadata#presentation-headers"
        ),
        case!(
            test_write_with_if_none_match,
            write && cap.write_with_if_none_match(),
            "conditional-operations"
        ),
        case!(
            test_write_with_if_not_exists,
            write && cap.write_with_if_not_exists(),
            "conditional-operations"
        ),
        case!(
            test_write_with_if_match,
            write && cap.write_with_if_match(),
            "conditional-operations"
        ),
        case!(
            test_write_with_version_conditions,
            write && cap.write_with_if_version_match() && cap.write_with_if_version_not_match(),
            "conditional-operations"
        ),
        case!(
            test_write_if_not_changed,
            write && (cap.write_with_if_version_match() || cap.write_with_if_match()),
            "conditional-operations#if_not_changed-lowering"
        ),
        case!(
            test_write_with_user_metadata,
            write && cap.write_with_user_metadata(),
            "metadata"
        ),
        case!(test_write_returns_metadata, write, "metadata"),
        case!(test_writer_write, multipart),
        case!(test_writer_write_with_overwrite, write),
        case!(test_writer_write_with_concurrent, multipart),
        case!(test_writer_sink, multipart),
        case!(test_writer_sink_with_concurrent, multipart),
        case!(test_writer_abort, write),
        case!(test_writer_abort_with_concurrent, write),
        case!(test_writer_futures_copy, multipart),
        case!(test_writer_futures_copy_with_concurrent, multipart),
        case!(test_writer_return_metadata, multipart, "metadata"),
        case!(test_writer_copy_from_interleaved, multipart),
        case!(
            test_writer_copy_from_mismatched_if_match_preserves_target,
            multipart && cap.write_can_copy_from() && cap.read_with_if_match(),
            "conditional-operations"
        ),
        case!(test_writer_write_non_contiguous_data, write),
        case!(
            test_writer_write_with_if_not_exists,
            multipart && cap.write_with_if_not_exists(),
            "conditional-operations"
        ),
        case!(
            test_writer_write_with_if_none_match,
            multipart && cap.write_with_if_none_match(),
            "conditional-operations"
        ),
        case!(
            test_writer_write_with_if_match,
            multipart && cap.write_with_if_match(),
            "conditional-operations"
        ),
        case!(
            test_writer_write_with_version_conditions,
            multipart && cap.write_with_if_version_match() && cap.write_with_if_version_not_match(),
            "conditional-operations"
        ),
        case!(
            test_write_with_content_language,
            write,
            "metadata#content-language"
        ),
        case!(
            test_write_with_content_language_multipart,
            multipart,
            "metadata#content-language"
        ),
        case!(test_write_with_expires, write && cap.write_with_expires()),
        case!(
            test_write_with_zero_expires,
            write && cap.write_with_expires()
        ),
        case!(
            test_write_with_unsupported_checksum,
            cap.write() && cap.stat() && (!cap.write_with_checksum() || test_s3_checksums),
            "checksum"
        ),
        case!(
            test_s3_writer_rejects_sha256_checksum,
            test_s3_checksums && cap.write() && cap.write_with_checksum(),
            "checksum"
        ),
        case!(
            test_minio_write_without_crc64nvme_receipt,
            minio_without_crc64nvme && cap.read() && cap.write(),
            "checksum"
        ),
        case!(
            test_write_with_any_checksum,
            checksum && !minio_without_crc64nvme,
            "checksum"
        ),
        case!(
            test_oss_writer_with_fast_checksum,
            checksum && scheme == "oss" && cap.write_can_multi(),
            "checksum"
        ),
        case!(
            test_write_with_checksum,
            checksum && test_s3_checksums && cap.stat(),
            "checksum"
        ),
        case!(
            test_write_with_checksum_mismatch,
            checksum && test_s3_checksums && cap.stat(),
            "checksum"
        ),
        case!(
            test_writer_with_checksum_multipart,
            checksum && test_s3_checksums && cap.stat() && cap.write_can_multi(),
            "checksum"
        ),
        case!(
            test_writer_with_checksum_multipart_mismatch,
            checksum && test_s3_checksums && cap.stat() && cap.write_can_multi(),
            "checksum"
        ),
        case!(
            test_writer_with_any_checksum_multipart,
            checksum && test_s3_checksums && cap.stat() && cap.write_can_multi(),
            "checksum"
        ),
        case!(test_write_with_append, write && cap.write_can_append()),
        case!(test_writer_with_append, write && cap.write_can_append()),
    ]);

    let versioned = checksum && cap.read_with_version() && aws_s3_checksum_fixture(op);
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
        tests.push(Case {
            name: format!("test_s3_write_with_{name}_checksum"),
            spec: Some("checksum#write-intents"),
            requires: versioned,
            run: Box::new(move |op, fixture| {
                Box::pin(test_s3_write_with_checksum_intent(
                    op,
                    fixture,
                    write_intent,
                    algo,
                ))
            }),
        });
        tests.push(Case {
            name: format!("test_s3_writer_with_{name}_checksum_multipart"),
            spec: Some("checksum#write-intents"),
            requires: versioned && cap.write_can_multi(),
            run: Box::new(move |op, fixture| {
                Box::pin(test_s3_writer_with_checksum_intent(
                    op, fixture, intent, algo,
                ))
            }),
        });
    }
}

/// Write a file with empty content.
pub async fn test_write_with_empty_content(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();

    let bs: Vec<u8> = vec![];
    op.write(&path, bs).await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), 0);
    Ok(())
}

/// Write file with dir path should return an error
pub async fn test_write_with_dir_path(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_dir_path();

    for directory in [path.as_str(), "/"] {
        let err = op.write(directory, vec![1]).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsADirectory, "{directory}");
    }

    Ok(())
}

/// Write a single file with special chars should succeed.
pub async fn test_write_with_special_chars(op: Operator, fixture: &mut Fixture) -> Result<()> {
    // Ignore test for vercel blob https://github.com/apache/opendal/pull/4103.
    #[cfg(feature = "services-vercel-blob")]
    if op.info().scheme() == services::VERCEL_BLOB_SCHEME {
        log::warn!("ignore test for vercel blob https://github.com/apache/opendal/pull/4103");
        return Ok(());
    }

    let path = format!("{}/file !@#$%^&()_+-=;',.txt", uuid::Uuid::new_v4());
    let (path, content, size) = fixture.new_file_with_path(op.clone(), &path);

    op.write(&path, content).await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), size as u64);

    Ok(())
}

/// Accept Cache-Control and preserve the written bytes.
pub async fn test_write_with_cache_control(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let content = Buffer::from("cache control");
    let requested = "no-cache, no-store, max-age=300";
    op.write_with(&path, content.clone())
        .cache_control(requested)
        .await?;

    check_write_presentation_header(
        fixture,
        &op,
        &path,
        content,
        Metadata::cache_control,
        requested,
        false,
    )
    .await
}

/// Accept Content-Type and preserve the written bytes.
pub async fn test_write_with_content_type(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let content = Buffer::from(r#"{"hello":"world"}"#);
    let requested = "application/json";
    op.write_with(&path, content.clone())
        .content_type(requested)
        .await?;

    check_write_presentation_header(
        fixture,
        &op,
        &path,
        content,
        Metadata::content_type,
        requested,
        false,
    )
    .await
}

/// Accept Content-Disposition and preserve the written bytes.
pub async fn test_write_with_content_disposition(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let path = fixture.new_file_path();
    let content = Buffer::from("content disposition");
    let requested = r#"attachment; filename="filename.jpg""#;
    op.write_with(&path, content.clone())
        .content_disposition(requested)
        .await?;

    check_write_presentation_header(
        fixture,
        &op,
        &path,
        content,
        Metadata::content_disposition,
        requested,
        false,
    )
    .await
}

/// Accept Content-Encoding and preserve the written bytes.
pub async fn test_write_with_content_encoding(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let content = Buffer::from(GZIP_HELLO);
    op.write_with(&path, content.clone())
        .content_encoding("gzip")
        .await?;

    check_write_presentation_header(
        fixture,
        &op,
        &path,
        content,
        Metadata::content_encoding,
        "gzip",
        false,
    )
    .await
}

/// Accept Content-Language and check persistence on fixtures that support it.
pub async fn test_write_with_content_language(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let content = Buffer::from("bonjour");
    let language = "fr-CA, en";
    op.write_with(&path, content.clone())
        .content_language(language)
        .await?;

    check_write_presentation_header(
        fixture,
        &op,
        &path,
        content,
        Metadata::content_language,
        language,
        uses_s3_presign(&op),
    )
    .await
}

async fn check_write_presentation_header(
    fixture: &mut Fixture,
    op: &Operator,
    path: &str,
    contents: Buffer,
    field: fn(&Metadata) -> Option<&str>,
    requested: &str,
    require_persistence: bool,
) -> Result<()> {
    let metadata = stat_and_check_contents(op, path, &contents).await?;
    assert_presentation_header(
        &metadata,
        field,
        requested,
        require_persistence || op.info().scheme() == "memory",
        async || {
            let control = fixture.new_file_path();
            op.write(&control, contents.clone()).await?;
            stat_and_check_contents(op, &control, &contents).await
        },
    )
    .await
}

/// Verify Content-Language and object bytes across multipart upload.
pub async fn test_write_with_content_language_multipart(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let path = fixture.new_file_path();
    let chunk = usize::try_from(
        op.info()
            .capability()
            .write_multi_min_size()
            .unwrap_or(1024),
    )?;
    let language = "es-MX";
    let parts = [
        Bytes::from(vec![0; chunk]),
        Bytes::from(vec![1; chunk]),
        Bytes::from_static(&[2]),
    ];
    let contents = Buffer::from(parts.to_vec());
    let mut writer = op
        .writer_with(&path)
        .chunk(chunk)
        .content_language(language)
        .await?;
    for part in &parts {
        writer.write(part.clone()).await?;
    }
    writer.close().await?;

    let metadata = stat_and_check_contents(&op, &path, &contents).await?;
    assert_presentation_header(
        &metadata,
        Metadata::content_language,
        language,
        op.info().scheme() == "memory" || uses_s3_presign(&op),
        async || {
            let control = fixture.new_file_path();
            let mut writer = op.writer_with(&control).chunk(chunk).await?;
            for part in parts {
                writer.write(part).await?;
            }
            writer.close().await?;
            stat_and_check_contents(&op, &control, &contents).await
        },
    )
    .await
}

/// write a single file with user defined metadata should succeed.
pub async fn test_write_with_user_metadata(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (path, content, _) = fixture.new_file(op.clone());
    let target_user_metadata = vec![("location".to_string(), "everywhere".to_string())];
    op.write_with(&path, content)
        .user_metadata(target_user_metadata.clone())
        .await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    let resp_meta = meta.user_metadata().expect("meta data must exist");

    assert_eq!(
        resp_meta
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value.to_owned()))
            .collect::<HashMap<_, _>>(),
        target_user_metadata.into_iter().collect::<HashMap<_, _>>()
    );

    Ok(())
}

/// Both write entry points set expiration on the committed file.
pub async fn test_write_with_expires(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let writer_path = fixture.new_file_path();
    let short_path = fixture.new_file_path();
    let expires = Duration::from_secs(2);

    let mut writer = op.writer_with(&writer_path).expires(expires).await?;
    writer.write("streamed").await?;
    writer.close().await?;
    assert_eq!(op.read(&writer_path).await?.to_vec(), b"streamed");

    op.write_with(&path, "written").expires(expires).await?;
    assert_eq!(op.read(&path).await?.to_vec(), b"written");

    op.write_with(&short_path, "short")
        .expires(Duration::from_millis(500))
        .await?;

    tokio::time::timeout(Duration::from_secs(5), async {
        while op.exists(&path).await?
            || op.exists(&writer_path).await?
            || op.exists(&short_path).await?
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok::<_, opendal::Error>(())
    })
    .await
    .expect("writes must expire")?;

    Ok(())
}

/// Zero cannot create a file with an unlimited lifetime.
pub async fn test_write_with_zero_expires(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let err = op
        .write_with(&path, "rejected")
        .expires(Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(!err.is_temporary());
    assert!(!op.exists(&path).await?);

    Ok(())
}

pub async fn test_write_returns_metadata(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (path, content, _) = fixture.new_file(op.clone());

    let meta = op.write(&path, content).await?;
    let stat_meta = op.stat(&path).await?;

    assert_metadata(stat_meta, meta, op.info().capability().stat_with_version());

    Ok(())
}

/// Delete existing file should succeed.
pub async fn test_writer_abort(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (path, content, _) = fixture.new_file(op.clone());

    let mut writer = match op.writer(&path).await {
        Ok(writer) => writer,
        Err(e) => {
            assert_eq!(e.kind(), ErrorKind::Unsupported);
            return Ok(());
        }
    };

    if let Err(e) = writer.write(content).await {
        assert_eq!(e.kind(), ErrorKind::Unsupported);
        return Ok(());
    }

    if let Err(e) = writer.abort().await {
        assert_eq!(e.kind(), ErrorKind::Unsupported);
        return Ok(());
    }

    // Aborted writer should not write actual file.
    assert!(!op.exists(&path).await?);
    Ok(())
}

/// Delete existing file should succeed.
pub async fn test_writer_abort_with_concurrent(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (path, content, _) = fixture.new_file(op.clone());

    let mut writer = match op.writer_with(&path).concurrent(2).await {
        Ok(writer) => writer,
        Err(e) => {
            assert_eq!(e.kind(), ErrorKind::Unsupported);
            return Ok(());
        }
    };

    if let Err(e) = writer.write(content).await {
        assert_eq!(e.kind(), ErrorKind::Unsupported);
        return Ok(());
    }

    if let Err(e) = writer.abort().await {
        assert_eq!(e.kind(), ErrorKind::Unsupported);
        return Ok(());
    }

    // Aborted writer should not write actual file.
    assert!(!op.exists(&path).await?);
    Ok(())
}

/// Spec: write-resumption#restarting-a-transfer
/// Resume from the reusable prefix, which can lag behind accepted writes.
pub async fn test_writer_with_resume_token(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let (chunk, mut content) = multipart_checksum_content(&op)?;
    // Interrupt after two distinct full chunks and a partial chunk.
    let interrupted = content.len();
    content.push(4);
    let content = Bytes::from(content);

    let mut writer = op.writer_with(&path).chunk(chunk).await?;
    let checkpoint = async {
        anyhow::ensure!(writer.resume_token()?.is_none());
        writer.write(content.slice(..interrupted)).await?;
        let token = writer
            .resume_token()?
            .ok_or_else(|| anyhow::anyhow!("missing upload checkpoint"))?;
        anyhow::ensure!((1..=interrupted as u64).contains(&token.offset()));
        let saved = serde_json::to_vec(&token)?;
        Ok::<_, anyhow::Error>(serde_json::from_slice::<WriteResumeToken>(&saved)?)
    }
    .await;
    let token = match checkpoint {
        Ok(token) => token,
        Err(err) => {
            writer.abort().await?;
            return Err(err);
        }
    };
    drop(writer);

    let offset = usize::try_from(token.offset())?;
    let mut resumed = op.writer_with(&path).resume_token(token.clone()).await?;
    let finish = async {
        resumed.write(content.slice(offset..)).await?;
        resumed.close().await
    }
    .await;
    let committed = match finish {
        Ok(meta) => meta,
        Err(err) => {
            resumed.abort().await?;
            return Err(err.into());
        }
    };
    assert_eq!(committed.content_length(), content.len() as u64);
    anyhow::ensure!(resumed.resume_token()?.is_none());
    let before = op.reader(&path).await?;
    anyhow::ensure!(
        before.read(..).await?.to_bytes() == content,
        "resumed object differs from the original source"
    );

    // Saved tokens must be discarded after success. A prefix-only close can get
    // the original completion back. Its local byte count describes only the prefix.
    let mut stale = op.writer_with(&path).resume_token(token).await?;
    let outcome = stale.close().await;
    let after = op.reader(&path).await?;
    anyhow::ensure!(
        after.read(..).await?.to_bytes() == content,
        "stale close changed the resumed object"
    );
    let before = before.metadata();
    let after = after.metadata();
    assert_eq!(
        after.and_then(Metadata::version),
        before.and_then(Metadata::version)
    );
    assert_eq!(
        after.and_then(Metadata::etag),
        before.and_then(Metadata::etag)
    );
    assert_eq!(
        after.and_then(Metadata::last_modified),
        before.and_then(Metadata::last_modified)
    );
    match outcome {
        Ok(ack) => {
            assert_eq!(ack.version(), committed.version());
            assert_eq!(ack.etag(), committed.etag());
            anyhow::ensure!(stale.resume_token()?.is_none());
        }
        Err(err) => anyhow::ensure!(err.is_permanent(), "stale close failed transiently: {err}"),
    }
    Ok(())
}

/// Append data into writer
pub async fn test_writer_write(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let size = 5 * 1024 * 1024; // write file with 5 MiB
    let content_a = gen_fixed_bytes(size);
    let content_b = gen_fixed_bytes(size);

    let mut w = op.writer(&path).await?;
    w.write(content_a.clone()).await?;
    w.write(content_b.clone()).await?;
    w.close().await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), (size * 2) as u64);

    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(bs.len(), size * 2, "read size");
    assert_eq!(
        sha256_digest(&bs[..size]),
        sha256_digest(content_a),
        "read content a"
    );
    assert_eq!(
        sha256_digest(&bs[size..]),
        sha256_digest(content_b),
        "read content b"
    );

    Ok(())
}

/// Assemble a destination from local bytes and source ranges in call order.
pub async fn test_writer_copy_from_interleaved(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let source_path = fixture.new_file_path();
    let target_path = fixture.new_file_path();
    let source = gen_fixed_bytes(18 * 1024 * 1024);
    op.write(&source_path, source.clone()).await?;
    let source_meta = op.stat(&source_path).await?;
    let source_if_match = if op.info().capability().read_with_if_match()
        && op.info().capability().stat_with_if_match()
    {
        source_meta.etag().map(str::to_string)
    } else {
        None
    };

    let mut writer = op.writer(&target_path).await?;
    writer.write("header").await?;
    writer.copy_from(&source_path, 1024_u64..2048).await?;
    writer
        .copy_from_options(&source_path, {
            let mut options = options::ReadOptions::default();
            options.range = (2048_u64..14 * 1024 * 1024).into();
            options.if_match = source_if_match.clone();
            options
        })
        .await?;
    writer.write("footer").await?;
    writer
        .copy_from_options(&source_path, {
            let mut options = options::ReadOptions::default();
            options.range = (15 * 1024 * 1024_u64..).into();
            options.if_match = source_if_match;
            options
        })
        .await?;
    writer.close().await?;

    let mut expected = Vec::new();
    expected.extend_from_slice(b"header");
    expected.extend_from_slice(&source[1024..14 * 1024 * 1024]);
    expected.extend_from_slice(b"footer");
    expected.extend_from_slice(&source[15 * 1024 * 1024..]);
    assert_eq!(op.read(&target_path).await?.to_bytes(), expected);
    Ok(())
}

/// A failed conditional `copy_from` must stay abortable and preserve the target.
///
/// A mismatched source `if_match` fails with `ConditionNotMatch`, reported either
/// by `copy_from` itself or by the later `close` that collects the failed part.
/// `Writer::abort` then rolls the writer back without ever completing the
/// multipart upload, so the pre-existing target object keeps its original
/// content.
pub async fn test_writer_copy_from_mismatched_if_match_preserves_target(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let target_path = fixture.new_file_path();
    let target_content = b"original-target".to_vec();
    op.write(&target_path, target_content.clone()).await?;

    // Use a full multipart-minimum-sized source so the exact chunk is copied
    // through the native writer copy path.
    let source_path = fixture.new_file_path();
    let size = 5 * 1024 * 1024;
    let source = gen_fixed_bytes(size);
    op.write(&source_path, source).await?;

    let mut writer = op
        .writer_with(&target_path)
        .chunk(size)
        .concurrent(2)
        .await?;
    let result = writer
        .copy_from_options(&source_path, {
            let mut options = options::ReadOptions::default();
            options.range = (0_u64..size as u64).into();
            // A well-formed ETag that cannot match the written source object.
            options.if_match = Some("\"00000000000000000000000000000000\"".to_string());
            options
        })
        .await;

    // The copy error can surface at `copy_from` or at the `close` that collects
    // the failed part; both report the source condition failure.
    let err = match result {
        Err(err) => err,
        Ok(()) => writer
            .close()
            .await
            .expect_err("close must fail after the copied part was rejected"),
    };
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    writer.abort().await?;

    assert_eq!(
        op.read(&target_path).await?.to_bytes(),
        target_content,
        "aborted writer must preserve the original target"
    );
    Ok(())
}

/// Append data into writer
pub async fn test_writer_write_with_concurrent(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    // We need at least 3 part to make sure concurrent happened.
    let (content_a, size_a) = gen_bytes_with_range(5 * 1024 * 1024..6 * 1024 * 1024);
    let (content_b, size_b) = gen_bytes_with_range(5 * 1024 * 1024..6 * 1024 * 1024);
    let (content_c, size_c) = gen_bytes_with_range(5 * 1024 * 1024..6 * 1024 * 1024);

    let mut w = op.writer_with(&path).concurrent(3).await?;
    w.write(content_a.clone()).await?;
    w.write(content_b.clone()).await?;
    w.write(content_c.clone()).await?;
    w.close().await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), (size_a + size_b + size_c) as u64);

    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(bs.len(), size_a + size_b + size_c, "read size");
    assert_eq!(
        sha256_digest(&bs[..size_a]),
        sha256_digest(content_a),
        "read content a"
    );
    assert_eq!(
        sha256_digest(&bs[size_a..size_a + size_b]),
        sha256_digest(content_b),
        "read content b"
    );
    assert_eq!(
        sha256_digest(&bs[size_a + size_b..size_a + size_b + size_c]),
        sha256_digest(content_c),
        "read content b"
    );

    Ok(())
}

/// Streaming data into writer
pub async fn test_writer_sink(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let size = 5 * 1024 * 1024; // write file with 5 MiB
    let content_a = gen_fixed_bytes(size);
    let content_b = gen_fixed_bytes(size);
    let mut stream = stream::iter(vec![
        Bytes::from(content_a.clone()),
        Bytes::from(content_b.clone()),
    ])
    .map(Ok);

    let mut w = op
        .writer_with(&path)
        .chunk(4 * 1024 * 1024)
        .await?
        .into_bytes_sink();
    w.send_all(&mut stream).await?;
    w.close().await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), (size * 2) as u64);

    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(bs.len(), size * 2, "read size");
    assert_eq!(
        sha256_digest(&bs[..size]),
        sha256_digest(content_a),
        "read content a"
    );
    assert_eq!(
        sha256_digest(&bs[size..]),
        sha256_digest(content_b),
        "read content b"
    );

    Ok(())
}

/// Streaming data into writer
pub async fn test_writer_sink_with_concurrent(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let size = 8 * 1024 * 1024; // write file with 8 MiB
    let content_a = gen_fixed_bytes(size);
    let content_b = gen_fixed_bytes(size);
    let mut stream = stream::iter(vec![
        Bytes::from(content_a.clone()),
        Bytes::from(content_b.clone()),
    ])
    .map(Ok);

    let mut w = op
        .writer_with(&path)
        .chunk(5 * 1024 * 1024)
        .concurrent(4)
        .await?
        .into_bytes_sink();
    w.send_all(&mut stream).await?;
    w.close().await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), (size * 2) as u64);

    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(bs.len(), size * 2, "read size");
    assert_eq!(
        sha256_digest(&bs[..size]),
        sha256_digest(content_a),
        "read content a"
    );
    assert_eq!(
        sha256_digest(&bs[size..]),
        sha256_digest(content_b),
        "read content b"
    );

    Ok(())
}

/// Copy data from reader to writer
pub async fn test_writer_futures_copy(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let (content, size): (Vec<u8>, usize) =
        gen_bytes_with_range(10 * 1024 * 1024..20 * 1024 * 1024);

    let mut w = op
        .writer_with(&path)
        .chunk(8 * 1024 * 1024)
        .await?
        .into_futures_async_write();

    // Wrap a buf reader here to make sure content is read in 1MiB chunks.
    let mut cursor = BufReader::with_capacity(1024 * 1024, Cursor::new(content.clone()));
    futures::io::copy_buf(&mut cursor, &mut w).await?;
    w.close().await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), size as u64);

    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(bs.len(), size, "read size");
    assert_eq!(
        sha256_digest(&bs[..size]),
        sha256_digest(content),
        "read content"
    );

    Ok(())
}

/// Copy data from reader to writer
pub async fn test_writer_futures_copy_with_concurrent(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let path = fixture.new_file_path();
    let (content, size): (Vec<u8>, usize) =
        gen_bytes_with_range(10 * 1024 * 1024..20 * 1024 * 1024);

    let mut w = op
        .writer_with(&path)
        .chunk(8 * 1024 * 1024)
        .concurrent(4)
        .await?
        .into_futures_async_write();

    // Wrap a buf reader here to make sure content is read in 1MiB chunks.
    let mut cursor = BufReader::with_capacity(1024 * 1024, Cursor::new(content.clone()));
    futures::io::copy_buf(&mut cursor, &mut w).await?;
    w.close().await.expect("close must succeed");

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), size as u64);

    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(bs.len(), size, "read size");
    assert_eq!(
        sha256_digest(&bs[..size]),
        sha256_digest(content),
        "read content"
    );

    Ok(())
}

pub async fn test_writer_return_metadata(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let cap = op.info().capability();
    let path = fixture.new_file_path();
    let size = 5 * 1024 * 1024; // write file with 5 MiB
    let content_a = gen_fixed_bytes(size);
    let content_b = gen_fixed_bytes(size);

    let mut w = op.writer(&path).await?;
    w.write(content_a.clone()).await?;
    w.write(content_b.clone()).await?;
    let meta = w.close().await?;

    let stat_meta = op.stat(&path).await.expect("stat must succeed");

    assert_metadata(stat_meta, meta, cap.stat_with_version());

    Ok(())
}

/// Test append to a file must success.
pub async fn test_write_with_append(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let (content_one, size_one) = gen_bytes(op.info().capability());
    let (content_two, size_two) = gen_bytes(op.info().capability());

    op.write_with(&path, content_one.clone())
        .append(true)
        .await
        .expect("append file first time must success");

    let meta = op.stat(&path).await?;
    assert_eq!(meta.content_length(), size_one as u64);

    let appended = op
        .write_with(&path, content_two.clone())
        .append(true)
        .await?;
    let stat = op.stat(&path).await?;
    assert_metadata(stat, appended, op.info().capability().stat_with_version());

    let bs = op
        .read(&path)
        .await
        .expect("read file must success")
        .to_bytes();

    assert_eq!(bs.len(), size_one + size_two);
    assert_eq!(bs[..size_one], content_one);
    assert_eq!(bs[size_one..], content_two);

    Ok(())
}

fn assert_metadata(stat_meta: Metadata, meta: Metadata, stat_with_version: bool) {
    assert_eq!(stat_meta.content_length(), meta.content_length());
    if meta.etag().is_some() {
        assert_eq!(stat_meta.etag(), meta.etag());
    }
    if meta.last_modified().is_some() {
        assert_eq!(stat_meta.last_modified(), meta.last_modified());
    }
    // Some fixtures return a version from write but omit it from stat.
    if meta.version().is_some() && (stat_with_version || stat_meta.version().is_some()) {
        assert_eq!(stat_meta.version(), meta.version(), "version ID mismatch");
    }
    if meta.content_md5().is_some() {
        assert_eq!(stat_meta.content_md5(), meta.content_md5());
    }
    if meta.content_type().is_some() {
        assert_eq!(stat_meta.content_type(), meta.content_type());
    }
    if meta.content_encoding().is_some() {
        assert_eq!(stat_meta.content_encoding(), meta.content_encoding());
    }
    if meta.content_disposition().is_some() {
        assert_eq!(stat_meta.content_disposition(), meta.content_disposition());
    }
}

/// Copy data from reader to writer
pub async fn test_writer_with_append(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let (content, size): (Vec<u8>, usize) =
        gen_bytes_with_range(10 * 1024 * 1024..20 * 1024 * 1024);

    let mut a = op
        .writer_with(&path)
        .append(true)
        .await?
        .into_futures_async_write();

    // Wrap a buf reader here to make sure content is read in 1MiB chunks.
    let mut cursor = BufReader::with_capacity(1024 * 1024, Cursor::new(content.clone()));
    futures::io::copy_buf(&mut cursor, &mut a).await?;
    a.close().await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), size as u64);

    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(bs.len(), size, "read size");
    assert_eq!(
        sha256_digest(&bs[..size]),
        sha256_digest(content),
        "read content"
    );

    Ok(())
}

pub async fn test_writer_write_with_overwrite(op: Operator, fixture: &mut Fixture) -> Result<()> {
    // ghac does not support overwrite
    #[cfg(feature = "services-ghac")]
    if op.info().scheme() == services::GHAC_SCHEME {
        return Ok(());
    }

    let path = fixture.new_file_path();
    let (content_one, _) = gen_bytes(op.info().capability());
    let (content_two, _) = gen_bytes(op.info().capability());

    op.write(&path, content_one.clone()).await?;
    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(
        sha256_digest(&bs),
        sha256_digest(&content_one),
        "read content_one"
    );
    op.write(&path, content_two.clone())
        .await
        .expect("write overwrite must succeed");
    let bs = op.read(&path).await?.to_bytes();
    assert_ne!(
        sha256_digest(&bs),
        sha256_digest(&content_one),
        "content_one must be overwrote"
    );
    assert_eq!(
        sha256_digest(&bs),
        sha256_digest(&content_two),
        "read content_two"
    );

    Ok(())
}

/// Write an exists file with if_none_match should match, else get a ConditionNotMatch error.
pub async fn test_write_with_if_none_match(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (path, content, _) = fixture.new_file(op.clone());

    op.write(&path, content.clone())
        .await
        .expect("write must succeed");

    let meta = op.stat(&path).await?;

    let res = op
        .write_with(&path, content.clone())
        .if_none_match(meta.etag().expect("etag must exist"))
        .await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// Write a file with if_not_exists will get a ConditionNotMatch error if file exists.
pub async fn test_write_with_if_not_exists(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (path, content, _) = fixture.new_file(op.clone());

    let res = op
        .write_with(&path, content.clone())
        .if_not_exists(true)
        .await;
    assert!(res.is_ok());

    let res = op
        .write_with(&path, content.clone())
        .if_not_exists(true)
        .await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// Write a file with if_match will get a ConditionNotMatch error if file's etag does not match.
pub async fn test_write_with_if_match(op: Operator, fixture: &mut Fixture) -> Result<()> {
    // Create two different files with different content
    let (path_a, content_a, _) = fixture.new_file(op.clone());
    let (path_b, content_b, _) = fixture.new_file(op.clone());

    // Write initial content to both files
    op.write(&path_a, content_a.clone()).await?;
    op.write(&path_b, content_b.clone()).await?;

    // Get etags for both files
    let meta_a = op.stat(&path_a).await?;
    let etag_a = meta_a.etag().expect("etag must exist");
    let meta_b = op.stat(&path_b).await?;
    let etag_b = meta_b.etag().expect("etag must exist");

    // Should succeed: Writing to path_a with its own etag
    let res = op
        .write_with(&path_a, content_a.clone())
        .if_match(etag_a)
        .await;
    assert!(res.is_ok());

    // Should fail: Writing to path_a with path_b's etag
    let res = op
        .write_with(&path_a, content_a.clone())
        .if_match(etag_b)
        .await;
    assert!(res.is_err());
    assert_eq!(res.unwrap_err().kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// Version preconditions should compare against the current live object version.
pub async fn test_write_with_version_conditions(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let cap = op.info().capability();
    let path = fixture.new_file_path();
    let (initial, _) = gen_bytes(cap);
    let (replacement, _) = gen_bytes(cap);
    assert_ne!(initial, replacement);

    op.write(&path, initial).await?;
    let first_version = op
        .stat(&path)
        .await?
        .version()
        .expect("version must exist")
        .to_string();

    op.write_with(&path, replacement.clone())
        .if_version_match(&first_version)
        .await?;

    let current_version = op
        .stat(&path)
        .await?
        .version()
        .expect("version must exist")
        .to_string();
    let err = op
        .write_with(&path, replacement.clone())
        .if_version_match(&first_version)
        .await
        .expect_err("stale version match must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    let err = op
        .write_with(&path, replacement.clone())
        .if_version_not_match(&current_version)
        .await
        .expect_err("equal version non-match must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    op.write_with(&path, replacement)
        .if_version_not_match(&first_version)
        .await?;

    let missing = fixture.new_file_path();
    for result in [
        op.write_with(&missing, Vec::<u8>::new())
            .if_version_match(&current_version)
            .await,
        op.write_with(&missing, Vec::<u8>::new())
            .if_version_not_match(&current_version)
            .await,
    ] {
        assert_eq!(
            result.expect_err("missing target must fail").kind(),
            ErrorKind::ConditionNotMatch
        );
    }

    Ok(())
}

/// `if_not_changed` should accept the observed state once and reject it after replacement.
pub async fn test_write_if_not_changed(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let cap = op.info().capability();
    let path = fixture.new_file_path();
    let (initial, _) = gen_bytes(cap);
    let (replacement, _) = gen_bytes(cap);
    assert_ne!(initial, replacement);

    op.write(&path, initial).await?;
    let expected = op.stat(&path).await?;

    let mut conflicting = options::WriteOptions::default();
    conflicting.if_not_changed = Some(expected.clone());
    let mut matching = conflicting.clone();
    if cap.write_with_if_version_match() {
        let version = expected.version().expect("version must exist");
        conflicting.if_version_match = Some(format!("different-{version}"));
        matching.if_version_match = Some(version.to_string());
    } else {
        let etag = expected.etag().expect("etag must exist");
        conflicting.if_match = Some(format!("different-{etag}"));
        matching.if_match = Some(etag.to_string());
    }

    let err = op
        .write_options(&path, replacement.clone(), conflicting)
        .await
        .expect_err("conflicting explicit condition must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    op.write_options(&path, replacement.clone(), matching)
        .await?;
    let err = op
        .write_with(&path, replacement)
        .if_not_changed(&expected)
        .await
        .expect_err("stale metadata must fail");
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// Write an existing file through a chunked writer with if_not_exists should get a
/// ConditionNotMatch error.
pub async fn test_writer_write_with_if_not_exists(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let cap = op.info().capability();
    let path = fixture.new_file_path();
    let content = gen_fixed_bytes(usize::try_from(cap.write_multi_min_size().unwrap_or(1))?);

    op.write(&path, content.clone())
        .await
        .expect("write must succeed");

    // Some services reject the precondition when the writer is created or on an early
    // write rather than at commit time
    let res: opendal::Result<()> = async {
        let mut w = op.writer_with(&path).if_not_exists(true).await?;
        w.write(content.clone()).await?;
        w.write(content.clone()).await?;
        w.close().await?;
        Ok(())
    }
    .await;
    assert_eq!(res.unwrap_err().kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// Write an existing file through a chunked writer with its own etag as if_none_match
/// should get a ConditionNotMatch error.
pub async fn test_writer_write_with_if_none_match(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let cap = op.info().capability();
    let path = fixture.new_file_path();
    let content = gen_fixed_bytes(usize::try_from(cap.write_multi_min_size().unwrap_or(1))?);

    op.write(&path, content.clone())
        .await
        .expect("write must succeed");

    let meta = op.stat(&path).await?;
    let etag = meta.etag().expect("etag must exist");

    let res: opendal::Result<()> = async {
        let mut w = op.writer_with(&path).if_none_match(etag).await?;
        w.write(content.clone()).await?;
        w.write(content.clone()).await?;
        w.close().await?;
        Ok(())
    }
    .await;
    assert_eq!(res.unwrap_err().kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// Write a file through a chunked writer with if_match should succeed with the file's own
/// etag and get a ConditionNotMatch error with a stale one.
pub async fn test_writer_write_with_if_match(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let cap = op.info().capability();
    let path_a = fixture.new_file_path();
    let content_a = gen_fixed_bytes(usize::try_from(cap.write_multi_min_size().unwrap_or(1))?);
    let (path_b, content_b, _) = fixture.new_file(op.clone());

    op.write(&path_a, content_a.clone()).await?;
    op.write(&path_b, content_b.clone()).await?;

    let etag_a = op
        .stat(&path_a)
        .await?
        .etag()
        .expect("etag must exist")
        .to_string();
    let etag_b = op
        .stat(&path_b)
        .await?
        .etag()
        .expect("etag must exist")
        .to_string();

    let mut w = op.writer_with(&path_a).if_match(&etag_a).await?;
    w.write(content_a.clone()).await?;
    w.write(content_a.clone()).await?;
    w.close().await.expect("close with own etag must succeed");

    // Should fail: writing to path_a with path_b's etag.
    let res: opendal::Result<()> = async {
        let mut w = op.writer_with(&path_a).if_match(&etag_b).await?;
        w.write(content_a.clone()).await?;
        w.write(content_a.clone()).await?;
        w.close().await?;
        Ok(())
    }
    .await;
    assert_eq!(res.unwrap_err().kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

/// Chunked writers should preserve version preconditions through final commit.
pub async fn test_writer_write_with_version_conditions(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let cap = op.info().capability();
    let path = fixture.new_file_path();
    let body = gen_fixed_bytes(usize::try_from(cap.write_multi_min_size().unwrap_or(1))?);
    op.write(&path, body.clone()).await?;
    let expected = op
        .stat(&path)
        .await?
        .version()
        .expect("version must exist")
        .to_string();

    let mut writer = op.writer_with(&path).if_version_match(&expected).await?;
    writer.write(body.clone()).await?;
    writer.write(body.clone()).await?;
    writer.close().await?;

    let current = op
        .stat(&path)
        .await?
        .version()
        .expect("version must exist")
        .to_string();
    let result: opendal::Result<()> = async {
        let mut writer = op.writer_with(&path).if_version_not_match(&current).await?;
        writer.write(body.clone()).await?;
        writer.write(body).await?;
        writer.close().await?;
        Ok(())
    }
    .await;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::ConditionNotMatch);

    Ok(())
}

pub async fn test_writer_write_non_contiguous_data(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let path = fixture.new_file_path();
    let size = 1024 * 1024; // write file with 1 MiB
    let content_a = gen_fixed_bytes(size);
    let digest_a = sha256_digest(&content_a);
    let content_b = gen_fixed_bytes(size);
    let digest_b = sha256_digest(&content_b);

    let mut w = op.writer(&path).await?;
    w.write(vec![Bytes::from(content_a), Bytes::from(content_b)])
        .await?;
    w.close().await?;

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), (size * 2) as u64);

    let bs = op.read(&path).await?.to_bytes();
    assert_eq!(bs.len(), size * 2, "read size");
    assert_eq!(sha256_digest(&bs[..size]), digest_a, "read content a");
    assert_eq!(sha256_digest(&bs[size..]), digest_b, "read content b");

    Ok(())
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

fn s3_default_write_checksum(op: &Operator) -> ChecksumAlgo {
    let info = op.info();
    if info.scheme() == "s3"
        && info.name().ends_with("--x-s3")
        && !info.capability().stat_with_version()
    {
        ChecksumAlgo::Crc32c
    } else {
        ChecksumAlgo::Crc64Nvme
    }
}

fn s3_crc_checksums(op: &Operator, content: &[u8]) -> Vec<Checksum> {
    let mut checksums = vec![s3_crc_checksum(ChecksumAlgo::Crc32c, content)];
    if s3_default_write_checksum(op) == ChecksumAlgo::Crc64Nvme {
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
pub async fn test_write_with_unsupported_checksum(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let intent = if op.info().capability().write_with_checksum() {
        WriteChecksum::Expected(Checksum::new(ChecksumAlgo::Md5, [0; 16]))
    } else {
        WriteChecksum::Any
    };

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

pub async fn test_s3_writer_rejects_sha256_checksum(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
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

pub async fn test_write_with_any_checksum(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (path, content, _) = fixture.new_file(op.clone());
    op.write_with(&path, content.clone())
        .checksum(WriteChecksum::Any)
        .await?;
    assert_eq!(op.read(&path).await?.to_bytes(), Bytes::from(content));
    Ok(())
}

/// Write with a matching checksum should succeed and return the checksum.
pub async fn test_write_with_checksum(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (content, _) = gen_bytes(op.info().capability());

    for checksum in s3_crc_checksums(&op, &content) {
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

struct S3ChecksumWriteAttempts {
    inner: HttpTransporter,
    operation: ServiceOperation,
    completed: Arc<AtomicUsize>,
}

impl HttpTransport for S3ChecksumWriteAttempts {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let target = request.extensions().get::<ServiceOperation>() == Some(&self.operation);
        let response = self.inner.fetch(request).await?;
        let status = response.status();
        if target
            && !status.is_server_error()
            && status != StatusCode::REQUEST_TIMEOUT
            && status != StatusCode::TOO_MANY_REQUESTS
        {
            self.completed.fetch_add(1, Ordering::Relaxed);
        }
        Ok(response)
    }
}

// RetryLayer makes exhausted errors persistent. Observe the completed requests
// to distinguish a terminal checksum failure from retries of that failure.
fn observe_s3_checksum_write(
    op: &Operator,
    operation: ServiceOperation,
) -> (Operator, Arc<AtomicUsize>) {
    let completed = Arc::new(AtomicUsize::new(0));
    let context = op.context();
    let transport = HttpTransporter::new(S3ChecksumWriteAttempts {
        inner: context.http_transport().clone(),
        operation,
        completed: completed.clone(),
    });
    (
        op.clone()
            .with_context(context.with_http_transport(transport)),
        completed,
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
        assert_eq!(attempts.load(Ordering::Relaxed), 1);
        assert_eq!(op.read(&path).await?.to_bytes(), content);
    }
    Ok(())
}

/// Write with a mismatching checksum should fail without creating the file.
pub async fn test_write_with_checksum_mismatch(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (content, _) = gen_bytes(op.info().capability());

    for checksum in s3_crc_checksums(&op, &content) {
        let (op, attempts) = observe_s3_checksum_write(&op, ServiceOperation("PutObject"));
        let path = fixture.new_file_path();
        let err = op
            .write_with(&path, content.clone())
            .checksum(corrupt_checksum(&checksum))
            .await
            .expect_err("write with a mismatching checksum must fail");
        assert_eq!(err.kind(), ErrorKind::ChecksumMismatch, "{err}");
        assert_eq!(
            attempts.load(Ordering::Relaxed),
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

/// OSS verifies and returns the full-object CRC across unequal concurrent parts.
pub async fn test_oss_writer_with_fast_checksum(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let (chunk, content) = multipart_checksum_content(&op)?;
    let crc = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc64Xz, &content);
    let content = Bytes::from(content);
    let path = fixture.new_file_path();
    let mut writer = op
        .writer_with(&path)
        .chunk(chunk)
        .concurrent(3)
        .checksum(WriteChecksum::Fast)
        .await?;
    writer.write(content.clone()).await?;
    let metadata = writer.close().await?;
    assert_eq!(
        metadata.checksum(),
        Some(Checksum::new(ChecksumAlgo::Crc64Ecma, crc.to_be_bytes()))
    );
    assert_eq!(op.read(&path).await?.to_bytes(), content);
    Ok(())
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
    let mut writer = op
        .writer_with(&path)
        .chunk(chunk)
        .concurrent(3)
        .checksum(intent)
        .await?;
    writer.write(content.clone()).await?;
    let meta = writer.close().await?;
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
pub async fn test_writer_with_checksum_multipart(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let (chunk, content) = multipart_checksum_content(&op)?;

    for checksum in s3_crc_checksums(&op, &content) {
        let path = fixture.new_file_path();
        let mut writer = op
            .writer_with(&path)
            .chunk(chunk)
            .concurrent(3)
            .checksum(checksum.clone())
            .await?;
        for part in content.chunks(chunk) {
            writer.write(part.to_vec()).await?;
        }
        let meta = writer.close().await?;
        assert_eq!(meta.checksum(), Some(checksum));
        assert_eq!(
            op.read(&path).await?.to_bytes(),
            Bytes::from(content.clone())
        );
    }
    Ok(())
}

/// S3 verifies and returns the whole-object CRC for a concurrent checksum write.
pub async fn test_writer_with_any_checksum_multipart(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let (chunk, content) = multipart_checksum_content(&op)?;
    let path = fixture.new_file_path();
    let mut writer = op
        .writer_with(&path)
        .chunk(chunk)
        .concurrent(3)
        .checksum(WriteChecksum::Any)
        .await?;
    for part in content.chunks(chunk) {
        writer.write(part.to_vec()).await?;
    }
    let meta = writer.close().await?;
    assert_eq!(
        meta.checksum(),
        Some(s3_crc_checksum(s3_default_write_checksum(&op), &content))
    );
    assert_eq!(op.read(&path).await?.to_bytes(), Bytes::from(content));
    Ok(())
}

/// A mismatching full-file checksum fails a multipart write on close.
pub async fn test_writer_with_checksum_multipart_mismatch(
    op: Operator,
    fixture: &mut Fixture,
) -> Result<()> {
    let (chunk, content) = multipart_checksum_content(&op)?;

    for checksum in s3_crc_checksums(&op, &content) {
        let (op, attempts) =
            observe_s3_checksum_write(&op, ServiceOperation("CompleteMultipartUpload"));
        let path = fixture.new_file_path();
        let mut writer = op
            .writer_with(&path)
            .chunk(chunk)
            .concurrent(3)
            .checksum(corrupt_checksum(&checksum))
            .await?;
        for part in content.chunks(chunk) {
            writer.write(part.to_vec()).await?;
        }
        let err = writer
            .close()
            .await
            .expect_err("close with a mismatching checksum must fail");
        let _ = writer.abort().await;
        assert_eq!(err.kind(), ErrorKind::ChecksumMismatch, "{err}");
        assert_eq!(
            attempts.load(Ordering::Relaxed),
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
