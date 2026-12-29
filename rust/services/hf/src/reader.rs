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

use super::backend::*;
use super::core::HfDownloadMode;
use super::core::{HfCore, HfReadResponse, HttpDownloadSlot, XetFileResponse};
use asyncband::mutex::Mutex;
use asyncband::once::OnceCell;
use http::Response;
use opendal_core::raw::*;
use opendal_core::*;
use std::ops::Range;
use xet::xet_session::{SessionError, XetDownloadStream, XetDownloadStreamGroup, XetFileInfo};

pub enum HfReadStream {
    Http(HttpBody),
    Xet(XetDownloadStream),
}

/// Converts an opendal byte range into the `Option<Range<u64>>` the `xet`
/// crate expects: `None` for a full read, `Some(start..end)` otherwise, with
/// an open-ended range (`size` unknown) mapped to `start..u64::MAX`.
///
/// Rejects non-empty forward ranges starting at or beyond `file_size` with
/// [`ErrorKind::RangeNotSatisfied`] before calling `xet`, which otherwise
/// reports them as a generic parameter error.
fn xet_range(range: BytesRange, file_size: u64) -> Result<Option<Range<u64>>> {
    match range {
        BytesRange::Range {
            offset: 0,
            size: None,
        } => Ok(None),
        BytesRange::Range { size: Some(0), .. } | BytesRange::Suffix { size: 0 } => Ok(Some(0..0)),
        BytesRange::Range { offset, size } => {
            if offset >= file_size {
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range starts at or beyond the end of the object",
                )
                .with_context("offset", offset));
            }
            let end = size.map(|s| offset.saturating_add(s)).unwrap_or(u64::MAX);
            Ok(Some(offset..end))
        }
        BytesRange::Suffix { size } => Ok(Some(file_size.saturating_sub(size)..file_size)),
    }
}

impl HfReadStream {
    /// Build the stream directly from an already-known XET hash + size,
    /// resolved or reused by [`HfCore`].
    async fn new_xet(
        group: &XetDownloadStreamGroup,
        hash: &str,
        size: u64,
        range: BytesRange,
    ) -> Result<(RpRead, Self)> {
        let metadata = {
            let metadata = MetadataBuilder::file(size);
            metadata.build()
        };
        let xet_range = xet_range(range, size)?;

        let mut stream = group
            .download_stream(XetFileInfo::new(hash.to_string(), size), xet_range)
            .await
            .map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    "failed to create xet download stream",
                )
                .set_source(err)
            })?;
        stream.start();
        Ok((RpRead::new(metadata), Self::Xet(stream)))
    }

    /// Build the stream from a plain (non-XET) resolve response: it already
    /// carries the range-correct bytes, so there is nothing left to fetch.
    fn new_http(path: &str, resp: Response<HttpBody>) -> Result<(RpRead, Self)> {
        let metadata = parse_into_metadata(path, resp.headers())?;
        Ok((RpRead::new(metadata), Self::Http(resp.into_body())))
    }
}

fn map_session_error(e: SessionError) -> Error {
    Error::new(ErrorKind::Unexpected, "xet read error").set_source(e)
}

impl oio::ReadStream for HfReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        match self {
            Self::Http(body) => body.read().await,
            Self::Xet(stream) => match stream.next().await {
                Ok(Some(bytes)) => Ok(Buffer::from(bytes)),
                Ok(None) => Ok(Buffer::new()),
                Err(e) => Err(map_session_error(e)),
            },
        }
    }
}

/// Reader returned by this backend.
pub struct HfReader {
    backend: HfBackend,
    ctx: OperationContext,
    path: String,
    // Keep one XET file version for this reader, independently of the backend's
    // optional cross-reader cache. Concurrent ranges share initialization;
    // failed resolutions remain retryable. None means the first read used HTTP.
    resolved: OnceCell<Option<XetFileResponse>>,
    // Keep one resolved HTTP download destination for this reader when HTTP
    // reads do not use the backend-wide resolve cache.
    http_download: Mutex<HttpDownloadSlot>,
    // Built once per reader and reused for every later XET range, seeded
    // from `HfCore`'s cached CAS token. Reuse across concurrent ranges
    // relies on the `xet` crate's documented (not type-enforced) support
    // for many streams per group.
    xet_group: OnceCell<XetDownloadStreamGroup>,
}

impl HfReader {
    pub(super) fn new(backend: HfBackend, ctx: OperationContext, path: &str, _: OpRead) -> Self {
        Self {
            backend,
            ctx,
            path: path.to_string(),
            resolved: OnceCell::new(),
            http_download: Mutex::new(HttpDownloadSlot::Empty),
            xet_group: OnceCell::new(),
        }
    }

    async fn seed_http_download(&self, resp: &Response<HttpBody>) {
        *self.http_download.lock().await = HttpDownloadSlot::from_response(resp);
    }

    /// Build a XET stream via this reader's cached group, creating it on
    /// first use.
    async fn xet_stream(
        &self,
        core: &HfCore,
        hash: &str,
        size: u64,
        range: BytesRange,
    ) -> Result<(RpRead, HfReadStream)> {
        let group = self
            .xet_group
            .get_or_try_init(|| core.xet_download_group(&self.ctx))
            .await?;
        HfReadStream::new_xet(group, hash, size, range).await
    }
}

impl oio::StreamRead for HfReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let core = &self.backend.core;
        let path = self.path.as_str();

        let (rp, stream) = if core.download_mode == HfDownloadMode::Http {
            let resp = core
                .read_http(&self.ctx, path, range, &self.http_download)
                .await?;
            HfReadStream::new_http(path, resp)?
        } else {
            let mut first_http_response = None;
            let resolved = self
                .resolved
                .get_or_try_init(async || match core.read(&self.ctx, path, range).await? {
                    HfReadResponse::Xet(info) => Ok(Some(info)),
                    HfReadResponse::Http(resp) => {
                        if !core.enable_resolve_cache {
                            self.seed_http_download(&resp).await;
                        }
                        // This response already contains the initializing caller's
                        // range. Keep its bytes instead of probing and discarding them.
                        first_http_response = Some(resp);
                        Ok(None)
                    }
                })
                .await?
                .as_ref();
            match resolved {
                Some(info) => self.xet_stream(core, &info.hash, info.size, range).await?,
                None => match first_http_response {
                    Some(resp) => HfReadStream::new_http(path, resp)?,
                    None if core.enable_resolve_cache => {
                        match core.read(&self.ctx, path, range).await? {
                            HfReadResponse::Xet(info) => {
                                self.xet_stream(core, &info.hash, info.size, range).await?
                            }
                            HfReadResponse::Http(resp) => HfReadStream::new_http(path, resp)?,
                        }
                    }
                    None => {
                        let resp = core
                            .read_http_with_slot(&self.ctx, path, range, &self.http_download)
                            .await?;
                        HfReadStream::new_http(path, resp)?
                    }
                },
            }
        };

        Ok((rp, Box::new(stream) as Box<dyn oio::ReadStreamDyn>))
    }
}

#[cfg(test)]
mod tests {
    use super::super::backend::test_utils::{
        mbpp_operator, miscased_mbpp_operator, testing_dataset_core,
    };
    use super::super::core::HfRepoType;
    use super::super::core::test_utils::create_test_core;
    use super::super::core::{CommitFile, DeletedFile, HfCore};
    use super::*;
    use bytes::Bytes;
    use http::StatusCode;
    use opendal_core::raw::oio::{ReadStream, StreamRead};
    use std::sync::Arc;

    /// Parquet magic bytes: "PAR1"
    const PARQUET_MAGIC: &[u8] = b"PAR1";

    fn hf_reader(core: HfCore, ctx: OperationContext, path: &str) -> HfReader {
        hf_reader_from_arc(Arc::new(core), ctx, path)
    }

    fn hf_reader_from_arc(core: Arc<HfCore>, ctx: OperationContext, path: &str) -> HfReader {
        let backend = HfBackend { core };
        HfReader::new(backend, ctx, path, OpRead::default())
    }

    #[test]
    fn test_xet_range_conversion() {
        assert_eq!(xet_range(BytesRange::default(), 6).unwrap(), None);
        assert_eq!(xet_range(BytesRange::default(), 0).unwrap(), None);
        assert_eq!(
            xet_range(BytesRange::new(4, Some(4)), 10).unwrap(),
            Some(4..8)
        );
        assert_eq!(
            xet_range(BytesRange::new(4, Some(8)), 6).unwrap(),
            Some(4..12)
        );
        assert_eq!(
            xet_range(BytesRange::new(4, None), 10).unwrap(),
            Some(4..u64::MAX)
        );
        assert_eq!(
            xet_range(BytesRange::new(4, Some(u64::MAX)), 10).unwrap(),
            Some(4..u64::MAX)
        );
        assert_eq!(
            xet_range(BytesRange::new(6, Some(0)), 6).unwrap(),
            Some(0..0)
        );
        assert_eq!(
            xet_range(BytesRange::new(0, Some(0)), 0).unwrap(),
            Some(0..0)
        );
        assert_eq!(xet_range(BytesRange::suffix(4), 6).unwrap(), Some(2..6));
        assert_eq!(xet_range(BytesRange::suffix(10), 6).unwrap(), Some(0..6));
        assert_eq!(xet_range(BytesRange::suffix(0), 6).unwrap(), Some(0..0));
        assert_eq!(xet_range(BytesRange::suffix(4), 0).unwrap(), Some(0..0));

        for (range, file_size) in [
            (BytesRange::new(6, Some(2)), 6),
            (BytesRange::new(7, Some(2)), 6),
            (BytesRange::new(0, Some(2)), 0),
            (BytesRange::new(6, None), 6),
            (BytesRange::new(7, None), 6),
        ] {
            let err = xet_range(range, file_size).unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::RangeNotSatisfied,
                "range={range}, file_size={file_size}"
            );
        }
    }

    #[tokio::test]
    async fn test_default_reads_resolve_each_range_across_readers() -> Result<()> {
        for mode in [HfDownloadMode::Http, HfDownloadMode::Xet] {
            let (mut core, ctx, mock_client) = create_test_core(
                HfRepoType::Model,
                "test-user/test-repo",
                "main",
                "https://huggingface.co",
            );
            core.download_mode = mode;
            let core = Arc::new(core);
            let first = hf_reader_from_arc(core.clone(), ctx.clone(), "plain.txt");
            let second = hf_reader_from_arc(core, ctx, "plain.txt");

            for (index, reader) in [&first, &first, &second].into_iter().enumerate() {
                let (_, mut stream) = reader.open(BytesRange::new(index as u64, Some(1))).await?;
                assert!(!stream.read().await?.is_empty());
                assert_eq!(mock_client.request_count(), index + 1);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_http_read_uses_resolve_url() -> Result<()> {
        let (core, ctx, mock_client) = create_test_core(
            HfRepoType::Model,
            "test-user/test-repo",
            "main",
            "https://huggingface.co",
        );
        let reader = hf_reader(core, ctx, "config.json");

        let (_, mut stream) = reader.open(BytesRange::default()).await?;

        assert_eq!(
            mock_client.get_captured_url(),
            "https://huggingface.co/test-user/test-repo/resolve/main/config.json"
        );
        let chunk = stream.read().await?;
        assert_eq!(chunk.to_bytes(), Bytes::from_static(b"hello"));

        Ok(())
    }

    #[tokio::test]
    async fn test_http_read_returns_metadata() -> Result<()> {
        let (core, ctx, _) = create_test_core(
            HfRepoType::Model,
            "test-user/test-repo",
            "main",
            "https://huggingface.co",
        );
        let reader = hf_reader(core, ctx, "test.txt");

        let (rp, mut stream) = reader.open(BytesRange::default()).await?;
        let metadata = rp.metadata().expect("read metadata must be returned");

        assert_eq!(metadata.mode(), EntryMode::FILE);
        assert_eq!(metadata.content_length(), 5);

        let chunk = stream.read().await?;
        assert_eq!(chunk.to_bytes(), Bytes::from_static(b"hello"));

        Ok(())
    }

    /// Classification (`None` for a non-XET file) is cached, but a non-XET
    /// file has no separate metadata step to skip for its actual bytes: the
    /// classifying resolve's body is discarded and every open, including the
    /// first, fetches its own bytes with its own resolve. So the first open
    /// costs 2 (classify + fetch) and every later one costs 1 (fetch only,
    /// classification already cached).
    #[tokio::test]
    async fn test_non_xet_reads_cache_classification_but_still_fetch_each_range() -> Result<()> {
        let (mut core, ctx, mock_client) = create_test_core(
            HfRepoType::Model,
            "test-user/test-repo",
            "main",
            "https://huggingface.co",
        );
        core.enable_resolve_cache = true;
        let reader = hf_reader(core, ctx, "plain.txt");

        let (_, mut s1) = reader.open(BytesRange::new(0, Some(1))).await?;
        s1.read().await?;
        assert_eq!(mock_client.request_count(), 2);

        let (_, mut s2) = reader.open(BytesRange::new(1, Some(1))).await?;
        s2.read().await?;
        assert_eq!(mock_client.request_count(), 3);

        Ok(())
    }

    /// A failed classifying resolve must not permanently cache a failure:
    /// the next `open()` on the same reader should retry rather than being
    /// stuck erroring for the reader's whole lifetime.
    #[tokio::test]
    async fn test_classification_retries_after_resolve_failure() -> Result<()> {
        let (mut core, ctx, mock_client) = create_test_core(
            HfRepoType::Model,
            "test-user/test-repo",
            "main",
            "https://huggingface.co",
        );
        core.enable_resolve_cache = true;
        let reader = hf_reader(core, ctx, "plain.txt");
        mock_client.fail_next_requests(1);

        let result = reader.open(BytesRange::new(0, Some(1))).await;
        assert!(
            result.is_err(),
            "a failed classifying resolve must surface as an error"
        );
        assert_eq!(mock_client.request_count(), 1);

        let (_, mut stream) = reader.open(BytesRange::new(0, Some(1))).await?;
        stream.read().await?;
        assert_eq!(
            mock_client.request_count(),
            3,
            "classification must retry (1 resolve) then fetch the range (1 more)"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_xet_ranges_reuse_reader_resolution() -> Result<()> {
        for enabled in [false, true] {
            let (mut core, ctx, mock_client) = create_test_core(
                HfRepoType::Model,
                "test-user/test-repo",
                "main",
                "https://huggingface.co",
            );
            core.enable_resolve_cache = enabled;
            mock_client.set_xet_backed(&"00".repeat(32), 64);
            let core = Arc::new(core);
            let reader = hf_reader_from_arc(core.clone(), ctx.clone(), "xet-file.bin");

            let (r1, r2, r3) = futures::join!(
                reader.open(BytesRange::new(0, Some(1))),
                reader.open(BytesRange::new(1, Some(1))),
                reader.open(BytesRange::new(2, Some(1))),
            );
            r1?;
            r2?;
            r3?;
            // One resolve and one CAS token request; actual CAS bytes are
            // covered by the live multiple-range test below.
            assert_eq!(mock_client.request_count(), 2);

            mock_client.set_xet_backed(&"11".repeat(32), 128);
            let (rp, _) = reader.open(BytesRange::new(3, Some(1))).await?;
            assert_eq!(rp.metadata().unwrap().content_length(), 64);
            assert_eq!(
                reader.resolved.get().unwrap().as_ref().unwrap().hash,
                "00".repeat(32)
            );
            assert_eq!(mock_client.request_count(), 2);

            let fresh = hf_reader_from_arc(core, ctx, "xet-file.bin");
            let (rp, _) = fresh.open(BytesRange::new(0, Some(1))).await?;
            assert_eq!(
                rp.metadata().unwrap().content_length(),
                if enabled { 64 } else { 128 }
            );
            assert_eq!(mock_client.request_count(), if enabled { 2 } else { 3 });
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_resolution_retries_after_failure() -> Result<()> {
        let (core, ctx, mock_client) = create_test_core(
            HfRepoType::Model,
            "test-user/test-repo",
            "main",
            "https://huggingface.co",
        );
        mock_client.set_xet_backed(&"00".repeat(32), 64);
        mock_client.fail_next_requests(1);
        let reader = hf_reader(core, ctx, "xet-file.bin");
        assert!(reader.open(BytesRange::new(0, Some(1))).await.is_err());
        assert!(reader.resolved.get().is_none());
        reader.open(BytesRange::new(0, Some(1))).await?;
        reader.open(BytesRange::new(1, Some(1))).await?;
        assert_eq!(mock_client.request_count(), 3);
        Ok(())
    }

    /// The probe asks for a fixed single byte, never the caller's range.
    /// Verified against the live API: XET metadata is byte-identical for no
    /// range, a head range, and a range far into the file, so one response
    /// serves every caller -- and for a path that turns out not to be
    /// XET-backed the discarded body is one byte instead of the whole file
    /// (248,987 B measured before this).
    #[tokio::test]
    async fn test_xet_probe_uses_fixed_single_byte_range() -> Result<()> {
        let (mut core, ctx, mock_client) = create_test_core(
            HfRepoType::Model,
            "test-user/test-repo",
            "main",
            "https://huggingface.co",
        );
        core.enable_resolve_cache = true;
        mock_client.set_xet_backed(&"00".repeat(32), 64);
        mock_client.set_xet_token_expires_at(u64::MAX);
        let reader = hf_reader(core, ctx, "xet-file.bin");

        reader.open(BytesRange::new(8, Some(4))).await?;

        assert_eq!(
            mock_client.get_captured_classify_range_header().as_deref(),
            Some("bytes=0-0"),
            "the probe must not inherit the caller's range"
        );

        Ok(())
    }

    /// Http mode never classifies. HF puts `x-xet-hash` on the 302 it
    /// answers with, not on the CDN response the transport follows it to, so
    /// a response that does carry the header is still streamed as bytes
    /// rather than parsed as metadata -- and no separate probe is issued.
    #[tokio::test]
    async fn test_http_mode_streams_bytes_without_probing() -> Result<()> {
        let (mut core, ctx, mock_client) = create_test_core(
            HfRepoType::Model,
            "test-user/test-repo",
            "main",
            "https://huggingface.co",
        );
        core.download_mode = HfDownloadMode::Http;
        mock_client.set_xet_backed(&"11".repeat(32), 64);
        let reader = hf_reader(core, ctx, "file.bin");

        let (_, mut stream) = reader.open(BytesRange::new(0, Some(4))).await?;
        let chunk = stream.read().await?;

        assert!(
            chunk.to_bytes().starts_with(br#"{"hash""#),
            "the body must be handed back verbatim, not parsed"
        );
        assert_eq!(mock_client.request_count(), 1, "one resolve, no probe");

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_non_xet_ranges_keep_initial_response() -> Result<()> {
        for enabled in [false, true] {
            let (mut core, ctx, mock_client) = create_test_core(
                HfRepoType::Model,
                "test-user/test-repo",
                "main",
                "https://huggingface.co",
            );
            core.enable_resolve_cache = enabled;
            let reader = hf_reader(core, ctx, "plain.txt");

            let (r1, r2, r3) = futures::join!(
                reader.open(BytesRange::new(0, Some(1))),
                reader.open(BytesRange::new(1, Some(1))),
                reader.open(BytesRange::new(2, Some(1))),
            );
            for result in [r1, r2, r3] {
                assert_eq!(result?.1.read().await?.to_vec(), b"hello");
            }
            // Each range fetches its bytes once. Only the backend cache's
            // optional classification adds a one-byte probe.
            assert_eq!(mock_client.request_count(), if enabled { 4 } else { 3 });
        }
        Ok(())
    }

    /// Regression test for #8107 against the live API: a repo id whose case
    /// differs from the canonical one.
    ///
    /// `stat` is the operation that matters here. It posts to `paths-info`,
    /// and HF answers a miscased id with a `307` carrying a path-only
    /// `Location`. A transport will follow that for a `GET` but hands a
    /// bodied `POST` back unfollowed, which is exactly the failure #8107
    /// reported, so this only passes if `HfCore::send` re-issues the request.
    /// The read then covers the `resolve` path through the same repo. Both
    /// use a public dataset, so no token is needed.
    #[tokio::test]
    #[ignore = "requires network access"]
    async fn test_miscased_repo_id_follows_redirects() {
        let path = "full/train-00000-of-00001.parquet";
        let op = miscased_mbpp_operator();

        let meta = op
            .stat(path)
            .await
            .expect("stat must follow the case redirect on its paths-info POST");
        assert!(meta.content_length() > 0);

        let bytes = op
            .read_with(path)
            .range(0..4)
            .await
            .expect("read must succeed against a miscased repo id")
            .to_vec();
        assert_eq!(bytes, PARQUET_MAGIC);
    }

    /// Exercises the XET download code path against a public dataset known to
    /// have XET-stored files. Behavior tests cannot reliably cover this path
    /// because the test dataset may not contain any XET files.
    #[tokio::test]
    #[ignore = "requires network access"]
    async fn test_read_xet_parquet() {
        let op = mbpp_operator();
        let data = op
            .read("full/train-00000-of-00001.parquet")
            .await
            .expect("xet read should succeed");
        let bytes = data.to_vec();
        assert!(bytes.len() > 8);
        assert_eq!(&bytes[..4], PARQUET_MAGIC);
        assert_eq!(&bytes[bytes.len() - 4..], PARQUET_MAGIC);
    }

    /// Verifies that a non-XET file (plain git blob) read in Xet mode falls back
    /// to the HTTP body path rather than erroring. Uploads a small file via the
    /// git commit API (which does not go through XET), then reads it back.
    /// Requires HF_OPENDAL_DATASET and HF_OPENDAL_TOKEN.
    #[tokio::test]
    #[ignore = "requires network access"]
    async fn test_xet_mode_falls_back_to_http_for_non_xet_file() {
        use base64::Engine;

        let core = testing_dataset_core();
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(
            opendal_http_transport_reqwest::ReqwestTransport::default(),
        ));
        let content = b"non-xet fallback test content";
        let path = "tests/non-xet-fallback.txt";

        core.commit_git(
            &ctx,
            vec![CommitFile {
                path: path.to_string(),
                content: base64::prelude::BASE64_STANDARD.encode(content),
                encoding: "base64".to_string(),
            }],
            vec![],
            vec![],
            vec![],
        )
        .await
        .expect("commit should succeed");

        let reader = hf_reader_from_arc(core, ctx, path);
        let (_, mut stream) = reader
            .open(BytesRange::default())
            .await
            .expect("reading non-XET file in Xet mode should succeed via HTTP fallback");

        let mut buf = Vec::new();
        loop {
            let chunk: Buffer = stream.read().await.expect("read chunk should succeed");
            if chunk.is_empty() {
                break;
            }
            buf.extend_from_slice(&chunk.to_bytes());
        }
        assert_eq!(buf, content);

        let core = &reader.backend.core;
        core.commit_git(
            &reader.ctx,
            vec![],
            vec![],
            vec![DeletedFile {
                path: path.to_string(),
            }],
            vec![],
        )
        .await
        .ok();
    }

    /// Exercises XET range reads (XetDownloadStream with a byte range).
    #[tokio::test]
    #[ignore = "requires network access"]
    async fn test_read_xet_range() {
        let op = mbpp_operator();
        let data = op
            .read_with("full/train-00000-of-00001.parquet")
            .range(0..4)
            .await
            .expect("xet range read should succeed");
        let bytes = data.to_vec();
        assert_eq!(bytes.len(), 4);
        assert_eq!(&bytes, PARQUET_MAGIC);
    }

    /// Exercises out-of-bounds and short-tail XET range reads against a public
    /// XET file.
    #[tokio::test]
    #[ignore = "requires network access"]
    async fn test_read_xet_range_out_of_bounds() {
        let op = mbpp_operator();
        let path = "full/train-00000-of-00001.parquet";
        let size = op
            .stat(path)
            .await
            .expect("stat public parquet file should succeed")
            .content_length();
        assert!(size >= 4);

        let tail = op
            .read_with(path)
            .range((size - 4)..)
            .limit(8)
            .await
            .expect("short limited read at tail should succeed");
        assert_eq!(tail.to_vec(), PARQUET_MAGIC);

        for offset in [size, size + 1] {
            let err = op
                .read_with(path)
                .range(offset..)
                .limit(2)
                .await
                .expect_err("out-of-bounds limited read must fail");
            assert_eq!(
                err.kind(),
                ErrorKind::RangeNotSatisfied,
                "offset={offset}, err={err:?}"
            );

            let err = op
                .read_with(path)
                .range(offset..)
                .await
                .expect_err("out-of-bounds unbounded read must fail");
            assert_eq!(
                err.kind(),
                ErrorKind::RangeNotSatisfied,
                "offset={offset}, err={err:?}"
            );
        }
    }

    /// Read separated ranges through one Reader against a public XET file.
    #[tokio::test]
    #[ignore = "requires network access"]
    async fn test_read_xet_multiple_ranges_on_one_reader() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug, Clone, Default)]
        struct CountingTransport {
            inner: opendal_http_transport_reqwest::ReqwestTransport,
            resolves: Arc<AtomicUsize>,
        }

        impl HttpTransport for CountingTransport {
            async fn fetch(&self, req: http::Request<Buffer>) -> Result<Response<HttpBody>> {
                if req.uri().path().contains("/resolve/") {
                    self.resolves.fetch_add(1, Ordering::SeqCst);
                }
                self.inner.fetch(req).await
            }
        }

        let transport = CountingTransport::default();
        let op = Operator::new(
            super::super::backend::HfBuilder::default()
                .repo_type("dataset")
                .repo_id("google-research-datasets/mbpp")
                .download_mode("xet"),
        )
        .unwrap()
        .with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(transport.clone()))
                .with_executor(opendal_core::Executor::with(
                    opendal_executor_tokio::TokioExecutor::default(),
                )),
        );
        let path = "full/train-00000-of-00001.parquet";
        let reader = op.reader_with(path).concurrent(3).await.unwrap();
        let ranges = vec![0..4, 16..20, 32..36];
        let bufs = reader.fetch_with(ranges.clone()).gap(0).await.unwrap();
        assert_eq!(bufs[0].to_vec(), PARQUET_MAGIC);
        assert!(bufs.iter().all(|buf| buf.len() == 4));
        let first_resolves = transport.resolves.load(Ordering::SeqCst);
        let repeated = reader.fetch_with(ranges.clone()).gap(0).await.unwrap();
        for (first, second) in bufs.iter().zip(repeated) {
            assert_eq!(first.to_vec(), second.to_vec());
        }
        let repeated_resolves = transport.resolves.load(Ordering::SeqCst);
        let fresh = op.read_with(path).range(0..36).await.unwrap().to_vec();
        for (range, buf) in ranges.iter().zip(&bufs) {
            assert_eq!(
                buf.to_vec(),
                fresh[range.start as usize..range.end as usize]
            );
        }
        let fresh_resolves = transport.resolves.load(Ordering::SeqCst);
        eprintln!(
            "resolve counts: first batch={first_resolves}, repeated batch={repeated_resolves}, fresh reader={fresh_resolves}"
        );
        assert_eq!(first_resolves, 1);
        assert_eq!(repeated_resolves, 1);
        assert_eq!(fresh_resolves, 2);
    }

    #[derive(Clone)]
    struct ScriptedHttpRedirectTransport {
        content: Bytes,
        state: Arc<std::sync::Mutex<ScriptedRedirectState>>,
    }

    struct ScriptedRedirectState {
        resolve_count: usize,
        direct_count: usize,
        generation: usize,
        expires_in_secs: Option<u64>,
        redirect_scheme: &'static str,
        rejected_targets: Vec<(String, StatusCode)>,
        fail_next_resolves: Vec<StatusCode>,
        seen_uris: Vec<String>,
        seen_ranges: Vec<Option<String>>,
    }

    impl ScriptedHttpRedirectTransport {
        fn new(content: &'static [u8]) -> Self {
            Self {
                content: Bytes::from_static(content),
                state: Arc::new(std::sync::Mutex::new(ScriptedRedirectState {
                    resolve_count: 0,
                    direct_count: 0,
                    generation: 0,
                    expires_in_secs: Some(3600),
                    redirect_scheme: "https",
                    rejected_targets: Vec::new(),
                    fail_next_resolves: Vec::new(),
                    seen_uris: Vec::new(),
                    seen_ranges: Vec::new(),
                })),
            }
        }

        fn resolve_count(&self) -> usize {
            self.state.lock().unwrap().resolve_count
        }

        fn direct_count(&self) -> usize {
            self.state.lock().unwrap().direct_count
        }

        fn seen_uris(&self) -> Vec<String> {
            self.state.lock().unwrap().seen_uris.clone()
        }

        fn seen_ranges(&self) -> Vec<Option<String>> {
            self.state.lock().unwrap().seen_ranges.clone()
        }

        fn reject_generation(&self, generation: usize, status: StatusCode) {
            self.state
                .lock()
                .unwrap()
                .rejected_targets
                .push((format!("/blob-v{generation}"), status));
        }

        fn fail_next_resolve(&self, status: StatusCode) {
            self.state.lock().unwrap().fail_next_resolves.push(status);
        }

        fn set_expires_in_secs(&self, secs: Option<u64>) {
            self.state.lock().unwrap().expires_in_secs = secs;
        }

        fn set_redirect_scheme(&self, scheme: &'static str) {
            self.state.lock().unwrap().redirect_scheme = scheme;
        }

        fn slice_for_range(
            &self,
            header: Option<&str>,
        ) -> std::result::Result<(StatusCode, Bytes), StatusCode> {
            let Some(header) = header else {
                return Ok((StatusCode::OK, self.content.clone()));
            };
            let spec = header
                .strip_prefix("bytes=")
                .expect("Range header must use bytes= unit");
            let (start, end) = spec.split_once('-').expect("Range header must contain '-'");
            let len = self.content.len();
            let (start, end_exclusive) = if start.is_empty() {
                let suffix: usize = end.parse().unwrap();
                (len.saturating_sub(suffix), len)
            } else {
                let start: usize = start.parse().unwrap();
                if start >= len {
                    return Err(StatusCode::RANGE_NOT_SATISFIABLE);
                }
                let end_exclusive = if end.is_empty() {
                    len
                } else {
                    (end.parse::<usize>().unwrap() + 1).min(len)
                };
                (start, end_exclusive)
            };
            Ok((
                StatusCode::PARTIAL_CONTENT,
                self.content.slice(start..end_exclusive),
            ))
        }
    }

    impl HttpTransport for ScriptedHttpRedirectTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<Response<HttpBody>> {
            use std::time::{SystemTime, UNIX_EPOCH};

            tokio::task::yield_now().await;

            let uri = req.uri().clone();
            let range_header = req
                .headers()
                .get(http::header::RANGE)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let incoming_redirect = req.extensions().get::<HttpRedirect>().cloned();

            let mut state = self.state.lock().unwrap();
            state.seen_uris.push(uri.to_string());
            state.seen_ranges.push(range_header.clone());

            if let Some(redirect) = incoming_redirect {
                state.direct_count += 1;
                let target = redirect.uri().original_uri().to_string();
                if let Some((_, status)) = state
                    .rejected_targets
                    .iter()
                    .find(|(needle, _)| target.contains(needle.as_str()))
                {
                    let status = *status;
                    drop(state);
                    return Ok(Response::builder()
                        .status(status)
                        .extension(uri)
                        .header("x-error-message", "expired download link")
                        .body(HttpBody::new(futures::stream::empty(), Some(0)))
                        .unwrap());
                }
                drop(state);
                let (status, slice) = match self.slice_for_range(range_header.as_deref()) {
                    Ok(ok) => ok,
                    Err(status) => {
                        return Ok(Response::builder()
                            .status(status)
                            .extension(uri)
                            .body(HttpBody::new(futures::stream::empty(), Some(0)))
                            .unwrap());
                    }
                };
                let size = slice.len() as u64;
                return Ok(Response::builder()
                    .status(status)
                    .extension(uri)
                    .extension(redirect)
                    .header(http::header::CONTENT_LENGTH, size)
                    .body(HttpBody::new(
                        futures::stream::iter(vec![Ok(Buffer::from(slice))]),
                        Some(size),
                    ))
                    .unwrap());
            }

            state.resolve_count += 1;
            if !state.fail_next_resolves.is_empty() {
                let status = state.fail_next_resolves.remove(0);
                drop(state);
                return Ok(Response::builder()
                    .status(status)
                    .extension(uri)
                    .header("x-error-message", "refresh failed")
                    .body(HttpBody::new(futures::stream::empty(), Some(0)))
                    .unwrap());
            }

            state.generation += 1;
            let generation = state.generation;
            let scheme = state.redirect_scheme;
            let expires_in_secs = state.expires_in_secs;
            drop(state);

            let (status, slice) = match self.slice_for_range(range_header.as_deref()) {
                Ok(ok) => ok,
                Err(status) => {
                    return Ok(Response::builder()
                        .status(status)
                        .extension(uri)
                        .body(HttpBody::new(futures::stream::empty(), Some(0)))
                        .unwrap());
                }
            };
            let size = slice.len() as u64;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let redirect_url = match expires_in_secs {
                Some(secs) => format!(
                    "{scheme}://cdn.example.com/blob-v{generation}?Expires={}&Signature=secret-sig-value&Key-Pair-Id=K123",
                    now + secs
                ),
                None => format!(
                    "{scheme}://cdn.example.com/blob-v{generation}?Signature=secret-sig-value"
                ),
            };
            let redirect = HttpRedirect::new(redirect_url.parse().unwrap());
            Ok(Response::builder()
                .status(status)
                .extension(uri)
                .extension(redirect)
                .header(http::header::CONTENT_LENGTH, size)
                .body(HttpBody::new(
                    futures::stream::iter(vec![Ok(Buffer::from(slice))]),
                    Some(size),
                ))
                .unwrap())
        }
    }

    async fn read_range_bytes(reader: &HfReader, range: BytesRange) -> Result<Vec<u8>> {
        let (_, mut stream) = reader.open(range).await?;
        let mut out = Vec::new();
        loop {
            let chunk = stream.read().await?;
            if chunk.is_empty() {
                break;
            }
            out.extend_from_slice(&chunk.to_bytes());
        }
        Ok(out)
    }

    #[tokio::test]
    async fn test_http_reader_reuses_redirect_across_ranges_and_isolates_readers() -> Result<()> {
        use super::super::core::test_utils::create_test_core_with;

        for enable_resolve_cache in [false, true] {
            let transport =
                ScriptedHttpRedirectTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
            let (mut core, ctx, transport) = create_test_core_with(
                transport,
                HfRepoType::Dataset,
                "test-user/test-dataset",
                "main",
                "https://huggingface.co",
            );
            core.download_mode = HfDownloadMode::Http;
            core.enable_resolve_cache = enable_resolve_cache;
            let core = Arc::new(core);

            let first = hf_reader_from_arc(core.clone(), ctx.clone(), "data.parquet");
            assert_eq!(
                read_range_bytes(&first, BytesRange::new(0, Some(4))).await?,
                b"0123"
            );
            assert_eq!(transport.resolve_count(), 1);
            assert_eq!(transport.direct_count(), 0);

            assert_eq!(
                read_range_bytes(&first, BytesRange::new(10, Some(6))).await?,
                b"abcdef"
            );
            assert_eq!(transport.resolve_count(), 1);
            assert_eq!(transport.direct_count(), 1);

            // An independent reader resolves again unless enable_resolve_cache is enabled.
            let second = hf_reader_from_arc(core, ctx, "data.parquet");
            assert_eq!(
                read_range_bytes(&second, BytesRange::new(4, Some(4))).await?,
                b"4567"
            );
            assert_eq!(
                transport.resolve_count(),
                if enable_resolve_cache { 1 } else { 2 }
            );
            assert_eq!(
                transport.direct_count(),
                if enable_resolve_cache { 2 } else { 1 }
            );

            assert_eq!(
                read_range_bytes(&second, BytesRange::new(16, Some(4))).await?,
                b"ghij"
            );
            assert_eq!(
                transport.resolve_count(),
                if enable_resolve_cache { 1 } else { 2 }
            );
            assert_eq!(
                transport.direct_count(),
                if enable_resolve_cache { 3 } else { 2 }
            );

            // Every transport request must keep the original Hub URI for diagnostics
            // and preserve exact byte range boundaries.
            for seen in transport.seen_uris() {
                assert_eq!(
                    seen,
                    "https://huggingface.co/datasets/test-user/test-dataset/resolve/main/data.parquet"
                );
            }
            assert_eq!(
                transport.seen_ranges(),
                vec![
                    Some("bytes=0-3".to_string()),
                    Some("bytes=10-15".to_string()),
                    Some("bytes=4-7".to_string()),
                    Some("bytes=16-19".to_string()),
                ]
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_http_reader_refreshes_expired_redirect_and_surfaces_failed_refresh() -> Result<()>
    {
        use super::super::core::test_utils::create_test_core_with;

        let transport = ScriptedHttpRedirectTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (mut core, ctx, transport) = create_test_core_with(
            transport,
            HfRepoType::Dataset,
            "test-user/test-dataset",
            "main",
            "https://huggingface.co",
        );
        core.download_mode = HfDownloadMode::Http;
        let reader = hf_reader(core, ctx, "data.parquet");

        // Initial resolve caches generation 1.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.resolve_count(), 1);
        assert_eq!(transport.direct_count(), 0);

        // Proactive local expiry skips the stale CDN destination and refreshes once.
        reader.http_download.lock().await.expire_now();
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(4, Some(4))).await?,
            b"4567"
        );
        assert_eq!(transport.resolve_count(), 2);
        assert_eq!(transport.direct_count(), 0);

        // Next range reuses generation 2.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(8, Some(4))).await?,
            b"89ab"
        );
        assert_eq!(transport.resolve_count(), 2);
        assert_eq!(transport.direct_count(), 1);

        // Reactive 403 and 401 rejections each refresh once and reuse the fresh link.
        for (gen_to_reject, status, expected_resolves, expected_directs, offset, expected_bytes) in [
            (
                2usize,
                StatusCode::FORBIDDEN,
                3usize,
                2usize,
                12u64,
                b"cdef",
            ),
            (
                3usize,
                StatusCode::UNAUTHORIZED,
                4usize,
                3usize,
                16u64,
                b"ghij",
            ),
        ] {
            transport.reject_generation(gen_to_reject, status);
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(offset, Some(4))).await?,
                expected_bytes
            );
            assert_eq!(transport.resolve_count(), expected_resolves);
            assert_eq!(transport.direct_count(), expected_directs);
        }

        // A failed refresh must surface its error without leaking the signed CDN URL
        // and leave the slot retryable rather than poisoned with the stale destination.
        transport.reject_generation(4, StatusCode::FORBIDDEN);
        transport.fail_next_resolve(StatusCode::INTERNAL_SERVER_ERROR);
        let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
            .await
            .expect_err("failed refresh must surface as an error");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        let rendered = format!("{err:?}");
        assert!(rendered.contains("refresh failed"), "{rendered}");
        assert!(!rendered.contains("secret-sig-value"), "{rendered}");
        assert!(!rendered.contains("cdn.example.com"), "{rendered}");
        assert_eq!(transport.resolve_count(), 5);
        assert_eq!(transport.direct_count(), 4);

        // Next read resolves cleanly without hitting the stale generation 4 link again.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(20, Some(4))).await?,
            b"klmn"
        );
        assert_eq!(transport.resolve_count(), 6);
        assert_eq!(transport.direct_count(), 4);

        // A non-retryable 403 during refresh also surfaces immediately without looping.
        transport.reject_generation(5, StatusCode::FORBIDDEN);
        transport.fail_next_resolve(StatusCode::FORBIDDEN);
        let err = read_range_bytes(&reader, BytesRange::new(24, Some(4)))
            .await
            .expect_err("403 on refresh must surface as PermissionDenied");
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(!err.is_temporary());
        assert_eq!(transport.resolve_count(), 7);
        assert_eq!(transport.direct_count(), 5);

        Ok(())
    }

    #[tokio::test]
    async fn test_http_reader_concurrent_ranges_share_resolve_and_refresh() -> Result<()> {
        use super::super::core::test_utils::create_test_core_with;

        let transport = ScriptedHttpRedirectTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (mut core, ctx, transport) = create_test_core_with(
            transport,
            HfRepoType::Dataset,
            "test-user/test-dataset",
            "main",
            "https://huggingface.co",
        );
        core.download_mode = HfDownloadMode::Http;
        let reader = hf_reader(core, ctx, "data.parquet");

        let (r1, r2, r3) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))),
            read_range_bytes(&reader, BytesRange::new(10, Some(4))),
            read_range_bytes(&reader, BytesRange::new(20, Some(4))),
        );
        assert_eq!(r1?, b"0123");
        assert_eq!(r2?, b"abcd");
        assert_eq!(r3?, b"klmn");
        assert_eq!(transport.resolve_count(), 1);
        assert_eq!(transport.direct_count(), 2);

        // Concurrent 403s on generation 1 must trigger only one refresh to generation 2.
        transport.reject_generation(1, StatusCode::FORBIDDEN);
        let (r1, r2, r3) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(1, Some(4))),
            read_range_bytes(&reader, BytesRange::new(11, Some(4))),
            read_range_bytes(&reader, BytesRange::new(21, Some(4))),
        );
        assert_eq!(r1?, b"1234");
        assert_eq!(r2?, b"bcde");
        assert_eq!(r3?, b"lmno");
        assert_eq!(transport.resolve_count(), 2);

        // If the refreshed destination is also rejected with 403, a caller that
        // already refreshed once surfaces PermissionDenied without looping again.
        transport.reject_generation(2, StatusCode::FORBIDDEN);
        transport.reject_generation(3, StatusCode::FORBIDDEN);
        let (r1, r2) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(2, Some(4))),
            read_range_bytes(&reader, BytesRange::new(12, Some(4))),
        );
        // One caller's refresh serves its range directly from /resolve/, while
        // the second caller tries the freshly cached generation 3 once and surfaces 403.
        let mut ok_count = 0usize;
        let mut err_count = 0usize;
        for result in [r1, r2] {
            match result {
                Ok(bytes) => {
                    assert!(bytes == b"2345" || bytes == b"cdef");
                    ok_count += 1;
                }
                Err(err) => {
                    assert_eq!(err.kind(), ErrorKind::PermissionDenied);
                    let rendered = format!("{err:?}");
                    assert!(!rendered.contains("secret-sig-value"), "{rendered}");
                    err_count += 1;
                }
            }
        }
        assert_eq!(ok_count, 1);
        assert_eq!(err_count, 1);
        assert_eq!(transport.resolve_count(), 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_http_reader_preserves_range_errors_and_skips_uncacheable_redirects() -> Result<()>
    {
        use super::super::core::test_utils::create_test_core_with;

        let transport = ScriptedHttpRedirectTransport::new(b"0123456789");
        let (mut core, ctx, transport) = create_test_core_with(
            transport,
            HfRepoType::Dataset,
            "test-user/test-dataset",
            "main",
            "https://huggingface.co",
        );
        core.download_mode = HfDownloadMode::Http;
        let reader = hf_reader(core, ctx, "short.bin");

        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.resolve_count(), 1);

        // An out-of-bounds range returns RangeNotSatisfied without refreshing.
        let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
            .await
            .expect_err("out-of-bounds range must fail");
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert_eq!(transport.resolve_count(), 1);
        assert_eq!(transport.direct_count(), 1);

        // Redirects without Expires, within the 30s expiry margin, or over plain
        // http must not be cached.
        for (scheme, expires) in [("https", None), ("https", Some(15)), ("http", Some(3600))] {
            let transport = ScriptedHttpRedirectTransport::new(b"0123456789");
            transport.set_redirect_scheme(scheme);
            transport.set_expires_in_secs(expires);
            let (mut core, ctx, transport) = create_test_core_with(
                transport,
                HfRepoType::Dataset,
                "test-user/test-dataset",
                "main",
                "https://huggingface.co",
            );
            core.download_mode = HfDownloadMode::Http;
            let reader = hf_reader(core, ctx, "short.bin");

            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
                b"0123"
            );
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(4, Some(4))).await?,
                b"4567"
            );
            assert_eq!(transport.resolve_count(), 2);
            assert_eq!(transport.direct_count(), 0);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_xet_mode_non_xet_fallback_reuses_http_redirect_per_reader() -> Result<()> {
        use super::super::core::test_utils::create_test_core_with;

        let transport = ScriptedHttpRedirectTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (core, ctx, transport) = create_test_core_with(
            transport,
            HfRepoType::Dataset,
            "test-user/test-dataset",
            "main",
            "https://huggingface.co",
        );
        let core = Arc::new(core);

        let first = hf_reader_from_arc(core.clone(), ctx.clone(), "lfs.bin");
        assert_eq!(
            read_range_bytes(&first, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(
            read_range_bytes(&first, BytesRange::new(10, Some(4))).await?,
            b"abcd"
        );
        assert_eq!(transport.resolve_count(), 1);
        assert_eq!(transport.direct_count(), 1);

        let second = hf_reader_from_arc(core, ctx, "lfs.bin");
        assert_eq!(
            read_range_bytes(&second, BytesRange::new(4, Some(4))).await?,
            b"4567"
        );
        assert_eq!(transport.resolve_count(), 2);
        assert_eq!(transport.direct_count(), 1);

        Ok(())
    }

    /// Read separated ranges through one HTTP-mode Reader against a public file
    /// and verify that the resolved `HttpRedirect` is reused within that reader
    /// while a fresh reader resolves independently.
    #[tokio::test]
    #[ignore = "requires network access"]
    async fn test_read_http_multiple_ranges_on_one_reader() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug, Clone, Default)]
        struct CountingTransport {
            inner: opendal_http_transport_reqwest::ReqwestTransport,
            resolves: Arc<AtomicUsize>,
            directs: Arc<AtomicUsize>,
        }

        impl HttpTransport for CountingTransport {
            async fn fetch(&self, req: http::Request<Buffer>) -> Result<Response<HttpBody>> {
                if req.extensions().get::<HttpRedirect>().is_some() {
                    self.directs.fetch_add(1, Ordering::SeqCst);
                } else if req.uri().path().contains("/resolve/") {
                    self.resolves.fetch_add(1, Ordering::SeqCst);
                }
                self.inner.fetch(req).await
            }
        }

        let transport = CountingTransport::default();
        let op = Operator::new(
            super::super::backend::HfBuilder::default()
                .repo_type("dataset")
                .repo_id("google-research-datasets/mbpp")
                .download_mode("http"),
        )
        .unwrap()
        .with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(transport.clone()))
                .with_executor(opendal_core::Executor::with(
                    opendal_executor_tokio::TokioExecutor::default(),
                )),
        );
        let path = "full/train-00000-of-00001.parquet";
        let reader = op.reader_with(path).concurrent(3).await.unwrap();
        let ranges = vec![0..4, 16..20, 32..36];
        let bufs = reader.fetch_with(ranges.clone()).gap(0).await.unwrap();
        assert_eq!(bufs[0].to_vec(), PARQUET_MAGIC);
        assert!(bufs.iter().all(|buf| buf.len() == 4));
        let first_resolves = transport.resolves.load(Ordering::SeqCst);
        let first_directs = transport.directs.load(Ordering::SeqCst);

        let repeated = reader.fetch_with(ranges.clone()).gap(0).await.unwrap();
        for (first, second) in bufs.iter().zip(repeated) {
            assert_eq!(first.to_vec(), second.to_vec());
        }
        let repeated_resolves = transport.resolves.load(Ordering::SeqCst);
        let repeated_directs = transport.directs.load(Ordering::SeqCst);

        let fresh = op.read_with(path).range(0..36).await.unwrap().to_vec();
        for (range, buf) in ranges.iter().zip(&bufs) {
            assert_eq!(
                buf.to_vec(),
                fresh[range.start as usize..range.end as usize]
            );
        }
        let fresh_resolves = transport.resolves.load(Ordering::SeqCst);
        eprintln!(
            "http resolve counts: first batch={first_resolves} (direct={first_directs}), repeated batch={repeated_resolves} (direct={repeated_directs}), fresh reader={fresh_resolves}"
        );
        assert_eq!(first_resolves, 1);
        assert_eq!(first_directs, 2);
        assert_eq!(repeated_resolves, 1);
        assert_eq!(repeated_directs, 5);
        assert_eq!(fresh_resolves, 2);
    }
}
