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

use asyncband::mutex::Mutex;
use http::Response;
use http::StatusCode;
use opendal_core::raw::*;
use opendal_core::*;

use super::backend::*;
use super::core::{ErrorContext, PcloudDownloadLink, parse_error};

/// Reader returned by this backend.
pub struct PcloudReader {
    backend: PcloudBackend,
    ctx: OperationContext,
    path: String,
    // Keep one resolved `getfilelink` destination for this reader so multiple
    // ranges avoid repeated lookups without sharing state across readers.
    link: Mutex<Option<Arc<PcloudDownloadLink>>>,
}

impl PcloudReader {
    pub(super) fn new(
        backend: PcloudBackend,
        ctx: OperationContext,
        path: &str,
        _: OpRead,
    ) -> Self {
        Self {
            backend,
            ctx,
            path: path.to_string(),
            link: Mutex::new(None),
        }
    }

    async fn resolve_link(
        &self,
        rejected: Option<&Arc<PcloudDownloadLink>>,
    ) -> Result<(Arc<PcloudDownloadLink>, bool)> {
        let mut cached = self.link.lock().await;
        if let Some(current) = cached.as_ref()
            && current.is_fresh()
            && !rejected.is_some_and(|old| Arc::ptr_eq(old, current))
        {
            return Ok((current.clone(), true));
        }

        // Clear any expired or rejected destination before refreshing so a
        // failed lookup leaves this reader retryable instead of stale.
        *cached = None;
        let fresh = Arc::new(
            self.backend
                .core
                .get_file_link(&self.ctx, &self.path)
                .await?,
        );
        if fresh.is_fresh() {
            *cached = Some(fresh.clone());
        }
        Ok((fresh, false))
    }

    async fn clear_link(&self, target: &Arc<PcloudDownloadLink>) {
        let mut cached = self.link.lock().await;
        if cached
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, target))
        {
            *cached = None;
        }
    }
}

impl oio::StreamRead for PcloudReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let backend = &self.backend;
        let path = self.path.as_str();
        let mut rejected: Option<Arc<PcloudDownloadLink>> = None;

        loop {
            let (link, reused) = self.resolve_link(rejected.as_ref()).await?;
            let resp = backend.core.download(&self.ctx, &link.url, range).await?;

            match resp.status() {
                StatusCode::OK | StatusCode::PARTIAL_CONTENT => {
                    let rp = RpRead::new(parse_into_metadata(path, resp.headers())?);
                    return Ok((
                        rp,
                        Box::new(resp.into_body()) as Box<dyn oio::ReadStreamDyn>,
                    ));
                }
                StatusCode::FORBIDDEN | StatusCode::GONE if reused && rejected.is_none() => {
                    // Drop the rejected response before refreshing once for this range.
                    drop(resp);
                    rejected = Some(link);
                }
                _ => {
                    if matches!(resp.status(), StatusCode::FORBIDDEN | StatusCode::GONE) {
                        self.clear_link(&link).await;
                    }
                    let (mut part, mut body) = resp.into_parts();
                    // Keep the token-bearing download URL out of error contexts and logs.
                    part.extensions.remove::<http::Uri>();
                    let buf = body.to_buffer().await?;
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("DownloadFile")),
                        Response::from_parts(part, buf),
                    ));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    use bytes::Bytes;
    use http::{Request, header};
    use opendal_core::raw::oio::{ReadStream, StreamRead};

    use super::super::core::PcloudCore;
    use super::*;

    #[derive(Clone)]
    struct ScriptedPcloudTransport {
        content: Bytes,
        state: Arc<StdMutex<ScriptedPcloudState>>,
    }

    struct ScriptedPcloudState {
        lookup_count: usize,
        download_count: usize,
        generation: usize,
        expires: Option<String>,
        rejected_targets: Vec<(String, StatusCode)>,
        fail_next_lookups: Vec<LookupFailure>,
        seen_ranges: Vec<Option<String>>,
    }

    enum LookupFailure {
        Http(StatusCode),
        ApiResult(u64),
    }

    impl ScriptedPcloudTransport {
        fn new(content: &'static [u8]) -> Self {
            Self {
                content: Bytes::from_static(content),
                state: Arc::new(StdMutex::new(ScriptedPcloudState {
                    lookup_count: 0,
                    download_count: 0,
                    generation: 0,
                    expires: None,
                    rejected_targets: Vec::new(),
                    fail_next_lookups: Vec::new(),
                    seen_ranges: Vec::new(),
                })),
            }
        }

        fn lookup_count(&self) -> usize {
            self.state.lock().unwrap().lookup_count
        }

        fn download_count(&self) -> usize {
            self.state.lock().unwrap().download_count
        }

        fn seen_ranges(&self) -> Vec<Option<String>> {
            self.state.lock().unwrap().seen_ranges.clone()
        }

        fn reject_generation(&self, generation: usize, status: StatusCode) {
            self.state
                .lock()
                .unwrap()
                .rejected_targets
                .push((format!("/secret-pcloud-token-v{generation}/"), status));
        }

        fn fail_next_lookup(&self, failure: LookupFailure) {
            self.state.lock().unwrap().fail_next_lookups.push(failure);
        }

        fn set_expires(&self, expires: Option<&str>) {
            self.state.lock().unwrap().expires = expires.map(str::to_string);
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

    impl HttpTransport for ScriptedPcloudTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            tokio::task::yield_now().await;

            let uri = req.uri().clone();
            let url = uri.to_string();

            if url.contains("/getfilelink?") {
                let mut state = self.state.lock().unwrap();
                state.lookup_count += 1;
                if !state.fail_next_lookups.is_empty() {
                    let failure = state.fail_next_lookups.remove(0);
                    drop(state);
                    return match failure {
                        LookupFailure::Http(status) => Ok(Response::builder()
                            .status(status)
                            .extension(uri)
                            .body(HttpBody::new(
                                futures::stream::iter(vec![Ok(Buffer::from(Bytes::from_static(
                                    b"refresh failed",
                                )))]),
                                Some(14),
                            ))
                            .unwrap()),
                        LookupFailure::ApiResult(code) => {
                            let body = Bytes::from(format!(
                                r#"{{"result":{code},"error":"file not found"}}"#
                            ));
                            let size = body.len() as u64;
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .extension(uri)
                                .header(header::CONTENT_LENGTH, size)
                                .body(HttpBody::new(
                                    futures::stream::iter(vec![Ok(Buffer::from(body))]),
                                    Some(size),
                                ))
                                .unwrap())
                        }
                    };
                }

                state.generation += 1;
                let generation = state.generation;
                let expires = state.expires.clone();
                drop(state);

                let expires_json = match expires {
                    Some(exp) => format!(r#","expires":"{exp}""#),
                    None => String::new(),
                };
                let body = Bytes::from(format!(
                    r#"{{"result":0,"hosts":["cdn.pcloud.invalid"],"path":"/secret-pcloud-token-v{generation}/data.bin"{expires_json}}}"#
                ));
                let size = body.len() as u64;
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .extension(uri)
                    .header(header::CONTENT_LENGTH, size)
                    .body(HttpBody::new(
                        futures::stream::iter(vec![Ok(Buffer::from(body))]),
                        Some(size),
                    ))
                    .unwrap());
            }

            let range_header = req
                .headers()
                .get(header::RANGE)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let mut state = self.state.lock().unwrap();
            state.download_count += 1;
            state.seen_ranges.push(range_header.clone());
            let rejected_status = state
                .rejected_targets
                .iter()
                .find(|(needle, _)| url.contains(needle.as_str()))
                .map(|(_, status)| *status);
            drop(state);

            if let Some(status) = rejected_status {
                let body = Bytes::from_static(b"link expired");
                let size = body.len() as u64;
                return Ok(Response::builder()
                    .status(status)
                    .extension(uri)
                    .header(header::CONTENT_LENGTH, size)
                    .body(HttpBody::new(
                        futures::stream::iter(vec![Ok(Buffer::from(body))]),
                        Some(size),
                    ))
                    .unwrap());
            }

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
            Ok(Response::builder()
                .status(status)
                .extension(uri)
                .header(header::CONTENT_LENGTH, size)
                .body(HttpBody::new(
                    futures::stream::iter(vec![Ok(Buffer::from(slice))]),
                    Some(size),
                ))
                .unwrap())
        }
    }

    fn test_backend(transport: ScriptedPcloudTransport) -> (PcloudBackend, OperationContext) {
        let core = Arc::new(PcloudCore {
            info: ServiceInfo::new("pcloud", "/", ""),
            capability: Capability::new()
                .with_read(true)
                .with_read_with_suffix(true),
            root: "/".to_string(),
            endpoint: "https://api.pcloud.invalid".to_string(),
            username: "user".to_string(),
            password: "pass".to_string(),
        });
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
        (PcloudBackend { core }, ctx)
    }

    async fn read_range_bytes(reader: &PcloudReader, range: BytesRange) -> Result<Vec<u8>> {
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
    async fn test_reader_reuses_link_across_ranges_and_isolates_readers() -> Result<()> {
        let transport = ScriptedPcloudTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());

        let first = PcloudReader::new(backend.clone(), ctx.clone(), "data.bin", OpRead::default());
        assert_eq!(
            read_range_bytes(&first, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.download_count(), 1);

        assert_eq!(
            read_range_bytes(&first, BytesRange::new(10, Some(6))).await?,
            b"abcdef"
        );
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.download_count(), 2);

        // An independent reader must resolve its own link.
        let second = PcloudReader::new(backend, ctx, "data.bin", OpRead::default());
        assert_eq!(
            read_range_bytes(&second, BytesRange::new(4, Some(4))).await?,
            b"4567"
        );
        assert_eq!(transport.lookup_count(), 2);
        assert_eq!(transport.download_count(), 3);

        assert_eq!(
            read_range_bytes(&second, BytesRange::new(16, Some(4))).await?,
            b"ghij"
        );
        assert_eq!(transport.lookup_count(), 2);
        assert_eq!(transport.download_count(), 4);

        assert_eq!(
            transport.seen_ranges(),
            vec![
                Some("bytes=0-3".to_string()),
                Some("bytes=10-15".to_string()),
                Some("bytes=4-7".to_string()),
                Some("bytes=16-19".to_string()),
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_refreshes_expired_link_and_surfaces_failed_refresh() -> Result<()> {
        let transport = ScriptedPcloudTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = PcloudReader::new(backend.clone(), ctx.clone(), "data.bin", OpRead::default());

        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.download_count(), 1);

        // Reactive 403 and 410 expiry each refresh once and reuse the fresh link.
        for (gen_to_reject, status, expected_lookups, expected_downloads, offset, expected_bytes) in [
            (1usize, StatusCode::FORBIDDEN, 2usize, 3usize, 4u64, b"4567"),
            (2usize, StatusCode::GONE, 3usize, 5usize, 8u64, b"89ab"),
        ] {
            transport.reject_generation(gen_to_reject, status);
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(offset, Some(4))).await?,
                expected_bytes
            );
            assert_eq!(transport.lookup_count(), expected_lookups);
            assert_eq!(transport.download_count(), expected_downloads);
        }

        // Subsequent range reuses generation 3 without an extra lookup.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(12, Some(4))).await?,
            b"cdef"
        );
        assert_eq!(transport.lookup_count(), 3);
        assert_eq!(transport.download_count(), 6);

        // Proactive expiry via RFC 2822 expires timestamp skips the stale link.
        {
            let mut cached = reader.link.lock().await;
            let current = cached.as_ref().unwrap();
            *cached = Some(Arc::new(PcloudDownloadLink {
                url: current.url.clone(),
                expires_at: Some(Timestamp::now() - Duration::from_secs(1)),
            }));
        }
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(16, Some(4))).await?,
            b"ghij"
        );
        assert_eq!(transport.lookup_count(), 4);
        assert_eq!(transport.download_count(), 7);

        // Failed refresh (HTTP 500) surfaces error and leaves slot retryable.
        transport.reject_generation(4, StatusCode::GONE);
        transport.fail_next_lookup(LookupFailure::Http(StatusCode::INTERNAL_SERVER_ERROR));
        let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
            .await
            .expect_err("failed refresh must surface");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        assert_eq!(transport.lookup_count(), 5);
        assert_eq!(transport.download_count(), 8);

        // Next read resolves cleanly without hitting the stale generation 4 link again.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(20, Some(4))).await?,
            b"klmn"
        );
        assert_eq!(transport.lookup_count(), 6);
        assert_eq!(transport.download_count(), 9);

        // Failed refresh (pCloud NotFound API error) also surfaces without leaking URLs.
        transport.reject_generation(5, StatusCode::FORBIDDEN);
        transport.fail_next_lookup(LookupFailure::ApiResult(2010));
        let err = read_range_bytes(&reader, BytesRange::new(24, Some(4)))
            .await
            .expect_err("NotFound refresh must surface");
        assert_eq!(err.kind(), ErrorKind::NotFound);
        let rendered = format!("{err:?}");
        assert!(!rendered.contains("secret-pcloud-token"), "{rendered}");
        assert_eq!(transport.lookup_count(), 7);

        // Reused link returns 410 and refreshed link also returns 410: refresh once, then surface.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        let lookups_before = transport.lookup_count();
        let downloads_before = transport.download_count();
        transport.reject_generation(6, StatusCode::GONE);
        transport.reject_generation(7, StatusCode::GONE);
        let err = read_range_bytes(&reader, BytesRange::new(4, Some(4)))
            .await
            .expect_err("double 410 must surface after single refresh");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        let rendered = format!("{err:?}");
        assert!(!rendered.contains("secret-pcloud-token"), "{rendered}");
        assert_eq!(transport.lookup_count(), lookups_before + 1);
        assert_eq!(transport.download_count(), downloads_before + 2);

        // Already-expired RFC 2822 expires header works for the current read without caching.
        let short_transport = ScriptedPcloudTransport::new(b"0123456789");
        short_transport.set_expires(Some("Wed, 01 Jan 2020 00:00:00 +0000"));
        let (short_backend, short_ctx) = test_backend(short_transport.clone());
        let short_reader =
            PcloudReader::new(short_backend, short_ctx, "data.bin", OpRead::default());
        assert_eq!(
            read_range_bytes(&short_reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(
            read_range_bytes(&short_reader, BytesRange::new(4, Some(4))).await?,
            b"4567"
        );
        assert_eq!(short_transport.lookup_count(), 2);
        assert_eq!(short_transport.download_count(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_concurrent_ranges_share_lookup_and_refresh() -> Result<()> {
        let transport = ScriptedPcloudTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = PcloudReader::new(backend, ctx, "data.bin", OpRead::default());

        let (r1, r2, r3) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))),
            read_range_bytes(&reader, BytesRange::new(10, Some(4))),
            read_range_bytes(&reader, BytesRange::new(20, Some(4))),
        );
        assert_eq!(r1?, b"0123");
        assert_eq!(r2?, b"abcd");
        assert_eq!(r3?, b"klmn");
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.download_count(), 3);

        // Concurrent 410 rejections share a single refresh via Arc generation tracking.
        transport.reject_generation(1, StatusCode::GONE);
        let (r1, r2, r3) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(1, Some(4))),
            read_range_bytes(&reader, BytesRange::new(11, Some(4))),
            read_range_bytes(&reader, BytesRange::new(21, Some(4))),
        );
        assert_eq!(r1?, b"1234");
        assert_eq!(r2?, b"bcde");
        assert_eq!(r3?, b"lmno");
        assert_eq!(transport.lookup_count(), 2);

        // Concurrent double-403 failure refreshes once and surfaces error without looping.
        transport.reject_generation(2, StatusCode::FORBIDDEN);
        transport.reject_generation(3, StatusCode::FORBIDDEN);
        let (r1, r2) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(2, Some(4))),
            read_range_bytes(&reader, BytesRange::new(12, Some(4))),
        );
        assert!(r1.is_err());
        assert!(r2.is_err());
        assert_eq!(transport.lookup_count(), 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_preserves_range_errors_and_omits_download_url_from_debug() -> Result<()> {
        let transport = ScriptedPcloudTransport::new(b"0123456789");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = PcloudReader::new(backend, ctx, "short.bin", OpRead::default());

        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.lookup_count(), 1);

        // Debug representation of cached link must not expose the download URL.
        let debug_link = format!("{:?}", reader.link.lock().await);
        assert!(!debug_link.contains("secret-pcloud-token"), "{debug_link}");
        assert!(!debug_link.contains("cdn.pcloud.invalid"), "{debug_link}");

        // Out-of-bounds 416 must surface without refreshing the valid download link.
        let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
            .await
            .expect_err("out-of-bounds range must fail");
        let rendered = format!("{err:?}");
        assert!(!rendered.contains("secret-pcloud-token"), "{rendered}");
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.download_count(), 2);

        Ok(())
    }
}
