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
use super::core::{ErrorContext, parse_error};

const REDIRECT_MAX_URI_BYTES: usize = 16384;

#[derive(Default)]
enum RedirectSlot {
    #[default]
    Empty,
    Cached(Arc<HttpRedirect>),
    // First lookup succeeded without a reusable HttpRedirect; bypass the slot
    // lock so subsequent ranges resolve concurrently without serializing.
    Bypass,
}

fn reusable_redirect(resp: &Response<HttpBody>) -> Option<HttpRedirect> {
    let redirect = resp.extensions().get::<HttpRedirect>()?;
    let original = redirect.uri().original_uri();
    if original.len() > REDIRECT_MAX_URI_BYTES {
        return None;
    }
    let uri = original.parse::<http::Uri>().ok()?;
    if uri.scheme_str() != Some("https") {
        return None;
    }
    let authority = uri.authority()?;
    if authority.host().is_empty() || authority.as_str().contains('@') {
        return None;
    }
    Some(redirect.clone())
}

/// Reader returned by this backend.
pub struct OnedriveReader {
    backend: OnedriveBackend,
    ctx: OperationContext,
    path: String,
    args: OpRead,
    // Keep one resolved `HttpRedirect` destination for non-conditional reads on
    // this reader handle without sharing state across independent readers.
    redirect: Mutex<RedirectSlot>,
}

impl OnedriveReader {
    pub(super) fn new(
        backend: OnedriveBackend,
        ctx: OperationContext,
        path: &str,
        args: OpRead,
    ) -> Self {
        Self {
            backend,
            ctx,
            path: path.to_string(),
            args,
            redirect: Mutex::new(RedirectSlot::Empty),
        }
    }

    async fn into_read_stream(
        path: &str,
        response: Response<HttpBody>,
        is_conditional: bool,
    ) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (rp, stream) = match response.status() {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => (
                RpRead::new(parse_into_metadata(path, response.headers())?),
                response.into_body(),
            ),
            _ => {
                let (part, mut body) = response.into_parts();
                let buf = body.to_buffer().await?;
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("DownloadContent"))
                        .with_caller_condition(is_conditional),
                    Response::from_parts(part, buf),
                ));
            }
        };

        Ok((rp, Box::new(stream) as Box<dyn oio::ReadStreamDyn>))
    }
}

impl oio::StreamRead for OnedriveReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let backend = &self.backend;
        let path = self.path.as_str();
        let range = match range {
            BytesRange::Suffix { size } => {
                let content_length = backend
                    .core
                    .onedrive_stat(&self.ctx, path, OpStat::default())
                    .await?
                    .content_length();
                BytesRange::new(content_length.saturating_sub(size), None)
            }
            range => range,
        };

        // Conditional reads (such as `If-None-Match`) must always reach Graph
        // `/content` so the server evaluates the precondition.
        if self.args.is_conditional() {
            let response = backend
                .core
                .onedrive_get_content(&self.ctx, path, range, &self.args)
                .await?;
            return Self::into_read_stream(path, response, true).await;
        }

        let mut rejected: Option<Arc<HttpRedirect>> = None;
        loop {
            let destination = {
                let mut state = self.redirect.lock().await;
                match &*state {
                    RedirectSlot::Bypass => {
                        drop(state);
                        let response = backend
                            .core
                            .onedrive_get_content(&self.ctx, path, range, &self.args)
                            .await?;
                        return Self::into_read_stream(path, response, false).await;
                    }
                    RedirectSlot::Cached(current)
                        if !rejected
                            .as_ref()
                            .is_some_and(|old| Arc::ptr_eq(old, current)) =>
                    {
                        current.clone()
                    }
                    _ => {
                        // Serialize initial lookup and refresh. Clear any
                        // rejected destination first so a failed refresh leaves
                        // this reader retryable instead of stale.
                        *state = RedirectSlot::Empty;
                        let response = backend
                            .core
                            .onedrive_get_content(&self.ctx, path, range, &self.args)
                            .await?;
                        if matches!(
                            response.status(),
                            StatusCode::OK | StatusCode::PARTIAL_CONTENT
                        ) {
                            *state = match reusable_redirect(&response) {
                                Some(redirect) => RedirectSlot::Cached(Arc::new(redirect)),
                                None => RedirectSlot::Bypass,
                            };
                        }
                        drop(state);
                        return Self::into_read_stream(path, response, false).await;
                    }
                }
            };

            let response = backend
                .core
                .onedrive_get_content_with_redirect(&self.ctx, path, range, (*destination).clone())
                .await?;
            if matches!(
                response.status(),
                StatusCode::OK | StatusCode::PARTIAL_CONTENT
            ) {
                return Self::into_read_stream(path, response, false).await;
            }
            if rejected.is_none()
                && matches!(
                    response.status(),
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
                )
            {
                // Drop the rejected response before refreshing once for this range.
                drop(response);
                rejected = Some(destination);
                continue;
            }
            return Self::into_read_stream(path, response, false).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;

    use bytes::Bytes;
    use http::{Request, header};
    use opendal_core::raw::oio::{ReadStream, StreamRead};

    use super::super::core::{OneDriveCore, OneDriveSession};
    use super::*;

    #[derive(Clone)]
    struct ScriptedOneDriveTransport {
        content: Bytes,
        etag: &'static str,
        state: Arc<StdMutex<ScriptedOneDriveState>>,
    }

    struct ScriptedOneDriveState {
        lookup_count: usize,
        direct_count: usize,
        stat_count: usize,
        generation: usize,
        emit_redirect: bool,
        redirect_template: Option<String>,
        rejected_targets: Vec<(String, StatusCode)>,
        fail_next_lookups: Vec<StatusCode>,
        seen_uris: Vec<String>,
        seen_ranges: Vec<Option<String>>,
        seen_lookup_auth: Vec<bool>,
        seen_direct_auth: Vec<bool>,
        seen_if_none_match: Vec<Option<String>>,
    }

    impl ScriptedOneDriveTransport {
        fn new(content: &'static [u8]) -> Self {
            Self {
                content: Bytes::from_static(content),
                etag: "\"etag-1\"",
                state: Arc::new(StdMutex::new(ScriptedOneDriveState {
                    lookup_count: 0,
                    direct_count: 0,
                    stat_count: 0,
                    generation: 0,
                    emit_redirect: true,
                    redirect_template: None,
                    rejected_targets: Vec::new(),
                    fail_next_lookups: Vec::new(),
                    seen_uris: Vec::new(),
                    seen_ranges: Vec::new(),
                    seen_lookup_auth: Vec::new(),
                    seen_direct_auth: Vec::new(),
                    seen_if_none_match: Vec::new(),
                })),
            }
        }

        fn lookup_count(&self) -> usize {
            self.state.lock().unwrap().lookup_count
        }

        fn direct_count(&self) -> usize {
            self.state.lock().unwrap().direct_count
        }

        fn stat_count(&self) -> usize {
            self.state.lock().unwrap().stat_count
        }

        fn seen_uris(&self) -> Vec<String> {
            self.state.lock().unwrap().seen_uris.clone()
        }

        fn seen_ranges(&self) -> Vec<Option<String>> {
            self.state.lock().unwrap().seen_ranges.clone()
        }

        fn seen_lookup_auth(&self) -> Vec<bool> {
            self.state.lock().unwrap().seen_lookup_auth.clone()
        }

        fn seen_direct_auth(&self) -> Vec<bool> {
            self.state.lock().unwrap().seen_direct_auth.clone()
        }

        fn seen_if_none_match(&self) -> Vec<Option<String>> {
            self.state.lock().unwrap().seen_if_none_match.clone()
        }

        fn reject_generation(&self, generation: usize, status: StatusCode) {
            self.state
                .lock()
                .unwrap()
                .rejected_targets
                .push((format!("blob-v{generation}"), status));
        }

        fn fail_next_lookup(&self, status: StatusCode) {
            self.state.lock().unwrap().fail_next_lookups.push(status);
        }

        fn set_emit_redirect(&self, emit: bool) {
            self.state.lock().unwrap().emit_redirect = emit;
        }

        fn set_redirect_template(&self, url: Option<&str>) {
            self.state.lock().unwrap().redirect_template = url.map(str::to_string);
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
            let start: usize = start.parse().unwrap();
            if start >= len {
                return Err(StatusCode::RANGE_NOT_SATISFIABLE);
            }
            let end_exclusive = if end.is_empty() {
                len
            } else {
                (end.parse::<usize>().unwrap() + 1).min(len)
            };
            Ok((
                StatusCode::PARTIAL_CONTENT,
                self.content.slice(start..end_exclusive),
            ))
        }
    }

    impl HttpTransport for ScriptedOneDriveTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            tokio::task::yield_now().await;

            let uri = req.uri().clone();
            let url = uri.to_string();
            let has_auth = req.headers().contains_key(header::AUTHORIZATION);
            let range_header = req
                .headers()
                .get(header::RANGE)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let if_none_match = req
                .headers()
                .get(header::IF_NONE_MATCH)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let incoming_redirect = req.extensions().get::<HttpRedirect>().cloned();

            if !url.ends_with(":/content") {
                self.state.lock().unwrap().stat_count += 1;
                let body = Bytes::from(format!(
                    r#"{{"id":"1","name":"data.bin","lastModifiedDateTime":"2026-01-01T00:00:00Z","eTag":"\"etag-1\"","size":{},"parentReference":{{"path":"/drive/root:","driveId":"d","id":"p"}},"file":{{"mimeType":"application/octet-stream"}}}}"#,
                    self.content.len()
                ));
                let size = body.len() as u64;
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .extension(uri)
                    .header(header::CONTENT_LENGTH, size)
                    .body(HttpBody::from_buffer(Buffer::from(body)))
                    .unwrap());
            }

            let mut state = self.state.lock().unwrap();
            state.seen_uris.push(url);
            state.seen_ranges.push(range_header.clone());

            if let Some(redirect) = incoming_redirect {
                state.direct_count += 1;
                state.seen_direct_auth.push(has_auth);
                let target = redirect.uri().original_uri().to_string();
                let rejected = state
                    .rejected_targets
                    .iter()
                    .find(|(needle, _)| target.contains(needle.as_str()))
                    .map(|(_, status)| *status);
                drop(state);

                if let Some(status) = rejected {
                    let body = Bytes::from_static(
                        br#"{"error":{"code":"unauthenticated","message":"link expired"}}"#,
                    );
                    let size = body.len() as u64;
                    return Ok(Response::builder()
                        .status(status)
                        .extension(uri)
                        .header(header::CONTENT_LENGTH, size)
                        .body(HttpBody::from_buffer(Buffer::from(body)))
                        .unwrap());
                }

                let (status, slice) = match self.slice_for_range(range_header.as_deref()) {
                    Ok(ok) => ok,
                    Err(status) => {
                        return Ok(Response::builder()
                            .status(status)
                            .extension(uri)
                            .body(HttpBody::empty())
                            .unwrap());
                    }
                };
                let size = slice.len() as u64;
                return Ok(Response::builder()
                    .status(status)
                    .extension(uri)
                    .extension(redirect)
                    .header(header::CONTENT_LENGTH, size)
                    .body(HttpBody::from_buffer(Buffer::from(slice)))
                    .unwrap());
            }

            state.lookup_count += 1;
            state.seen_lookup_auth.push(has_auth);
            state.seen_if_none_match.push(if_none_match.clone());

            if !state.fail_next_lookups.is_empty() {
                let status = state.fail_next_lookups.remove(0);
                drop(state);
                let body = Bytes::from_static(
                    br#"{"error":{"code":"generalException","message":"refresh failed"}}"#,
                );
                let size = body.len() as u64;
                return Ok(Response::builder()
                    .status(status)
                    .extension(uri)
                    .header(header::CONTENT_LENGTH, size)
                    .body(HttpBody::from_buffer(Buffer::from(body)))
                    .unwrap());
            }

            if if_none_match.as_deref() == Some(self.etag) {
                drop(state);
                return Ok(Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .extension(uri)
                    .body(HttpBody::empty())
                    .unwrap());
            }

            state.generation += 1;
            let generation = state.generation;
            let emit_redirect = state.emit_redirect;
            let redirect_template = state.redirect_template.clone();
            drop(state);

            let (status, slice) = match self.slice_for_range(range_header.as_deref()) {
                Ok(ok) => ok,
                Err(status) => {
                    return Ok(Response::builder()
                        .status(status)
                        .extension(uri)
                        .body(HttpBody::empty())
                        .unwrap());
                }
            };
            let size = slice.len() as u64;
            let mut builder = Response::builder()
                .status(status)
                .extension(uri)
                .header(header::CONTENT_LENGTH, size);
            if emit_redirect {
                let redirect_url = redirect_template.unwrap_or_else(|| {
                    format!(
                        "https://tenant.sharepoint.invalid/download.aspx?file=blob-v{generation}&tempauth=secret-tempauth-jwt"
                    )
                });
                builder = builder.extension(HttpRedirect::new(redirect_url.parse().unwrap()));
            }
            Ok(builder
                .body(HttpBody::from_buffer(Buffer::from(slice)))
                .unwrap())
        }
    }

    fn test_backend(transport: ScriptedOneDriveTransport) -> (OnedriveBackend, OperationContext) {
        let mut session = OneDriveSession::new();
        session.access_token = "graph-token".to_string();
        session.refresh_at = Timestamp::MAX;
        let core = Arc::new(OneDriveCore {
            info: ServiceInfo::new("onedrive", "/", ""),
            capability: Capability::new()
                .with_read(true)
                .with_read_with_suffix(true)
                .with_read_with_if_none_match(true),
            root: "/".to_string(),
            session: Mutex::new(session),
        });
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
        (OnedriveBackend { core }, ctx)
    }

    async fn read_range_bytes(reader: &OnedriveReader, range: BytesRange) -> Result<Vec<u8>> {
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
    async fn test_reader_reuses_redirect_across_ranges_and_isolates_readers() -> Result<()> {
        let transport = ScriptedOneDriveTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());

        let first =
            OnedriveReader::new(backend.clone(), ctx.clone(), "data.bin", OpRead::default());
        assert_eq!(
            read_range_bytes(&first, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.direct_count(), 0);

        assert_eq!(
            read_range_bytes(&first, BytesRange::new(10, Some(6))).await?,
            b"abcdef"
        );
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.direct_count(), 1);

        // An independent reader must not inherit the first reader's redirect.
        let second = OnedriveReader::new(backend, ctx, "data.bin", OpRead::default());
        assert_eq!(
            read_range_bytes(&second, BytesRange::new(4, Some(4))).await?,
            b"4567"
        );
        assert_eq!(transport.lookup_count(), 2);
        assert_eq!(transport.direct_count(), 1);

        assert_eq!(
            read_range_bytes(&second, BytesRange::new(16, Some(4))).await?,
            b"ghij"
        );
        assert_eq!(transport.lookup_count(), 2);
        assert_eq!(transport.direct_count(), 2);

        // Graph lookups carry Authorization; reused redirect fetches omit it and
        // preserve the Graph URI for diagnostics and exact Range headers.
        assert_eq!(transport.seen_lookup_auth(), vec![true, true]);
        assert_eq!(transport.seen_direct_auth(), vec![false, false]);
        for uri in transport.seen_uris() {
            assert_eq!(
                uri,
                "https://graph.microsoft.com/v1.0/me/drive/root:/data.bin:/content"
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

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_bypasses_redirect_reuse_for_conditional_reads() -> Result<()> {
        let transport = ScriptedOneDriveTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());

        // Non-matching If-None-Match returns bytes but must still hit Graph on every range.
        let mut opts = options::ReaderOptions::default();
        opts.if_none_match = Some("\"other-etag\"".to_string());
        let (args, _) = OpRead::from_reader_options(&backend.core.capability, opts)?;
        let reader = OnedriveReader::new(backend.clone(), ctx.clone(), "data.bin", args);
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(4, Some(4))).await?,
            b"4567"
        );
        assert_eq!(transport.lookup_count(), 2);
        assert_eq!(transport.direct_count(), 0);
        assert_eq!(
            transport.seen_if_none_match(),
            vec![
                Some("\"other-etag\"".to_string()),
                Some("\"other-etag\"".to_string()),
            ]
        );

        // Matching If-None-Match returns 304 -> ConditionNotMatch.
        let mut matching_opts = options::ReaderOptions::default();
        matching_opts.if_none_match = Some("\"etag-1\"".to_string());
        let (matching_args, _) =
            OpRead::from_reader_options(&backend.core.capability, matching_opts)?;
        let matching_reader = OnedriveReader::new(backend, ctx, "data.bin", matching_args);
        let err = read_range_bytes(&matching_reader, BytesRange::new(0, Some(4)))
            .await
            .expect_err("matching If-None-Match must fail with ConditionNotMatch");
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert_eq!(transport.lookup_count(), 3);
        assert_eq!(transport.direct_count(), 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_refreshes_expired_redirect_and_surfaces_failed_refresh() -> Result<()> {
        let transport = ScriptedOneDriveTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = OnedriveReader::new(backend, ctx, "data.bin", OpRead::default());

        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.direct_count(), 0);

        // Reactive 401, 403, and 410 rejections each refresh once and cache the new link.
        for (gen_to_reject, status, expected_lookups, expected_directs, offset, expected_bytes) in [
            (
                1usize,
                StatusCode::UNAUTHORIZED,
                2usize,
                1usize,
                4u64,
                b"4567",
            ),
            (2usize, StatusCode::FORBIDDEN, 3usize, 2usize, 8u64, b"89ab"),
            (3usize, StatusCode::GONE, 4usize, 3usize, 12u64, b"cdef"),
        ] {
            transport.reject_generation(gen_to_reject, status);
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(offset, Some(4))).await?,
                expected_bytes
            );
            assert_eq!(transport.lookup_count(), expected_lookups);
            assert_eq!(transport.direct_count(), expected_directs);
        }

        // Subsequent range reuses generation 4 without an extra Graph lookup.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(16, Some(4))).await?,
            b"ghij"
        );
        assert_eq!(transport.lookup_count(), 4);
        assert_eq!(transport.direct_count(), 4);

        // Failed refresh (500) surfaces error without leaking the download URL
        // and clears stale state so the next read resolves cleanly.
        transport.reject_generation(4, StatusCode::FORBIDDEN);
        transport.fail_next_lookup(StatusCode::INTERNAL_SERVER_ERROR);
        let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
            .await
            .expect_err("failed refresh must surface");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        let rendered = format!("{err:?}");
        assert!(!rendered.contains("secret-tempauth-jwt"), "{rendered}");
        assert!(!rendered.contains("sharepoint.invalid"), "{rendered}");
        assert_eq!(transport.lookup_count(), 5);
        assert_eq!(transport.direct_count(), 5);

        // Next read resolves cleanly without hitting the stale generation 4 link again.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(20, Some(4))).await?,
            b"klmn"
        );
        assert_eq!(transport.lookup_count(), 6);
        assert_eq!(transport.direct_count(), 5);

        // Non-retryable 403 during refresh surfaces PermissionDenied without looping.
        transport.reject_generation(5, StatusCode::UNAUTHORIZED);
        transport.fail_next_lookup(StatusCode::FORBIDDEN);
        let err = read_range_bytes(&reader, BytesRange::new(24, Some(4)))
            .await
            .expect_err("403 on refresh must surface as PermissionDenied");
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(!err.is_temporary());
        assert_eq!(transport.lookup_count(), 7);
        assert_eq!(transport.direct_count(), 6);

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_concurrent_ranges_share_lookup_and_refresh() -> Result<()> {
        let transport = ScriptedOneDriveTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = OnedriveReader::new(backend, ctx, "data.bin", OpRead::default());

        let (r1, r2, r3) = tokio::join!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))),
            read_range_bytes(&reader, BytesRange::new(10, Some(4))),
            read_range_bytes(&reader, BytesRange::new(20, Some(4))),
        );
        assert_eq!(r1?, b"0123");
        assert_eq!(r2?, b"abcd");
        assert_eq!(r3?, b"klmn");
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.direct_count(), 2);

        // Concurrent 401 rejections share one refresh to generation 2.
        transport.reject_generation(1, StatusCode::UNAUTHORIZED);
        let (r1, r2, r3) = tokio::join!(
            read_range_bytes(&reader, BytesRange::new(1, Some(4))),
            read_range_bytes(&reader, BytesRange::new(11, Some(4))),
            read_range_bytes(&reader, BytesRange::new(21, Some(4))),
        );
        assert_eq!(r1?, b"1234");
        assert_eq!(r2?, b"bcde");
        assert_eq!(r3?, b"lmno");
        assert_eq!(transport.lookup_count(), 2);

        // Double 403 on concurrent callers refreshes once and bounds retries.
        transport.reject_generation(2, StatusCode::FORBIDDEN);
        transport.reject_generation(3, StatusCode::FORBIDDEN);
        let (r1, r2) = tokio::join!(
            read_range_bytes(&reader, BytesRange::new(2, Some(4))),
            read_range_bytes(&reader, BytesRange::new(12, Some(4))),
        );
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
                    assert!(!rendered.contains("secret-tempauth-jwt"), "{rendered}");
                    assert!(!rendered.contains("sharepoint.invalid"), "{rendered}");
                    err_count += 1;
                }
            }
        }
        assert_eq!(ok_count, 1);
        assert_eq!(err_count, 1);
        assert_eq!(transport.lookup_count(), 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_preserves_range_errors_suffix_and_skips_uncacheable_redirects()
    -> Result<()> {
        let transport = ScriptedOneDriveTransport::new(b"0123456789");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = OnedriveReader::new(backend, ctx, "data.bin", OpRead::default());

        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.lookup_count(), 1);

        // Suffix read resolves content length via stat and reuses cached HttpRedirect.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::suffix(4)).await?,
            b"6789"
        );
        assert_eq!(transport.stat_count(), 1);
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.direct_count(), 1);

        // Out-of-bounds 416 surfaces without refreshing the cached redirect.
        let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
            .await
            .expect_err("out-of-bounds range must fail");
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.direct_count(), 2);

        // Responses without HttpRedirect or with insecure/userinfo redirects are not cached.
        for (emit, template) in [
            (false, None),
            (
                true,
                Some("http://tenant.sharepoint.invalid/download.aspx?tempauth=secret"),
            ),
            (
                true,
                Some("https://user@tenant.sharepoint.invalid/download.aspx?tempauth=secret"),
            ),
        ] {
            let transport = ScriptedOneDriveTransport::new(b"0123456789");
            transport.set_emit_redirect(emit);
            transport.set_redirect_template(template);
            let (backend, ctx) = test_backend(transport.clone());
            let reader = OnedriveReader::new(backend, ctx, "data.bin", OpRead::default());

            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
                b"0123"
            );
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(4, Some(4))).await?,
                b"4567"
            );
            assert_eq!(transport.lookup_count(), 2);
            assert_eq!(transport.direct_count(), 0);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_full_reads_omit_range_header_and_support_empty_files() -> Result<()> {
        let transport = ScriptedOneDriveTransport::new(b"0123456789");
        let (backend, ctx) = test_backend(transport.clone());
        let reader =
            OnedriveReader::new(backend.clone(), ctx.clone(), "data.bin", OpRead::default());

        assert_eq!(
            read_range_bytes(&reader, BytesRange::default()).await?,
            b"0123456789"
        );
        assert_eq!(
            read_range_bytes(&reader, BytesRange::default()).await?,
            b"0123456789"
        );
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(2, Some(4))).await?,
            b"2345"
        );
        let err = read_range_bytes(&reader, BytesRange::new(20, None))
            .await
            .expect_err("out-of-bounds open-ended range must fail");
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
        assert_eq!(transport.lookup_count(), 1);
        assert_eq!(transport.direct_count(), 3);
        assert_eq!(
            transport.seen_ranges(),
            vec![
                None,
                None,
                Some("bytes=2-5".to_string()),
                Some("bytes=20-".to_string()),
            ]
        );

        let mut opts = options::ReaderOptions::default();
        opts.if_none_match = Some("\"other-etag\"".to_string());
        let (cond_args, _) = OpRead::from_reader_options(&backend.core.capability, opts)?;
        let cond_reader = OnedriveReader::new(backend, ctx, "data.bin", cond_args);
        assert_eq!(
            read_range_bytes(&cond_reader, BytesRange::default()).await?,
            b"0123456789"
        );
        assert_eq!(transport.lookup_count(), 2);
        assert_eq!(transport.seen_ranges().last(), Some(&None));

        let empty_transport = ScriptedOneDriveTransport::new(b"");
        let (empty_backend, empty_ctx) = test_backend(empty_transport.clone());
        let empty_reader =
            OnedriveReader::new(empty_backend, empty_ctx, "empty.bin", OpRead::default());

        assert_eq!(
            read_range_bytes(&empty_reader, BytesRange::default()).await?,
            b""
        );
        assert_eq!(
            read_range_bytes(&empty_reader, BytesRange::suffix(4)).await?,
            b""
        );
        let err = read_range_bytes(&empty_reader, BytesRange::new(0, Some(1)))
            .await
            .expect_err("non-empty range on empty file must fail");
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
        assert_eq!(empty_transport.stat_count(), 1);
        assert_eq!(empty_transport.lookup_count(), 1);
        assert_eq!(empty_transport.direct_count(), 2);
        assert_eq!(
            empty_transport.seen_ranges(),
            vec![None, None, Some("bytes=0-0".to_string())]
        );

        Ok(())
    }
}
