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

use std::fmt::Debug;
use std::sync::Arc;

use asyncband::mutex::Mutex;
use http::{Request, Response, StatusCode, Uri, header, uri::Scheme};
use opendal_core::{raw::*, *};

use crate::core::{BaiduNetdiskCore, FileList, parse_response};

struct ResolvedFile {
    fs_id: u64,
    size: u64,
    metadata: Metadata,
}

struct CachedDlink {
    uri: Uri,
}

impl Debug for CachedDlink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedDlink").finish_non_exhaustive()
    }
}

#[derive(Default)]
struct BaiduNetdiskReaderState {
    file: Option<ResolvedFile>,
    dlink: Option<Arc<CachedDlink>>,
}

pub struct BaiduNetdiskReader {
    core: Arc<BaiduNetdiskCore>,
    ctx: OperationContext,
    path: String,
    // Keep resolved file metadata and `dlink` on this reader handle so
    // multiple ranges avoid repeated lookups without sharing across readers.
    state: Mutex<BaiduNetdiskReaderState>,
}

impl BaiduNetdiskReader {
    pub(crate) fn new(core: Arc<BaiduNetdiskCore>, ctx: OperationContext, path: String) -> Self {
        Self {
            core,
            ctx,
            path,
            state: Mutex::new(BaiduNetdiskReaderState::default()),
        }
    }

    async fn resolve_file(&self) -> Result<(u64, u64, Metadata)> {
        let mut state = self.state.lock().await;
        if let Some(file) = state.file.as_ref() {
            return Ok((file.fs_id, file.size, file.metadata.clone()));
        }

        let file = self.core.stat(&self.ctx, &self.path).await?;
        if file.isdir == 1 {
            return Err(Error::new(
                ErrorKind::IsADirectory,
                "cannot read a directory",
            ));
        }
        let metadata = file.metadata()?;
        let fs_id = file.fs_id;
        let size = file.size;
        state.file = Some(ResolvedFile {
            fs_id,
            size,
            metadata: metadata.clone(),
        });
        Ok((fs_id, size, metadata))
    }

    async fn resolve_dlink(
        &self,
        fs_id: u64,
        rejected: Option<&Arc<CachedDlink>>,
    ) -> Result<(Arc<CachedDlink>, bool)> {
        let mut state = self.state.lock().await;
        if let Some(current) = state.dlink.as_ref()
            && !rejected.is_some_and(|old| Arc::ptr_eq(old, current))
        {
            return Ok((current.clone(), true));
        }

        // Clear any rejected dlink before refreshing so a failed lookup leaves
        // this reader retryable instead of pinned to an expired link.
        state.dlink = None;
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair("method", "filemetas")
            .append_pair("fsids", &format!("[{fs_id}]"))
            .append_pair("dlink", "1")
            .finish();
        let req = Request::get(format!(
            "https://pan.baidu.com/rest/2.0/xpan/multimedia?{query}"
        ))
        .body(Buffer::new())
        .map_err(new_request_build_error)?;
        let value = match self.core.send(&self.ctx, req).await {
            Ok(value) => value,
            Err(err) => {
                if err.kind() == ErrorKind::NotFound {
                    state.file = None;
                }
                return Err(err);
            }
        };
        let files: FileList = serde_json::from_value(value).map_err(new_json_deserialize_error)?;
        let Some(link) = files
            .list
            .into_iter()
            .find(|item| item.fs_id == fs_id)
            .and_then(|item| item.dlink)
        else {
            state.file = None;
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Baidu Netdisk did not return a download URL",
            ));
        };
        let uri = parse_download_uri(link)?;
        let cached = Arc::new(CachedDlink { uri });
        state.dlink = Some(cached.clone());
        Ok((cached, false))
    }

    async fn clear_dlink(&self, target: &Arc<CachedDlink>) {
        let mut state = self.state.lock().await;
        if state
            .dlink
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, target))
        {
            state.dlink = None;
        }
    }
}

impl oio::StreamRead for BaiduNetdiskReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (fs_id, size, metadata) = self.resolve_file().await?;
        if !range.is_full() {
            if range.size() == Some(0) || (range.is_suffix() && size == 0) {
                return Ok((RpRead::new(metadata), Box::new(Buffer::new())));
            }
            if !range.is_suffix() && range.offset() >= size {
                if range.size().is_none() {
                    return Ok((RpRead::new(metadata), Box::new(Buffer::new())));
                }
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range starts beyond the file",
                ));
            }
        }

        let mut rejected: Option<Arc<CachedDlink>> = None;
        loop {
            let (dlink, reused) = self.resolve_dlink(fs_id, rejected.as_ref()).await?;
            let mut builder = Request::get(dlink.uri.clone());
            if !range.is_full() {
                builder = builder.header(header::RANGE, range.to_header());
            }
            let req = builder
                .body(Buffer::new())
                .map_err(new_request_build_error)?;
            let req = self.core.sign(req).await?;
            let mut response = self.ctx.http_transport().fetch(req).await?;
            match response.status() {
                StatusCode::RANGE_NOT_SATISFIABLE => {
                    return Err(Error::new(
                        ErrorKind::RangeNotSatisfied,
                        "Baidu Netdisk rejected the requested byte range",
                    ));
                }
                StatusCode::OK if !range.is_full() => {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "Baidu Netdisk ignored the requested byte range",
                    ));
                }
                StatusCode::OK | StatusCode::PARTIAL_CONTENT => {
                    // Baidu sends raw UTF-8 filenames in Content-Disposition, which
                    // HeaderValue::to_str rejects because it only accepts visible ASCII.
                    let disposition = response.headers_mut().remove(header::CONTENT_DISPOSITION);
                    let mut metadata =
                        parse_into_metadata(&self.path, response.headers())?.into_builder();
                    if let Some(value) = disposition {
                        let value = std::str::from_utf8(value.as_bytes()).map_err(|e| {
                            Error::new(
                                ErrorKind::Unexpected,
                                "invalid UTF-8 in Baidu Netdisk Content-Disposition",
                            )
                            .set_source(e)
                        })?;
                        metadata.content_disposition(value);
                    }
                    return Ok((
                        RpRead::new(metadata.build()),
                        Box::new(response.into_body()),
                    ));
                }
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
                    if reused && rejected.is_none() =>
                {
                    drop(response);
                    rejected = Some(dlink);
                }
                _ => {
                    let status = response.status();
                    let (parts, mut body) = response.into_parts();
                    let buf = body.to_buffer().await?;
                    let expired_json = is_baidu_expired_dlink(status, &buf);
                    if reused && rejected.is_none() && expired_json {
                        rejected = Some(dlink);
                        continue;
                    }
                    if matches!(
                        status,
                        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
                    ) || expired_json
                    {
                        self.clear_dlink(&dlink).await;
                    }
                    parse_response(Response::from_parts(parts, buf), Some("download"))?;
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "unexpected Baidu Netdisk download response",
                    ));
                }
            }
        }
    }
}

fn is_baidu_expired_dlink(status: StatusCode, body: &Buffer) -> bool {
    if status != StatusCode::BAD_REQUEST {
        return false;
    }
    serde_json::from_slice::<serde_json::Value>(&body.to_bytes())
        .ok()
        .and_then(|value| {
            value["errno"]
                .as_i64()
                .or_else(|| value["error_code"].as_i64())
        })
        .is_some_and(|code| matches!(code, 31326 | 31360))
}

fn parse_download_uri(link: String) -> Result<Uri> {
    match Uri::try_from(link) {
        Ok(uri)
            if uri.scheme() == Some(&Scheme::HTTPS)
                && uri.host().is_some_and(|host| !host.is_empty()) =>
        {
            Ok(uri)
        }
        _ => Err(Error::new(
            ErrorKind::Unexpected,
            "Baidu Netdisk did not return a valid HTTPS download URL",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex as StdMutex;
    use std::task::{Context, Poll};

    use bytes::Bytes;
    use opendal_core::raw::oio::{ReadStream, StreamRead};
    use opendal_core::reqsign_core::{Context as SignContext, Signer};
    use reqsign_baidu_netdisk::{RequestSigner, StaticCredentialProvider};

    use super::*;

    struct YieldOnce(bool);

    impl Future for YieldOnce {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                Poll::Ready(())
            } else {
                self.0 = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }

    fn yield_once() -> YieldOnce {
        YieldOnce(false)
    }

    #[derive(Clone)]
    struct ScriptedBaiduTransport {
        content: Bytes,
        state: Arc<StdMutex<ScriptedBaiduState>>,
    }

    struct ScriptedBaiduState {
        stat_count: usize,
        filemetas_count: usize,
        download_count: usize,
        dlink_generation: usize,
        rejected_targets: Vec<(String, StatusCode, &'static str)>,
        fail_next_filemetas: Vec<(StatusCode, &'static str)>,
        seen_ranges: Vec<Option<String>>,
    }

    impl ScriptedBaiduTransport {
        fn new(content: &'static [u8]) -> Self {
            Self {
                content: Bytes::from_static(content),
                state: Arc::new(StdMutex::new(ScriptedBaiduState {
                    stat_count: 0,
                    filemetas_count: 0,
                    download_count: 0,
                    dlink_generation: 0,
                    rejected_targets: Vec::new(),
                    fail_next_filemetas: Vec::new(),
                    seen_ranges: Vec::new(),
                })),
            }
        }

        fn stat_count(&self) -> usize {
            self.state.lock().unwrap().stat_count
        }

        fn filemetas_count(&self) -> usize {
            self.state.lock().unwrap().filemetas_count
        }

        fn download_count(&self) -> usize {
            self.state.lock().unwrap().download_count
        }

        fn seen_ranges(&self) -> Vec<Option<String>> {
            self.state.lock().unwrap().seen_ranges.clone()
        }

        fn reject_dlink_generation(
            &self,
            generation: usize,
            status: StatusCode,
            body: &'static str,
        ) {
            self.state.lock().unwrap().rejected_targets.push((
                format!("dlink-v{generation}"),
                status,
                body,
            ));
        }

        fn fail_next_filemetas(&self, status: StatusCode, body: &'static str) {
            self.state
                .lock()
                .unwrap()
                .fail_next_filemetas
                .push((status, body));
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

    impl HttpTransport for ScriptedBaiduTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            yield_once().await;

            let uri = req.uri().clone();
            let url = uri.to_string();

            if url.contains("method=meta") {
                self.state.lock().unwrap().stat_count += 1;
                let body = Bytes::from(format!(
                    r#"{{"errno":0,"list":[{{"fs_id":42,"path":"/apps/demo/data.bin","isdir":0,"size":{},"mtime":1700000000}}]}}"#,
                    self.content.len()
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

            if url.contains("method=filemetas") {
                let mut state = self.state.lock().unwrap();
                state.filemetas_count += 1;
                if !state.fail_next_filemetas.is_empty() {
                    let (status, body) = state.fail_next_filemetas.remove(0);
                    drop(state);
                    let data = Bytes::from_static(body.as_bytes());
                    let size = data.len() as u64;
                    return Ok(Response::builder()
                        .status(status)
                        .extension(uri)
                        .header(header::CONTENT_LENGTH, size)
                        .body(HttpBody::new(
                            futures::stream::iter(vec![Ok(Buffer::from(data))]),
                            Some(size),
                        ))
                        .unwrap());
                }

                state.dlink_generation += 1;
                let generation = state.dlink_generation;
                drop(state);

                let body = Bytes::from(format!(
                    r#"{{"errno":0,"list":[{{"fs_id":42,"path":"/apps/demo/data.bin","isdir":0,"size":{},"dlink":"https://d.pcs.baidu.invalid/file/dlink-v{generation}?sign=secret-dlink-sig"}}]}}"#,
                    self.content.len()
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
            let rejected = state
                .rejected_targets
                .iter()
                .find(|(needle, _, _)| url.contains(needle.as_str()))
                .map(|(_, status, body)| (*status, *body));
            drop(state);

            if let Some((status, body)) = rejected {
                let data = Bytes::from_static(body.as_bytes());
                let size = data.len() as u64;
                return Ok(Response::builder()
                    .status(status)
                    .extension(uri)
                    .header(header::CONTENT_LENGTH, size)
                    .body(HttpBody::new(
                        futures::stream::iter(vec![Ok(Buffer::from(data))]),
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

    fn test_core(transport: ScriptedBaiduTransport) -> (Arc<BaiduNetdiskCore>, OperationContext) {
        let core = Arc::new(BaiduNetdiskCore {
            info: ServiceInfo::new("baidu_netdisk", "/apps/demo/", ""),
            root: "/apps/demo/".to_string(),
            signer: Signer::new(
                SignContext::new(),
                StaticCredentialProvider::new("secret-access-token".to_string()),
                RequestSigner::new(),
            ),
        });
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
        (core, ctx)
    }

    async fn read_range_bytes(reader: &BaiduNetdiskReader, range: BytesRange) -> Result<Vec<u8>> {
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

    #[test]
    fn download_uri_rejects_non_https_and_invalid_urls() {
        for link in [
            "http://example.invalid/download?file=example",
            "/download",
            "https:///download",
            "https://:443/download",
        ] {
            let err = parse_download_uri(link.to_string()).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(
                err.message(),
                "Baidu Netdisk did not return a valid HTTPS download URL"
            );
        }
    }

    #[test]
    fn download_uri_preserves_https_path_and_query() {
        let link = "HTTPS://example.invalid/example%20file?part=one%2Ftwo";
        let uri = parse_download_uri(link.to_string()).unwrap();
        assert_eq!(uri.scheme(), Some(&Scheme::HTTPS));
        assert_eq!(uri.host(), Some("example.invalid"));
        assert_eq!(
            uri.path_and_query().unwrap().as_str(),
            "/example%20file?part=one%2Ftwo"
        );
    }

    #[test]
    fn reader_reuses_dlink_across_ranges_and_isolates_readers() {
        futures::executor::block_on(async {
            let transport = ScriptedBaiduTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
            let (core, ctx) = test_core(transport.clone());

            let first = BaiduNetdiskReader::new(core.clone(), ctx.clone(), "data.bin".into());
            assert_eq!(
                read_range_bytes(&first, BytesRange::new(0, Some(4)))
                    .await
                    .unwrap(),
                b"0123"
            );
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 1);
            assert_eq!(transport.download_count(), 1);

            assert_eq!(
                read_range_bytes(&first, BytesRange::new(10, Some(6)))
                    .await
                    .unwrap(),
                b"abcdef"
            );
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 1);
            assert_eq!(transport.download_count(), 2);

            // An independent reader must not inherit the first reader's dlink.
            let second = BaiduNetdiskReader::new(core, ctx, "data.bin".into());
            assert_eq!(
                read_range_bytes(&second, BytesRange::new(4, Some(4)))
                    .await
                    .unwrap(),
                b"4567"
            );
            assert_eq!(transport.stat_count(), 2);
            assert_eq!(transport.filemetas_count(), 2);
            assert_eq!(transport.download_count(), 3);

            assert_eq!(
                read_range_bytes(&second, BytesRange::new(16, Some(4)))
                    .await
                    .unwrap(),
                b"ghij"
            );
            assert_eq!(transport.stat_count(), 2);
            assert_eq!(transport.filemetas_count(), 2);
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
        });
    }

    #[test]
    fn reader_refreshes_expired_dlink_and_surfaces_failed_refresh() {
        futures::executor::block_on(async {
            let transport = ScriptedBaiduTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
            let (core, ctx) = test_core(transport.clone());
            let reader = BaiduNetdiskReader::new(core, ctx, "data.bin".into());

            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(0, Some(4)))
                    .await
                    .unwrap(),
                b"0123"
            );
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 1);
            assert_eq!(transport.download_count(), 1);

            // HTTP 403, 401, 410 and Baidu 400 errno 31360 each refresh dlink once.
            for (
                gen_to_reject,
                status,
                body,
                expected_filemetas,
                expected_downloads,
                offset,
                expected_bytes,
            ) in [
                (
                    1usize,
                    StatusCode::FORBIDDEN,
                    r#"{"errno":31360}"#,
                    2usize,
                    3usize,
                    4u64,
                    b"4567",
                ),
                (
                    2usize,
                    StatusCode::UNAUTHORIZED,
                    r#"{"errno":31360}"#,
                    3usize,
                    5usize,
                    8u64,
                    b"89ab",
                ),
                (
                    3usize,
                    StatusCode::GONE,
                    r#"{"errno":31360}"#,
                    4usize,
                    7usize,
                    12u64,
                    b"cdef",
                ),
                (
                    4usize,
                    StatusCode::BAD_REQUEST,
                    r#"{"errno":31360}"#,
                    5usize,
                    9usize,
                    16u64,
                    b"ghij",
                ),
            ] {
                transport.reject_dlink_generation(gen_to_reject, status, body);
                assert_eq!(
                    read_range_bytes(&reader, BytesRange::new(offset, Some(4)))
                        .await
                        .unwrap(),
                    expected_bytes
                );
                assert_eq!(transport.stat_count(), 1);
                assert_eq!(transport.filemetas_count(), expected_filemetas);
                assert_eq!(transport.download_count(), expected_downloads);
            }

            // Subsequent range reuses generation 5 without extra lookups.
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(20, Some(4)))
                    .await
                    .unwrap(),
                b"klmn"
            );
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 5);
            assert_eq!(transport.download_count(), 10);

            // Failed refresh (HTTP 500) surfaces error without leaking dlink and stays retryable.
            transport.reject_dlink_generation(5, StatusCode::FORBIDDEN, r#"{"errno":31360}"#);
            transport.fail_next_filemetas(StatusCode::INTERNAL_SERVER_ERROR, "upstream error");
            let err = read_range_bytes(&reader, BytesRange::new(24, Some(4)))
                .await
                .expect_err("failed refresh must surface");
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(err.is_temporary());
            let rendered = format!("{err:?}");
            assert!(!rendered.contains("secret-dlink-sig"), "{rendered}");
            assert!(!rendered.contains("secret-access-token"), "{rendered}");
            assert_eq!(transport.filemetas_count(), 6);
            assert_eq!(transport.download_count(), 11);

            // Next read resolves cleanly without hitting stale generation 5 again.
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(24, Some(4)))
                    .await
                    .unwrap(),
                b"opqr"
            );
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 7);
            assert_eq!(transport.download_count(), 12);

            // Double 403 refreshes once and surfaces PermissionDenied without looping.
            let filemetas_before = transport.filemetas_count();
            let downloads_before = transport.download_count();
            transport.reject_dlink_generation(6, StatusCode::FORBIDDEN, "forbidden");
            transport.reject_dlink_generation(7, StatusCode::FORBIDDEN, "forbidden");
            let err = read_range_bytes(&reader, BytesRange::new(0, Some(4)))
                .await
                .expect_err("double 403 must surface after one refresh");
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
            let rendered = format!("{err:?}");
            assert!(!rendered.contains("secret-dlink-sig"), "{rendered}");
            assert!(!rendered.contains("secret-access-token"), "{rendered}");
            assert_eq!(transport.filemetas_count(), filemetas_before + 1);
            assert_eq!(transport.download_count(), downloads_before + 2);
        });
    }

    #[test]
    fn reader_concurrent_ranges_share_lookup_and_refresh() {
        futures::executor::block_on(async {
            let transport = ScriptedBaiduTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
            let (core, ctx) = test_core(transport.clone());
            let reader = BaiduNetdiskReader::new(core, ctx, "data.bin".into());

            let (r1, r2, r3) = futures::join!(
                read_range_bytes(&reader, BytesRange::new(0, Some(4))),
                read_range_bytes(&reader, BytesRange::new(10, Some(4))),
                read_range_bytes(&reader, BytesRange::new(20, Some(4))),
            );
            assert_eq!(r1.unwrap(), b"0123");
            assert_eq!(r2.unwrap(), b"abcd");
            assert_eq!(r3.unwrap(), b"klmn");
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 1);
            assert_eq!(transport.download_count(), 3);

            // Concurrent 403 rejections share a single filemetas refresh.
            transport.reject_dlink_generation(1, StatusCode::FORBIDDEN, r#"{"errno":31360}"#);
            let (r1, r2, r3) = futures::join!(
                read_range_bytes(&reader, BytesRange::new(1, Some(4))),
                read_range_bytes(&reader, BytesRange::new(11, Some(4))),
                read_range_bytes(&reader, BytesRange::new(21, Some(4))),
            );
            assert_eq!(r1.unwrap(), b"1234");
            assert_eq!(r2.unwrap(), b"bcde");
            assert_eq!(r3.unwrap(), b"lmno");
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 2);

            // Concurrent double 403 refreshes once and bounds retries.
            transport.reject_dlink_generation(2, StatusCode::FORBIDDEN, "forbidden");
            transport.reject_dlink_generation(3, StatusCode::FORBIDDEN, "forbidden");
            let (r1, r2) = futures::join!(
                read_range_bytes(&reader, BytesRange::new(2, Some(4))),
                read_range_bytes(&reader, BytesRange::new(12, Some(4))),
            );
            assert_eq!(r1.unwrap_err().kind(), ErrorKind::PermissionDenied);
            assert_eq!(r2.unwrap_err().kind(), ErrorKind::PermissionDenied);
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 3);
        });
    }

    #[test]
    fn reader_preserves_range_boundaries_and_omits_dlink_from_debug() {
        futures::executor::block_on(async {
            let transport = ScriptedBaiduTransport::new(b"0123456789");
            let (core, ctx) = test_core(transport.clone());
            let reader = BaiduNetdiskReader::new(core, ctx, "short.bin".into());

            // Zero-length range returns empty without resolving dlink.
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(0, Some(0)))
                    .await
                    .unwrap(),
                b""
            );
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 0);

            // Beyond-EOF bounded range returns RangeNotSatisfied without resolving dlink.
            let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
                .await
                .expect_err("range beyond EOF must fail");
            assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
            assert_eq!(transport.stat_count(), 1);
            assert_eq!(transport.filemetas_count(), 0);

            // Normal read resolves dlink once, and Debug omits the download URL.
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(0, Some(4)))
                    .await
                    .unwrap(),
                b"0123"
            );
            assert_eq!(transport.filemetas_count(), 1);
            let debug_dlink = format!("{:?}", reader.state.lock().await.dlink);
            assert!(!debug_dlink.contains("secret-dlink-sig"), "{debug_dlink}");
            assert!(
                !debug_dlink.contains("d.pcs.baidu.invalid"),
                "{debug_dlink}"
            );
        });
    }
}
