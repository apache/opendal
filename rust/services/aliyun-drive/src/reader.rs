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
use bytes::Buf;
use http::Response;
use http::StatusCode;
use opendal_core::raw::*;
use opendal_core::*;

use super::backend::*;
use super::core::parse_error;
use super::core::*;

#[derive(Default)]
struct AliyunDriveReaderState {
    file_id: Option<String>,
    download: Option<Arc<AliyunDriveDownload>>,
}

/// Reader returned by this backend.
pub struct AliyunDriveReader {
    backend: AliyunDriveBackend,
    ctx: OperationContext,
    path: String,
    // Keep resolved `file_id` and download URL on this reader so multiple
    // ranges avoid repeated lookups without sharing state across readers.
    state: Mutex<AliyunDriveReaderState>,
}

impl AliyunDriveReader {
    pub(super) fn new(
        backend: AliyunDriveBackend,
        ctx: OperationContext,
        path: &str,
        _: OpRead,
    ) -> Self {
        Self {
            backend,
            ctx,
            path: path.to_string(),
            state: Mutex::new(AliyunDriveReaderState::default()),
        }
    }

    async fn resolve_download(
        &self,
        rejected: Option<&Arc<AliyunDriveDownload>>,
    ) -> Result<(Arc<AliyunDriveDownload>, bool)> {
        let mut state = self.state.lock().await;
        if let Some(current) = state.download.as_ref()
            && current.is_fresh()
            && !rejected.is_some_and(|old| Arc::ptr_eq(old, current))
        {
            return Ok((current.clone(), true));
        }

        // Clear any expired or rejected download URL before refreshing so a
        // failed lookup leaves this reader retryable instead of stale.
        state.download = None;
        let file_id = match state.file_id.as_ref() {
            Some(file_id) => file_id.clone(),
            None => {
                let res = self.backend.core.get_by_path(&self.ctx, &self.path).await?;
                let file: AliyunDriveFile =
                    serde_json::from_reader(res.reader()).map_err(new_json_deserialize_error)?;
                state.file_id = Some(file.file_id.clone());
                file.file_id
            }
        };

        let download = match self
            .backend
            .core
            .get_download_url(&self.ctx, &file_id)
            .await
        {
            Ok(download) => Arc::new(download),
            Err(err) => {
                if err.kind() == ErrorKind::NotFound {
                    state.file_id = None;
                }
                return Err(err);
            }
        };
        if download.is_fresh() {
            state.download = Some(download.clone());
        }
        Ok((download, false))
    }

    async fn clear_download(&self, target: &Arc<AliyunDriveDownload>) {
        let mut state = self.state.lock().await;
        if state
            .download
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, target))
        {
            state.download = None;
        }
    }
}

impl oio::StreamRead for AliyunDriveReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let backend = &self.backend;
        let path = self.path.as_str();
        let mut rejected: Option<Arc<AliyunDriveDownload>> = None;

        loop {
            let (download, reused) = self.resolve_download(rejected.as_ref()).await?;
            let resp = backend
                .core
                .download_url(&self.ctx, &download.url, range)
                .await?;

            match resp.status() {
                StatusCode::OK | StatusCode::PARTIAL_CONTENT => {
                    let rp = RpRead::new(parse_into_metadata(path, resp.headers())?);
                    return Ok((
                        rp,
                        Box::new(resp.into_body()) as Box<dyn oio::ReadStreamDyn>,
                    ));
                }
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
                    if reused && rejected.is_none() =>
                {
                    // Drop the rejected response before refreshing once for this range.
                    drop(resp);
                    rejected = Some(download);
                }
                _ => {
                    if matches!(
                        resp.status(),
                        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE
                    ) {
                        self.clear_download(&download).await;
                    }
                    let (mut part, mut body) = resp.into_parts();
                    // Keep the presigned download URL out of error contexts and logs.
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

    use super::*;

    #[derive(Clone)]
    struct ScriptedAliyunTransport {
        content: Bytes,
        state: Arc<StdMutex<ScriptedAliyunState>>,
    }

    struct ScriptedAliyunState {
        get_by_path_count: usize,
        get_download_url_count: usize,
        download_count: usize,
        file_generation: usize,
        url_generation: usize,
        expiration: Option<String>,
        rejected_targets: Vec<(String, StatusCode)>,
        fail_next_download_url: Vec<(StatusCode, &'static str)>,
        seen_ranges: Vec<Option<String>>,
    }

    impl ScriptedAliyunTransport {
        fn new(content: &'static [u8]) -> Self {
            Self {
                content: Bytes::from_static(content),
                state: Arc::new(StdMutex::new(ScriptedAliyunState {
                    get_by_path_count: 0,
                    get_download_url_count: 0,
                    download_count: 0,
                    file_generation: 0,
                    url_generation: 0,
                    expiration: None,
                    rejected_targets: Vec::new(),
                    fail_next_download_url: Vec::new(),
                    seen_ranges: Vec::new(),
                })),
            }
        }

        fn get_by_path_count(&self) -> usize {
            self.state.lock().unwrap().get_by_path_count
        }

        fn get_download_url_count(&self) -> usize {
            self.state.lock().unwrap().get_download_url_count
        }

        fn download_count(&self) -> usize {
            self.state.lock().unwrap().download_count
        }

        fn seen_ranges(&self) -> Vec<Option<String>> {
            self.state.lock().unwrap().seen_ranges.clone()
        }

        fn reject_url_generation(&self, generation: usize, status: StatusCode) {
            self.state
                .lock()
                .unwrap()
                .rejected_targets
                .push((format!("blob-v{generation}"), status));
        }

        fn fail_next_get_download_url(&self, status: StatusCode, body: &'static str) {
            self.state
                .lock()
                .unwrap()
                .fail_next_download_url
                .push((status, body));
        }

        fn set_expiration(&self, expiration: Option<&str>) {
            self.state.lock().unwrap().expiration = expiration.map(str::to_string);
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

    impl HttpTransport for ScriptedAliyunTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            tokio::task::yield_now().await;

            let uri = req.uri().clone();
            let url = uri.to_string();

            if url.ends_with("/adrive/v1.0/openFile/get_by_path") {
                let mut state = self.state.lock().unwrap();
                state.get_by_path_count += 1;
                state.file_generation += 1;
                let file_gen = state.file_generation;
                drop(state);

                let body = Bytes::from(format!(
                    r#"{{"file_id":"file-id-v{file_gen}","parent_file_id":"root","name":"data.bin","size":{},"type":"file","updated_at":"2026-01-01T00:00:00Z"}}"#,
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

            if url.ends_with("/adrive/v1.0/openFile/getDownloadUrl") {
                let mut state = self.state.lock().unwrap();
                state.get_download_url_count += 1;
                if !state.fail_next_download_url.is_empty() {
                    let (status, body) = state.fail_next_download_url.remove(0);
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

                state.url_generation += 1;
                let url_gen = state.url_generation;
                let expiration = state.expiration.clone();
                drop(state);

                let exp_json = match expiration {
                    Some(exp) => format!(r#","expiration":"{exp}""#),
                    None => String::new(),
                };
                let body = Bytes::from(format!(
                    r#"{{"url":"https://oss.alipan.invalid/blob-v{url_gen}?x-oss-signature=secret-oss-sig"{exp_json}}}"#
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
                let body = Bytes::from_static(
                    br#"{"code":"AccessDenied","message":"Request has expired"}"#,
                );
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

    fn test_backend(transport: ScriptedAliyunTransport) -> (AliyunDriveBackend, OperationContext) {
        let core = Arc::new(AliyunDriveCore {
            info: ServiceInfo::new("aliyun_drive", "/", ""),
            capability: Capability::new()
                .with_read(true)
                .with_read_with_suffix(true),
            endpoint: "https://openapi.alipan.invalid".to_string(),
            root: "/".to_string(),
            drive_type: DriveType::Default,
            session: Mutex::new(AliyunDriveSession {
                drive_id: Some("drive-1".to_string()),
                auth: AliyunDriveAuth::Access("access-token".to_string()),
            }),
            dir_lock: Arc::new(Mutex::new(())),
        });
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
        (AliyunDriveBackend { core }, ctx)
    }

    async fn read_range_bytes(reader: &AliyunDriveReader, range: BytesRange) -> Result<Vec<u8>> {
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
    async fn test_reader_reuses_file_id_and_download_url_and_isolates_readers() -> Result<()> {
        let transport = ScriptedAliyunTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());

        let first =
            AliyunDriveReader::new(backend.clone(), ctx.clone(), "data.bin", OpRead::default());
        assert_eq!(
            read_range_bytes(&first, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 1);
        assert_eq!(transport.download_count(), 1);

        assert_eq!(
            read_range_bytes(&first, BytesRange::new(10, Some(6))).await?,
            b"abcdef"
        );
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 1);
        assert_eq!(transport.download_count(), 2);

        // An independent reader must resolve its own file_id and download URL.
        let second = AliyunDriveReader::new(backend, ctx, "data.bin", OpRead::default());
        assert_eq!(
            read_range_bytes(&second, BytesRange::new(4, Some(4))).await?,
            b"4567"
        );
        assert_eq!(transport.get_by_path_count(), 2);
        assert_eq!(transport.get_download_url_count(), 2);
        assert_eq!(transport.download_count(), 3);

        assert_eq!(
            read_range_bytes(&second, BytesRange::new(16, Some(4))).await?,
            b"ghij"
        );
        assert_eq!(transport.get_by_path_count(), 2);
        assert_eq!(transport.get_download_url_count(), 2);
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
    async fn test_reader_refreshes_expired_url_reusing_file_id_and_surfaces_failed_refresh()
    -> Result<()> {
        let transport = ScriptedAliyunTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = AliyunDriveReader::new(backend, ctx, "data.bin", OpRead::default());

        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 1);
        assert_eq!(transport.download_count(), 1);

        // Reactive 403, 401, and 410 expiry refresh only getDownloadUrl while reusing file_id.
        for (
            gen_to_reject,
            status,
            expected_url_calls,
            expected_downloads,
            offset,
            expected_bytes,
        ) in [
            (1usize, StatusCode::FORBIDDEN, 2usize, 3usize, 4u64, b"4567"),
            (
                2usize,
                StatusCode::UNAUTHORIZED,
                3usize,
                5usize,
                8u64,
                b"89ab",
            ),
            (3usize, StatusCode::GONE, 4usize, 7usize, 12u64, b"cdef"),
        ] {
            transport.reject_url_generation(gen_to_reject, status);
            assert_eq!(
                read_range_bytes(&reader, BytesRange::new(offset, Some(4))).await?,
                expected_bytes
            );
            assert_eq!(transport.get_by_path_count(), 1);
            assert_eq!(transport.get_download_url_count(), expected_url_calls);
            assert_eq!(transport.download_count(), expected_downloads);
        }

        // Proactive expiration skips the stale download URL and still reuses file_id.
        {
            let mut state = reader.state.lock().await;
            let current = state.download.as_ref().unwrap();
            state.download = Some(Arc::new(AliyunDriveDownload {
                url: current.url.clone(),
                expires_at: Some(Timestamp::now() - Duration::from_secs(1)),
            }));
        }
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(16, Some(4))).await?,
            b"ghij"
        );
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 5);
        assert_eq!(transport.download_count(), 8);

        // Failed refresh (403 PermissionDenied) surfaces error and keeps reader retryable.
        transport.reject_url_generation(5, StatusCode::FORBIDDEN);
        transport.fail_next_get_download_url(
            StatusCode::FORBIDDEN,
            r#"{"code":"Forbidden","message":"refresh denied"}"#,
        );
        let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
            .await
            .expect_err("failed refresh must surface");
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        let rendered = format!("{err:?}");
        assert!(!rendered.contains("secret-oss-sig"), "{rendered}");
        assert!(!rendered.contains("oss.alipan.invalid"), "{rendered}");
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 6);
        assert_eq!(transport.download_count(), 9);

        // Next read resolves cleanly reusing file_id without hitting stale generation 5.
        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(20, Some(4))).await?,
            b"klmn"
        );
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 7);
        assert_eq!(transport.download_count(), 10);

        // NotFound.File during refresh surfaces NotFound and clears cached file_id so
        // a later read can re-resolve the path.
        transport.reject_url_generation(6, StatusCode::FORBIDDEN);
        transport.fail_next_get_download_url(
            StatusCode::BAD_REQUEST,
            r#"{"code":"NotFound.File","message":"file gone"}"#,
        );
        let err = read_range_bytes(&reader, BytesRange::new(24, Some(4)))
            .await
            .expect_err("NotFound.File during refresh must surface");
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 8);

        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(24, Some(4))).await?,
            b"opqr"
        );
        assert_eq!(transport.get_by_path_count(), 2);
        assert_eq!(transport.get_download_url_count(), 9);

        // Double 403 refreshes once and surfaces PermissionDenied without leaking URL.
        let urls_before = transport.get_download_url_count();
        let downloads_before = transport.download_count();
        transport.reject_url_generation(7, StatusCode::FORBIDDEN);
        transport.reject_url_generation(8, StatusCode::FORBIDDEN);
        let err = read_range_bytes(&reader, BytesRange::new(0, Some(4)))
            .await
            .expect_err("double 403 must surface after one refresh");
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        let rendered = format!("{err:?}");
        assert!(!rendered.contains("secret-oss-sig"), "{rendered}");
        assert!(!rendered.contains("oss.alipan.invalid"), "{rendered}");
        assert_eq!(transport.get_download_url_count(), urls_before + 1);
        assert_eq!(transport.download_count(), downloads_before + 2);

        // Already-expired RFC 3339 expiration works for the current read without caching.
        let short_transport = ScriptedAliyunTransport::new(b"0123456789");
        short_transport.set_expiration(Some("2020-01-01T00:00:00Z"));
        let (short_backend, short_ctx) = test_backend(short_transport.clone());
        let short_reader =
            AliyunDriveReader::new(short_backend, short_ctx, "data.bin", OpRead::default());
        assert_eq!(
            read_range_bytes(&short_reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(
            read_range_bytes(&short_reader, BytesRange::new(4, Some(4))).await?,
            b"4567"
        );
        assert_eq!(short_transport.get_by_path_count(), 1);
        assert_eq!(short_transport.get_download_url_count(), 2);
        assert_eq!(short_transport.download_count(), 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_concurrent_ranges_share_lookup_and_refresh() -> Result<()> {
        let transport = ScriptedAliyunTransport::new(b"0123456789abcdefghijklmnopqrstuvwxyz");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = AliyunDriveReader::new(backend, ctx, "data.bin", OpRead::default());

        let (r1, r2, r3) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))),
            read_range_bytes(&reader, BytesRange::new(10, Some(4))),
            read_range_bytes(&reader, BytesRange::new(20, Some(4))),
        );
        assert_eq!(r1?, b"0123");
        assert_eq!(r2?, b"abcd");
        assert_eq!(r3?, b"klmn");
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 1);
        assert_eq!(transport.download_count(), 3);

        // Concurrent 403s share a single getDownloadUrl refresh and 0 extra get_by_path calls.
        transport.reject_url_generation(1, StatusCode::FORBIDDEN);
        let (r1, r2, r3) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(1, Some(4))),
            read_range_bytes(&reader, BytesRange::new(11, Some(4))),
            read_range_bytes(&reader, BytesRange::new(21, Some(4))),
        );
        assert_eq!(r1?, b"1234");
        assert_eq!(r2?, b"bcde");
        assert_eq!(r3?, b"lmno");
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 2);

        // Concurrent double 403 refreshes once and bounds retries.
        transport.reject_url_generation(2, StatusCode::FORBIDDEN);
        transport.reject_url_generation(3, StatusCode::FORBIDDEN);
        let (r1, r2) = futures::join!(
            read_range_bytes(&reader, BytesRange::new(2, Some(4))),
            read_range_bytes(&reader, BytesRange::new(12, Some(4))),
        );
        assert_eq!(r1.unwrap_err().kind(), ErrorKind::PermissionDenied);
        assert_eq!(r2.unwrap_err().kind(), ErrorKind::PermissionDenied);
        assert_eq!(transport.get_by_path_count(), 1);
        assert_eq!(transport.get_download_url_count(), 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_preserves_range_errors_and_omits_download_url_from_debug() -> Result<()> {
        let transport = ScriptedAliyunTransport::new(b"0123456789");
        let (backend, ctx) = test_backend(transport.clone());
        let reader = AliyunDriveReader::new(backend, ctx, "short.bin", OpRead::default());

        assert_eq!(
            read_range_bytes(&reader, BytesRange::new(0, Some(4))).await?,
            b"0123"
        );
        assert_eq!(transport.get_download_url_count(), 1);

        let debug_download = format!("{:?}", reader.state.lock().await.download);
        assert!(
            !debug_download.contains("secret-oss-sig"),
            "{debug_download}"
        );
        assert!(
            !debug_download.contains("oss.alipan.invalid"),
            "{debug_download}"
        );

        let err = read_range_bytes(&reader, BytesRange::new(20, Some(4)))
            .await
            .expect_err("out-of-bounds range must fail");
        let rendered = format!("{err:?}");
        assert!(!rendered.contains("secret-oss-sig"), "{rendered}");
        assert_eq!(transport.get_download_url_count(), 1);
        assert_eq!(transport.download_count(), 2);

        Ok(())
    }
}
