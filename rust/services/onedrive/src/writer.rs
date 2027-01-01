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
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Buf;
use http::{Request, Response, StatusCode};

use opendal_core::raw::*;
use opendal_core::*;

use super::core::parse_error;
use super::core::{ErrorContext, OneDriveCore};
use super::graph_model::OneDriveItem;
use super::graph_model::OneDriveUploadSessionCreationResponseBody;

pub struct OneDriveWriter {
    core: Arc<OneDriveCore>,
    ctx: OperationContext,
    op: OpWrite,
    path: String,
}

impl OneDriveWriter {
    const MAX_SIMPLE_SIZE: usize = 4 * 1024 * 1024; // 4MB

    // OneDrive demands the chunk size to be a multiple to to 320 KiB.
    // Choose a value smaller than `MAX_SIMPLE_SIZE`
    const CHUNK_SIZE_FACTOR: usize = 327_680 * 12; // floor(MAX_SIMPLE_SIZE / 320KB)

    pub fn new(core: Arc<OneDriveCore>, ctx: OperationContext, op: OpWrite, path: String) -> Self {
        OneDriveWriter {
            core,
            ctx,
            op,
            path,
        }
    }

    fn parse_item_metadata(response: Response<Buffer>) -> Result<Metadata> {
        let item: OneDriveItem = serde_json::from_reader(response.into_body().reader())
            .map_err(new_json_deserialize_error)?;

        let mut meta = MetadataBuilder::file(item.size.max(0) as u64);
        meta.etag(item.e_tag);

        let last_modified = item.last_modified_date_time;
        let date_utc_last_modified = parse_timestamp(&last_modified)?;
        meta.last_modified(date_utc_last_modified);

        Ok(meta.build())
    }

    fn finish_simple(&self, response: Response<Buffer>) -> Result<Metadata> {
        match response.status() {
            StatusCode::CREATED | StatusCode::OK => Self::parse_item_metadata(response),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("UploadContent"))
                    .with_caller_condition(self.op.is_conditional()),
                response,
            )),
        }
    }
}

// OneDrive requires multipart writes to specify the total size of the file.
// While OpenDAL supports multiple writes, due to OneDrive's limitation, we opt to
// use `OneShotWrite` instead of `MultipartWrite`.
impl oio::OneShotWrite for OneDriveWriter {
    async fn write_once(&self, bs: Buffer) -> Result<Metadata> {
        let size = bs.len();

        let meta = if size <= Self::MAX_SIMPLE_SIZE {
            self.write_simple(bs).await?
        } else {
            self.write_chunked(bs).await?
        };

        Ok(meta)
    }

    async fn write_once_source(
        &self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<Metadata> {
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;

        if size <= Self::MAX_SIMPLE_SIZE as u64 {
            self.write_simple_source(reader, range, size).await
        } else {
            self.write_chunked_source(reader, range, size).await
        }
    }
}

impl OneDriveWriter {
    async fn write_simple(&self, bs: Buffer) -> Result<Metadata> {
        let response = self
            .core
            .onedrive_upload_simple(&self.ctx, &self.path, &self.op, bs)
            .await?;

        self.finish_simple(response)
    }

    async fn write_simple_source(
        &self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
        size: u64,
    ) -> Result<Metadata> {
        let uri = self.core.onedrive_upload_simple_uri(&self.path)?;
        let committed = Arc::new(AtomicBool::new(false));
        let transport = HttpTransporter::new(PutTransport {
            inner: self.ctx.http_transport().clone(),
            committed: committed.clone(),
        });
        let result = send_write_source(
            &transport,
            reader,
            range,
            uri,
            |uri, credentials| async move {
                self.core
                    .onedrive_upload_simple_request(
                        &self.ctx,
                        uri,
                        credentials,
                        &self.op,
                        size,
                        Buffer::new(),
                    )
                    .await
            },
        )
        .await
        .and_then(|response| self.finish_simple(response));
        if committed.load(Ordering::Relaxed) {
            result.map_err(Error::set_persistent)
        } else {
            result
        }
    }

    pub(crate) async fn write_chunked(&self, bs: Buffer) -> Result<Metadata> {
        // Upload large files via sessions: https://learn.microsoft.com/en-us/onedrive/developer/rest-api/api/driveitem_createuploadsession?view=odsp-graph-online#upload-bytes-to-the-upload-session
        // 1. Create an upload session
        // 2. Upload the bytes of each chunk
        // 3. Commit the session

        let session_response = self.create_upload_session().await?;

        let mut offset = 0;
        let total_bytes = bs.to_bytes();
        let total_len = total_bytes.len();

        while offset < total_len {
            let end = (offset + OneDriveWriter::CHUNK_SIZE_FACTOR).min(total_len);
            let chunk_end = end - 1;

            let response = self
                .core
                .onedrive_chunked_upload(
                    &self.ctx,
                    &session_response.upload_url,
                    &self.op,
                    offset,
                    chunk_end,
                    total_len,
                    Buffer::from(total_bytes.slice(offset..end)),
                )
                .await?;

            match response.status() {
                // Typical response code: 202 Accepted
                // Reference: https://learn.microsoft.com/en-us/onedrive/developer/rest-api/api/driveitem_put_content?view=odsp-graph-online#response
                StatusCode::ACCEPTED | StatusCode::OK => {} // skip, in the middle of upload
                StatusCode::CREATED => {
                    // last trunk
                    return Self::parse_item_metadata(response);
                }
                _ => {
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("UploadFragment")),
                        response,
                    ));
                }
            }

            offset += OneDriveWriter::CHUNK_SIZE_FACTOR;
        }

        debug_assert!(false, "should have returned");

        Ok(MetadataBuilder::unknown().build()) // should not happen, but start with handling this gracefully - do nothing, but return the default metadata
    }

    async fn write_chunked_source(
        &self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
        total_len: u64,
    ) -> Result<Metadata> {
        self.write_chunked_source_with_chunk_size(
            reader,
            range,
            total_len,
            Self::CHUNK_SIZE_FACTOR as u64,
        )
        .await
    }

    async fn write_chunked_source_with_chunk_size(
        &self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
        total_len: u64,
        chunk_size: u64,
    ) -> Result<Metadata> {
        let session_response = self.create_upload_session().await?;
        let session_uri: http::Uri = session_response.upload_url.parse().map_err(|err| {
            Error::new(ErrorKind::Unexpected, "invalid OneDrive upload session URI").set_source(err)
        })?;

        let mut offset = 0u64;
        while offset < total_len {
            let end = (offset + chunk_size).min(total_len);
            let chunk_end = end - 1;
            let is_final = end == total_len;
            let chunk_range = (range.start + offset)..(range.start + end);

            if !is_final {
                let response = send_write_source(
                    self.ctx.http_transport(),
                    reader.clone(),
                    chunk_range,
                    session_uri.clone(),
                    |uri, _| async move {
                        self.core.onedrive_chunked_upload_request(
                            uri,
                            &self.op,
                            offset,
                            chunk_end,
                            total_len,
                            Buffer::new(),
                        )
                    },
                )
                .await?;

                match response.status() {
                    StatusCode::ACCEPTED => {
                        offset = end;
                    }
                    _ => {
                        return Err(parse_error(
                            ErrorContext::new(ServiceOperation("UploadFragment")),
                            response,
                        ));
                    }
                }
            } else {
                let committed = Arc::new(AtomicBool::new(false));
                let transport = HttpTransporter::new(PutTransport {
                    inner: self.ctx.http_transport().clone(),
                    committed: committed.clone(),
                });
                let result = send_write_source(
                    &transport,
                    reader.clone(),
                    chunk_range,
                    session_uri.clone(),
                    |uri, _| async move {
                        self.core.onedrive_chunked_upload_request(
                            uri,
                            &self.op,
                            offset,
                            chunk_end,
                            total_len,
                            Buffer::new(),
                        )
                    },
                )
                .await
                .and_then(|response| match response.status() {
                    StatusCode::CREATED | StatusCode::OK => Self::parse_item_metadata(response),
                    _ => Err(parse_error(
                        ErrorContext::new(ServiceOperation("UploadFragment")),
                        response,
                    )),
                });

                return if committed.load(Ordering::Relaxed) {
                    result.map_err(Error::set_persistent)
                } else {
                    result
                };
            }
        }

        unreachable!("write_chunked_source_with_chunk_size requires total_len > 0")
    }

    async fn create_upload_session(&self) -> Result<OneDriveUploadSessionCreationResponseBody> {
        let response = self
            .core
            .onedrive_create_upload_session(&self.ctx, &self.path, &self.op)
            .await?;
        match response.status() {
            StatusCode::OK => {
                let bs = response.into_body();
                let result: OneDriveUploadSessionCreationResponseBody =
                    serde_json::from_reader(bs.reader()).map_err(new_json_deserialize_error)?;
                Ok(result)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("CreateUploadSession"))
                    .with_caller_condition(self.op.is_conditional()),
                response,
            )),
        }
    }
}

// send_write_source collects the response body before returning the status.
// Remember a committed PUT so a failed body read cannot trigger another upload.
struct PutTransport {
    inner: HttpTransporter,
    committed: Arc<AtomicBool>,
}

impl HttpTransport for PutTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        self.inner.fetch(req).await
    }

    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        let resp = self.inner.fetch_stream(req).await?;
        if matches!(resp.status(), StatusCode::OK | StatusCode::CREATED) {
            self.committed.store(true, Ordering::Relaxed);
        }
        Ok(resp)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use http::header;
    use opendal_core::raw::oio::Write;

    use super::super::graph_model::{GENERAL_SELECT_PARAM, REPLACE_EXISTING_ITEM_WHEN_CONFLICT};
    use super::*;
    use crate::Onedrive;

    type Requests = Arc<Mutex<Vec<Request<Buffer>>>>;

    const SESSION_URL: &str = "https://upload.example.com/session/123";

    fn simple_target(path: &str) -> String {
        format!(
            "{}:/{path}:/content?@microsoft.graph.conflictBehavior={REPLACE_EXISTING_ITEM_WHEN_CONFLICT}&{GENERAL_SELECT_PARAM}",
            OneDriveCore::DRIVE_ROOT_URL
        )
    }

    fn session_target(path: &str) -> String {
        format!(
            "{}:/{path}:/createUploadSession",
            OneDriveCore::DRIVE_ROOT_URL
        )
    }

    fn item_json(name: &str, size: u64, etag: &str) -> String {
        format!(
            r#"{{"id":"item-1","name":"{name}","lastModifiedDateTime":"2026-01-01T00:00:00Z","eTag":"{etag}","size":{size},"parentReference":{{"path":"/drive/root:","driveId":"d","id":"p"}},"file":{{"mimeType":"application/octet-stream"}}}}"#
        )
    }

    fn json_response(status: StatusCode, body: String) -> Response<HttpBody> {
        Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "application/json")
            .body(HttpBody::from_buffer(Buffer::from(body)))
            .unwrap()
    }

    struct EmptyStream;

    impl HttpBodyStream for EmptyStream {
        fn poll_next(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<Buffer>>> {
            std::task::Poll::Ready(None)
        }
    }

    fn empty_response(status: StatusCode) -> Response<HttpBody> {
        Response::builder()
            .status(status)
            .body(HttpBody::empty())
            .unwrap()
    }

    enum ExpectedRequest {
        Fetch(Response<HttpBody>),
        Stream(Response<HttpBody>),
    }

    struct ScriptedTransport {
        responses: Mutex<VecDeque<ExpectedRequest>>,
        requests: Requests,
    }

    impl HttpTransport for ScriptedTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let next = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected fetch request");
            let ExpectedRequest::Fetch(resp) = next else {
                panic!(
                    "expected fetch_stream but got fetch: {} {}",
                    req.method(),
                    req.uri()
                );
            };
            self.requests.lock().unwrap().push(req);
            Ok(resp)
        }

        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let (parts, mut body) = req.into_parts();
            let payload = body.to_buffer().await?;
            let next = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected fetch_stream request");
            let ExpectedRequest::Stream(resp) = next else {
                panic!(
                    "expected fetch but got fetch_stream: {} {}",
                    parts.method, parts.uri
                );
            };
            self.requests
                .lock()
                .unwrap()
                .push(Request::from_parts(parts, payload));
            Ok(resp)
        }
    }

    fn destination(
        responses: impl IntoIterator<Item = ExpectedRequest>,
    ) -> Result<(Operator, Requests)> {
        let requests = Requests::default();
        let transport = ScriptedTransport {
            responses: Mutex::new(responses.into_iter().collect()),
            requests: requests.clone(),
        };
        let op = Operator::new(Onedrive::default().access_token("token"))?.with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
        );
        Ok((op, requests))
    }

    async fn raw_source(data: &'static str) -> Result<Arc<dyn oio::ReadDyn>> {
        let op = Operator::new(services::Memory::default())?;
        op.write("input", data).await?;
        Ok(op
            .service()
            .read(op.context(), "input", OpRead::new())?
            .into())
    }

    async fn source(data: impl Into<Buffer>) -> Result<Reader> {
        let op = Operator::new(services::Memory::default())?;
        op.write("input", data.into()).await?;
        op.reader("input").await
    }

    fn assert_simple_put(
        req: &Request<Buffer>,
        uri: &str,
        credentials: bool,
        if_match: Option<&str>,
        payload: &[u8],
    ) {
        assert_eq!(req.method(), "PUT");
        assert_eq!(req.uri(), uri);
        assert_eq!(req.extensions().get::<Operation>(), Some(&Operation::Write));
        assert_eq!(
            req.extensions().get::<ServiceOperation>(),
            Some(&ServiceOperation("UploadContent"))
        );
        let headers = req.headers();
        assert_eq!(headers[header::CONTENT_LENGTH], payload.len().to_string());
        assert_eq!(headers[header::CONTENT_TYPE], "text/plain");
        assert_eq!(
            headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok()),
            if_match
        );
        if credentials {
            assert_eq!(headers[header::AUTHORIZATION], "Bearer token");
        } else {
            assert!(!headers.contains_key(header::AUTHORIZATION));
        }
        assert_eq!(req.body().to_vec(), payload);
    }

    #[tokio::test]
    async fn streams_exact_and_empty_ranges_in_one_simple_put_each() -> Result<()> {
        let (op, requests) = destination([
            ExpectedRequest::Stream(json_response(
                StatusCode::CREATED,
                item_json("my file.txt", 7, "etag-1"),
            )),
            ExpectedRequest::Stream(json_response(
                StatusCode::OK,
                item_json("my file.txt", 0, "etag-2"),
            )),
        ])?;
        let reader = source("0123456789").await?;

        let meta = op
            .write_with("my file.txt", (reader.clone(), 2..9))
            .if_match("etag-prev")
            .chunk(2)
            .concurrent(3)
            .await?;
        assert_eq!(meta.content_length(), 7);
        assert_eq!(meta.etag(), Some("etag-1"));

        let empty = op.write("my file.txt", (reader, 0..0)).await?;
        assert_eq!(empty.content_length(), 0);
        assert_eq!(empty.etag(), Some("etag-2"));

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let target = simple_target("my%20file.txt");
        assert_simple_put(&requests[0], &target, true, Some("etag-prev"), b"2345678");
        assert_simple_put(&requests[1], &target, true, None, b"");
        Ok(())
    }

    #[tokio::test]
    async fn simple_redirects_replay_range_and_strip_cross_origin_auth() -> Result<()> {
        let target = simple_target("file.txt");
        for (status, location, credentials) in [
            (
                StatusCode::TEMPORARY_REDIRECT,
                "https://other.example.com/upload",
                false,
            ),
            (
                StatusCode::PERMANENT_REDIRECT,
                "https://graph.microsoft.com/v1.0/me/drive/root:/redirected:/content",
                true,
            ),
        ] {
            let mut redirect = empty_response(status);
            redirect
                .headers_mut()
                .insert(header::LOCATION, location.parse().unwrap());
            let (op, requests) = destination([
                ExpectedRequest::Stream(redirect),
                ExpectedRequest::Stream(json_response(
                    StatusCode::CREATED,
                    item_json("file.txt", 7, "etag-1"),
                )),
            ])?;
            op.write_with("file.txt", (source("0123456789").await?, 2..9))
                .if_match("etag-0")
                .await?;
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_simple_put(&requests[0], &target, true, Some("etag-0"), b"2345678");
            assert_simple_put(
                &requests[1],
                location,
                credentials,
                Some("etag-0"),
                b"2345678",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn simple_temporary_error_is_retryable_and_412_is_condition_not_match() -> Result<()> {
        let requests = Requests::default();
        let transport = ScriptedTransport {
            responses: Mutex::new(
                [
                    ExpectedRequest::Stream(empty_response(StatusCode::SERVICE_UNAVAILABLE)),
                    ExpectedRequest::Stream(json_response(
                        StatusCode::CREATED,
                        item_json("file.txt", 7, "etag-1"),
                    )),
                ]
                .into_iter()
                .collect(),
            ),
            requests: requests.clone(),
        };
        let op = Operator::new(Onedrive::default().access_token("token"))?.with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
        );
        let reader = raw_source("0123456789").await?;
        let mut writer = op
            .service()
            .write(op.context(), "file.txt", OpWrite::new())?;
        writer.write_source(reader, 2..9).await?;

        let err = writer.close().await.unwrap_err();
        assert!(err.is_temporary());

        let meta = writer.close().await?;
        assert_eq!(meta.content_length(), 7);
        assert_eq!(meta.etag(), Some("etag-1"));

        {
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            let target = simple_target("file.txt");
            assert_simple_put(&recorded[0], &target, true, None, b"2345678");
            assert_simple_put(&recorded[1], &target, true, None, b"2345678");
        }

        let (op_cond, _) = destination([ExpectedRequest::Stream(empty_response(
            StatusCode::PRECONDITION_FAILED,
        ))])?;
        let err = op_cond
            .write_with("file.txt", (source("0123456789").await?, 2..9))
            .if_match("stale")
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(!err.is_temporary());
        Ok(())
    }

    #[tokio::test]
    async fn successful_simple_put_is_persistent_on_response_errors() -> Result<()> {
        let mut truncated = empty_response(StatusCode::CREATED);
        *truncated.body_mut() = HttpBody::new(EmptyStream, Some(10));
        let bad_json = json_response(StatusCode::OK, "not-json".to_string());

        for resp in [truncated, bad_json] {
            let (op, requests) = destination([ExpectedRequest::Stream(resp)])?;
            let err = op
                .write("file.txt", (source("0123456789").await?, 2..9))
                .await
                .unwrap_err();
            assert!(err.is_persistent());
            assert_eq!(requests.lock().unwrap().len(), 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn short_and_out_of_bounds_reads_preserve_source_errors() -> Result<()> {
        let (op, requests) = destination([])?;
        for (range, kind) in [
            (2..12, ErrorKind::Unexpected),
            (10..12, ErrorKind::RangeNotSatisfied),
        ] {
            let err = op
                .write("file.txt", (source("0123456789").await?, range))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), kind);
            assert!(err.is_permanent());
        }
        assert!(requests.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn transport_without_fetch_stream_returns_unsupported() -> Result<()> {
        struct FetchOnly;
        impl HttpTransport for FetchOnly {
            async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
                panic!("reader input must not fall back to buffered fetch")
            }
        }

        let op = Operator::new(Onedrive::default().access_token("token"))?.with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(FetchOnly)),
        );
        let err = op
            .write("file.txt", (source("0123456789").await?, 0..4))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        Ok(())
    }

    #[tokio::test]
    async fn streams_chunked_fragments_and_handles_201_and_200_completion() -> Result<()> {
        for final_status in [StatusCode::CREATED, StatusCode::OK] {
            let requests = Requests::default();
            let transport = ScriptedTransport {
                responses: Mutex::new(
                    [
                        ExpectedRequest::Fetch(json_response(
                            StatusCode::OK,
                            format!(
                                r#"{{"uploadUrl":"{SESSION_URL}","expirationDateTime":"2026-01-01T01:00:00Z"}}"#
                            ),
                        )),
                        ExpectedRequest::Stream(empty_response(StatusCode::ACCEPTED)),
                        ExpectedRequest::Stream(empty_response(StatusCode::ACCEPTED)),
                        ExpectedRequest::Stream(json_response(
                            final_status,
                            item_json("large.bin", 10, "etag-large"),
                        )),
                    ]
                    .into_iter()
                    .collect(),
                ),
                requests: requests.clone(),
            };
            let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
            let op = Operator::new(Onedrive::default().access_token("token"))?;
            let mut opts = options::WriteOptions::default();
            opts.if_match = Some("etag-old".to_string());
            opts.content_type = Some("application/octet-stream".to_string());
            let (args, _) = OpWrite::from_options(&op.info().capability(), opts)?;

            let mut session = super::super::core::OneDriveSession::new();
            session.access_token = "token".to_string();
            session.refresh_at = Timestamp::MAX;
            let core = Arc::new(OneDriveCore {
                info: ServiceInfo::new("onedrive", "/", ""),
                capability: op.info().capability(),
                root: "/".to_string(),
                session: asyncband::mutex::Mutex::new(session),
            });

            let writer = OneDriveWriter::new(core, ctx, args, "large.bin".to_string());
            let meta = writer
                .write_chunked_source_with_chunk_size(
                    raw_source("x0123456789y").await?,
                    1..11,
                    10,
                    4,
                )
                .await?;
            assert_eq!(meta.content_length(), 10);
            assert_eq!(meta.etag(), Some("etag-large"));

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 4);
            assert_eq!(recorded[0].method(), "POST");
            assert_eq!(recorded[0].uri(), session_target("large.bin").as_str());
            assert_eq!(recorded[0].headers()[header::AUTHORIZATION], "Bearer token");
            assert_eq!(recorded[0].headers()[header::IF_MATCH], "etag-old");

            for (idx, (expected_range, expected_payload)) in [
                ("bytes 0-3/10", b"0123".as_slice()),
                ("bytes 4-7/10", b"4567".as_slice()),
                ("bytes 8-9/10", b"89".as_slice()),
            ]
            .into_iter()
            .enumerate()
            {
                let req = &recorded[idx + 1];
                assert_eq!(req.method(), "PUT");
                assert_eq!(req.uri(), SESSION_URL);
                assert!(!req.headers().contains_key(header::AUTHORIZATION));
                assert_eq!(req.headers()[header::CONTENT_RANGE], expected_range);
                assert_eq!(
                    req.headers()[header::CONTENT_LENGTH],
                    expected_payload.len().to_string()
                );
                assert_eq!(
                    req.headers()[header::CONTENT_TYPE],
                    "application/octet-stream"
                );
                assert_eq!(req.body().to_vec(), expected_payload);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn chunked_replays_redirected_fragment_and_guards_committed_final_chunk() -> Result<()> {
        let mut redirect = empty_response(StatusCode::TEMPORARY_REDIRECT);
        redirect.headers_mut().insert(
            header::LOCATION,
            "https://upload-edge.example.com/session/123"
                .parse()
                .unwrap(),
        );
        let mut truncated_final = empty_response(StatusCode::CREATED);
        *truncated_final.body_mut() = HttpBody::new(EmptyStream, Some(8));

        let requests = Requests::default();
        let transport = ScriptedTransport {
            responses: Mutex::new(
                [
                    ExpectedRequest::Fetch(json_response(
                        StatusCode::OK,
                        format!(
                            r#"{{"uploadUrl":"{SESSION_URL}","expirationDateTime":"2026-01-01T01:00:00Z"}}"#
                        ),
                    )),
                    ExpectedRequest::Stream(redirect),
                    ExpectedRequest::Stream(empty_response(StatusCode::ACCEPTED)),
                    ExpectedRequest::Stream(truncated_final),
                ]
                .into_iter()
                .collect(),
            ),
            requests: requests.clone(),
        };
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
        let op = Operator::new(Onedrive::default().access_token("token"))?;
        let mut session = super::super::core::OneDriveSession::new();
        session.access_token = "token".to_string();
        session.refresh_at = Timestamp::MAX;
        let core = Arc::new(OneDriveCore {
            info: ServiceInfo::new("onedrive", "/", ""),
            capability: op.info().capability(),
            root: "/".to_string(),
            session: asyncband::mutex::Mutex::new(session),
        });
        let writer = OneDriveWriter::new(core, ctx, OpWrite::new(), "large.bin".to_string());

        let err = writer
            .write_chunked_source_with_chunk_size(raw_source("01234567").await?, 0..8, 8, 4)
            .await
            .unwrap_err();
        assert!(err.is_persistent());

        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 4);
        assert_eq!(recorded[1].uri(), SESSION_URL);
        assert_eq!(recorded[1].body().to_vec(), b"0123");
        assert_eq!(
            recorded[2].uri(),
            "https://upload-edge.example.com/session/123"
        );
        assert_eq!(recorded[2].body().to_vec(), b"0123");
        assert_eq!(recorded[3].uri(), SESSION_URL);
        assert_eq!(recorded[3].body().to_vec(), b"4567");
        Ok(())
    }

    #[tokio::test]
    async fn chunked_mid_upload_503_stays_temporary() -> Result<()> {
        let requests = Requests::default();
        let transport = ScriptedTransport {
            responses: Mutex::new(
                [
                    ExpectedRequest::Fetch(json_response(
                        StatusCode::OK,
                        format!(
                            r#"{{"uploadUrl":"{SESSION_URL}","expirationDateTime":"2026-01-01T01:00:00Z"}}"#
                        ),
                    )),
                    ExpectedRequest::Stream(empty_response(StatusCode::SERVICE_UNAVAILABLE)),
                ]
                .into_iter()
                .collect(),
            ),
            requests,
        };
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
        let op = Operator::new(Onedrive::default().access_token("token"))?;
        let mut session = super::super::core::OneDriveSession::new();
        session.access_token = "token".to_string();
        session.refresh_at = Timestamp::MAX;
        let core = Arc::new(OneDriveCore {
            info: ServiceInfo::new("onedrive", "/", ""),
            capability: op.info().capability(),
            root: "/".to_string(),
            session: asyncband::mutex::Mutex::new(session),
        });
        let writer = OneDriveWriter::new(core, ctx, OpWrite::new(), "large.bin".to_string());

        let err = writer
            .write_chunked_source_with_chunk_size(raw_source("01234567").await?, 0..8, 8, 4)
            .await
            .unwrap_err();
        assert!(err.is_temporary());
        Ok(())
    }

    #[tokio::test]
    async fn write_above_simple_threshold_streams_via_upload_session() -> Result<()> {
        let total_len = OneDriveWriter::MAX_SIMPLE_SIZE + 1;
        let first_len = OneDriveWriter::CHUNK_SIZE_FACTOR;
        let second_len = total_len - first_len;
        let payload = vec![b'a'; total_len];

        let (op, requests) = destination([
            ExpectedRequest::Fetch(json_response(
                StatusCode::OK,
                format!(
                    r#"{{"uploadUrl":"{SESSION_URL}","expirationDateTime":"2026-01-01T01:00:00Z"}}"#
                ),
            )),
            ExpectedRequest::Stream(empty_response(StatusCode::ACCEPTED)),
            ExpectedRequest::Stream(json_response(
                StatusCode::CREATED,
                item_json("big.bin", total_len as u64, "etag-big"),
            )),
        ])?;

        let meta = op
            .write("big.bin", (source(payload).await?, 0..total_len as u64))
            .await?;
        assert_eq!(meta.content_length(), total_len as u64);
        assert_eq!(meta.etag(), Some("etag-big"));

        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert_eq!(recorded[0].method(), "POST");
        assert_eq!(recorded[0].uri(), session_target("big.bin").as_str());
        assert_eq!(
            recorded[1].headers()[header::CONTENT_RANGE],
            format!("bytes 0-{}/{total_len}", first_len - 1)
        );
        assert_eq!(recorded[1].body().len(), first_len);
        assert_eq!(
            recorded[2].headers()[header::CONTENT_RANGE],
            format!("bytes {first_len}-{}/{total_len}", total_len - 1)
        );
        assert_eq!(recorded[2].body().len(), second_len);
        Ok(())
    }
}
