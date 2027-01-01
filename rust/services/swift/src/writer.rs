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

use http::{Request, Response, StatusCode};

use super::core::SloManifestEntry;
use super::core::parse_error;
use super::core::{ErrorContext, SwiftCore};
use opendal_core::raw::*;
use opendal_core::*;

pub struct SwiftWriter {
    core: Arc<SwiftCore>,
    ctx: OperationContext,
    op: OpWrite,
    path: String,
    manifest_may_exist: AtomicBool,
}

impl SwiftWriter {
    pub fn new(core: Arc<SwiftCore>, ctx: OperationContext, op: OpWrite, path: String) -> Self {
        SwiftWriter {
            core,
            ctx,
            op,
            path,
            manifest_may_exist: AtomicBool::new(false),
        }
    }

    fn parse_metadata(headers: &http::HeaderMap) -> Result<Metadata> {
        let mut metadata = MetadataBuilder::unknown();

        if let Some(etag) = parse_etag(headers)? {
            metadata.etag(etag);
        }

        if let Some(last_modified) = parse_last_modified(headers)? {
            metadata.last_modified(last_modified);
        }

        Ok(metadata.build())
    }

    fn finish_put(resp: Response<Buffer>) -> Result<Metadata> {
        match resp.status() {
            StatusCode::CREATED | StatusCode::OK => Self::parse_metadata(resp.headers()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("CreateObject")),
                resp,
            )),
        }
    }

    fn finish_part(
        resp: Response<Buffer>,
        part_number: usize,
        size: u64,
    ) -> Result<oio::MultipartPart> {
        match resp.status() {
            StatusCode::CREATED | StatusCode::OK => {
                let etag = parse_etag(resp.headers())?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::Unexpected,
                            "ETag not present in segment upload response",
                        )
                    })?
                    .to_string();

                Ok(oio::MultipartPart {
                    part_number,
                    etag,
                    checksum: None,
                    size: Some(size),
                })
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("UploadSegment")),
                resp,
            )),
        }
    }
}

impl oio::MultipartWrite for SwiftWriter {
    fn source_size(&self) -> Option<u64> {
        self.op.source().map(|(size, _)| size)
    }

    async fn write_once(&self, _size: u64, bs: Buffer) -> Result<Metadata> {
        let (target, req) = self
            .core
            .swift_create_object_request(&self.ctx, &self.path, bs.len() as u64, &self.op, bs)
            .await?;
        let req = target.sign(req).await?;
        Self::finish_put(self.ctx.http_transport().send(req).await?)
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
        let (target, req) = self
            .core
            .swift_create_object_request(&self.ctx, &self.path, size, &self.op, Buffer::new())
            .await?;
        let committed = Arc::new(AtomicBool::new(false));
        let transport = HttpTransporter::new(PutTransport {
            inner: self.ctx.http_transport().clone(),
            committed: committed.clone(),
        });
        let result = target
            .send_source(&transport, req, reader, range)
            .await
            .and_then(Self::finish_put);
        if committed.load(Ordering::Relaxed) {
            result.map_err(Error::set_persistent)
        } else {
            result
        }
    }

    async fn initiate_part(&self) -> Result<String> {
        // Swift SLO doesn't need a server-side initiate call.
        // Generate a local UUID as the upload ID to namespace the segments.
        Ok(uuid::Uuid::new_v4().to_string())
    }

    async fn write_part(
        &self,
        upload_id: &str,
        part_number: usize,
        size: u64,
        body: Buffer,
    ) -> Result<oio::MultipartPart> {
        let (target, req) = self
            .core
            .swift_put_segment_request(&self.ctx, &self.path, upload_id, part_number, size, body)
            .await?;
        let req = target.sign(req).await?;
        let resp = self.ctx.http_transport().send(req).await?;
        Self::finish_part(resp, part_number, size)
    }

    async fn write_part_source(
        &self,
        upload_id: &str,
        part_number: usize,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<oio::MultipartPart> {
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;
        let (target, req) = self
            .core
            .swift_put_segment_request(
                &self.ctx,
                &self.path,
                upload_id,
                part_number,
                size,
                Buffer::new(),
            )
            .await?;
        let resp = target
            .send_source(self.ctx.http_transport(), req, reader, range)
            .await?;
        Self::finish_part(resp, part_number, size)
    }

    async fn complete_part(
        &self,
        upload_id: &str,
        parts: &[oio::MultipartPart],
    ) -> Result<Metadata> {
        let manifest: Vec<SloManifestEntry> = parts
            .iter()
            .map(|part| {
                let segment = self
                    .core
                    .slo_segment_path(&self.path, upload_id, part.part_number);
                SloManifestEntry {
                    path: format!("{}/{}", self.core.container, segment),
                    etag: part.etag.trim_matches('"').to_string(),
                    size_bytes: part.size.unwrap_or(0),
                }
            })
            .collect();

        let req = self
            .core
            .swift_put_slo_manifest_request(&self.ctx, &self.path, &manifest, &self.op)
            .await?;
        // Cancellation or a lost reply can leave a live manifest. A rejection
        // only rules out this attempt, never an earlier one.
        let may_already_exist = self.manifest_may_exist.swap(true, Ordering::Relaxed);
        let (parts, mut body) = self.ctx.http_transport().fetch(req).await?.into_parts();
        let status = parts.status;
        // Swift can report a timeout (408) or client disconnect (499) after commit.
        if !may_already_exist && status.is_client_error() && !matches!(status.as_u16(), 408 | 499) {
            self.manifest_may_exist.store(false, Ordering::Relaxed);
        }

        body.to_buffer()
            .await
            .and_then(|body| match status {
                StatusCode::CREATED | StatusCode::OK => Self::parse_metadata(&parts.headers),
                _ => Err(parse_error(
                    ErrorContext::new(ServiceOperation("UploadManifest")),
                    Response::from_parts(parts, body),
                )),
            })
            .map_err(|err| err.with_persistent(status.is_success()))
    }

    async fn abort_part(&self, upload_id: &str) -> Result<()> {
        if self.manifest_may_exist.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.core
            .swift_delete_slo(&self.ctx, &self.path, upload_id)
            .await
    }
}

// Record success before the transport collects the response body. A failed
// body read must not replay a streamed object PUT over a newer object.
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
        if resp.status().is_success() {
            self.committed.store(true, Ordering::Relaxed);
        }
        Ok(resp)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use http::HeaderMap;
    use http::Response;
    use http::header;

    use super::*;
    use crate::core::TempUrlHashAlgorithm;
    use opendal_core::raw::oio::MultipartWrite;
    use opendal_core::raw::oio::Write;

    #[derive(Default)]
    struct RecordingTransport {
        requests: Mutex<Vec<(String, HeaderMap)>>,
    }

    impl HttpTransport for RecordingTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<Response<HttpBody>> {
            self.requests
                .lock()
                .unwrap()
                .push((req.uri().to_string(), req.headers().clone()));
            if req.extensions().get::<ServiceOperation>()
                == Some(&ServiceOperation("UploadManifest"))
            {
                tokio::task::yield_now().await;
            }
            Response::builder()
                .status(StatusCode::CREATED)
                .header(header::ETAG, "\"manifest-etag\"")
                .body(HttpBody::empty())
                .map_err(new_request_build_error)
        }
    }

    struct ArcTransport(Arc<RecordingTransport>);

    impl HttpTransport for ArcTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<Response<HttpBody>> {
            self.0.fetch(req).await
        }

        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let (parts, mut body) = req.into_parts();
            self.fetch(Request::from_parts(parts, body.to_buffer().await?))
                .await
        }
    }

    fn build_writer(op: OpWrite) -> (SwiftWriter, Arc<RecordingTransport>) {
        let core = Arc::new(SwiftCore {
            info: ServiceInfo::new(crate::SWIFT_SCHEME, "/", "container"),
            capability: Capability::new()
                .with_write(true)
                .with_write_can_multi(true)
                .with_write_with_user_metadata(true),
            root: "/".to_string(),
            endpoint: Some("http://127.0.0.1:8080/v1/AUTH_test".to_string()),
            container: "container".to_string(),
            credential_provider: Some(Arc::new(
                reqsign_openstack_keystone::StaticCredentialProvider::new("test-token"),
            )),
            signers: HttpTransportCache::new(),
            temp_url_key: String::new(),
            temp_url_hash_algorithm: TempUrlHashAlgorithm::Sha256,
        });
        let transport = Arc::new(RecordingTransport::default());
        let ctx = OperationContext::default()
            .with_http_transport(HttpTransporter::new(ArcTransport(transport.clone())));
        let writer = SwiftWriter::new(core, ctx, op, "report.csv".to_string());
        (writer, transport)
    }

    #[tokio::test]
    async fn overlong_source_fails_before_completing_put() {
        struct Overlong;
        impl oio::StreamRead for Overlong {
            async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                Ok((RpRead::default(), Box::new(Buffer::from("abcd"))))
            }
        }

        let (writer, transport) = build_writer(OpWrite::default());
        let reader = Arc::new(oio::StreamReader::new(Overlong));
        let err = writer.write_once_source(reader, 2..5).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        assert!(transport.requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_manifest_put_keeps_uploaded_segments() -> Result<()> {
        let (writer, transport) = build_writer(OpWrite::default());
        let mut writer = oio::MultipartWriter::new(writer.ctx.executor().clone(), writer, 1);
        writer.write(Buffer::from("first")).await?;
        writer.write(Buffer::from("second")).await?;

        // Drop close while the transport has the PUT but has not returned its status.
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::pin::pin!(writer.close()).poll(&mut cx).is_pending());
        writer.abort().await?;

        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests[2].0.ends_with("?multipart-manifest=put"));
        Ok(())
    }

    #[tokio::test]
    async fn complete_part_forwards_object_metadata_headers_without_overwriting_content_type() {
        let cap = Capability::new()
            .with_write(true)
            .with_write_can_multi(true)
            .with_write_with_user_metadata(true);
        let (op, _) = OpWrite::from_options(&cap, {
            let mut options = options::WriteOptions::default();
            options.content_type = Some("text/csv".to_string());
            options.content_disposition = Some("attachment; filename=\"report.csv\"".to_string());
            options.content_encoding = Some("gzip".to_string());
            options.cache_control = Some("max-age=60".to_string());
            options.user_metadata = Some(HashMap::from([(
                "author".to_string(),
                "opendal".to_string(),
            )]));
            options
        })
        .unwrap();
        let (writer, transport) = build_writer(op);

        writer
            .complete_part(
                "upload-1",
                &[oio::MultipartPart {
                    part_number: 1,
                    etag: "\"abc123\"".to_string(),
                    checksum: None,
                    size: Some(12),
                }],
            )
            .await
            .unwrap();

        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0]
                .0
                .ends_with("/container/report.csv?multipart-manifest=put")
        );

        let headers = &requests[0].1;
        assert_eq!(
            headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/csv")
        );
        assert_eq!(
            headers
                .get(header::CONTENT_DISPOSITION)
                .and_then(|v| v.to_str().ok()),
            Some("attachment; filename=\"report.csv\"")
        );
        assert_eq!(
            headers
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        assert_eq!(
            headers
                .get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("max-age=60")
        );
        assert_eq!(
            headers
                .get("x-object-meta-author")
                .and_then(|v| v.to_str().ok()),
            Some("opendal")
        );
    }

    #[tokio::test]
    async fn complete_part_omits_content_type_when_unset() {
        let (writer, transport) = build_writer(OpWrite::default());

        writer
            .complete_part(
                "upload-2",
                &[oio::MultipartPart {
                    part_number: 1,
                    etag: "\"abc123\"".to_string(),
                    checksum: None,
                    size: Some(12),
                }],
            )
            .await
            .unwrap();

        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(!requests[0].1.contains_key(header::CONTENT_TYPE));
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod source_tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::time::Duration;

    use http::header;
    use opendal_executor_tokio::TokioExecutor;
    use opendal_layer_retry::RetryLayer;

    use super::*;
    use crate::Swift;

    const OBJECT: &str = "https://swift.example.com/v1/AUTH_test/container/docs/my%20file";
    const CHUNK: usize = 5 * 1024 * 1024;
    type Requests = Arc<Mutex<Vec<Request<Buffer>>>>;

    struct ScriptedTransport {
        responses: Mutex<VecDeque<Result<Response<HttpBody>>>>,
        requests: Requests,
    }

    impl ScriptedTransport {
        fn record(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            if req.method() == "PUT" {
                assert_eq!(req.extensions().get::<Operation>(), Some(&Operation::Write));
                assert_eq!(
                    req.headers()[header::CONTENT_LENGTH],
                    req.body().len().to_string()
                );
            }
            self.requests.lock().unwrap().push(req);
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected Swift request")
        }
    }

    impl HttpTransport for ScriptedTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            match req.extensions().get::<ServiceOperation>() {
                Some(ServiceOperation("UploadManifest")) => assert_eq!(req.method(), "PUT"),
                Some(ServiceOperation("ListObjects")) => {
                    assert_eq!(req.method(), "GET");
                    let prefix = req
                        .uri()
                        .query()
                        .unwrap()
                        .strip_prefix("prefix=")
                        .unwrap()
                        .strip_suffix("&format=json")
                        .unwrap();
                    let mut requests = self.requests.lock().unwrap();
                    let listing: Vec<_> = requests
                        .iter()
                        .filter_map(|upload| {
                            let name = upload
                                .uri()
                                .path()
                                .strip_prefix("/v1/AUTH_test/container/")?;
                            name.starts_with(prefix).then(|| {
                                serde_json::json!({
                                    "name": name,
                                    "bytes": upload.body().len(),
                                    "hash": "segment",
                                    "last_modified": "2026-01-01T00:00:00.000000"
                                })
                            })
                        })
                        .collect();
                    requests.push(req);
                    return Ok(Response::new(HttpBody::from_buffer(Buffer::from(
                        serde_json::to_vec(&listing).unwrap(),
                    ))));
                }
                Some(ServiceOperation("DeleteObject")) => assert_eq!(req.method(), "DELETE"),
                _ => panic!("object and segment uploads must use fetch_stream"),
            }
            self.record(req)
        }

        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            assert_eq!(req.method(), "PUT");
            assert!(matches!(
                req.extensions().get::<ServiceOperation>(),
                Some(ServiceOperation("CreateObject" | "UploadSegment"))
            ));
            let (parts, mut body) = req.into_parts();
            let payload = body.to_buffer().await?;
            assert_eq!(body.size(), Some(payload.len() as u64));
            self.record(Request::from_parts(parts, payload))
        }
    }

    fn destination(
        responses: impl IntoIterator<Item = Result<Response<HttpBody>>>,
    ) -> Result<(Operator, Requests)> {
        let requests = Requests::default();
        let transport = ScriptedTransport {
            responses: Mutex::new(responses.into_iter().collect()),
            requests: requests.clone(),
        };
        let op = Operator::new(
            Swift::default()
                .endpoint("https://swift.example.com/v1/AUTH_test")
                .container("container")
                .root("/docs/")
                .token("test-token"),
        )?
        .with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(transport))
                .with_executor(Executor::with(TokioExecutor::default())),
        )
        .layer(
            RetryLayer::new()
                .with_min_delay(Duration::from_millis(1))
                .with_max_times(1),
        );
        Ok((op, requests))
    }

    async fn source(data: impl Into<Buffer>) -> Result<Reader> {
        let op = Operator::new(services::Memory::default())?;
        op.write("input", data.into()).await?;
        op.reader("input").await
    }

    fn response(status: StatusCode, etag: Option<&str>) -> Response<HttpBody> {
        let mut resp = Response::builder().status(status);
        if let Some(etag) = etag {
            resp = resp.header(header::ETAG, etag);
        }
        resp.body(HttpBody::empty()).unwrap()
    }

    #[tokio::test]
    async fn object_replays_exact_range_on_retry_and_redirects() -> Result<()> {
        let mut same = response(StatusCode::TEMPORARY_REDIRECT, None);
        same.headers_mut()
            .insert(header::LOCATION, "/upload".parse().unwrap());
        let mut other = response(StatusCode::PERMANENT_REDIRECT, None);
        let location = "https://other.example.com/target";
        other
            .headers_mut()
            .insert(header::LOCATION, location.parse().unwrap());
        let (op, requests) = destination([
            Ok(response(StatusCode::SERVICE_UNAVAILABLE, None)),
            Ok(same),
            Ok(other),
            Ok(response(StatusCode::CREATED, Some("\"object\""))),
        ])?;
        let meta = op
            .write_with("my file", (source("0123456789").await?, 2..9))
            .content_type("text/plain")
            .content_disposition("inline")
            .content_encoding("gzip")
            .cache_control("max-age=60")
            .user_metadata([("author".into(), "opendal".into())])
            .await?;
        assert_eq!(meta.content_length(), 7);
        assert_eq!(meta.etag(), Some("\"object\""));

        let requests = requests.lock().unwrap();
        let targets = [OBJECT, OBJECT, "https://swift.example.com/upload", location];
        assert_eq!(requests.len(), targets.len());
        for (req, target) in requests.iter().zip(targets) {
            assert_eq!(req.uri(), target);
            assert_eq!(
                req.extensions().get::<ServiceOperation>(),
                Some(&ServiceOperation("CreateObject"))
            );
            assert_eq!(req.body().to_bytes().as_ref(), b"2345678");
            let headers = req.headers();
            assert_eq!(headers[header::CONTENT_TYPE], "text/plain");
            assert_eq!(headers[header::CONTENT_DISPOSITION], "inline");
            assert_eq!(headers[header::CONTENT_ENCODING], "gzip");
            assert_eq!(headers[header::CACHE_CONTROL], "max-age=60");
            assert_eq!(headers["x-object-meta-author"], "opendal");
            if target == location {
                assert!(!headers.contains_key("x-auth-token"));
            } else {
                assert_eq!(headers["x-auth-token"], "test-token");
                assert!(headers["x-auth-token"].is_sensitive());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn successful_object_put_is_not_retried_on_truncated_response() -> Result<()> {
        let mut resp = response(StatusCode::CREATED, Some("object"));
        *resp.body_mut() =
            HttpBody::from_buffer(Buffer::from("x")).map_inner(|_| HttpBody::empty().into_stream());
        let (op, requests) = destination([Ok(resp)])?;
        let err = op
            .write("my file", (source("012345").await?, 1..4))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_persistent());
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].uri(), OBJECT);
        assert_eq!(requests[0].body().to_bytes().as_ref(), b"123");
        Ok(())
    }

    #[tokio::test]
    async fn segment_retry_preserves_range_and_manifest_receipts() -> Result<()> {
        let mut data = vec![b'a'; CHUNK + 1];
        data[0] = b'_';
        data.extend_from_slice(b"xyz_");
        let (op, requests) = destination([
            Ok(response(StatusCode::CREATED, Some("\"first\""))),
            Ok(response(StatusCode::SERVICE_UNAVAILABLE, None)),
            Ok(response(StatusCode::OK, Some("second"))),
            Ok(response(StatusCode::CREATED, Some("\"manifest\""))),
        ])?;
        let meta = op
            .write_with("report", (source(data).await?, 1..CHUNK as u64 + 4))
            .chunk(CHUNK)
            .content_type("text/plain")
            .user_metadata([("author".into(), "opendal".into())])
            .await?;
        assert_eq!(meta.content_length(), CHUNK as u64 + 3);
        assert_eq!(meta.etag(), Some("\"manifest\""));

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        let prefix = "https://swift.example.com/v1/AUTH_test/";
        let upload_id = requests[0]
            .uri()
            .path()
            .strip_prefix("/v1/AUTH_test/container/.segments/docs/report")
            .unwrap()
            .strip_suffix("/00000000")
            .unwrap();
        let upload_id = uuid::Uuid::parse_str(upload_id).unwrap();
        let segments = format!("container/.segments/docs/report{upload_id}");
        for (req, number) in requests[..3].iter().zip([0, 1, 1]) {
            assert_eq!(
                req.uri(),
                format!("{prefix}{segments}/{number:08}").as_str()
            );
            assert_eq!(
                req.extensions().get::<ServiceOperation>(),
                Some(&ServiceOperation("UploadSegment"))
            );
            assert_eq!(req.headers()["x-auth-token"], "test-token");
            assert!(!req.headers().contains_key(header::CONTENT_TYPE));
            assert!(!req.headers().contains_key("x-object-meta-author"));
        }
        assert_eq!(requests[0].body().len(), CHUNK);
        assert!(requests[0].body().to_bytes().iter().all(|&b| b == b'a'));
        assert_eq!(requests[1].body().to_bytes().as_ref(), b"xyz");
        assert_eq!(requests[2].body().to_bytes().as_ref(), b"xyz");

        let manifest = &requests[3];
        assert_eq!(
            manifest.uri(),
            "https://swift.example.com/v1/AUTH_test/container/docs/report?multipart-manifest=put"
        );
        assert_eq!(manifest.headers()["x-auth-token"], "test-token");
        assert_eq!(manifest.headers()[header::CONTENT_TYPE], "text/plain");
        assert_eq!(manifest.headers()["x-object-meta-author"], "opendal");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&manifest.body().to_bytes()).unwrap(),
            serde_json::json!([
                {"path": format!("{segments}/00000000"), "etag": "first", "size_bytes": CHUNK},
                {"path": format!("{segments}/00000001"), "etag": "second", "size_bytes": 3}
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn successful_manifest_put_is_not_retried_on_truncated_response() -> Result<()> {
        let mut manifest = response(StatusCode::CREATED, Some("manifest"));
        *manifest.body_mut() =
            HttpBody::from_buffer(Buffer::from("x")).map_inner(|_| HttpBody::empty().into_stream());
        let (op, requests) = destination([
            Ok(response(StatusCode::CREATED, Some("first"))),
            Ok(response(StatusCode::CREATED, Some("second"))),
            Ok(manifest),
        ])?;
        let reader = source(vec![b'a'; CHUNK + 1]).await?;
        let err = op
            .write("report", (reader, 0..CHUNK as u64 + 1))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_persistent());

        let requests = requests.lock().unwrap();
        let operations: Vec<_> = requests
            .iter()
            .map(|req| req.extensions().get::<ServiceOperation>().unwrap().0)
            .collect();
        assert_eq!(
            operations,
            ["UploadSegment", "UploadSegment", "UploadManifest"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn rejected_manifest_put_deletes_all_uploaded_segments() -> Result<()> {
        let size = 3 * CHUNK;
        let reader = source(vec![b'a'; size]).await?;
        for (status, kind) in [
            (StatusCode::PAYLOAD_TOO_LARGE, ErrorKind::Unexpected),
            (StatusCode::BAD_REQUEST, ErrorKind::Unexpected),
            (StatusCode::FORBIDDEN, ErrorKind::PermissionDenied),
        ] {
            let (op, requests) = destination([
                Ok(response(StatusCode::CREATED, Some("first"))),
                Ok(response(StatusCode::CREATED, Some("second"))),
                Ok(response(StatusCode::CREATED, Some("third"))),
                Ok(response(status, None)),
                Ok(response(StatusCode::NO_CONTENT, None)),
                Ok(response(StatusCode::NO_CONTENT, None)),
                Ok(response(StatusCode::NO_CONTENT, None)),
            ])?;
            let err = op
                .write("report", (reader.clone(), 0..size as u64))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), kind);
            assert!(err.is_permanent());
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 8);
            assert_eq!(requests[3].uri().query(), Some("multipart-manifest=put"));
            assert_eq!(requests[4].method(), "GET");
            for (put, delete) in requests[..3].iter().zip(&requests[5..]) {
                assert_eq!(delete.method(), "DELETE");
                assert_eq!(delete.uri(), put.uri());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn ambiguous_manifest_failure_keeps_uploaded_segments() -> Result<()> {
        let mut invalid_etag = response(StatusCode::CREATED, None);
        invalid_etag.headers_mut().insert(
            header::ETAG,
            http::HeaderValue::from_bytes(b"\xff").unwrap(),
        );
        let reader = source(vec![b'a'; CHUNK + 1]).await?;
        for manifest in [
            Err(Error::new(ErrorKind::Unexpected, "manifest response lost")),
            Ok(invalid_etag),
            Ok(response(StatusCode::ACCEPTED, None)),
            Ok(response(StatusCode::TEMPORARY_REDIRECT, None)),
            Ok(response(StatusCode::REQUEST_TIMEOUT, None)),
            Ok(response(StatusCode::from_u16(499).unwrap(), None)),
            Ok(response(StatusCode::NOT_IMPLEMENTED, None)),
        ] {
            let (op, requests) = destination([
                Ok(response(StatusCode::CREATED, Some("first"))),
                Ok(response(StatusCode::CREATED, Some("second"))),
                manifest,
            ])?;
            let err = op
                .write("report", (reader.clone(), 0..CHUNK as u64 + 1))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            let requests = requests.lock().unwrap();
            let operations: Vec<_> = requests
                .iter()
                .map(|req| req.extensions().get::<ServiceOperation>().unwrap().0)
                .collect();
            assert_eq!(
                operations,
                ["UploadSegment", "UploadSegment", "UploadManifest"]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn rejected_manifest_retry_after_server_error_keeps_uploaded_segments() -> Result<()> {
        let (op, requests) = destination([
            Ok(response(StatusCode::CREATED, Some("first"))),
            Ok(response(StatusCode::CREATED, Some("second"))),
            Ok(response(StatusCode::SERVICE_UNAVAILABLE, None)),
            Ok(response(StatusCode::FORBIDDEN, None)),
        ])?;
        let reader = source(vec![b'a'; CHUNK + 1]).await?;
        let err = op
            .write("report", (reader, 0..CHUNK as u64 + 1))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[2].uri().query(), Some("multipart-manifest=put"));
        assert_eq!(requests[3].uri(), requests[2].uri());
        Ok(())
    }

    #[tokio::test]
    async fn missing_segment_etag_aborts_before_manifest() -> Result<()> {
        let (op, requests) = destination([
            Ok(response(StatusCode::CREATED, None)),
            Ok(response(StatusCode::NO_CONTENT, None)),
        ])?;
        let data = vec![b'a'; CHUNK + 1];
        let err = op
            .write("report", (source(data).await?, 0..CHUNK as u64 + 1))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(
            requests[0].extensions().get::<ServiceOperation>(),
            Some(&ServiceOperation("UploadSegment"))
        );
        assert_eq!(
            requests[1].extensions().get::<ServiceOperation>(),
            Some(&ServiceOperation("ListObjects"))
        );
        assert_eq!(
            requests[2].extensions().get::<ServiceOperation>(),
            Some(&ServiceOperation("DeleteObject"))
        );
        assert_eq!(requests[2].uri(), requests[0].uri());
        Ok(())
    }

    #[tokio::test]
    async fn empty_range_streams_one_empty_object() -> Result<()> {
        let (op, requests) = destination([Ok(response(StatusCode::OK, Some("empty")))])?;
        let meta = op.write("my file", (source("abc").await?, 3..3)).await?;
        assert_eq!(meta.content_length(), 0);
        assert_eq!(meta.etag(), Some("empty"));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].uri(), OBJECT);
        assert!(requests[0].body().is_empty());
        assert_eq!(requests[0].headers()["x-auth-token"], "test-token");
        Ok(())
    }

    #[tokio::test]
    async fn invalid_ranges_and_checksum_fail_without_a_completed_put() -> Result<()> {
        let (op, requests) = destination([])?;
        let reader = source("0123456789").await?;
        let start = 4;
        for (range, kind) in [
            (start..2, ErrorKind::ConfigInvalid),
            (2..12, ErrorKind::Unexpected),
            (10..12, ErrorKind::RangeNotSatisfied),
        ] {
            let err = op
                .write("my file", (reader.clone(), range))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), kind);
            assert!(err.is_permanent());
        }
        let err = op
            .write_with("my file", (reader, 2..5))
            .checksum(WriteChecksum::Any)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        assert!(requests.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn forbidden_object_put_preserves_swift_error_without_token() -> Result<()> {
        let (op, requests) = destination([Ok(response(StatusCode::FORBIDDEN, None))])?;
        let err = op
            .write("my file", (source("abc").await?, 1..3))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(err.is_permanent());
        assert!(!format!("{err:?}").contains("test-token"));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].body().to_bytes().as_ref(), b"bc");
        Ok(())
    }
}
