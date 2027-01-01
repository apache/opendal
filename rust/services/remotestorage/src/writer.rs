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

use http::{Request, Response};

use super::core::RemoteStorageCore;
use super::core::parse_error;
use opendal_core::raw::*;
use opendal_core::*;

pub struct RemoteStorageWriter {
    core: Arc<RemoteStorageCore>,
    ctx: OperationContext,
    path: String,
    args: OpWrite,
}

impl RemoteStorageWriter {
    pub(super) fn new(
        core: Arc<RemoteStorageCore>,
        ctx: OperationContext,
        path: &str,
        args: OpWrite,
    ) -> Self {
        Self {
            core,
            ctx,
            path: path.to_string(),
            args,
        }
    }

    fn finish(resp: Response<Buffer>) -> Result<Metadata> {
        if !resp.status().is_success() {
            return Err(parse_error(ServiceOperation("Put"), resp));
        }

        let mut meta = MetadataBuilder::unknown();
        if let Some(etag) = parse_etag(resp.headers())? {
            meta.etag(etag);
        }
        Ok(meta.build())
    }
}

impl oio::OneShotWrite for RemoteStorageWriter {
    async fn write_once(&self, bs: Buffer) -> Result<Metadata> {
        let req = self.core.put_request(
            self.core.put_uri(&self.path)?,
            true,
            &self.args,
            bs.len() as u64,
            bs,
        )?;
        let resp = self.ctx.http_transport().send(req).await?;
        Self::finish(resp)
    }

    async fn write_once_source(
        &self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<Metadata> {
        let uri = self.core.put_uri(&self.path)?;
        let size = range.end - range.start;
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
                    .put_request(uri, credentials, &self.args, size, Buffer::new())
            },
        )
        .await
        .and_then(Self::finish);
        if committed.load(Ordering::Relaxed) {
            result.map_err(Error::set_persistent)
        } else {
            result
        }
    }
}

// send_write_source collects the response body before returning the status.
// Remember a successful PUT so a failed body read cannot trigger another PUT.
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

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::time::Duration;

    use http::{StatusCode, header};
    use opendal_executor_tokio::TokioExecutor;
    use opendal_layer_retry::RetryLayer;

    use super::*;
    use crate::RemoteStorage;

    const TARGET: &str = "https://storage.example.com/alice/docs/my%20file";
    const DEFAULT_TYPE: &str = "application/octet-stream";
    type Requests = Arc<Mutex<Vec<Request<Buffer>>>>;

    struct ScriptedTransport {
        responses: Mutex<VecDeque<Response<HttpBody>>>,
        requests: Requests,
    }

    impl HttpTransport for ScriptedTransport {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            panic!("reader input must use fetch_stream")
        }

        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let (parts, mut body) = req.into_parts();
            let payload = body.to_buffer().await?;
            self.requests
                .lock()
                .unwrap()
                .push(Request::from_parts(parts, payload));
            Ok(self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected PUT"))
        }
    }

    fn destination(
        responses: impl IntoIterator<Item = Response<HttpBody>>,
    ) -> Result<(Operator, Requests)> {
        let requests = Requests::default();
        let transport = ScriptedTransport {
            responses: Mutex::new(responses.into_iter().collect()),
            requests: requests.clone(),
        };
        let op = Operator::new(
            RemoteStorage::default()
                .endpoint("https://storage.example.com/alice")
                .root("/docs/")
                .token("token")
                .origin("https://app.example.com"),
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

    async fn source() -> Result<Reader> {
        let op = Operator::new(services::Memory::default())?;
        op.write("input", "0123456789").await?;
        op.reader("input").await
    }

    struct EmptyBody;

    impl HttpBodyStream for EmptyBody {
        fn poll_next(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<Buffer>>> {
            std::task::Poll::Ready(None)
        }
    }

    fn response(status: StatusCode) -> Response<HttpBody> {
        Response::builder()
            .status(status)
            .header(header::ETAG, "\"v1\"")
            .body(HttpBody::new(EmptyBody, Some(0)))
            .unwrap()
    }

    fn assert_put(
        req: &Request<Buffer>,
        uri: &str,
        credentials: bool,
        content_type: &str,
        payload: &[u8],
    ) {
        assert_eq!(req.method(), "PUT");
        assert_eq!(req.uri(), uri);
        assert_eq!(req.extensions().get::<Operation>(), Some(&Operation::Write));
        assert_eq!(
            req.extensions().get::<ServiceOperation>(),
            Some(&ServiceOperation("Put"))
        );
        let headers = req.headers();
        assert_eq!(headers[header::CONTENT_LENGTH], payload.len().to_string());
        assert_eq!(headers[header::CONTENT_TYPE], content_type);
        if credentials {
            assert_eq!(headers[header::AUTHORIZATION], "Bearer token");
            assert_eq!(headers[header::ORIGIN], "https://app.example.com");
        } else {
            assert!(!headers.contains_key(header::AUTHORIZATION));
            assert!(!headers.contains_key(header::ORIGIN));
        }
        assert_eq!(req.body().to_vec(), payload);
    }

    #[tokio::test]
    async fn streams_exact_and_empty_ranges_in_one_put_each() -> Result<()> {
        let (op, requests) =
            destination([response(StatusCode::CREATED), response(StatusCode::OK)])?;
        let reader = source().await?;
        let meta = op
            .write_with("my file", (reader.clone(), 2..9))
            .content_type("text/plain")
            .chunk(2)
            .concurrent(3)
            .await?;
        assert_eq!(meta.content_length(), 7);
        assert_eq!(meta.etag(), Some("\"v1\""));

        let empty = op.write("my file", (reader, 0..0)).await?;
        assert_eq!(empty.content_length(), 0);
        assert_eq!(empty.etag(), Some("\"v1\""));
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_put(&requests[0], TARGET, true, "text/plain", b"2345678");
        assert_put(&requests[1], TARGET, true, DEFAULT_TYPE, b"");
        Ok(())
    }

    #[tokio::test]
    async fn redirects_replay_the_range_and_only_keep_same_origin_credentials() -> Result<()> {
        for (status, location, credentials) in [
            (
                StatusCode::TEMPORARY_REDIRECT,
                "https://other.example.com/upload",
                false,
            ),
            (
                StatusCode::PERMANENT_REDIRECT,
                "https://storage.example.com/upload",
                true,
            ),
        ] {
            let mut redirect = response(status);
            redirect
                .headers_mut()
                .insert(header::LOCATION, location.parse().unwrap());
            let (op, requests) = destination([redirect, response(StatusCode::CREATED)])?;
            op.write("my file", (source().await?, 2..9)).await?;
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_put(&requests[0], TARGET, true, DEFAULT_TYPE, b"2345678");
            assert_put(
                &requests[1],
                location,
                credentials,
                DEFAULT_TYPE,
                b"2345678",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn retries_temporary_put_failure_with_the_same_range() -> Result<()> {
        let (op, requests) = destination([
            response(StatusCode::SERVICE_UNAVAILABLE),
            response(StatusCode::NO_CONTENT),
        ])?;
        op.write("my file", (source().await?, 2..9)).await?;
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for req in requests.iter() {
            assert_put(req, TARGET, true, DEFAULT_TYPE, b"2345678");
        }
        Ok(())
    }

    #[tokio::test]
    async fn successful_put_is_not_retried_on_response_errors() -> Result<()> {
        let mut truncated = response(StatusCode::CREATED);
        *truncated.body_mut() = HttpBody::new(EmptyBody, Some(1));
        let mut invalid_etag = response(StatusCode::OK);
        invalid_etag.headers_mut().insert(
            header::ETAG,
            http::HeaderValue::from_bytes(b"\xff").unwrap(),
        );
        for resp in [truncated, invalid_etag] {
            let (op, requests) = destination([resp])?;
            let err = op
                .write("my file", (source().await?, 2..9))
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
                .write("my file", (source().await?, range))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), kind);
            assert!(err.is_permanent());
        }
        assert!(requests.lock().unwrap().is_empty());
        Ok(())
    }
}
