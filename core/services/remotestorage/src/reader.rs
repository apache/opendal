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

use http::Response;
use http::StatusCode;

use super::backend::RemoteStorageBackend;
use super::core::parse_error;
use opendal_core::raw::*;
use opendal_core::*;

pub struct RemoteStorageReader {
    backend: RemoteStorageBackend,
    ctx: OperationContext,
    path: String,
    args: OpRead,
}

impl RemoteStorageReader {
    pub(super) fn new(
        backend: RemoteStorageBackend,
        ctx: OperationContext,
        path: &str,
        args: OpRead,
    ) -> Self {
        Self {
            backend,
            ctx,
            path: path.to_string(),
            args,
        }
    }
}

impl oio::StreamRead for RemoteStorageReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let path = self.path.as_str();
        let resp = self
            .backend
            .core
            .get(&self.ctx, path, range, &self.args)
            .await?;

        match resp.status() {
            StatusCode::OK if range.is_full() => {
                let rp = match parse_content_length(resp.headers())? {
                    Some(_) => RpRead::new(parse_into_metadata(path, resp.headers())?),
                    None => RpRead::default(),
                };
                Ok((rp, Box::new(resp.into_body())))
            }
            // Range support is optional in remoteStorage (draft section 4).
            // A server that ignores Range sends the whole document; drop the
            // body without draining it rather than downloading the prefix.
            StatusCode::OK => {
                let (parts, _body) = resp.into_parts();
                let err = Error::new(
                    ErrorKind::Unexpected,
                    "remoteStorage server returned 200 OK for ranged read instead of 206 Partial Content",
                )
                .with_context("service_operation", "Get")
                .with_context("range", range.to_header());
                Err(with_error_response_context(err, parts))
            }
            StatusCode::PARTIAL_CONTENT => {
                // Content-Length is the range length here; only Content-Range
                // carries the document size.
                let rp = match parse_content_range(resp.headers())?.and_then(|v| v.size()) {
                    Some(_) => RpRead::new(parse_into_metadata(path, resp.headers())?),
                    None => RpRead::default(),
                };
                Ok((rp, Box::new(resp.into_body())))
            }
            _ => {
                let (parts, mut body) = resp.into_parts();
                let buf = body.to_buffer().await?;
                Err(parse_error(
                    ServiceOperation("Get"),
                    Response::from_parts(parts, buf),
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use http::Method;
    use http::Request;

    use super::*;
    use crate::RemoteStorage;

    struct RateLimited;

    impl HttpTransport for RateLimited {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            assert_eq!(req.method(), Method::GET);
            assert_eq!(req.uri().path(), "/alice/docs/file.txt");
            Ok(Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .body(HttpBody::new(futures::stream::empty(), Some(0)))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn read_returns_temporary_rate_limited_error_for_http_429() -> Result<()> {
        let op =
            Operator::new(RemoteStorage::default().endpoint("https://storage.example.com/alice"))?
                .with_context(
                    OperationContext::new().with_http_transport(HttpTransporter::new(RateLimited)),
                );

        let err = op.read("docs/file.txt").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RateLimited);
        assert!(err.is_temporary());
        Ok(())
    }
}
