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
use super::core::{ErrorContext, parse_error};
use http::Response;
use http::StatusCode;
use opendal_core::raw::*;
use opendal_core::*;

/// Reader returned by this backend.
pub struct IpmfsReader {
    backend: IpmfsBackend,
    ctx: OperationContext,
    path: String,
}

impl IpmfsReader {
    pub(super) fn new(backend: IpmfsBackend, ctx: OperationContext, path: &str, _: OpRead) -> Self {
        Self {
            backend,
            ctx,
            path: path.to_string(),
        }
    }
}

impl oio::StreamRead for IpmfsReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let backend = &self.backend;
        let path = self.path.as_str();
        let resp = backend.core.ipmfs_read(&self.ctx, path, range).await?;

        let status = resp.status();

        let (rp, stream) = match status {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => (RpRead::default(), resp.into_body()),
            _ => {
                let (part, mut body) = resp.into_parts();
                let buf = body.to_buffer().await?;
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("Cat")),
                    Response::from_parts(part, buf),
                ));
            }
        };

        Ok((rp, Box::new(stream) as Box<dyn oio::ReadStreamDyn>))
    }
}

#[cfg(test)]
mod tests {
    use futures::stream;
    use http::Request;

    use super::*;

    struct StaticTransport(&'static str);

    impl HttpTransport for StaticTransport {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            let body = Buffer::from(self.0);
            let len = body.len() as u64;
            Ok(Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(HttpBody::new(stream::iter([Ok(body)]), Some(len)))
                .unwrap())
        }
    }

    // The bodies are what Kubo returns for `files/read` with status 500.
    #[tokio::test]
    async fn test_read_error_kind() -> Result<()> {
        for (offset, body, kind) in [
            // Kubo 0.36 and later.
            (
                0,
                r#"{"Message":"/dir/missing: file does not exist","Code":0,"Type":"error"}"#,
                ErrorKind::NotFound,
            ),
            // Kubo before 0.36.
            (
                0,
                r#"{"Message":"file does not exist","Code":0,"Type":"error"}"#,
                ErrorKind::NotFound,
            ),
            // The path contains the message, but the error is a different one.
            (
                0,
                r#"{"Message":"/dir/a: file does not exist was not a file","Code":0,"Type":"error"}"#,
                ErrorKind::Unexpected,
            ),
            (
                100,
                r#"{"Message":"offset was past end of file (100 \u003e 3)","Code":0,"Type":"error"}"#,
                ErrorKind::RangeNotSatisfied,
            ),
        ] {
            let op = Operator::new(IpmfsBuilder::default().endpoint("http://127.0.0.1:5001"))?
                .with_context(
                    OperationContext::new()
                        .with_http_transport(HttpTransporter::new(StaticTransport(body))),
                );

            let err = op
                .read_with("dir/missing")
                .range(offset..)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), kind, "{body}");
        }
        Ok(())
    }
}
