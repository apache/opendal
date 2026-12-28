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

use http::StatusCode;

use super::core::parse_error;
use super::core::{AzfileCore, ErrorContext};
use opendal_core::raw::*;
use opendal_core::*;

pub type AzfileWriters = TwoWays<oio::OneShotWriter<AzfileWriter>, oio::AppendWriter<AzfileWriter>>;

pub struct AzfileWriter {
    core: Arc<AzfileCore>,
    ctx: OperationContext,
    op: OpWrite,
    path: String,
}

impl AzfileWriter {
    pub fn new(core: Arc<AzfileCore>, ctx: OperationContext, op: OpWrite, path: String) -> Self {
        AzfileWriter {
            core,
            ctx,
            op,
            path,
        }
    }

    async fn ensure_parent_dir_exists(&self) -> Result<()> {
        self.core
            .ensure_parent_dir_exists(&self.ctx, &self.path)
            .await
    }

    fn parse_metadata(headers: &http::HeaderMap) -> Result<Metadata> {
        let mut metadata = MetadataBuilder::unknown();

        if let Some(last_modified) = parse_last_modified(headers)? {
            metadata.last_modified(last_modified);
        }
        let etag = parse_etag(headers)?;
        if let Some(etag) = etag {
            metadata.etag(etag);
        }

        Ok(metadata.build())
    }
}

impl oio::OneShotWrite for AzfileWriter {
    async fn write_once(&self, bs: Buffer) -> Result<Metadata> {
        self.ensure_parent_dir_exists().await?;

        let size = bs.len();
        let resp = self
            .core
            .azfile_create_file(&self.ctx, &self.path, size, &self.op)
            .await?;

        let status = resp.status();
        match status {
            StatusCode::OK | StatusCode::CREATED => {}
            _ => {
                return Err(
                    parse_error(ErrorContext::new(ServiceOperation("CreateFile")), resp)
                        .with_operation("Backend::azfile_create_file"),
                );
            }
        }

        // Create File already set the length to zero. Put Range requires a nonempty range.
        if size == 0 {
            let mut meta = Self::parse_metadata(resp.headers())?.into_builder();
            meta.set_file(0);
            return Ok(meta.build());
        }

        let resp = self
            .core
            .azfile_update(&self.ctx, &self.path, size as u64, 0, bs)
            .await?;
        let status = resp.status();
        let mut meta = AzfileWriter::parse_metadata(resp.headers())?.into_builder();
        meta.set_file(size as u64);
        match status {
            StatusCode::OK | StatusCode::CREATED => Ok(meta.build()),
            _ => Err(
                parse_error(ErrorContext::new(ServiceOperation("PutRange")), resp)
                    .with_operation("Backend::azfile_update"),
            ),
        }
    }
}

impl oio::AppendWrite for AzfileWriter {
    async fn offset(&self) -> Result<u64> {
        self.ensure_parent_dir_exists().await?;

        let resp = self
            .core
            .azfile_get_file_properties(&self.ctx, &self.path)
            .await?;

        let status = resp.status();

        match status {
            StatusCode::OK => Ok(parse_content_length(resp.headers())?.unwrap_or_default()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetFileProperties")),
                resp,
            )),
        }
    }

    async fn append(&self, offset: u64, size: u64, body: Buffer) -> Result<Metadata> {
        let resp = self
            .core
            .azfile_update(&self.ctx, &self.path, size, offset, body)
            .await?;

        let status = resp.status();
        let mut meta = AzfileWriter::parse_metadata(resp.headers())?.into_builder();
        meta.set_file(offset + size);
        match status {
            StatusCode::OK | StatusCode::CREATED => Ok(meta.build()),
            _ => Err(
                parse_error(ErrorContext::new(ServiceOperation("PutRange")), resp)
                    .with_operation("Backend::azfile_update"),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{Request, Response};

    struct CreateOnly;

    impl HttpTransport for CreateOnly {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let response = match req.extensions().get::<ServiceOperation>().unwrap().0 {
                "GetDirectoryProperties" => Response::builder().status(StatusCode::OK),
                "CreateFile" => {
                    assert_eq!(req.headers()["x-ms-content-length"], "0");
                    Response::builder()
                        .status(StatusCode::CREATED)
                        .header("etag", "\"created\"")
                }
                operation => panic!("unexpected operation: {operation}"),
            };
            Ok(response
                .body(HttpBody::new(futures::stream::empty(), Some(0)))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn empty_write_returns_create_file_metadata_without_put_range() -> Result<()> {
        let op = Operator::new(
            crate::Azfile::default()
                .endpoint("https://example.file.core.windows.net")
                .share_name("share")
                .skip_signature(),
        )?
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(CreateOnly)),
        );
        let meta = op.write("empty", "").await?;
        assert!(meta.is_file());
        assert_eq!(meta.content_length(), 0);
        assert_eq!(meta.etag(), Some("\"created\""));
        Ok(())
    }
}
