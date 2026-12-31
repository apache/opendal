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

use http::StatusCode;
use log::debug;
use opendal_core::raw::*;
use opendal_core::*;
use opendal_reqsign::reqsign_core::Signer;
use reqsign_upyun::{RequestSigner, StaticCredentialProvider};

use super::UPYUN_SCHEME;
use super::config::UpyunConfig;
use super::core::parse_error;
use super::core::*;
use super::deleter::UpyunDeleter;
use super::lister::UpyunLister;
use super::reader::*;
use super::writer::UpyunWriter;
use super::writer::UpyunWriters;

/// [upyun](https://www.upyun.com/products/file-storage) services support.
#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct UpyunBuilder {
    pub(super) config: UpyunConfig,
}

impl Debug for UpyunBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpyunBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl UpyunBuilder {
    /// Set root of this backend.
    ///
    /// All operations will happen under this root.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }

    /// bucket of this backend.
    ///
    /// It is required. e.g. `test`
    pub fn bucket(mut self, bucket: &str) -> Self {
        self.config.bucket = bucket.to_string();

        self
    }

    /// operator of this backend.
    ///
    /// It is required. e.g. `test`
    pub fn operator(mut self, operator: &str) -> Self {
        self.config.operator = if operator.is_empty() {
            None
        } else {
            Some(operator.to_string())
        };

        self
    }

    /// password of this backend.
    ///
    /// It is required. e.g. `asecret`
    pub fn password(mut self, password: &str) -> Self {
        self.config.password = if password.is_empty() {
            None
        } else {
            Some(password.to_string())
        };

        self
    }
}

impl Builder for UpyunBuilder {
    type Config = UpyunConfig;

    /// Builds the backend and returns the result of UpyunBackend.
    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {:?}", self);

        let root = normalize_root(&self.config.root.clone().unwrap_or_default());
        debug!("backend use root {}", root);

        // Handle bucket.
        if self.config.bucket.is_empty() {
            return Err(Error::new(ErrorKind::ConfigInvalid, "bucket is empty")
                .with_operation("Builder::build")
                .with_context("service", UPYUN_SCHEME));
        }

        debug!("backend use bucket {}", self.config.bucket);

        let operator = match &self.config.operator {
            Some(operator) => Ok(operator.clone()),
            None => Err(Error::new(ErrorKind::ConfigInvalid, "operator is empty")
                .with_operation("Builder::build")
                .with_context("service", UPYUN_SCHEME)),
        }?;

        let password = match &self.config.password {
            Some(password) => Ok(password.clone()),
            None => Err(Error::new(ErrorKind::ConfigInvalid, "password is empty")
                .with_operation("Builder::build")
                .with_context("service", UPYUN_SCHEME)),
        }?;

        let signer = Signer::new(
            opendal_reqsign::context(),
            StaticCredentialProvider::new(operator.clone(), password),
            RequestSigner::new(),
        );

        Ok(UpyunBackend {
            core: Arc::new(UpyunCore {
                info: ServiceInfo::new(UPYUN_SCHEME, &root, ""),
                capability: Capability::new()
                    .with_stat(true)
                    .with_create_dir(true)
                    .with_read(true)
                    .with_read_with_suffix(true)
                    .with_write(true)
                    .with_write_can_empty(true)
                    .with_write_can_multi(true)
                    // https://help.upyun.com/knowledge-base/rest_api/#e5b9b6e8a18ce5bc8fe696ade782b9e7bbade4bca0
                    .with_write_multi_min_size(Some(1024 * 1024))
                    .with_write_multi_max_size(Some(50 * 1024 * 1024))
                    .with_delete(true)
                    .with_rename(true)
                    .with_copy(true)
                    .with_list(true),
                root,
                operator,
                bucket: self.config.bucket.clone(),
                signer,
            }),
        })
    }
}

/// Backend for upyun services.
#[derive(Debug, Clone)]
pub struct UpyunBackend {
    pub(crate) core: Arc<UpyunCore>,
}

impl Service for UpyunBackend {
    type Reader = oio::StreamReader<UpyunReader>;
    type Writer = UpyunWriters;
    type Lister = oio::PageLister<UpyunLister>;
    type Deleter = oio::OneShotDeleter<UpyunDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    fn hints(&self) -> Hints {
        Hints::new().with_shared(true).with_dir_stat(true)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let resp = self.core.create_dir(ctx, path).await?;

        let status = resp.status();

        match status {
            StatusCode::OK => Ok(RpCreateDir::default()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("CreateFolder")),
                resp,
            )),
        }
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, _args: OpStat) -> Result<RpStat> {
        let resp = self.core.info(ctx, path).await?;

        let status = resp.status();

        match status {
            StatusCode::OK => parse_info(resp.headers()).map(RpStat::new),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetFileInfo")),
                resp,
            )),
        }
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(UpyunReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let concurrent = args.concurrent();
        let writer = UpyunWriter::new(self.core.clone(), ctx.clone(), args, path.to_string());

        let w = oio::MultipartWriter::new(ctx.executor().clone(), writer, concurrent);

        Ok(w)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(UpyunDeleter::new(
            self.core.clone(),
            ctx.clone(),
        )))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let l = UpyunLister::new(self.core.clone(), ctx.clone(), path, args.limit());
        Ok(oio::PageLister::new(l))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let backend = self.clone();
        let core = self.core.clone();
        let ctx = ctx.clone();
        let from = from.to_string();
        let to = to.to_string();
        let source_content_length_hint = args.source_content_length_hint();

        Ok(oio::OneShotCopier::new_with(move || {
            let backend = backend.clone();
            let core = core.clone();
            let ctx = ctx.clone();
            let from = from.clone();
            let to = to.clone();

            async move {
                let source_size = match source_content_length_hint {
                    Some(size) => size,
                    None => backend
                        .stat(&ctx, &from, OpStat::default())
                        .await?
                        .into_metadata()
                        .content_length(),
                };

                let resp = core.copy(&ctx, &from, &to).await?;
                let status = resp.status();

                match status {
                    StatusCode::OK => Ok(MetadataBuilder::file(source_size).build()),
                    _ => Err(parse_error(
                        ErrorContext::new(ServiceOperation("CopyFile")),
                        resp,
                    )),
                }
            }
        }))
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        _args: OpRename,
    ) -> Result<RpRename> {
        let resp = self.core.move_object(ctx, from, to).await?;

        let status = resp.status();

        match status {
            StatusCode::OK => Ok(RpRename::default()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("MoveFile")),
                resp,
            )),
        }
    }

    async fn presign(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpPresign,
    ) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::stream;
    use http::{Method, Request, Response, StatusCode};
    use opendal_core::raw::oio::Copy;

    use super::*;
    use crate::core::constants::{X_UPYUN_FILE_SIZE, X_UPYUN_FILE_TYPE};

    #[derive(Clone, Default)]
    struct RetryCopyTransport {
        put_attempts: Arc<AtomicUsize>,
    }

    impl HttpTransport for RetryCopyTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            if req.method() == Method::HEAD {
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header(X_UPYUN_FILE_TYPE, "file")
                    .header(X_UPYUN_FILE_SIZE, "9")
                    .body(HttpBody::new(stream::iter([Ok(Buffer::new())]), Some(0)))
                    .unwrap());
            }

            assert_eq!(
                req.headers()["x-upyun-copy-source"].as_bytes(),
                "/test-bucket/src/测试.txt".as_bytes()
            );
            let attempt = self.put_attempts.fetch_add(1, Ordering::SeqCst);
            let (status, body) = if attempt == 0 {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    r#"{"code": 50300001, "msg": "temporarily unavailable", "id": "id1"}"#,
                )
            } else {
                (StatusCode::OK, "")
            };
            let len = body.len() as u64;
            Ok(Response::builder()
                .status(status)
                .body(HttpBody::new(
                    stream::iter([Ok(Buffer::from(body))]),
                    Some(len),
                ))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn rename_preserves_source_bytes() {
        let _ = opendal_reqsign::reqsign_core::crypto::install_default(
            reqsign_crypto_rustcrypto::RustCryptoProvider::new(),
        );
        struct MoveTransport;

        impl HttpTransport for MoveTransport {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                assert_eq!(
                    req.headers()["x-upyun-move-source"].as_bytes(),
                    "/bucket/src/测试.txt".as_bytes()
                );
                Ok(Response::new(HttpBody::new(stream::empty(), Some(0))))
            }
        }

        let backend = UpyunBuilder::default()
            .bucket("bucket")
            .operator("op")
            .password("secret")
            .build()
            .unwrap();
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(MoveTransport));
        backend
            .rename(&ctx, "src/测试.txt", "dst/目标.txt", OpRename::default())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn copy_retries_after_transient_error() {
        let _ = opendal_reqsign::reqsign_core::crypto::install_default(
            reqsign_crypto_rustcrypto::RustCryptoProvider::new(),
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            let transport = RetryCopyTransport::default();
            let backend = UpyunBuilder::default()
                .bucket("test-bucket")
                .operator("op")
                .password("secret")
                .build()
                .unwrap();
            let ctx = OperationContext::new()
                .with_http_transport(HttpTransporter::new(transport.clone()));

            let mut copier = backend
                .copy(&ctx, "src/测试.txt", "dst/目标.txt", OpCopy::default())
                .unwrap();

            let first_err = copier
                .close()
                .await
                .expect_err("first attempt must return transient 503");
            assert!(first_err.is_temporary());

            let meta = copier
                .close()
                .await
                .expect("retry on same OneShotCopier must succeed");
            assert_eq!(meta.content_length(), 9);
            assert_eq!(transport.put_attempts.load(Ordering::SeqCst), 2);
        })
        .await
        .expect("test timed out");
    }
}
