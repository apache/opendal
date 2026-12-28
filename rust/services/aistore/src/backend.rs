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

use super::AISTORE_SCHEME;
use super::config::AistoreConfig;
use super::core::AistoreCore;
use super::core::parse_error;
use super::core::parse_object_metadata;
use super::deleter::AistoreDeleter;
use super::lister::AistoreLister;
use super::reader::AistoreReader;
use super::writer::AistoreWriter;
use opendal_core::raw::*;
use opendal_core::*;

/// [NVIDIA AIStore](https://github.com/NVIDIA/aistore) service support.
#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct AistoreBuilder {
    pub(super) config: AistoreConfig,
}

impl Debug for AistoreBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AistoreBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl AistoreBuilder {
    /// Set the root directory within the bucket for all operations.
    ///
    /// Default: `/`
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };
        self
    }

    /// Set the base URL of the AIStore proxy/gateway node.
    ///
    /// For example: `http://127.0.0.1:8080`. This field is required.
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        self.config.endpoint = if endpoint.is_empty() {
            None
        } else {
            Some(endpoint.to_string())
        };
        self
    }

    /// Set the bucket name in AIStore. This field is required.
    pub fn bucket(mut self, bucket: &str) -> Self {
        self.config.bucket = if bucket.is_empty() {
            None
        } else {
            Some(bucket.to_string())
        };
        self
    }

    /// Set the bucket provider (`ais`, `aws`, `gcp`, `azure`, `oci`).
    ///
    /// Default: `ais`
    pub fn provider(mut self, provider: &str) -> Self {
        self.config.provider = if provider.is_empty() {
            None
        } else {
            Some(provider.to_string())
        };
        self
    }

    /// Set the optional AIStore bucket namespace (for example `#ns` or `@uuid#ns`).
    pub fn namespace(mut self, namespace: &str) -> Self {
        self.config.namespace = if namespace.is_empty() {
            None
        } else {
            Some(namespace.to_string())
        };
        self
    }

    /// Set the optional JWT bearer token for AIStore AuthN.
    pub fn token(mut self, token: &str) -> Self {
        self.config.token = if token.is_empty() {
            None
        } else {
            Some(token.to_string())
        };
        self
    }
}

impl Builder for AistoreBuilder {
    type Config = AistoreConfig;

    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {self:?}");

        let Some(endpoint) = self.config.endpoint.as_deref() else {
            return Err(Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")
                .with_operation("Builder::build")
                .with_context("service", AISTORE_SCHEME));
        };
        parse_http_endpoint(endpoint)?;
        let endpoint = endpoint.trim_end_matches('/').to_string();

        let Some(bucket) = self
            .config
            .bucket
            .as_deref()
            .filter(|b| !b.is_empty())
            .map(String::from)
        else {
            return Err(Error::new(ErrorKind::ConfigInvalid, "bucket is empty")
                .with_operation("Builder::build")
                .with_context("service", AISTORE_SCHEME));
        };

        let provider = self
            .config
            .provider
            .as_deref()
            .filter(|p| !p.is_empty())
            .unwrap_or("ais")
            .to_string();

        let namespace = self
            .config
            .namespace
            .as_deref()
            .filter(|ns| !ns.is_empty())
            .map(String::from);

        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        let authorization = self
            .config
            .token
            .as_deref()
            .filter(|t| !t.is_empty())
            .map(format_authorization_by_bearer)
            .transpose()?;

        let capability = Capability::new()
            .with_stat(true)
            .with_read(true)
            .with_write(true)
            .with_write_can_empty(true)
            .with_write_with_user_metadata(true)
            .with_delete(true)
            .with_copy(true)
            .with_list(true)
            .with_list_with_recursive(true);

        Ok(AistoreBackend {
            core: Arc::new(AistoreCore {
                info: ServiceInfo::new(AISTORE_SCHEME, &root, &bucket),
                capability,
                endpoint,
                root,
                bucket,
                provider,
                namespace,
                authorization,
            }),
        })
    }
}

#[derive(Clone, Debug)]
pub struct AistoreBackend {
    pub(crate) core: Arc<AistoreCore>,
}

impl Service for AistoreBackend {
    type Reader = oio::StreamReader<AistoreReader>;
    type Writer = oio::OneShotWriter<AistoreWriter>;
    type Lister = oio::PageLister<AistoreLister>;
    type Deleter = oio::OneShotDeleter<AistoreDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    fn hints(&self) -> Hints {
        Hints::new().with_shared(true)
    }

    async fn create_dir(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "AIStore does not store standalone directory objects",
        ))
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, _args: OpStat) -> Result<RpStat> {
        if path == "/" {
            return Ok(RpStat::new(MetadataBuilder::dir().build()));
        }

        // AIStore rejects object names with a trailing '/'. Virtual directories
        // are resolved via SimulateLayer's list check.
        if path.ends_with('/') {
            return Err(Error::new(
                ErrorKind::NotFound,
                "AIStore virtual directory has no standalone object",
            ));
        }

        let resp = self.core.head(ctx, path).await?;
        match resp.status() {
            StatusCode::OK => parse_object_metadata(resp.headers(), None).map(RpStat::new),
            _ => Err(parse_error(ServiceOperation("HeadObject"), resp)),
        }
    }

    fn read(&self, ctx: &OperationContext, path: &str, _args: OpRead) -> Result<Self::Reader> {
        if path.ends_with('/') {
            return Err(Error::new(
                ErrorKind::IsADirectory,
                "cannot read a directory path",
            ));
        }

        Ok(oio::StreamReader::new(AistoreReader::new(
            self.core.clone(),
            ctx.clone(),
            path,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        if path.ends_with('/') {
            return Err(Error::new(
                ErrorKind::IsADirectory,
                "cannot write to a directory path",
            ));
        }

        Ok(oio::OneShotWriter::new(AistoreWriter::new(
            self.core.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(AistoreDeleter::new(
            self.core.clone(),
            ctx.clone(),
        )))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        Ok(oio::PageLister::new(AistoreLister::new(
            self.core.clone(),
            ctx.clone(),
            path,
            args.limit(),
            args.recursive(),
        )))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        if from.ends_with('/') || to.ends_with('/') {
            return Err(Error::new(
                ErrorKind::IsADirectory,
                "cannot copy a directory path",
            ));
        }
        if from == to {
            return Err(Error::new(
                ErrorKind::IsSameFile,
                "source and destination paths are identical",
            ));
        }

        let backend = self.clone();
        let core = self.core.clone();
        let ctx = ctx.clone();
        let from = from.to_string();
        let to = to.to_string();
        let size_hint = args.source_content_length_hint();

        Ok(oio::OneShotCopier::new(async move {
            let source_size = match size_hint {
                Some(size) => size,
                None => backend
                    .stat(&ctx, &from, OpStat::default())
                    .await?
                    .into_metadata()
                    .content_length(),
            };

            let resp = core.copy(&ctx, &from, &to).await?;
            match resp.status() {
                status if status.is_success() => Ok(MetadataBuilder::file(source_size).build()),
                _ => Err(parse_error(ServiceOperation("CopyObject"), resp)),
            }
        }))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpRename,
    ) -> Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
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
