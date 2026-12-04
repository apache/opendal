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

use log::debug;
use reqsign_core::ProvideCredential;
use reqsign_core::ProvideCredentialDyn;
use reqsign_seafile::AccountTokenCredentialProvider;
use reqsign_seafile::Credential;

use super::SEAFILE_SCHEME;
use super::config::SeafileConfig;
use super::core::SeafileCore;
use super::core::SeafileCredentialProvider;
use super::core::parse_dir_detail;
use super::core::parse_file_detail;
use super::deleter::SeafileDeleter;
use super::lister::SeafileLister;
use super::reader::*;
use super::writer::SeafileWriter;
use super::writer::SeafileWriters;
use opendal_core::raw::*;
use opendal_core::*;

/// [seafile](https://www.seafile.com) services support.
#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct SeafileBuilder {
    pub(super) config: SeafileConfig,
    pub(super) credential_provider: Option<Arc<dyn ProvideCredentialDyn<Credential = Credential>>>,
}

impl Debug for SeafileBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeafileBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl SeafileBuilder {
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

    /// endpoint of this backend.
    ///
    /// It is required. e.g. `http://127.0.0.1:80`
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        self.config.endpoint = if endpoint.is_empty() {
            None
        } else {
            Some(endpoint.to_string())
        };

        self
    }

    /// Set the account username, for example `me@example.com`.
    ///
    /// Required when using the built-in account login.
    pub fn username(mut self, username: &str) -> Self {
        self.config.username = if username.is_empty() {
            None
        } else {
            Some(username.to_string())
        };

        self
    }

    /// Set the account password.
    ///
    /// Required when using the built-in account login.
    pub fn password(mut self, password: &str) -> Self {
        self.config.password = if password.is_empty() {
            None
        } else {
            Some(password.to_string())
        };

        self
    }

    /// Use a custom credential provider or chain in place of the built-in account login.
    ///
    /// The last call wins. The selected provider must supply an account token
    /// that can list the configured library. The service returns errors from
    /// the selected provider as signing errors. The endpoint and repository
    /// name are still required. Username
    /// and password are ignored when a provider is set.
    ///
    /// Use [`crate::reqsign_seafile::StaticCredentialProvider`] to supply an
    /// existing account token.
    pub fn credential_provider(
        mut self,
        provider: impl ProvideCredential<Credential = Credential> + 'static,
    ) -> Self {
        self.credential_provider = Some(Arc::new(provider));
        self
    }

    /// Set repo name of this backend.
    ///
    /// It is required. e.g. `myrepo`
    pub fn repo_name(mut self, repo_name: &str) -> Self {
        self.config.repo_name = repo_name.to_string();

        self
    }
}

impl Builder for SeafileBuilder {
    type Config = SeafileConfig;

    /// Builds the backend and returns the result of SeafileBackend.
    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {:?}", self);

        let root = normalize_root(&self.config.root.clone().unwrap_or_default());
        debug!("backend use root {}", root);

        // Handle bucket.
        if self.config.repo_name.is_empty() {
            return Err(Error::new(ErrorKind::ConfigInvalid, "repo_name is empty")
                .with_operation("Builder::build")
                .with_context("service", SEAFILE_SCHEME));
        }

        debug!("backend use repo_name {}", self.config.repo_name);

        let endpoint = self.config.endpoint.ok_or_else(|| {
            Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")
                .with_operation("Builder::build")
                .with_context("service", SEAFILE_SCHEME)
        })?;
        let endpoint = endpoint.trim_end_matches('/').to_string();

        let credential_provider = match self.credential_provider {
            Some(provider) => SeafileCredentialProvider::Custom(provider),
            None => {
                let username = self.config.username.ok_or_else(|| {
                    Error::new(ErrorKind::ConfigInvalid, "username is empty")
                        .with_operation("Builder::build")
                        .with_context("service", SEAFILE_SCHEME)
                })?;
                let password = self.config.password.ok_or_else(|| {
                    Error::new(ErrorKind::ConfigInvalid, "password is empty")
                        .with_operation("Builder::build")
                        .with_context("service", SEAFILE_SCHEME)
                })?;
                SeafileCredentialProvider::Account(AccountTokenCredentialProvider::new(
                    endpoint.clone(),
                    username,
                    password,
                ))
            }
        };

        Ok(SeafileBackend {
            core: Arc::new(SeafileCore {
                info: ServiceInfo::new(SEAFILE_SCHEME, &root, ""),
                capability: Capability::new()
                    .with_create_dir(true)
                    .with_stat(true)
                    .with_read(true)
                    .with_write(true)
                    .with_write_can_empty(true)
                    .with_delete(true)
                    .with_list(true),
                root,
                endpoint,
                repo_name: self.config.repo_name,
                credential_provider,
                auth_info: HttpTransportCache::new(),
            }),
        })
    }
}

/// Backend for seafile services.
#[derive(Debug, Clone)]
pub struct SeafileBackend {
    pub(crate) core: Arc<SeafileCore>,
}

impl Service for SeafileBackend {
    type Reader = oio::StreamReader<SeafileReader>;
    type Writer = SeafileWriters;
    type Lister = oio::PageLister<SeafileLister>;
    type Deleter = oio::OneShotDeleter<SeafileDeleter>;
    type Copier = ();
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
        _args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.core.create_dir(ctx, path).await?;
        Ok(RpCreateDir::default())
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, _args: OpStat) -> Result<RpStat> {
        if path == "/" {
            return Ok(RpStat::new(MetadataBuilder::dir().build()));
        }

        let metadata = if path.ends_with('/') {
            let dir_detail = self.core.dir_detail(ctx, path).await?;
            parse_dir_detail(dir_detail)
        } else {
            let file_detail = self.core.file_detail(ctx, path).await?;

            parse_file_detail(file_detail)
        };

        metadata.map(RpStat::new)
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let output: oio::StreamReader<SeafileReader> = {
            Ok(oio::StreamReader::new(SeafileReader::new(
                self.clone(),
                ctx.clone(),
                path,
                args,
            )))
        }?;

        Ok(output)
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let output: SeafileWriters = {
            let w = SeafileWriter::new(self.core.clone(), ctx.clone(), args, path.to_string());
            let w = oio::OneShotWriter::new(w);

            Ok(w)
        }?;

        Ok(output)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        let output: oio::OneShotDeleter<SeafileDeleter> = {
            Ok(oio::OneShotDeleter::new(SeafileDeleter::new(
                self.core.clone(),
                ctx.clone(),
            )))
        }?;

        Ok(output)
    }

    fn list(&self, ctx: &OperationContext, path: &str, _args: OpList) -> Result<Self::Lister> {
        let output: oio::PageLister<SeafileLister> = {
            let l = SeafileLister::new(self.core.clone(), ctx.clone(), path);
            Ok(oio::PageLister::new(l))
        }?;

        Ok(output)
    }

    fn copy(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpCopy,
    ) -> Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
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
