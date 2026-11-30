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

use asyncband::mutex::Mutex;
use bytes::Buf;
use http::StatusCode;
use log::debug;
use reqsign_core::{ProvideCredential, ProvideCredentialDyn};
use reqsign_google::{
    AuthorizedUserCredentialProvider, Credential, DefaultCredentialProvider,
    FileCredentialProvider, OAuth2Credentials, StaticCredentialProvider, TokenCredentialProvider,
    VmMetadataCredentialProvider,
};
#[cfg(not(target_arch = "wasm32"))]
use reqsign_google::{EnvCredentialProvider, WellKnownCredentialProvider};

use super::GDRIVE_SCHEME;
use super::auth::{DEFAULT_SCOPE, GdriveAuth};
use super::config::GdriveConfig;
use super::core::GdriveFile;
use super::core::GdrivePathQuery;
use super::core::GdriveRecentPathState;
use super::core::GdriveRevision;
use super::core::metadata_from_gdrive_file;
use super::core::normalize_dir_path;
use super::core::parse_error;
use super::core::{ErrorContext, GdriveCore};
use super::deleter::GdriveDeleter;
use super::lister::GdriveFlatLister;
use super::lister::GdriveLister;
use super::path_index::GdrivePathIndex;
use super::reader::*;
use super::writer::GdriveWriter;
use opendal_core::raw::*;
use opendal_core::*;

/// [GoogleDrive](https://drive.google.com/) backend support.
#[derive(Default)]
#[doc = include_str!("docs.md")]
pub struct GdriveBuilder {
    pub(super) config: GdriveConfig,
    pub(super) credential_provider: Option<Arc<dyn ProvideCredentialDyn<Credential = Credential>>>,
}

impl Debug for GdriveBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GdriveBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl GdriveBuilder {
    /// Set root path of GoogleDrive folder.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }

    /// Set the shared drive (formerly Team Drive) id of GoogleDrive.
    ///
    /// When set, `root` resolves inside this shared drive instead of the
    /// user's My Drive. The id appears at the end of the shared drive URL,
    /// for example `https://drive.google.com/drive/folders/<drive_id>`.
    pub fn drive_id(mut self, drive_id: &str) -> Self {
        self.config.drive_id = if drive_id.is_empty() {
            None
        } else {
            Some(drive_id.to_string())
        };

        self
    }

    /// Access token is used for temporary access to the GoogleDrive API.
    ///
    /// You can get the access token from [GoogleDrive App Console](https://console.cloud.google.com/apis/credentials)
    /// or [GoogleDrive OAuth2 Playground](https://developers.google.com/oauthplayground/)
    ///
    /// # Note
    ///
    /// - An access token is valid for 1 hour.
    /// - If you want to use the access token for a long time,
    ///   you can use the refresh token to get a new access token.
    pub fn access_token(mut self, access_token: &str) -> Self {
        self.config.access_token = Some(access_token.to_string());
        self
    }

    /// Refresh token is used for long term access to the GoogleDrive API.
    ///
    /// You can get the refresh token via OAuth 2.0 Flow of GoogleDrive API.
    ///
    /// OpenDAL will use this refresh token to get a new access token when the old one is expired.
    pub fn refresh_token(mut self, refresh_token: &str) -> Self {
        self.config.refresh_token = Some(refresh_token.to_string());
        self
    }

    /// Set the client id for GoogleDrive.
    ///
    /// This is required for OAuth 2.0 Flow to refresh the access token.
    pub fn client_id(mut self, client_id: &str) -> Self {
        self.config.client_id = Some(client_id.to_string());
        self
    }

    /// Set the client secret for GoogleDrive.
    ///
    /// This is required for OAuth 2.0 Flow with refresh the access token.
    pub fn client_secret(mut self, client_secret: &str) -> Self {
        self.config.client_secret = Some(client_secret.to_string());
        self
    }

    /// Set the OAuth 2.0 scope to request when obtaining a Drive access token.
    ///
    /// The default is `https://www.googleapis.com/auth/drive`.
    pub fn scope(mut self, scope: &str) -> Self {
        self.config.scope = Some(scope.to_string());
        self
    }

    /// Set base64-encoded Google credentials JSON.
    pub fn credential(mut self, credential: &str) -> Self {
        self.config.credential = Some(credential.to_string());
        self
    }

    /// Set the path to a local Google credentials JSON file on native targets.
    pub fn credential_path(mut self, path: &str) -> Self {
        self.config.credential_path = Some(path.to_string());
        self
    }

    /// Use a custom Google credential provider in place of the configured sources.
    ///
    /// The provider must return a credential when an operation needs to sign a
    /// request. Implement it against [`opendal_core::reqsign_core`] and
    /// [`crate::reqsign_google`] to use the same types as this service.
    pub fn credential_provider(
        mut self,
        provider: impl ProvideCredential<Credential = Credential> + 'static,
    ) -> Self {
        self.credential_provider = Some(Arc::new(provider));
        self
    }
}

impl Builder for GdriveBuilder {
    type Config = GdriveConfig;

    fn build(self) -> Result<impl Service> {
        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        let info = ServiceInfo::new(GDRIVE_SCHEME, &root, "");
        let capability = Capability {
            stat: true,
            stat_with_version: true,

            read: true,
            read_with_version: true,
            read_with_suffix: true,

            list: true,
            list_with_recursive: true,

            write: true,
            write_can_multi: true,

            create_dir: true,
            delete: true,
            delete_with_recursive: true,
            rename: true,
            copy: true,

            shared: true,

            ..Default::default()
        };

        let token_provider: Option<Arc<dyn ProvideCredentialDyn<Credential = Credential>>> =
            match (self.config.access_token, self.config.refresh_token) {
                (Some(access_token), None) => {
                    Some(Arc::new(TokenCredentialProvider::new(access_token)))
                }
                (None, Some(refresh_token)) => {
                    let client_id = self.config.client_id.ok_or_else(|| {
                        Error::new(
                            ErrorKind::ConfigInvalid,
                            "client_id must be set when refresh_token is set",
                        )
                        .with_context("service", GDRIVE_SCHEME)
                    })?;
                    let client_secret = self.config.client_secret.ok_or_else(|| {
                        Error::new(
                            ErrorKind::ConfigInvalid,
                            "client_secret must be set when refresh_token is set",
                        )
                        .with_context("service", GDRIVE_SCHEME)
                    })?;

                    Some(Arc::new(AuthorizedUserCredentialProvider::new(
                        OAuth2Credentials {
                            client_id,
                            client_secret,
                            refresh_token,
                        },
                    )))
                }
                (Some(_), Some(_)) => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "access_token and refresh_token cannot be set at the same time",
                    )
                    .with_context("service", GDRIVE_SCHEME));
                }
                (None, None) => None,
            };

        let scope = self
            .config
            .scope
            .filter(|scope| !scope.is_empty())
            .unwrap_or_else(|| DEFAULT_SCOPE.to_string());
        let credential_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>> =
            if let Some(provider) = self.credential_provider.or(token_provider) {
                provider
            } else if let Some(content) = self.config.credential {
                let provider = StaticCredentialProvider::from_base64(content).map_err(|err| {
                    Error::new(ErrorKind::ConfigInvalid, "invalid base64 credential")
                        .with_context("service", GDRIVE_SCHEME)
                        .set_source(err)
                })?;
                Arc::new(provider.with_scope(&scope))
            } else if let Some(path) = self.config.credential_path {
                Arc::new(FileCredentialProvider::new(path).with_scope(&scope))
            } else {
                let provider = DefaultCredentialProvider::builder()
                    .vm_metadata(VmMetadataCredentialProvider::new().with_scope(&scope));
                #[cfg(not(target_arch = "wasm32"))]
                let provider = provider
                    .env(EnvCredentialProvider::new().with_scope(&scope))
                    .well_known(WellKnownCredentialProvider::new().with_scope(&scope));
                #[cfg(target_arch = "wasm32")]
                let provider = provider.no_env().no_well_known();
                Arc::new(provider.build())
            };
        let auth = Arc::new(GdriveAuth::new(credential_provider, scope));
        let drive_id = self.config.drive_id.filter(|v| !v.is_empty());

        Ok(GdriveBackend {
            core: Arc::new(GdriveCore {
                info,
                capability,
                root,
                drive_id: drive_id.clone(),
                auth: auth.clone(),
                path_index: GdrivePathIndex::new(GdrivePathQuery::new(auth, drive_id)),
                recent_entries: Mutex::default(),
            }),
        })
    }
}

#[derive(Clone, Debug)]
pub struct GdriveBackend {
    pub core: Arc<GdriveCore>,
}

/// Lister type that supports both recursive and non-recursive listing
pub type GdriveListers = TwoWays<oio::PageLister<GdriveLister>, GdriveFlatLister>;

impl Service for GdriveBackend {
    type Reader = oio::StreamReader<GdriveReader>;
    type Writer = GdriveWriter;
    type Lister = GdriveListers;
    type Deleter = oio::OneShotDeleter<GdriveDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        _args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let path = build_absolute_path(&self.core.root, path);
        let dir_id = self.core.ensure_dir(ctx, &path).await?;
        let metadata = MetadataBuilder::dir().build();

        self.core.cache_dir_id(&path, &dir_id).await;
        self.core.record_recent_upsert(&path, metadata).await;

        Ok(RpCreateDir::default())
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        let version = args.version();
        if matches!(version, Some("" | "." | "..")) {
            return Err(Error::new(
                ErrorKind::NotFound,
                "invalid Google Drive revision ID",
            ));
        }
        let path = build_absolute_path(&self.core.root, path);

        match self.core.recent_entry_for_path(&path).await {
            GdriveRecentPathState::Present(metadata) => {
                if version.is_none() && metadata.mode().is_dir() && path.ends_with('/') {
                    return Ok(RpStat::new(*metadata));
                }
            }
            GdriveRecentPathState::Deleted => {
                return Err(Error::new(
                    ErrorKind::NotFound,
                    format!("path not found: {path}"),
                ));
            }
            GdriveRecentPathState::Missing => {}
        }

        let mut file_id = match self.core.resolve_path(ctx, &path).await? {
            Some(id) => id,
            None => match self.core.resolve_path_after_refresh(ctx, &path).await? {
                Some(id) => id,
                None => {
                    return Err(Error::new(
                        ErrorKind::NotFound,
                        format!("path not found: {path}"),
                    ));
                }
            },
        };
        let stat_by_id = async |file_id: &str| match version {
            Some(revision_id) => {
                self.core
                    .gdrive_stat_revision_by_id(ctx, file_id, revision_id)
                    .await
            }
            None => self.core.gdrive_stat_by_id(ctx, file_id).await,
        };
        let mut resp = stat_by_id(&file_id).await?;

        if resp.status() == StatusCode::NOT_FOUND {
            file_id = self
                .core
                .resolve_path_after_refresh(ctx, &path)
                .await?
                .ok_or(Error::new(
                    ErrorKind::NotFound,
                    format!("path not found: {path}"),
                ))?;
            resp = stat_by_id(&file_id).await?;
        }

        if resp.status() != StatusCode::OK {
            let operation = if version.is_some() {
                ServiceOperation("GetRevision")
            } else {
                ServiceOperation("GetFile")
            };
            return Err(parse_error(ErrorContext::new(operation), resp));
        }

        let body = resp.into_body();
        let metadata = if version.is_some() {
            let revision: GdriveRevision =
                serde_json::from_reader(body.reader()).map_err(new_json_deserialize_error)?;
            revision.into_metadata()?
        } else {
            let file: GdriveFile =
                serde_json::from_reader(body.reader()).map_err(new_json_deserialize_error)?;
            metadata_from_gdrive_file(&file)?
        };
        Ok(RpStat::new(metadata))
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        // These values cannot address a revision as a URL path segment.
        if matches!(args.version(), Some("" | "." | "..")) {
            return Err(Error::new(
                ErrorKind::NotFound,
                "invalid Google Drive revision ID",
            ));
        }

        Ok(oio::StreamReader::new(GdriveReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, _: OpWrite) -> Result<Self::Writer> {
        let path = build_absolute_path(&self.core.root, path);
        Ok(GdriveWriter::new(
            self.core.clone(),
            ctx.clone(),
            path,
            None,
        ))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        let output: oio::OneShotDeleter<GdriveDeleter> = {
            Ok(oio::OneShotDeleter::new(GdriveDeleter::new(
                self.core.clone(),
                ctx.clone(),
            )))
        }?;

        Ok(output)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let output: GdriveListers = {
            let path = build_absolute_path(&self.core.root, path);

            if args.recursive() {
                // Use optimized batch-query recursive lister
                let l = GdriveFlatLister::new(path, self.core.clone(), ctx.clone());
                Ok(TwoWays::Two(l))
            } else {
                // Use standard page-based lister for non-recursive
                let l = GdriveLister::new(path, self.core.clone(), ctx.clone());
                Ok(TwoWays::One(oio::PageLister::new(l)))
            }
        }?;

        Ok(output)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        _args: OpCopy,
    ) -> Result<Self::Copier> {
        let core = self.core.clone();
        let ctx = ctx.clone();
        let from = from.to_string();
        let to = to.to_string();

        Ok(oio::OneShotCopier::new(async move {
            let source = build_absolute_path(&core.root, &from);
            let target = build_absolute_path(&core.root, &to);
            let resp = core.gdrive_copy(&ctx, &from, &to).await?;

            match resp.status() {
                StatusCode::OK => {
                    let body = resp.into_body();
                    let meta: GdriveFile = serde_json::from_reader(body.reader())
                        .map_err(new_json_deserialize_error)?;

                    let to_path = build_absolute_path(&core.root, &to);
                    let is_dir = meta.mime_type == "application/vnd.google-apps.folder";
                    let metadata = if is_dir {
                        MetadataBuilder::dir()
                    } else {
                        let size = meta.size.as_deref().ok_or_else(|| {
                            Error::new(
                                ErrorKind::Unexpected,
                                "gdrive copy response does not contain file size",
                            )
                        })?;
                        MetadataBuilder::file(size.parse::<u64>().map_err(|e| {
                            Error::new(ErrorKind::Unexpected, "parse content length").set_source(e)
                        })?)
                    };

                    if is_dir {
                        core.cache_dir_id(&to_path, &meta.id).await;
                    } else {
                        core.cache_file_id(&to_path, &meta.id).await;
                    }
                    let metadata = metadata.build();
                    core.record_recent_upsert(&to_path, metadata.clone()).await;

                    Ok(metadata)
                }
                StatusCode::NOT_FOUND => {
                    core.refresh_path(&source).await;
                    core.refresh_path(&target).await;
                    let resp = core.gdrive_copy(&ctx, &from, &to).await?;
                    match resp.status() {
                        StatusCode::OK => {
                            let body = resp.into_body();
                            let meta: GdriveFile = serde_json::from_reader(body.reader())
                                .map_err(new_json_deserialize_error)?;

                            let to_path = build_absolute_path(&core.root, &to);
                            let is_dir = meta.mime_type == "application/vnd.google-apps.folder";
                            let metadata = if is_dir {
                                MetadataBuilder::dir()
                            } else {
                                let size = meta.size.as_deref().ok_or_else(|| {
                                    Error::new(
                                        ErrorKind::Unexpected,
                                        "gdrive copy response does not contain file size",
                                    )
                                })?;
                                MetadataBuilder::file(size.parse::<u64>().map_err(|e| {
                                    Error::new(ErrorKind::Unexpected, "parse content length")
                                        .set_source(e)
                                })?)
                            };

                            if is_dir {
                                core.cache_dir_id(&to_path, &meta.id).await;
                            } else {
                                core.cache_file_id(&to_path, &meta.id).await;
                            }
                            let metadata = metadata.build();
                            core.record_recent_upsert(&to_path, metadata.clone()).await;

                            Ok(metadata)
                        }
                        _ => Err(parse_error(
                            ErrorContext::new(ServiceOperation("CopyFile")),
                            resp,
                        )),
                    }
                }
                _ => Err(parse_error(
                    ErrorContext::new(ServiceOperation("CopyFile")),
                    resp,
                )),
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
        let source = build_absolute_path(&self.core.root, from);
        let target = build_absolute_path(&self.core.root, to);

        // rename will overwrite `to`, delete it if exist
        self.core.trash_path_if_exists(ctx, &target).await?;

        let resp = self
            .core
            .gdrive_patch_metadata_request(ctx, &source, &target)
            .await?;

        let status = resp.status();

        match status {
            StatusCode::OK => {
                let body = resp.into_body();
                let meta: GdriveFile =
                    serde_json::from_reader(body.reader()).map_err(new_json_deserialize_error)?;

                let source_path = if meta.mime_type == "application/vnd.google-apps.folder" {
                    normalize_dir_path(&build_absolute_path(&self.core.root, from))
                } else {
                    build_absolute_path(&self.core.root, from)
                };
                let target_path = if meta.mime_type == "application/vnd.google-apps.folder" {
                    normalize_dir_path(&build_absolute_path(&self.core.root, to))
                } else {
                    build_absolute_path(&self.core.root, to)
                };
                let is_dir = meta.mime_type == "application/vnd.google-apps.folder";
                let metadata = metadata_from_gdrive_file(&meta)?;

                if is_dir {
                    self.core.invalidate_dir_id(&source_path).await;
                    self.core.cache_dir_id(&target_path, &meta.id).await;
                } else {
                    self.core.invalidate_file_id(&source_path).await;
                    self.core.cache_file_id(&target_path, &meta.id).await;
                }
                self.core
                    .record_recent_delete(
                        &source_path,
                        if is_dir {
                            EntryMode::DIR
                        } else {
                            EntryMode::FILE
                        },
                    )
                    .await;
                self.core.record_recent_upsert(&target_path, metadata).await;

                Ok(RpRename::default())
            }
            StatusCode::NOT_FOUND => {
                self.core.refresh_path(&source).await;
                self.core.refresh_path(&target).await;

                let resp = self
                    .core
                    .gdrive_patch_metadata_request(ctx, &source, &target)
                    .await?;

                if resp.status() != StatusCode::OK {
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("MoveFile")),
                        resp,
                    ));
                }

                let body = resp.into_body();
                let meta: GdriveFile =
                    serde_json::from_reader(body.reader()).map_err(new_json_deserialize_error)?;

                let source_path = if meta.mime_type == "application/vnd.google-apps.folder" {
                    normalize_dir_path(&build_absolute_path(&self.core.root, from))
                } else {
                    build_absolute_path(&self.core.root, from)
                };
                let target_path = if meta.mime_type == "application/vnd.google-apps.folder" {
                    normalize_dir_path(&build_absolute_path(&self.core.root, to))
                } else {
                    build_absolute_path(&self.core.root, to)
                };
                let is_dir = meta.mime_type == "application/vnd.google-apps.folder";
                let metadata = metadata_from_gdrive_file(&meta)?;

                if is_dir {
                    self.core.invalidate_dir_id(&source_path).await;
                    self.core.cache_dir_id(&target_path, &meta.id).await;
                } else {
                    self.core.invalidate_file_id(&source_path).await;
                    self.core.cache_file_id(&target_path, &meta.id).await;
                }
                self.core
                    .record_recent_delete(
                        &source_path,
                        if is_dir {
                            EntryMode::DIR
                        } else {
                            EntryMode::FILE
                        },
                    )
                    .await;
                self.core.record_recent_upsert(&target_path, metadata).await;

                Ok(RpRename::default())
            }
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
