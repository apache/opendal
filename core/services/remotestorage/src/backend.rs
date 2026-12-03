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

use super::REMOTESTORAGE_SCHEME;
use super::config::RemoteStorageConfig;
use super::core::RemoteStorageCore;
use super::core::parse_error;
use super::deleter::RemoteStorageDeleter;
use super::lister::RemoteStorageLister;
use super::reader::RemoteStorageReader;
use super::writer::RemoteStorageWriter;
use opendal_core::raw::*;
use opendal_core::*;

#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct RemoteStorageBuilder {
    pub(super) config: RemoteStorageConfig,
}

impl Debug for RemoteStorageBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteStorageBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl RemoteStorageBuilder {
    /// Set the storage root URL of the user's account.
    ///
    /// This is the `href` of the `remotestorage` link in the user's
    /// WebFinger record, for example `https://storage.example.com/alice`.
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        self.config.endpoint = if endpoint.is_empty() {
            None
        } else {
            Some(endpoint.to_string())
        };
        self
    }

    /// Set the OAuth bearer token granted by the user's storage server.
    ///
    /// The token's scope limits which folders the service can access.
    pub fn token(mut self, token: &str) -> Self {
        if !token.is_empty() {
            self.config.token = Some(token.to_string());
        }
        self
    }

    /// Set the origin of the application the token was granted to.
    ///
    /// The service sends it as the `Origin` header on every request. Servers
    /// such as armadietto reject a token with 401 unless the request comes
    /// from the origin of the `redirect_uri` the token was granted to.
    ///
    /// For example: `https://app.example.com`
    pub fn origin(mut self, origin: &str) -> Self {
        self.config.origin = if origin.is_empty() {
            None
        } else {
            Some(origin.to_string())
        };
        self
    }

    /// Set the root path inside the storage.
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
}

impl Builder for RemoteStorageBuilder {
    type Config = RemoteStorageConfig;

    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {self:?}");

        let Some(endpoint) = self.config.endpoint.as_deref() else {
            return Err(Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")
                .with_context("service", REMOTESTORAGE_SCHEME));
        };
        let uri = endpoint.parse::<http::Uri>().map_err(|err| {
            Error::new(ErrorKind::ConfigInvalid, "endpoint is invalid")
                .with_context("service", REMOTESTORAGE_SCHEME)
                .set_source(err)
        })?;
        let is_http_scheme = matches!(
            uri.scheme(),
            Some(scheme)
                if *scheme == http::uri::Scheme::HTTP || *scheme == http::uri::Scheme::HTTPS
        );
        if !is_http_scheme
            || uri.host().is_none_or(str::is_empty)
            || uri.query().is_some()
            || endpoint.contains('#')
        {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "endpoint must be an http or https URL with a host and no query or fragment",
            )
            .with_context("service", REMOTESTORAGE_SCHEME));
        }
        let endpoint = endpoint.trim_end_matches('/').to_string();

        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        let authorization = self
            .config
            .token
            .as_deref()
            .map(format_authorization_by_bearer)
            .transpose()?;

        let origin = match self.config.origin.as_deref() {
            None => None,
            Some(origin) => {
                let uri = origin.parse::<http::Uri>().ok();
                let is_origin = uri.as_ref().is_some_and(|uri| {
                    matches!(uri.scheme_str(), Some("http" | "https"))
                        && uri.host().is_some_and(|host| !host.is_empty())
                        && matches!(uri.path(), "" | "/")
                        && uri.query().is_none()
                });
                if !is_origin {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "origin must be a scheme and host such as https://app.example.com",
                    )
                    .with_context("service", REMOTESTORAGE_SCHEME));
                }
                Some(origin.trim_end_matches('/').to_string())
            }
        };

        let capability = Capability::new()
            .with_stat(true)
            .with_read(true)
            .with_read_with_suffix(true)
            // The specification defines conditional GET for If-None-Match
            // only; servers ignore If-Match on GET.
            .with_read_with_if_none_match(true)
            .with_write(true)
            .with_write_can_empty(true)
            .with_delete(true)
            .with_list(true);

        Ok(RemoteStorageBackend {
            core: Arc::new(RemoteStorageCore {
                info: ServiceInfo::new(REMOTESTORAGE_SCHEME, &root, ""),
                capability,
                endpoint,
                root,
                authorization,
                origin,
            }),
        })
    }
}

#[derive(Clone, Debug)]
pub struct RemoteStorageBackend {
    pub(crate) core: Arc<RemoteStorageCore>,
}

impl Service for RemoteStorageBackend {
    type Reader = oio::StreamReader<RemoteStorageReader>;
    type Writer = oio::OneShotWriter<RemoteStorageWriter>;
    type Lister = oio::PageLister<RemoteStorageLister>;
    type Deleter = oio::OneShotDeleter<RemoteStorageDeleter>;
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
        _ctx: &OperationContext,
        _path: &str,
        _args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "remoteStorage folders exist only while they contain documents",
        ))
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, _args: OpStat) -> Result<RpStat> {
        if path == "/" {
            return Ok(RpStat::new(MetadataBuilder::dir().build()));
        }

        // A folder exists while it contains at least one document, and an
        // empty or missing folder lists no items.
        if let Some(document) = path.strip_suffix('/') {
            let desc = match self.core.list_folder(ctx, Operation::Stat, path).await {
                Ok(desc) => desc,
                Err(err) => {
                    // Some servers return a conflict for a folder request on a document.
                    if err.kind() == ErrorKind::Conflict
                        && self
                            .core
                            .head(ctx, document)
                            .await
                            .is_ok_and(|resp| resp.status() == StatusCode::OK)
                    {
                        return Err(Error::new(
                            ErrorKind::NotFound,
                            "remoteStorage path is a document",
                        )
                        .set_source(err));
                    }
                    return Err(err);
                }
            };
            return if desc.items.is_empty() {
                Err(Error::new(
                    ErrorKind::NotFound,
                    "remoteStorage folder is empty",
                ))
            } else {
                Ok(RpStat::new(MetadataBuilder::dir().build()))
            };
        }

        let resp = self.core.head(ctx, path).await?;
        match resp.status() {
            StatusCode::OK => parse_into_metadata(path, resp.headers()).map(RpStat::new),
            _ => Err(parse_error(ServiceOperation("Head"), resp)),
        }
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(RemoteStorageReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        Ok(oio::OneShotWriter::new(RemoteStorageWriter::new(
            self.core.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(RemoteStorageDeleter::new(
            self.core.clone(),
            ctx.clone(),
        )))
    }

    fn list(&self, ctx: &OperationContext, path: &str, _args: OpList) -> Result<Self::Lister> {
        Ok(oio::PageLister::new(RemoteStorageLister::new(
            self.core.clone(),
            ctx.clone(),
            path,
        )))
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
            "remoteStorage has no server-side copy",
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
            "remoteStorage has no server-side move",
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

#[cfg(test)]
mod tests {
    use super::*;

    fn builder() -> RemoteStorageBuilder {
        RemoteStorageBuilder::default().endpoint("https://storage.example.com/alice")
    }

    #[test]
    fn build_accepts_origin_with_scheme_and_host() {
        for origin in [
            "https://app.example.com",
            "https://app.example.com/",
            "http://127.0.0.1:8080",
        ] {
            assert!(builder().origin(origin).build().is_ok(), "origin={origin}");
        }
    }

    #[test]
    fn build_rejects_origin_that_is_not_scheme_and_host() {
        for origin in [
            "app.example.com",
            "ftp://app.example.com",
            "https://app.example.com/path",
            "https://app.example.com?x=1",
        ] {
            let err = builder()
                .origin(origin)
                .build()
                .err()
                .unwrap_or_else(|| panic!("origin `{origin}` must be rejected"));
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid, "origin={origin}");
        }
    }
}
