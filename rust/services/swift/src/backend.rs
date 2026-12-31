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
use reqsign_core::ProvideCredential;
use reqsign_core::ProvideCredentialDyn;
use reqsign_openstack_keystone::Credential;
use reqsign_openstack_keystone::KeystoneCredentialProvider;
use reqsign_openstack_keystone::StaticCredentialProvider;

use super::SWIFT_SCHEME;
use super::SwiftConfig;
use super::core::parse_error;
use super::core::*;
use super::deleter::SwiftDeleter;
use super::lister::SwiftLister;
use super::reader::*;
use super::writer::SwiftWriter;
use opendal_core::raw::*;
use opendal_core::*;

/// [OpenStack Swift](https://docs.openstack.org/api-ref/object-store/#)'s REST API support.
/// For more information about swift-compatible services, refer to [Compatible Services](#compatible-services).
#[doc = include_str!("docs.md")]
#[doc = include_str!("compatible_services.md")]
#[derive(Default)]
pub struct SwiftBuilder {
    pub(super) config: SwiftConfig,
    pub(super) credential_provider: Option<Arc<dyn ProvideCredentialDyn<Credential = Credential>>>,
}

impl Debug for SwiftBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SwiftBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl SwiftBuilder {
    /// Set the remote address of this backend
    ///
    /// Endpoints should be full uri, e.g.
    ///
    /// - `http://127.0.0.1:8080/v1/AUTH_test`
    /// - `http://192.168.66.88:8080/swift/v1`
    /// - `https://openstack-controller.example.com:8080/v1/ccount`
    ///
    /// If user inputs endpoint without scheme, we will
    /// prepend `https://` to it.
    ///
    /// With Keystone authentication, omitting the endpoint selects the public
    /// object-store endpoint from the service catalog.
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        self.config.endpoint = if endpoint.is_empty() {
            None
        } else {
            Some(endpoint.trim_end_matches('/').to_string())
        };
        self
    }

    /// Set container of this backend.
    ///
    /// All operations will happen under this container. It is required. e.g. `snapshots`
    pub fn container(mut self, container: &str) -> Self {
        self.config.container = if container.is_empty() {
            None
        } else {
            Some(container.trim_end_matches('/').to_string())
        };
        self
    }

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

    /// Set a pre-issued Swift token for an explicitly configured endpoint.
    ///
    /// A configured Keystone identity URL or a custom credential chain takes
    /// precedence.
    pub fn token(mut self, token: &str) -> Self {
        if !token.is_empty() {
            self.config.token = Some(token.to_string());
        }
        self
    }

    /// Select Keystone v3 authentication with an identity URL such as
    /// `https://keystone.example.com/v3`.
    pub fn auth_url(mut self, auth_url: &str) -> Self {
        if !auth_url.is_empty() {
            self.config.auth_url = Some(auth_url.to_string());
        }
        self
    }

    /// Set the Keystone v3 username.
    pub fn username(mut self, username: &str) -> Self {
        if !username.is_empty() {
            self.config.username = Some(username.to_string());
        }
        self
    }

    /// Set the Keystone v3 password.
    pub fn password(mut self, password: &str) -> Self {
        if !password.is_empty() {
            self.config.password = Some(password.to_string());
        }
        self
    }

    /// Set the Keystone user domain name. Defaults to `Default`.
    pub fn user_domain_name(mut self, name: &str) -> Self {
        if !name.is_empty() {
            self.config.user_domain_name = Some(name.to_string());
        }
        self
    }

    /// Set the Keystone project name for project-scoped authentication.
    pub fn project_name(mut self, name: &str) -> Self {
        if !name.is_empty() {
            self.config.project_name = Some(name.to_string());
        }
        self
    }

    /// Set the Keystone project domain name. Defaults to `Default`.
    pub fn project_domain_name(mut self, name: &str) -> Self {
        if !name.is_empty() {
            self.config.project_domain_name = Some(name.to_string());
        }
        self
    }

    /// Use a custom credential provider or chain in place of the configured
    /// token or Keystone identity options.
    ///
    /// The last call wins. If the endpoint is omitted, the credentials must
    /// include a public object-store endpoint in their service catalog.
    /// Use the types from [`opendal_reqsign::reqsign_core`] and
    /// [`crate::reqsign_openstack_keystone`].
    pub fn credential_provider(
        mut self,
        provider: impl ProvideCredential<Credential = Credential> + 'static,
    ) -> Self {
        self.credential_provider = Some(Arc::new(provider));
        self
    }

    /// Set the TempURL key for generating presigned URLs.
    ///
    /// This should match the `X-Account-Meta-Temp-URL-Key` or
    /// `X-Container-Meta-Temp-URL-Key` value configured on the Swift
    /// account or container.
    pub fn temp_url_key(mut self, key: &str) -> Self {
        if !key.is_empty() {
            self.config.temp_url_key = Some(key.to_string());
        }
        self
    }

    /// Set the hash algorithm for TempURL signing.
    ///
    /// Supported values: `sha1`, `sha256`, `sha512`. Defaults to `sha256`.
    /// The cluster must have the chosen algorithm in its
    /// `tempurl.allowed_digests` (check `GET /info`).
    pub fn temp_url_hash_algorithm(mut self, algo: &str) -> Self {
        if !algo.is_empty() {
            self.config.temp_url_hash_algorithm = Some(algo.to_string());
        }
        self
    }
}

impl Builder for SwiftBuilder {
    type Config = SwiftConfig;

    /// Build a SwiftBackend.
    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {:?}", self);

        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        let auth_url = self.config.auth_url.filter(|url| !url.is_empty());
        if let Some(auth_url) = &auth_url {
            parse_http_endpoint(auth_url, None)?;
        }
        let endpoint = match self.config.endpoint {
            Some(endpoint) => {
                parse_http_endpoint(&endpoint, Some(http::uri::Scheme::HTTP))?;
                let endpoint = endpoint.trim_end_matches('/');
                if endpoint
                    .split_once("://")
                    .is_some_and(|(scheme, _)| !scheme.contains('/'))
                {
                    Some(endpoint.to_string())
                } else {
                    Some(format!("https://{endpoint}"))
                }
            }
            None => None,
        };

        let container = match self.config.container {
            Some(container) => container,
            None => {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "missing container for Swift",
                ));
            }
        };

        let credential_provider: Option<Arc<dyn ProvideCredentialDyn<Credential = Credential>>> =
            if let Some(provider) = self.credential_provider {
                Some(provider)
            } else if let Some(auth_url) = auth_url {
                let (Some(username), Some(password), Some(project_name)) = (
                    self.config.username.filter(|name| !name.is_empty()),
                    self.config.password.filter(|value| !value.is_empty()),
                    self.config.project_name.filter(|name| !name.is_empty()),
                ) else {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "Keystone v3 authentication requires username, password, and project_name",
                    ));
                };
                let user_domain = self
                    .config
                    .user_domain_name
                    .filter(|name| !name.is_empty())
                    .unwrap_or_else(|| "Default".to_string());
                let project_domain = self
                    .config
                    .project_domain_name
                    .filter(|name| !name.is_empty())
                    .unwrap_or_else(|| "Default".to_string());
                Some(Arc::new(
                    KeystoneCredentialProvider::new(auth_url)
                        .with_username(username)
                        .with_password(password)
                        .with_user_domain_name(user_domain)
                        .with_project_name(project_name)
                        .with_project_domain_name(project_domain),
                ))
            } else {
                if endpoint.is_none() {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "missing endpoint for Swift",
                    ));
                }
                self.config
                    .token
                    .filter(|token| !token.is_empty())
                    .map(|token| Arc::new(StaticCredentialProvider::new(token)) as Arc<_>)
            };
        let temp_url_key = self.config.temp_url_key.unwrap_or_default();
        let has_temp_url_key = !temp_url_key.is_empty();
        let temp_url_hash_algorithm = match &self.config.temp_url_hash_algorithm {
            Some(algo) => TempUrlHashAlgorithm::from_str_opt(algo)?,
            None => TempUrlHashAlgorithm::Sha256,
        };

        Ok(SwiftBackend {
            core: Arc::new(SwiftCore {
                info: ServiceInfo::new(SWIFT_SCHEME, &root, ""),
                capability: Capability::new()
                    .with_stat(true)
                    .with_stat_with_if_match(true)
                    .with_stat_with_if_none_match(true)
                    .with_stat_with_if_modified_since(true)
                    .with_stat_with_if_unmodified_since(true)
                    .with_read(true)
                    .with_read_with_suffix(true)
                    .with_read_with_if_match(true)
                    .with_read_with_if_none_match(true)
                    .with_read_with_if_modified_since(true)
                    .with_read_with_if_unmodified_since(true)
                    .with_write(true)
                    .with_create_dir(true)
                    .with_write_can_empty(true)
                    .with_write_can_multi(true)
                    .with_write_multi_min_size(Some(5 * 1024 * 1024))
                    .with_write_multi_max_size(Some(5 * 1024 * 1024 * 1024))
                    .with_write_with_user_metadata(true)
                    .with_delete(true)
                    .with_delete_max_size(Some(10000))
                    .with_copy(true)
                    .with_list(true)
                    .with_list_with_recursive(true)
                    .with_list_with_start_after(true)
                    .with_presign_stat(has_temp_url_key)
                    .with_presign_read(has_temp_url_key)
                    .with_presign_write(has_temp_url_key),
                root,
                endpoint,
                container,
                credential_provider,
                signers: HttpTransportCache::new(),
                temp_url_key,
                temp_url_hash_algorithm,
            }),
        })
    }
}

/// Backend for Swift service
#[derive(Debug, Clone)]
pub struct SwiftBackend {
    pub(crate) core: Arc<SwiftCore>,
}

impl Service for SwiftBackend {
    type Reader = oio::StreamReader<SwiftReader>;
    type Writer = oio::MultipartWriter<SwiftWriter>;
    type Lister = oio::PageLister<SwiftLister>;
    type Deleter = oio::BatchDeleter<SwiftDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    fn hints(&self) -> Hints {
        Hints::new()
            .with_shared(true)
            .with_file_and_dir_coexist(true)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        write_empty_dir_marker(self, ctx, path).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        let resp = self.core.swift_get_metadata(ctx, path, &args).await?;

        match resp.status() {
            StatusCode::OK | StatusCode::NO_CONTENT => {
                let headers = resp.headers();
                let mut meta = parse_into_metadata(path, headers)?.into_builder();
                let user_meta = parse_prefixed_headers(headers, "x-object-meta-");
                if !user_meta.is_empty() {
                    meta.user_metadata(user_meta);
                }

                Ok(RpStat::new(meta.build()))
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("ShowObjectMetadata")),
                resp,
            )),
        }
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(SwiftReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let concurrent = args.concurrent();
        let writer = SwiftWriter::new(
            self.core.clone(),
            ctx.clone(),
            args.clone(),
            path.to_string(),
        );
        let w = oio::MultipartWriter::new(ctx.executor().clone(), writer, concurrent);

        Ok(w)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::BatchDeleter::new(
            SwiftDeleter::new(self.core.clone(), ctx.clone()),
            self.core.capability.delete_max_size(),
        ))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let l = SwiftLister::new(
            self.core.clone(),
            ctx.clone(),
            path.to_string(),
            args.recursive(),
            args.limit(),
            args.start_after().map(String::from),
        );

        Ok(oio::PageLister::new(l))
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        let (expire, op) = args.into_parts();
        let mut headers = http::HeaderMap::new();

        let method = match op {
            PresignOperation::Stat(_) => http::Method::HEAD,
            PresignOperation::Read(range, _) => {
                if !range.is_full() {
                    let value = range
                        .to_header()
                        .parse()
                        .expect("byte range must be a valid HTTP header value");
                    headers.insert(http::header::RANGE, value);
                }
                http::Method::GET
            }
            PresignOperation::Write(_) => http::Method::PUT,
            _ => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "presign operation is not supported",
                ));
            }
        };

        let request = self.core.swift_request(ctx).await?;
        let url = self
            .core
            .swift_temp_url(request.endpoint(), &method, path, expire)?;
        let uri: http::Uri = url.parse().map_err(|e| {
            Error::new(ErrorKind::Unexpected, "failed to parse presigned URL").set_source(e)
        })?;

        Ok(RpPresign::new(PresignedRequest::new(method, uri, headers)))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let core = self.core.clone();
        let ctx = ctx.clone();
        let from = from.to_string();
        let to = to.to_string();

        Ok(oio::OneShotCopier::new(async move {
            let source_size = match args.source_content_length_hint() {
                Some(size) => size,
                None => {
                    let mut options = options::StatOptions::default();
                    options.version = args.source_version().map(str::to_owned);
                    let stat_args: OpStat = options.into();
                    let resp = core.swift_get_metadata(&ctx, &from, &stat_args).await?;
                    match resp.status() {
                        StatusCode::OK | StatusCode::NO_CONTENT => {
                            parse_into_metadata(&from, resp.headers())?.content_length()
                        }
                        _ => {
                            return Err(parse_error(
                                ErrorContext::new(ServiceOperation("ShowObjectMetadata")),
                                resp,
                            ));
                        }
                    }
                }
            };
            // cannot copy objects larger than 5 GB.
            // Reference: https://docs.openstack.org/api-ref/object-store/#copy-object
            let resp = core.swift_copy(&ctx, &from, &to).await?;

            let status = resp.status();

            match status {
                StatusCode::CREATED | StatusCode::OK => {
                    Ok(MetadataBuilder::file(source_size).build())
                }
                _ => Err(parse_error(
                    ErrorContext::new(ServiceOperation("CopyObject")),
                    resp,
                )),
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_handles_endpoint_scheme_prefix() {
        let http_host = SwiftBuilder::default()
            .endpoint("http-proxy.example.com/v1/AUTH_test/")
            .container("photos")
            .root("/albums")
            .build()
            .unwrap();
        assert_eq!(http_host.info().scheme(), SWIFT_SCHEME);
        assert_eq!(http_host.info().root().as_ref(), "/albums/");

        let cfg = SwiftConfig {
            endpoint: Some("http-proxy.example.com/v1/AUTH_test/".to_string()),
            container: Some("photos".to_string()),
            temp_url_key: Some("secret".to_string()),
            ..Default::default()
        };
        let op = Operator::from_config(cfg).unwrap();

        // Verify the built endpoint URL actually has https:// prepended via presign.
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let req = rt
            .block_on(op.presign_read("pic.jpg", std::time::Duration::from_secs(60)))
            .unwrap();
        assert!(
            req.uri()
                .to_string()
                .starts_with("https://http-proxy.example.com/v1/AUTH_test/photos/pic.jpg?")
        );

        let routed = SwiftConfig {
            endpoint: Some("proxy.example:9443/route/https://origin.example".into()),
            auth_url: Some(String::new()),
            container: Some("photos".into()),
            temp_url_key: Some("secret".into()),
            ..Default::default()
        };
        let op = Operator::from_config(routed.clone()).unwrap();
        let req = rt
            .block_on(op.presign_read("pic.jpg", std::time::Duration::from_secs(60)))
            .unwrap();
        assert_eq!(req.uri().scheme_str(), Some("https"));
        assert_eq!(req.uri().authority().unwrap(), "proxy.example:9443");
        assert_eq!(
            req.uri().path(),
            "/route/https://origin.example/photos/pic.jpg"
        );
        let missing = SwiftConfig {
            endpoint: None,
            ..routed
        };
        assert_eq!(
            Operator::from_config(missing).unwrap_err().kind(),
            ErrorKind::ConfigInvalid
        );

        let http_cfg = SwiftConfig {
            endpoint: Some("http://127.0.0.1:8080/v1/AUTH_test/".to_string()),
            container: Some("photos".to_string()),
            temp_url_key: Some("secret".to_string()),
            ..Default::default()
        };
        let http_op = Operator::from_config(http_cfg).unwrap();
        let http_req = rt
            .block_on(http_op.presign_read("pic.jpg", std::time::Duration::from_secs(60)))
            .unwrap();
        assert!(
            http_req
                .uri()
                .to_string()
                .starts_with("http://127.0.0.1:8080/v1/AUTH_test/photos/pic.jpg?")
        );
    }
}
