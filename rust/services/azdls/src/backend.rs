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
use reqsign_azure_storage::ClientSecretCredentialProvider;
use reqsign_azure_storage::Credential;
use reqsign_azure_storage::DefaultCredentialProvider;
use reqsign_azure_storage::RequestSigner;
use reqsign_azure_storage::StaticCredentialProvider;
#[cfg(not(target_arch = "wasm32"))]
use reqsign_command_execute_tokio::TokioCommandExecute;
use reqsign_core::OsEnv;
use reqsign_core::ProvideCredential;
use reqsign_core::ProvideCredentialChain;
use reqsign_core::ProvideCredentialDyn;
use reqsign_file_read_tokio::TokioFileRead;

use super::AZDLS_SCHEME;
use super::config::AzdlsConfig;
use super::core::DIRECTORY;
use super::core::parse_error;
use super::core::{AzdlsCore, ErrorContext};
use super::deleter::AzdlsDeleter;
use super::lister::AzdlsLister;
use super::reader::*;
use super::writer::AzdlsLazyPositionWriter;
use super::writer::AzdlsWriter;
use super::writer::AzdlsWriters;
use opendal_core::raw::*;
use opendal_core::*;
use opendal_service_azure_common::{
    AzureStorageConfig as AzureConnectionConfig, AzureStorageService,
    azure_account_name_from_endpoint, azure_config_from_connection_string,
};

impl From<AzureConnectionConfig> for AzdlsConfig {
    fn from(config: AzureConnectionConfig) -> Self {
        AzdlsConfig {
            endpoint: config.endpoint,
            account_name: config.account_name,
            account_key: config.account_key,
            client_secret: config.client_secret,
            tenant_id: config.tenant_id,
            client_id: config.client_id,
            sas_token: config.sas_token,
            authority_host: config.authority_host,
            ..Default::default()
        }
    }
}

/// Azure Data Lake Storage Gen2 Support.
#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct AzdlsBuilder {
    pub(super) config: AzdlsConfig,
    pub(super) credential_provider: Option<Arc<dyn ProvideCredentialDyn<Credential = Credential>>>,
}

impl Debug for AzdlsBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzdlsBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl AzdlsBuilder {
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

    /// Set filesystem name of this backend.
    pub fn filesystem(mut self, filesystem: &str) -> Self {
        self.config.filesystem = filesystem.to_string();

        self
    }

    /// Set endpoint of this backend.
    ///
    /// Endpoint must be full uri, e.g.
    ///
    /// - Azblob: `https://accountname.blob.core.windows.net`
    /// - Azurite: `http://127.0.0.1:10000/devstoreaccount1`
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        if !endpoint.is_empty() {
            // Trim trailing `/` so that we can accept `http://127.0.0.1:9000/`
            self.config.endpoint = Some(endpoint.trim_end_matches('/').to_string());
        }

        self
    }

    /// Set account_name of this backend.
    ///
    /// - If account_name is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    pub fn account_name(mut self, account_name: &str) -> Self {
        if !account_name.is_empty() {
            self.config.account_name = Some(account_name.to_string());
        }

        self
    }

    /// Set account_key of this backend.
    ///
    /// - If account_key is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    pub fn account_key(mut self, account_key: &str) -> Self {
        if !account_key.is_empty() {
            self.config.account_key = Some(account_key.to_string());
        }

        self
    }

    /// Set client_secret of this backend.
    ///
    /// - If client_secret is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    /// - required for client_credentials authentication
    pub fn client_secret(mut self, client_secret: &str) -> Self {
        if !client_secret.is_empty() {
            self.config.client_secret = Some(client_secret.to_string());
        }

        self
    }

    /// Set tenant_id of this backend.
    ///
    /// - If tenant_id is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    /// - required for client_credentials authentication
    pub fn tenant_id(mut self, tenant_id: &str) -> Self {
        if !tenant_id.is_empty() {
            self.config.tenant_id = Some(tenant_id.to_string());
        }

        self
    }

    /// Set client_id of this backend.
    ///
    /// - If client_id is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    /// - required for client_credentials authentication
    pub fn client_id(mut self, client_id: &str) -> Self {
        if !client_id.is_empty() {
            self.config.client_id = Some(client_id.to_string());
        }

        self
    }

    /// Set the sas_token of this backend.
    pub fn sas_token(mut self, sas_token: &str) -> Self {
        if !sas_token.is_empty() {
            self.config.sas_token = Some(sas_token.to_string());
        }

        self
    }

    /// Use a custom credential provider or chain in place of the configured sources.
    ///
    /// The last call wins. The custom provider replaces shared keys, SAS tokens,
    /// client secrets, and default credential discovery.
    /// Use the types from [`opendal_core::reqsign_core`] and
    /// [`crate::reqsign_azure_storage`].
    pub fn credential_provider(
        mut self,
        provider: impl ProvideCredential<Credential = Credential> + 'static,
    ) -> Self {
        self.credential_provider = Some(Arc::new(provider));
        self
    }

    /// Set authority_host of this backend.
    ///
    /// - If authority_host is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    /// - default value: `https://login.microsoftonline.com`
    pub fn authority_host(mut self, authority_host: &str) -> Self {
        if !authority_host.is_empty() {
            self.config.authority_host = Some(authority_host.to_string());
        }

        self
    }

    /// Create a new `AzdlsBuilder` instance from an [Azure Storage connection string][1].
    ///
    /// [1]: https://learn.microsoft.com/en-us/azure/storage/common/storage-configure-connection-string
    ///
    /// # Example
    /// ```
    /// use opendal_core::Builder;
    /// use opendal_service_azdls::Azdls;
    ///
    /// let conn_str = "AccountName=example;DefaultEndpointsProtocol=https;EndpointSuffix=core.windows.net";
    ///
    /// let mut config = Azdls::from_connection_string(&conn_str)
    ///     .unwrap()
    ///     // Add additional configuration if needed
    ///     .filesystem("myFilesystem")
    ///     .client_id("myClientId")
    ///     .client_secret("myClientSecret")
    ///     .tenant_id("myTenantId")
    ///     .build()
    ///     .unwrap();
    /// ```
    pub fn from_connection_string(conn_str: &str) -> Result<Self> {
        let config = azure_config_from_connection_string(conn_str, AzureStorageService::Adls)?;

        Ok(AzdlsConfig::from(config).into_builder())
    }

    /// Enable or disable HNS (Hierarchical Namespace) for this backend.
    pub fn enable_hns(mut self, enable: bool) -> Self {
        self.config.enable_hns = enable;
        self
    }
}

impl Builder for AzdlsBuilder {
    type Config = AzdlsConfig;

    fn build(self) -> Result<impl Service> {
        self.build_backend()
    }
}

impl AzdlsBuilder {
    fn build_backend(self) -> Result<AzdlsBackend> {
        debug!("backend build started: {:?}", self);

        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        // Handle endpoint, region and container name.
        let filesystem = match self.config.filesystem.is_empty() {
            false => Ok(&self.config.filesystem),
            true => Err(Error::new(ErrorKind::ConfigInvalid, "filesystem is empty")
                .with_operation("Builder::build")
                .with_context("service", AZDLS_SCHEME)),
        }?;
        debug!("backend use filesystem {}", filesystem);

        let endpoint = match &self.config.endpoint {
            Some(endpoint) => {
                validate_http_endpoint(endpoint)?;
                Ok(endpoint.trim_end_matches('/').to_string())
            }
            None => Err(Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")
                .with_operation("Builder::build")
                .with_context("service", AZDLS_SCHEME)),
        }?;
        debug!("backend use endpoint {}", endpoint);

        let account_name = self
            .config
            .account_name
            .filter(|name| !name.is_empty())
            .or_else(|| azure_account_name_from_endpoint(&endpoint));
        let account_key = self
            .config
            .account_key
            .as_deref()
            .filter(|key| !key.is_empty());

        let ctx = opendal_core::raw::reqsign_context()
            .with_file_read(TokioFileRead)
            .with_env(OsEnv);
        #[cfg(not(target_arch = "wasm32"))]
        let ctx = ctx.with_command_execute(TokioCommandExecute);

        let tenant_id = self.config.tenant_id.as_deref().filter(|v| !v.is_empty());
        let client_id = self.config.client_id.as_deref().filter(|v| !v.is_empty());
        let client_secret_value = self
            .config
            .client_secret
            .as_deref()
            .filter(|v| !v.is_empty());
        let authority_host = self
            .config
            .authority_host
            .as_deref()
            .filter(|v| !v.is_empty());

        let mut client_secret = ClientSecretCredentialProvider::new();
        if let Some(v) = tenant_id {
            client_secret = client_secret.with_tenant_id(v);
        }
        if let Some(v) = client_id {
            client_secret = client_secret.with_client_id(v);
        }
        if let Some(v) = client_secret_value {
            client_secret = client_secret.with_client_secret(v);
        }
        if let Some(v) = authority_host {
            parse_http_endpoint(v)?;
            client_secret = client_secret.with_authority_host(v);
        }

        let has_explicit_client_secret =
            tenant_id.is_some() && client_id.is_some() && client_secret_value.is_some();
        let mut credential_providers = if has_explicit_client_secret {
            ProvideCredentialChain::new().push(client_secret).push(
                DefaultCredentialProvider::builder()
                    .no_client_secret()
                    .build(),
            )
        } else {
            ProvideCredentialChain::new().push(
                DefaultCredentialProvider::builder()
                    .client_secret(client_secret)
                    .build(),
            )
        };

        if let (Some(account_name), Some(account_key)) = (account_name.as_deref(), account_key) {
            credential_providers = credential_providers.push_front(
                StaticCredentialProvider::new_shared_key(account_name, account_key),
            );
        }
        // Empty placeholders, such as `SharedAccessSignature=` in a connection
        // string, must not shadow the remaining credentials.
        if let Some(sas_token) = self
            .config
            .sas_token
            .as_deref()
            .filter(|token| !token.trim_start_matches('?').is_empty())
        {
            credential_providers =
                credential_providers.push_front(StaticCredentialProvider::new_sas_token(sas_token));
        }

        let sign_ctx = ctx;
        let credential_provider = self
            .credential_provider
            .unwrap_or_else(|| Arc::new(credential_providers));
        let request_signer = Arc::new(RequestSigner::new());

        let info = ServiceInfo::new(AZDLS_SCHEME, &root, filesystem);
        let capability = Capability::new()
            .with_stat(true)
            .with_stat_with_if_match(true)
            .with_stat_with_if_none_match(true)
            .with_stat_with_if_modified_since(true)
            .with_stat_with_if_unmodified_since(true)
            .with_read(true)
            .with_read_with_if_match(true)
            .with_read_with_if_none_match(true)
            .with_read_with_if_modified_since(true)
            .with_read_with_if_unmodified_since(true)
            .with_write(true)
            .with_write_can_append(true)
            .with_write_can_multi(true)
            .with_write_with_if_none_match(true)
            .with_write_with_if_not_exists(true)
            .with_write_with_user_metadata(true)
            .with_create_dir(true)
            .with_delete(true)
            .with_delete_with_if_match(true)
            .with_delete_with_recursive(true)
            .with_rename(true)
            .with_list(true);

        Ok(AzdlsBackend {
            core: Arc::new(AzdlsCore {
                info,
                capability,
                filesystem: self.config.filesystem.clone(),
                root,
                endpoint,
                enable_hns: self.config.enable_hns,
                sign_ctx,
                credential_provider,
                request_signer,
                signers: HttpTransportCache::new(),
            }),
        })
    }
}

/// Backend for Azure Data Lake Storage.
#[derive(Debug, Clone)]
pub struct AzdlsBackend {
    pub(crate) core: Arc<AzdlsCore>,
}

impl Service for AzdlsBackend {
    type Reader = oio::StreamReader<AzdlsReader>;
    type Writer = AzdlsWriters;
    type Lister = oio::PageLister<AzdlsLister>;
    type Deleter = oio::OneShotDeleter<AzdlsDeleter>;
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
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let resp = self
            .core
            .azdls_create(ctx, path, DIRECTORY, &OpWrite::default())
            .await?;

        let status = resp.status();
        match status {
            StatusCode::CREATED | StatusCode::OK => Ok(RpCreateDir::default()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("CreateDirectory")),
                resp,
            )),
        }
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        // Stat root always returns a DIR.
        // TODO: include metadata for the root (#4746)
        if path == "/" {
            return Ok(RpStat::new(MetadataBuilder::dir().build()));
        }

        let metadata = self.core.azdls_stat_metadata(ctx, path, &args).await?;
        Ok(RpStat::new(metadata))
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(AzdlsReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        if args.source().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "Azdls does not support reader input",
            ));
        }
        if args.append() {
            if args.if_match().is_some() || args.if_none_match().is_some_and(|v| v != "*") {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "Azdls does not support ETag conditions on append",
                ));
            }
            let w = AzdlsWriter::new(
                self.core.clone(),
                ctx.clone(),
                args.clone(),
                path.to_string(),
            );
            Ok(AzdlsWriters::Two(oio::AppendWriter::new(w)))
        } else {
            let w = AzdlsWriter::new(
                self.core.clone(),
                ctx.clone(),
                args.clone(),
                path.to_string(),
            );
            let w = oio::PositionWriter::new(
                ctx.executor().clone(),
                AzdlsLazyPositionWriter::new(w),
                args.concurrent(),
            );
            Ok(AzdlsWriters::One(w))
        }
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(AzdlsDeleter::new(
            self.core.clone(),
            ctx.clone(),
        )))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let l = AzdlsLister::new(
            self.core.clone(),
            ctx.clone(),
            path.to_string(),
            args.limit(),
        );

        Ok(oio::PageLister::new(l))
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
        ctx: &OperationContext,
        from: &str,
        to: &str,
        _args: OpRename,
    ) -> Result<RpRename> {
        if let Some(resp) = self.core.azdls_ensure_parent_path(ctx, to).await? {
            let status = resp.status();
            match status {
                StatusCode::CREATED | StatusCode::CONFLICT => {}
                _ => {
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("CreateDirectory")),
                        resp,
                    ));
                }
            }
        }

        let resp = self.core.azdls_rename(ctx, from, to).await?;

        if resp.status() == StatusCode::CREATED {
            return Ok(RpRename::default());
        }

        // Azure reports different collisions for empty and non-empty directories.
        let collision = resp.status() == StatusCode::CONFLICT
            && matches!(
                resp.headers()
                    .get("x-ms-error-code")
                    .and_then(|v| v.to_str().ok()),
                Some("PathAlreadyExists" | "InvalidSourceOrDestinationResourceType")
            );
        let err = parse_error(ErrorContext::new(ServiceOperation("RenamePath")), resp);
        if collision
            && self
                .core
                .azdls_stat_metadata(ctx, to, &OpStat::default())
                .await
                .is_ok_and(|meta| meta.is_dir())
        {
            return Err(
                Error::new(ErrorKind::IsADirectory, "rename destination is a directory")
                    .set_source(err),
            );
        }
        Err(err)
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

#[cfg(all(test, not(target_arch = "wasm32")))]
pub(crate) mod test_util {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;
    use http::{HeaderMap, Method, Request, Response};
    use opendal_core::*;

    use super::AzdlsBuilder;

    #[derive(Debug, Clone)]
    pub(crate) struct RecordedRequest {
        pub(crate) method: Method,
        pub(crate) uri: String,
        pub(crate) headers: HeaderMap,
    }

    #[derive(Clone)]
    pub(crate) struct ScriptedTransport {
        responses: Arc<Mutex<VecDeque<Response<Bytes>>>>,
        requests: Arc<Mutex<Vec<RecordedRequest>>>,
    }

    impl ScriptedTransport {
        pub(crate) fn new(responses: Vec<Response<Bytes>>) -> Self {
            Self {
                responses: Arc::new(Mutex::new(VecDeque::from(responses))),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        pub(crate) fn requests(&self) -> Vec<RecordedRequest> {
            self.requests.lock().unwrap().clone()
        }
    }

    impl HttpTransport for ScriptedTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.requests.lock().unwrap().push(RecordedRequest {
                method: req.method().clone(),
                uri: req.uri().to_string(),
                headers: req.headers().clone(),
            });

            let resp = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected HTTP request");
            let (parts, body) = resp.into_parts();
            let size = body.len() as u64;
            let stream_body = if body.is_empty() {
                HttpBody::new(futures::stream::iter(std::iter::empty()), Some(0))
            } else {
                HttpBody::new(
                    futures::stream::iter(vec![Ok(Buffer::from(body))]),
                    Some(size),
                )
            };
            Ok(Response::from_parts(parts, stream_body))
        }
    }

    pub(crate) fn test_operator(transport: ScriptedTransport) -> Operator {
        test_operator_with_builder(AzdlsBuilder::default(), transport)
    }

    pub(crate) fn test_operator_with_builder(
        builder: AzdlsBuilder,
        transport: ScriptedTransport,
    ) -> Operator {
        Operator::new(
            builder
                .filesystem("test")
                .endpoint("https://myaccount.dfs.core.windows.net")
                .account_name("test")
                .account_key("dGVzdGtleQ=="),
        )
        .expect("azdls operator must build")
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(transport)))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rename_reports_directory_for_confirmed_destination_collisions() {
        use super::test_util::{ScriptedTransport, test_operator};

        for code in [
            "PathAlreadyExists",
            "InvalidSourceOrDestinationResourceType",
        ] {
            let op = test_operator(ScriptedTransport::new(vec![
                http::Response::builder()
                    .status(StatusCode::CONFLICT)
                    .header("x-ms-error-code", code)
                    .body(bytes::Bytes::new())
                    .unwrap(),
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header("x-ms-resource-type", "directory")
                    .header("content-length", 0)
                    .body(bytes::Bytes::new())
                    .unwrap(),
            ]));
            let err = op.rename("src", "p").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::IsADirectory, "{code}");
        }
    }

    #[tokio::test]
    async fn rename_preserves_collision_when_destination_lookup_fails() {
        use super::test_util::{ScriptedTransport, test_operator};

        let op = test_operator(ScriptedTransport::new(vec![
            http::Response::builder()
                .status(StatusCode::CONFLICT)
                .header("x-ms-error-code", "PathAlreadyExists")
                .body(bytes::Bytes::new())
                .unwrap(),
            http::Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(bytes::Bytes::new())
                .unwrap(),
        ]));
        let err = op.rename("src", "p").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::AlreadyExists);
    }

    #[test]
    fn rejects_credentials_before_building_the_core() {
        let builder = || {
            AzdlsBuilder::default()
                .filesystem("test")
                .endpoint("https://myaccount.dfs.core.windows.net")
        };
        let invalid = "https://alice:secret@example.com";
        for builder in [
            builder().endpoint(invalid),
            builder().authority_host(invalid),
        ] {
            let err = builder.build().unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert!(!format!("{err} {err:?}").contains("secret"));
        }
    }

    #[derive(Clone, Default, Debug)]
    struct MockTokenHttpSend {
        captured: Arc<std::sync::Mutex<Vec<(String, String)>>>,
    }

    impl reqsign_core::HttpSend for MockTokenHttpSend {
        async fn http_send(
            &self,
            req: http::Request<bytes::Bytes>,
        ) -> reqsign_core::Result<http::Response<bytes::Bytes>> {
            let uri = req.uri().to_string();
            let body = String::from_utf8_lossy(req.body()).into_owned();
            self.captured.lock().unwrap().push((uri, body));
            Ok(http::Response::builder()
                .status(StatusCode::OK)
                .body(bytes::Bytes::from_static(
                    br#"{"access_token":"azdls-bearer-token","expires_in":3600}"#,
                ))
                .unwrap())
        }
    }

    #[derive(Clone, Default, Debug)]
    struct MockAzCli {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl reqsign_core::CommandExecute for MockAzCli {
        async fn command_execute(
            &self,
            program: &str,
            args: &[&str],
        ) -> reqsign_core::Result<reqsign_core::CommandOutput> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            assert_eq!(program, "az");
            assert_eq!(
                args,
                [
                    "account",
                    "get-access-token",
                    "--resource",
                    "https://storage.azure.com/",
                    "--output",
                    "json",
                ]
            );
            Ok(reqsign_core::CommandOutput {
                status: 0,
                stdout: br#"{"accessToken":"az-cli-token","expires_on":4102444800,"tokenType":"Bearer"}"#
                    .to_vec(),
                stderr: Vec::new(),
            })
        }
    }

    #[tokio::test]
    async fn sign_ctx_wires_tokio_command_execute() {
        let backend = AzdlsBuilder::default()
            .filesystem("test")
            .endpoint("https://myaccount.dfs.core.windows.net")
            .build_backend()
            .unwrap();

        #[cfg(unix)]
        let (program, args) = ("/bin/sh", &["-c", "printf ok"][..]);
        #[cfg(windows)]
        let (program, args) = ("cmd", &["/C", "echo ok"][..]);

        let output = backend
            .core
            .sign_ctx
            .command_execute(program, args)
            .await
            .unwrap();
        assert!(output.success());
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "ok");
    }

    #[tokio::test]
    async fn sas_token_precedes_shared_key_only_when_present() {
        for sas_token in ["", "?", "?sv=dummy&sig=dummy"] {
            let separate_key = AzdlsBuilder {
                config: AzdlsConfig {
                    filesystem: "test".to_string(),
                    endpoint: Some("https://account.dfs.core.windows.net".to_string()),
                    account_name: Some("account".to_string()),
                    account_key: Some("a2V5".to_string()),
                    sas_token: Some(sas_token.to_string()),
                    ..Default::default()
                },
                credential_provider: None,
            };
            let connection_string = AzdlsBuilder::from_connection_string(&format!(
                "AccountName=account;AccountKey=a2V5;EndpointSuffix=core.windows.net;SharedAccessSignature={sas_token}"
            ))
            .unwrap()
            .filesystem("test");

            for builder in [separate_key, connection_string] {
                let backend = builder.build_backend().unwrap();
                let signer = backend.core.signer_with_context(
                    opendal_core::raw::reqsign_context()
                        .with_env(reqsign_core::StaticEnv::default()),
                );
                let (mut parts, _) =
                    http::Request::get("https://account.dfs.core.windows.net/test/a")
                        .body(())
                        .unwrap()
                        .into_parts();
                signer.sign(&mut parts, None).await.unwrap();

                if sas_token.len() > 1 {
                    assert_eq!(parts.uri.query(), Some("sv=dummy&sig=dummy"));
                    assert!(!parts.headers.contains_key(http::header::AUTHORIZATION));
                } else {
                    assert!(
                        parts.headers[http::header::AUTHORIZATION]
                            .to_str()
                            .unwrap()
                            .starts_with("SharedKey account:"),
                        "{sas_token:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn invalid_nonempty_account_key_is_rejected_at_signing() -> Result<()> {
        let backend = AzdlsBuilder::default()
            .filesystem("test")
            .endpoint("https://account.dfs.core.windows.net")
            .account_key("*invalid*")
            .build_backend()?;
        let signer = backend.core.signer_with_context(
            opendal_core::raw::reqsign_context().with_env(reqsign_core::StaticEnv::default()),
        );
        let (mut parts, ()) = http::Request::get("https://account.dfs.core.windows.net/test/a")
            .body(())
            .unwrap()
            .into_parts();
        let error = signer.sign(&mut parts, None).await.unwrap_err();
        assert_eq!(error.kind(), reqsign_core::ErrorKind::Unexpected);
        assert!(!parts.headers.contains_key(http::header::AUTHORIZATION));
        Ok(())
    }

    #[tokio::test]
    async fn empty_account_fields_follow_builder_credential_selection() -> Result<()> {
        const ENDPOINT: &str = "https://account.dfs.core.windows.net";
        let mut mismatches = Vec::new();
        for (name, key, expected) in [
            ("", "a2V5", "SharedKey account:"),
            ("account", "", "Bearer azdls-bearer-token"),
        ] {
            let config = AzdlsConfig {
                filesystem: "test".to_owned(),
                endpoint: Some(ENDPOINT.to_owned()),
                account_name: Some(name.to_owned()),
                account_key: Some(key.to_owned()),
                ..Default::default()
            };
            let options = [
                ("filesystem", "test"),
                ("endpoint", ENDPOINT),
                ("account_name", name),
                ("account_key", key),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned()));
            let uri =
                OperatorUri::new("azdls://account.dfs.core.windows.net/test", options.clone())?;
            let connection =
                format!("AccountName={name};AccountKey={key};EndpointSuffix=core.windows.net");
            let mut connection_builder =
                AzdlsBuilder::from_connection_string(&connection)?.filesystem("test");
            if name.is_empty() {
                connection_builder = connection_builder.endpoint(ENDPOINT);
            }
            let builders = [
                (
                    "builder",
                    AzdlsBuilder::default()
                        .filesystem("test")
                        .endpoint(ENDPOINT)
                        .account_name(name)
                        .account_key(key),
                ),
                ("config", config.into_builder()),
                ("map", AzdlsConfig::from_iter(options)?.into_builder()),
                ("uri", AzdlsConfig::from_uri(&uri)?.into_builder()),
                ("connection string", connection_builder),
            ];
            for (entry, builder) in builders {
                let backend = builder
                    .tenant_id("tenant-123")
                    .client_id("client-123")
                    .client_secret("dummy-client-secret")
                    .build_backend()?;
                let signer = backend.core.signer_with_context(
                    opendal_core::raw::reqsign_context()
                        .with_env(reqsign_core::StaticEnv::default())
                        .with_http_send(MockTokenHttpSend::default()),
                );
                let (mut parts, ()) = http::Request::get(format!("{ENDPOINT}/test/a"))
                    .body(())
                    .unwrap()
                    .into_parts();
                let signed = signer.sign(&mut parts, None).await;
                if signed.is_err()
                    || !parts
                        .headers
                        .get(http::header::AUTHORIZATION)
                        .is_some_and(|header| header.to_str().unwrap().starts_with(expected))
                {
                    mismatches.push((entry, expected, signed.err().map(|error| error.kind())));
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "credential selection mismatch: {mismatches:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn azure_cli_credential_signs_requests() {
        let backend = AzdlsBuilder::default()
            .filesystem("test")
            .endpoint("https://myaccount.dfs.core.windows.net")
            .build_backend()
            .unwrap();

        let az_cli = MockAzCli::default();
        let ctx = opendal_core::raw::reqsign_context()
            .with_env(reqsign_core::StaticEnv::default())
            .with_command_execute(az_cli.clone());
        let signer = backend.core.signer_with_context(ctx);

        let (mut parts, _) = http::Request::get("https://myaccount.dfs.core.windows.net/test/a")
            .body(())
            .unwrap()
            .into_parts();
        signer.sign(&mut parts, None).await.unwrap();

        assert_eq!(
            parts.headers[http::header::AUTHORIZATION],
            "Bearer az-cli-token"
        );
        assert_eq!(az_cli.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn explicit_client_secret_precedes_azure_cli() {
        let builder = || {
            AzdlsBuilder::default()
                .filesystem("test")
                .endpoint("https://myaccount.dfs.core.windows.net")
                .client_id("client-123")
                .client_secret("secret-123")
                .tenant_id("tenant-123")
        };
        let mut empty = builder();
        empty.config.authority_host = Some(String::new());
        let custom = "https://custom.authority.example";
        for (builder, expected) in [
            (empty, "https://login.microsoftonline.com"),
            (builder().authority_host(custom), custom),
        ] {
            let backend = builder.build_backend().unwrap();

            let http = MockTokenHttpSend::default();
            let az_cli = MockAzCli::default();
            let ctx = opendal_core::raw::reqsign_context()
                .with_env(reqsign_core::StaticEnv::default())
                .with_http_send(http.clone())
                .with_command_execute(az_cli.clone());
            let signer = backend.core.signer_with_context(ctx);

            let (mut parts, _) =
                http::Request::get("https://myaccount.dfs.core.windows.net/test/a")
                    .body(())
                    .unwrap()
                    .into_parts();
            signer.sign(&mut parts, None).await.unwrap();

            assert_eq!(
                parts.headers[http::header::AUTHORIZATION],
                "Bearer azdls-bearer-token"
            );
            assert_eq!(az_cli.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            let captured = http.captured.lock().unwrap();
            assert_eq!(captured.len(), 1);
            assert_eq!(
                captured[0].0,
                format!("{expected}/tenant-123/oauth2/v2.0/token")
            );
        }
    }

    #[tokio::test]
    async fn streaming_reader_write_is_rejected_before_io() -> Result<()> {
        let transport = test_util::ScriptedTransport::new(vec![]);
        let op = test_util::test_operator(transport.clone());

        let source = Operator::new(opendal_core::services::Memory::default())?;
        source.write("input", "abc").await?;
        let reader = source.reader("input").await?;

        for range in [0..3, 0..0] {
            let err = op
                .write("target", (reader.clone(), range))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);
        }
        assert!(transport.requests().is_empty());
        Ok(())
    }
}
