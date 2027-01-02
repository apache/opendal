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

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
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

use super::AZBLOB_SCHEME;
use super::config::AzblobConfig;
use super::copier::AzblobCopiers;
use super::copier::new_azblob_copier;
use super::core::AzblobCore;
use super::core::ErrorContext;
use super::core::constants::AZBLOB_COPY_MAX_BLOCK_SIZE;
use super::core::constants::AZBLOB_COPY_MIN_BLOCK_SIZE;
use super::core::constants::AZBLOB_WRITE_MAX_BLOCK_SIZE;
use super::core::constants::AZBLOB_WRITE_MAX_BLOCKS;
use super::core::parse_blob_metadata;
use super::core::parse_error;
use super::deleter::AzblobDeleter;
use super::lister::AzblobLister;
use super::reader::*;
use super::writer::AzblobWriter;
use super::writer::AzblobWriters;
use opendal_core::raw::*;
use opendal_core::*;
use opendal_service_azure_common::{
    AzureStorageConfig as AzureConnectionConfig, AzureStorageService, azure_account_name_from_uri,
    azure_config_from_connection_string,
};

const AZBLOB_BATCH_LIMIT: usize = 256;

impl From<AzureConnectionConfig> for AzblobConfig {
    fn from(value: AzureConnectionConfig) -> Self {
        Self {
            endpoint: value.endpoint,
            account_name: value.account_name,
            account_key: value.account_key,
            client_id: value.client_id,
            client_secret: value.client_secret,
            tenant_id: value.tenant_id,
            authority_host: value.authority_host,
            sas_token: value.sas_token,
            ..Default::default()
        }
    }
}

#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct AzblobBuilder {
    pub(super) config: AzblobConfig,
    pub(super) credential_provider: Option<Arc<dyn ProvideCredentialDyn<Credential = Credential>>>,
}

impl Debug for AzblobBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzblobBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl AzblobBuilder {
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

    /// Set container name of this backend.
    pub fn container(mut self, container: &str) -> Self {
        self.config.container = container.to_string();

        self
    }

    /// Set endpoint of this backend
    ///
    /// Endpoint must be full uri, e.g.
    ///
    /// - Azblob: `https://accountname.blob.core.windows.net`
    /// - Azurite: `http://127.0.0.1:10000/devstoreaccount1`
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        if !endpoint.is_empty() {
            self.config.endpoint = Some(endpoint.to_string());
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

    /// Set encryption_key of this backend.
    ///
    /// # Args
    ///
    /// `v`: Base64-encoded AES-256 key that decodes to exactly 32 bytes.
    /// Building an operator returns [`ErrorKind::ConfigInvalid`] if the key
    /// is not valid Base64 or has a different decoded length.
    ///
    /// # Note
    ///
    /// This function is the low-level setting for SSE related features.
    ///
    /// SSE related options should be set carefully to make them works.
    /// Please use `server_side_encryption_with_*` helpers if even possible.
    pub fn encryption_key(mut self, v: &str) -> Self {
        if !v.is_empty() {
            self.config.encryption_key = Some(v.to_string());
        }

        self
    }

    /// Set encryption_key_sha256 of this backend.
    ///
    /// # Args
    ///
    /// `v`: Base64-encoded SHA256 digest of the key specified in encryption_key.
    ///
    /// # Note
    ///
    /// This function is the low-level setting for SSE related features.
    ///
    /// SSE related options should be set carefully to make them works.
    /// Please use `server_side_encryption_with_*` helpers if even possible.
    pub fn encryption_key_sha256(mut self, v: &str) -> Self {
        if !v.is_empty() {
            self.config.encryption_key_sha256 = Some(v.to_string());
        }

        self
    }

    /// Set encryption_algorithm of this backend.
    ///
    /// # Args
    ///
    /// `v`: server-side encryption algorithm. (Available values: `AES256`)
    ///
    /// # Note
    ///
    /// This function is the low-level setting for SSE related features.
    ///
    /// SSE related options should be set carefully to make them works.
    /// Please use `server_side_encryption_with_*` helpers if even possible.
    pub fn encryption_algorithm(mut self, v: &str) -> Self {
        if !v.is_empty() {
            self.config.encryption_algorithm = Some(v.to_string());
        }

        self
    }

    /// Enable server side encryption with customer key.
    ///
    /// As known as: CPK
    ///
    /// # Args
    ///
    /// `key`: Raw AES-256 key containing exactly 32 bytes.
    /// Building an operator returns [`ErrorKind::ConfigInvalid`] if the key
    /// has a different length or if no reqsign [`CryptoProvider`](reqsign_core::crypto::CryptoProvider)
    /// is available to compute the key's SHA-256 digest.
    ///
    /// # Note
    ///
    /// Function that helps the user to set the server-side customer-provided encryption key, the key's SHA256, and the algorithm.
    /// See [Server-side encryption with customer-provided keys (CPK)](https://learn.microsoft.com/en-us/azure/storage/blobs/encryption-customer-provided-keys)
    /// for more info.
    pub fn server_side_encryption_with_customer_key(mut self, key: &[u8]) -> Self {
        // Only AES256 is supported for now
        self.config.encryption_algorithm = Some("AES256".to_string());
        self.config.encryption_key = Some(BASE64_STANDARD.encode(key));
        self.config.encryption_key_sha256 = None;
        self
    }

    /// Set sas_token of this backend.
    ///
    /// - If sas_token is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    ///
    /// See [Grant limited access to Azure Storage resources using shared access signatures (SAS)](https://learn.microsoft.com/en-us/azure/storage/common/storage-sas-overview)
    /// for more info.
    pub fn sas_token(mut self, sas_token: &str) -> Self {
        if !sas_token.is_empty() {
            self.config.sas_token = Some(sas_token.to_string());
        }

        self
    }

    /// Set client_id of this backend.
    ///
    /// - If client_id is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    /// - Required for client_credentials authentication.
    pub fn client_id(mut self, client_id: &str) -> Self {
        if !client_id.is_empty() {
            self.config.client_id = Some(client_id.to_string());
        }

        self
    }

    /// Set client_secret of this backend.
    ///
    /// - If client_secret is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    /// - Required for client_credentials authentication.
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
    /// - Required for client_credentials authentication.
    pub fn tenant_id(mut self, tenant_id: &str) -> Self {
        if !tenant_id.is_empty() {
            self.config.tenant_id = Some(tenant_id.to_string());
        }

        self
    }

    /// Set authority_host of this backend.
    ///
    /// - If authority_host is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    /// - Defaults to `https://login.microsoftonline.com`.
    pub fn authority_host(mut self, authority_host: &str) -> Self {
        if !authority_host.is_empty() {
            self.config.authority_host = Some(authority_host.to_string());
        }

        self
    }

    /// Use a custom credential provider or chain in place of the configured sources.
    ///
    /// The last call wins. The custom provider replaces shared keys, SAS tokens,
    /// client secrets, and default credential discovery.
    /// Use the types from [`opendal_reqsign::reqsign_core`] and
    /// [`crate::reqsign_azure_storage`].
    pub fn credential_provider(
        mut self,
        provider: impl ProvideCredential<Credential = Credential> + 'static,
    ) -> Self {
        self.credential_provider = Some(Arc::new(provider));
        self
    }

    /// Skip signature will skip loading credentials and signing requests.
    pub fn skip_signature(mut self) -> Self {
        self.config.skip_signature = true;
        self
    }

    /// from_connection_string will make a builder from connection string
    ///
    /// connection string looks like:
    ///
    /// ```txt
    /// DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;
    /// AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;
    /// BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;
    /// QueueEndpoint=http://127.0.0.1:10001/devstoreaccount1;
    /// TableEndpoint=http://127.0.0.1:10002/devstoreaccount1;
    /// ```
    ///
    /// Or
    ///
    /// ```txt
    /// DefaultEndpointsProtocol=https;
    /// AccountName=storagesample;
    /// AccountKey=<account-key>;
    /// EndpointSuffix=core.chinacloudapi.cn;
    /// ```
    ///
    /// For reference: [Configure Azure Storage connection strings](https://learn.microsoft.com/en-us/azure/storage/common/storage-configure-connection-string)
    ///
    /// # Note
    ///
    /// Connection strings can only configure the endpoint, account name and
    /// authentication information. Users still need to configure container name.
    pub fn from_connection_string(conn: &str) -> Result<Self> {
        let config = azure_config_from_connection_string(conn, AzureStorageService::Blob)?;

        Ok(AzblobConfig::from(config).into_builder())
    }
}

impl Builder for AzblobBuilder {
    type Config = AzblobConfig;

    fn build(self) -> Result<impl Service> {
        self.build_backend()
    }
}

impl AzblobBuilder {
    pub(crate) fn build_backend(self) -> Result<AzblobBackend> {
        debug!("backend build started: {:?}", self);

        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        // Handle endpoint, region and container name.
        let container = match self.config.container.is_empty() {
            false => Ok(&self.config.container),
            true => Err(Error::new(ErrorKind::ConfigInvalid, "container is empty")
                .with_operation("Builder::build")
                .with_context("service", AZBLOB_SCHEME)),
        }?;
        debug!("backend use container {}", container);

        let endpoint = self.config.endpoint.as_deref().ok_or_else(|| {
            Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")
                .with_operation("Builder::build")
                .with_context("service", AZBLOB_SCHEME)
        })?;
        let uri = parse_http_endpoint(endpoint, Some(http::uri::Scheme::HTTP))?;
        let endpoint = format_http_endpoint(&uri);
        debug!("backend use endpoint {}", endpoint);

        let account_name = self
            .config
            .account_name
            .filter(|name| !name.is_empty())
            .or_else(|| azure_account_name_from_uri(&uri));
        let account_key = self
            .config
            .account_key
            .as_deref()
            .filter(|key| !key.is_empty());

        if let Some(v) = account_key {
            // Validate that account_key can be decoded as base64
            if let Err(e) = BASE64_STANDARD.decode(v) {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    format!("invalid account_key: cannot decode as base64: {e}"),
                )
                .with_operation("Builder::build")
                .with_context("service", AZBLOB_SCHEME)
                .with_context("key", "account_key"));
            }
        }

        let ctx = opendal_reqsign::context()
            .with_file_read(TokioFileRead)
            .with_env(OsEnv);
        #[cfg(not(target_arch = "wasm32"))]
        let ctx = ctx.with_command_execute(TokioCommandExecute);

        let (encryption_key, raw_encryption_key) = match &self.config.encryption_key {
            None => (None, None),
            Some(v) => {
                let key = BASE64_STANDARD.decode(v).map_err(|_| {
                    Error::new(
                        ErrorKind::ConfigInvalid,
                        "encryption_key must be valid Base64",
                    )
                    .with_operation("Builder::build")
                    .with_context("service", AZBLOB_SCHEME)
                    .with_context("key", "encryption_key")
                })?;
                if key.len() != 32 {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "encryption_key must decode to exactly 32 bytes",
                    )
                    .with_operation("Builder::build")
                    .with_context("service", AZBLOB_SCHEME)
                    .with_context("key", "encryption_key"));
                }
                let header = build_header_value(v).map_err(|err| {
                    err.with_context("key", "server_side_encryption_customer_key")
                })?;
                (Some(header), Some(key))
            }
        };

        let encryption_key_sha256 = match (&self.config.encryption_key_sha256, raw_encryption_key) {
            (Some(v), _) => Some(build_header_value(v).map_err(|err| {
                err.with_context("key", "server_side_encryption_customer_key_sha256")
            })?),
            (None, Some(key)) => {
                let provider = ctx.crypto_provider().map_err(|err| {
                    opendal_reqsign::new_crypto_provider_missing_error(&err)
                        .unwrap_or_else(|| {
                            Error::new(
                                ErrorKind::ConfigInvalid,
                                "failed to resolve crypto provider for encryption_key_sha256",
                            )
                        })
                        .with_operation("Builder::build")
                        .with_context("service", AZBLOB_SCHEME)
                        .with_context("key", "encryption_key_sha256")
                        .set_source(err)
                })?;
                let digest = provider.sha256(&key).map_err(|err| {
                    let kind = match err.kind() {
                        reqsign_core::ErrorKind::ConfigInvalid => ErrorKind::ConfigInvalid,
                        _ => ErrorKind::Unexpected,
                    };
                    Error::new(kind, "failed to compute sha256 for encryption_key")
                        .with_operation("Builder::build")
                        .with_context("service", AZBLOB_SCHEME)
                        .with_context("key", "encryption_key_sha256")
                        .set_source(err)
                })?;
                let encoded = BASE64_STANDARD.encode(digest);
                Some(build_header_value(&encoded).map_err(|err| {
                    err.with_context("key", "server_side_encryption_customer_key_sha256")
                })?)
            }
            (None, None) => None,
        };

        let encryption_algorithm = match &self.config.encryption_algorithm {
            None => None,
            Some(v) => {
                if v == "AES256" {
                    Some(build_header_value(v).map_err(|err| {
                        err.with_context("key", "server_side_encryption_customer_algorithm")
                    })?)
                } else {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "encryption_algorithm value must be AES256",
                    ));
                }
            }
        };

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
            let authority = parse_http_endpoint(v, None)?;
            client_secret = client_secret.with_authority_host(format_http_endpoint(&authority));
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

        let has_shared_key = account_name.is_some() && account_key.is_some();
        let has_sas_token = self
            .config
            .sas_token
            .as_deref()
            .is_some_and(|token| !token.trim_start_matches('?').is_empty());
        let is_path_style_endpoint = uri.path() != "/";

        if let (Some(account_name), Some(account_key)) = (account_name.as_deref(), account_key) {
            credential_providers = credential_providers.push_front(
                StaticCredentialProvider::new_shared_key(account_name, account_key),
            );
        }

        // Empty placeholders, such as `SharedAccessSignature=` in a connection
        // string, must not shadow the remaining credentials.
        if let Some(sas_token) = self.config.sas_token.as_deref().filter(|_| has_sas_token) {
            credential_providers =
                credential_providers.push_front(StaticCredentialProvider::new_sas_token(sas_token));
        }

        let user_delegation_account = account_name.filter(|account| {
            has_explicit_client_secret
                && !self.config.skip_signature
                && !has_sas_token
                && account_key.is_none()
                && self.credential_provider.is_none()
                && uri.scheme() == Some(&http::uri::Scheme::HTTPS)
                && !is_path_style_endpoint
                && uri.host().and_then(|host| host.split('.').next()) == Some(account.as_str())
        });

        let credential_provider = self
            .credential_provider
            .unwrap_or_else(|| Arc::new(credential_providers));
        let request_signer = Arc::new(RequestSigner::new().with_service_sas_permissions("racwd"));

        // SharedKey Service SAS signing in `reqsign-azure-storage` derives the
        // canonicalized resource from the first URL path segment, which only
        // matches host-style endpoints (`https://<account>.blob.core.windows.net`).
        // Path-style endpoints such as Azurite (`http://127.0.0.1:10000/<account>`)
        // require a pre-generated `sas_token` for presigning.
        let azblob_can_presign = !self.config.skip_signature
            && (has_sas_token || (has_shared_key && !is_path_style_endpoint));
        let azblob_can_presign_read = azblob_can_presign || user_delegation_account.is_some();

        // Restrict transactional CRC64 to the Azure Blob endpoints that enforce it.
        let azblob_can_checksum = uri.scheme() == Some(&http::uri::Scheme::HTTPS)
            && uri.port_u16().unwrap_or(443) == 443
            && !is_path_style_endpoint
            && uri
                .host()
                .and_then(|host| host.strip_suffix(".blob.core.windows.net"))
                .is_some_and(|account| {
                    !account.is_empty()
                        && account
                            .bytes()
                            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
                });

        let info = ServiceInfo::new(AZBLOB_SCHEME, &root, container);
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
            .with_create_dir(true)
            .with_write_can_empty(true)
            .with_write_can_multi(true)
            .with_write_with_resume_token(true)
            .with_write_with_checksum(azblob_can_checksum)
            .with_write_with_if_match(true)
            .with_write_with_if_not_exists(true)
            .with_write_with_if_none_match(true)
            .with_write_with_user_metadata(true)
            .with_delete(true)
            .with_delete_with_if_match(true)
            .with_delete_with_if_none_match(true)
            .with_delete_max_size(Some(AZBLOB_BATCH_LIMIT as u64))
            .with_copy(true)
            .with_copy_with_if_not_exists(true)
            .with_copy_with_if_match(true)
            .with_copy_with_if_none_match(true)
            .with_copy_can_multi(true)
            .with_copy_multi_min_size(Some(AZBLOB_COPY_MIN_BLOCK_SIZE as u64))
            .with_copy_multi_max_size(Some(AZBLOB_COPY_MAX_BLOCK_SIZE as u64))
            .with_list(true)
            .with_list_with_recursive(true)
            .with_list_with_resume_token(true)
            .with_list_with_deleted(true)
            .with_presign_stat(azblob_can_presign)
            .with_presign_read(azblob_can_presign_read)
            .with_presign_write(azblob_can_presign);

        Ok(AzblobBackend {
            core: Arc::new(AzblobCore {
                info,
                capability,
                root,
                endpoint,
                encryption_key,
                encryption_key_sha256,
                encryption_algorithm,
                container: self.config.container.clone(),
                skip_signature: self.config.skip_signature,
                sign_ctx: ctx,
                credential_provider,
                request_signer,
                user_delegation_account,
                signers: HttpTransportCache::new(),
                user_delegation_granters: HttpTransportCache::new(),
            }),
        })
    }
}

/// Backend for azblob services.
#[derive(Debug, Clone)]
pub struct AzblobBackend {
    pub(crate) core: Arc<AzblobCore>,
}

impl Service for AzblobBackend {
    type Reader = oio::StreamReader<AzblobReader>;
    type Writer = AzblobWriters;
    type Lister = oio::PageLister<AzblobLister>;
    type Deleter = oio::BatchDeleter<AzblobDeleter>;
    type Copier = AzblobCopiers;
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
        let error_ctx = ErrorContext::new(ServiceOperation("GetBlobProperties"))
            .with_caller_condition(args.is_conditional());
        let resp = self
            .core
            .azblob_get_blob_properties(ctx, path, &args)
            .await?;

        let status = resp.status();

        match status {
            StatusCode::OK => Ok(RpStat::new(parse_blob_metadata(path, resp.headers())?)),
            _ => Err(parse_error(error_ctx, resp)),
        }
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(AzblobReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        if let Some((size, chunk)) = args.source() {
            if args.append() || args.checksum().is_some() || args.resume_token().is_some() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "azblob reader input does not support append, resume_token, or write checksums",
                )
                .with_operation(Operation::Write));
            }
            if chunk == 0 {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "azblob write chunk size must be greater than zero",
                )
                .with_operation(Operation::Write));
            }
            if size.div_ceil(chunk) > AZBLOB_WRITE_MAX_BLOCKS {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "azblob upload exceeds 50000 blocks, increase the chunk size",
                )
                .with_operation(Operation::Write));
            }
            if size > 0 && chunk.min(size) > AZBLOB_WRITE_MAX_BLOCK_SIZE {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "azblob block size exceeds 4000 MiB, set a smaller chunk size",
                )
                .with_operation(Operation::Write));
            }
        }
        if let Some(checksum) = args.checksum()
            && (!self.core.capability.write_with_checksum()
                || !matches!(checksum, WriteChecksum::Any | WriteChecksum::Fast))
        {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "azblob supports only Any and Fast write checksums on standard Azure Blob endpoints",
            )
            .with_operation(Operation::Write));
        }

        let token = args.resume_token().cloned();
        let w = AzblobWriter::new(
            self.core.clone(),
            ctx.clone(),
            args.clone(),
            path.to_string(),
        );
        let w = if args.append() {
            AzblobWriters::Two(oio::AppendWriter::new(w))
        } else {
            AzblobWriters::One(
                oio::BlockWriter::new(ctx.executor().clone(), w, args.concurrent())
                    .with_resume(token.as_ref())?,
            )
        };

        Ok(w)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::BatchDeleter::new(
            AzblobDeleter::new(self.core.clone(), ctx.clone()),
            self.core.capability.delete_max_size(),
        ))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        if args.start_after().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "azblob does not support list with start_after",
            )
            .with_operation(Operation::List));
        }

        let l = AzblobLister::new(
            self.core.clone(),
            ctx.clone(),
            path.to_string(),
            args.recursive(),
            args.limit(),
            args.deleted(),
        );

        oio::PageLister::from_options(l, String::new(), &self.core.capability, &args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        new_azblob_copier(self.core.clone(), ctx, from, to, args)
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
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        if !self.core.capability.presign() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "presign is not supported for the current azblob configuration",
            ));
        }

        let req = match args.operation() {
            PresignOperation::Stat(v) if self.core.capability.presign_stat() => {
                self.core.azblob_head_blob_request(path, v)?
            }
            PresignOperation::Read(range, v) if self.core.capability.presign_read() => {
                self.core.azblob_get_blob_request(path, *range, v)?
            }
            PresignOperation::Write(v) if self.core.capability.presign_write() => {
                if v.checksum().is_some() {
                    return Err(Error::new(
                        ErrorKind::Unsupported,
                        "azblob does not support checksums on presigned writes",
                    )
                    .with_operation(Operation::Presign));
                }
                self.core
                    .azblob_put_blob_request(path, None, v, Buffer::new())?
            }
            PresignOperation::Delete(_) => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "operation is not supported",
                ));
            }
            _ => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "presign operation is not supported",
                ));
            }
        };

        let req = if matches!(args.operation(), PresignOperation::Read(..))
            && let Some(account) = &self.core.user_delegation_account
        {
            self.core
                .sign_read_with_user_delegation(ctx, req, account, path, args.expire())
                .await?
        } else {
            self.core.sign_query(ctx, req, &args).await?
        };

        let (parts, _) = req.into_parts();

        Ok(RpPresign::new(PresignedRequest::new(
            parts.method,
            parts.uri,
            parts.headers,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_encoded_customer_keys_are_rejected() {
        for key in [
            String::new(),
            "not-base64!".to_string(),
            BASE64_STANDARD.encode([42; 16]),
            BASE64_STANDARD.encode([42; 31]),
            BASE64_STANDARD.encode([42; 33]),
            BASE64_STANDARD.encode([42; 64]),
        ] {
            let config = AzblobConfig {
                container: "test".to_string(),
                endpoint: Some("https://test.blob.core.windows.net".to_string()),
                encryption_key: Some(key.clone()),
                ..Default::default()
            };
            let err = Operator::from_config(config).expect_err("invalid key must fail to build");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            let message = format!("{err:?}");
            assert!(message.contains("encryption_key"));
            if !key.is_empty() {
                assert!(!message.contains(&key));
            }
        }
    }

    #[tokio::test]
    async fn list_with_start_after_is_unsupported() {
        let builder = AzblobBuilder::default()
            .container("test")
            .endpoint("https://test.blob.core.windows.net");
        let op = Operator::new(builder).unwrap();

        let err = op.lister_with("").start_after("a").await.err().unwrap();

        assert_eq!(err.kind(), ErrorKind::Unsupported);
    }

    #[tokio::test]
    async fn list_rejects_invalid_checkpoints_and_unsupported_modes() -> Result<()> {
        let op = Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://account.blob.core.windows.net")
                .skip_signature(),
        )?;
        let malformed = uuid::Uuid::new_v4().to_string();
        let err = op
            .lister_with("")
            .resume_token(&malformed)
            .await
            .err()
            .unwrap();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(!format!("{err:?} {err}").contains(&malformed));

        let start = op.lister("").await?.resume_token()?.unwrap();
        let err = op
            .lister_with("")
            .versions(true)
            .resume_token(&start)
            .await
            .err()
            .unwrap();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        let err = op
            .lister_with("")
            .start_after("a")
            .resume_token(start)
            .await
            .err()
            .unwrap();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        Ok(())
    }

    #[test]
    fn invalid_raw_customer_keys_are_rejected() {
        for len in [0, 16, 31, 33, 64] {
            let builder = AzblobBuilder::default()
                .container("test")
                .endpoint("https://test.blob.core.windows.net")
                .server_side_encryption_with_customer_key(&vec![42; len]);
            let err = Operator::new(builder).expect_err("invalid key must fail to build");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
    }

    #[tokio::test]
    async fn valid_customer_keys_build() {
        let key = [42; 32];
        // Base64(SHA-256([42; 32]))
        let expected_sha256 = "VE5izugDNwnjieWydVND0ND6jEhQIVz7YzFxfoDRrqM=";
        let expiry = Duration::from_secs(60);

        let op = Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://test.blob.core.windows.net")
                .sas_token("sv=dummy&sig=dummy")
                .encryption_key_sha256("stale-value")
                .server_side_encryption_with_customer_key(&key),
        )
        .expect("32-byte raw key must build");
        let req = op.presign_read("file", expiry).await.unwrap();
        assert_eq!(
            req.header()
                .get("x-ms-encryption-key-sha256")
                .and_then(|v| v.to_str().ok()),
            Some(expected_sha256)
        );

        let op = Operator::from_config(AzblobConfig {
            container: "test".to_string(),
            endpoint: Some("https://test.blob.core.windows.net".to_string()),
            sas_token: Some("sv=dummy&sig=dummy".to_string()),
            encryption_key: Some(BASE64_STANDARD.encode(key)),
            encryption_algorithm: Some("AES256".to_string()),
            ..Default::default()
        })
        .expect("Base64-encoded 32-byte key without explicit sha256 must build");
        let req = op.presign_read("file", expiry).await.unwrap();
        assert_eq!(
            req.header()
                .get("x-ms-encryption-key-sha256")
                .and_then(|v| v.to_str().ok()),
            Some(expected_sha256)
        );

        let explicit_sha256 = "explicit-sha256";
        let config = AzblobConfig {
            container: "test".to_string(),
            endpoint: Some("https://test.blob.core.windows.net".to_string()),
            sas_token: Some("sv=dummy&sig=dummy".to_string()),
            encryption_key: Some(BASE64_STANDARD.encode(key)),
            encryption_key_sha256: Some(explicit_sha256.to_string()),
            encryption_algorithm: Some("AES256".to_string()),
            ..Default::default()
        };
        let op = Operator::from_config(config).expect("Base64-encoded 32-byte key must build");
        let req = op.presign_read("file", expiry).await.unwrap();
        assert_eq!(
            req.header()
                .get("x-ms-encryption-key-sha256")
                .and_then(|v| v.to_str().ok()),
            Some(explicit_sha256)
        );
    }

    #[test]
    fn write_checksums_require_a_standard_azure_blob_endpoint() {
        for (endpoint, supported) in [
            ("HTTPS://ACCOUNT.BLOB.CORE.WINDOWS.NET:443/", true),
            ("https://account.blob.core.windows.net:8443", false),
            ("https://account1.blob.core.windows.net/", true),
            ("http://account1.blob.core.windows.net", false),
            ("https://account1.blob.core.windows.net/proxy", false),
            ("https://account1.blob.core.windows.net.example.org", false),
            ("https://account1.example.blob.core.windows.net", false),
            ("https://account1.blob.core.usgovcloudapi.net", false),
            ("http://127.0.0.1:10000/devstoreaccount1", false),
        ] {
            let op = Operator::new(
                AzblobBuilder::default()
                    .container("test")
                    .endpoint(endpoint),
            )
            .unwrap();
            assert_eq!(
                op.info().capability().write_with_checksum(),
                supported,
                "{endpoint}"
            );
        }
    }

    fn parse_query_params(uri: &http::Uri) -> std::collections::HashMap<String, String> {
        uri.query()
            .unwrap_or_default()
            .split('&')
            .filter(|pair| !pair.is_empty())
            .filter_map(|pair| {
                let (k, v) = pair.split_once('=')?;
                Some((k.to_string(), percent_decode_path(v)))
            })
            .collect()
    }

    #[tokio::test]
    async fn presign_response_overrides_use_the_effective_credential() -> Result<()> {
        let builder = || {
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://account.blob.core.windows.net")
                .account_name("account")
                .account_key("a2V5")
        };
        let op = Operator::new(builder())?;
        let expiry = Duration::from_secs(120);
        let content_type = "application/ld+json";
        let cache_control = "public, max-age=37";
        let read = op
            .presign_read_with("file", expiry)
            .override_content_disposition("attachment")
            .override_content_type(content_type)
            .override_cache_control(cache_control)
            .await?;
        let stat = op
            .presign_stat_with("file", expiry)
            .override_content_type(content_type)
            .override_cache_control(cache_control)
            .await?;
        for request in [&read, &stat] {
            let params = parse_query_params(request.uri());
            assert_eq!(params.get("rsct").map(String::as_str), Some(content_type));
            assert_eq!(params.get("rscc").map(String::as_str), Some(cache_control));
            assert!(request.uri().query().unwrap().contains("%20max-age"));
        }
        assert_eq!(parse_query_params(read.uri())["rscd"], "attachment");

        let supplied = Operator::new(builder().sas_token("sv=dummy&sig=dummy"))?;
        let request = supplied
            .presign_read_with("file", expiry)
            .override_content_type(content_type)
            .override_cache_control(cache_control)
            .await?;
        assert_eq!(request.uri().query(), Some("sv=dummy&sig=dummy"));
        Ok(())
    }

    #[tokio::test]
    async fn presign_shared_key_enables_capability_and_generates_service_sas() {
        let key = BASE64_STANDARD.encode([42u8; 64]);

        for endpoint in [
            "https://myaccount.blob.core.windows.net",
            "https://myaccount.blob.core.windows.net/",
        ] {
            let op = Operator::from_config(AzblobConfig {
                container: "test".to_string(),
                endpoint: Some(endpoint.to_string()),
                account_name: Some("myaccount".to_string()),
                account_key: Some(key.clone()),
                ..Default::default()
            })
            .unwrap();

            let cap = op.info().capability();
            assert!(cap.presign());
            assert!(cap.presign_stat());
            assert!(cap.presign_read());
            assert!(cap.presign_write());
            assert!(!cap.presign_delete());

            let mut requests = vec![
                op.presign_stat("path/to/file.txt", std::time::Duration::from_secs(120))
                    .await
                    .unwrap(),
                op.presign_read("path/to/file.txt", std::time::Duration::from_secs(120))
                    .await
                    .unwrap(),
                op.presign_write("path/to/file.txt", std::time::Duration::from_secs(120))
                    .await
                    .unwrap(),
            ];

            let disposition = "attachment; filename=\"test.txt\"";
            for (encoding, language) in [
                (Some("gzip"), Some("fr-CA")),
                (Some("gzip"), None),
                (None, Some("fr-CA")),
                (None, None),
            ] {
                let upload = op
                    .presign_write_options(
                        "path/to/file.txt",
                        std::time::Duration::from_secs(120),
                        {
                            let mut options = options::WriteOptions::default();
                            options.content_disposition = Some(disposition.to_owned());
                            options.content_encoding = encoding.map(str::to_owned);
                            options.content_language = language.map(str::to_owned);
                            options
                        },
                    )
                    .await
                    .unwrap();

                for (name, expected) in [
                    ("x-ms-blob-content-disposition", Some(disposition)),
                    ("x-ms-blob-content-encoding", encoding),
                    ("x-ms-blob-content-language", language),
                ] {
                    assert_eq!(
                        upload.header().get(name).map(http::HeaderValue::as_bytes),
                        expected.map(str::as_bytes),
                        "{name} with encoding={encoding:?}, language={language:?}"
                    );
                }
                requests.push(upload);
            }

            for req in requests {
                assert_eq!(req.uri().path(), "/test/path/to/file.txt");
                assert!(
                    !req.header()
                        .contains_key(crate::core::constants::X_MS_CONTENT_CRC64)
                );
                let params = parse_query_params(req.uri());
                assert_eq!(params.get("sr").map(String::as_str), Some("b"));
                assert_eq!(params.get("sp").map(String::as_str), Some("racwd"));
                assert!(params.contains_key("sv"));
                assert!(params.contains_key("se"));
                assert!(params.contains_key("sig"));
            }
        }

        // SharedKey with account_name inferred from host-style endpoint enables presign.
        let inferred_op = Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .account_key(&key),
        )
        .unwrap();
        assert!(inferred_op.info().capability().presign());

        // Path-style endpoints (such as Azurite) must not advertise SharedKey presign
        // and must reject presign calls with Unsupported instead of emitting invalid URLs.
        for endpoint in [
            "http://127.0.0.1:10000/devstoreaccount1",
            "http://127.0.0.1:10000/devstoreaccount1/",
        ] {
            for op in [
                Operator::new(
                    AzblobBuilder::default()
                        .container("test")
                        .endpoint(endpoint)
                        .account_name("devstoreaccount1")
                        .account_key(&key),
                )
                .unwrap(),
                Operator::from_config(AzblobConfig {
                    container: "test".to_string(),
                    endpoint: Some(endpoint.to_string()),
                    account_name: Some("devstoreaccount1".to_string()),
                    account_key: Some(key.clone()),
                    ..Default::default()
                })
                .unwrap(),
            ] {
                let cap = op.info().capability();
                assert!(!cap.presign());
                assert!(!cap.presign_stat());
                assert!(!cap.presign_read());
                assert!(!cap.presign_write());
                let err = op
                    .presign_read("path/to/file.txt", std::time::Duration::from_secs(120))
                    .await
                    .unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Unsupported);
            }
        }

        // Path-style endpoints with a pre-generated sas_token still support presign.
        for endpoint in [
            "127.0.0.1:10000/devstoreaccount1/",
            "http://127.0.0.1:10000/devstoreaccount1",
            "http://127.0.0.1:10000/devstoreaccount1/",
        ] {
            let sas_op = Operator::new(
                AzblobBuilder::default()
                    .container("test")
                    .endpoint(endpoint)
                    .sas_token("sv=2022-11-02&ss=b&srt=o&sp=r&sig=test"),
            )
            .unwrap();
            let cap = sas_op.info().capability();
            assert!(cap.presign());
            assert!(cap.presign_stat());
            assert!(cap.presign_read());
            assert!(cap.presign_write());
            let req = sas_op
                .presign_read("path/to/file.txt", std::time::Duration::from_secs(120))
                .await
                .unwrap();
            assert_eq!(req.uri().scheme_str(), Some("http"));
            assert_eq!(req.uri().authority().unwrap(), "127.0.0.1:10000");
            assert_eq!(req.uri().path(), "/devstoreaccount1/test/path/to/file.txt");
            assert_eq!(
                parse_query_params(req.uri()).get("sig").map(String::as_str),
                Some("test")
            );
        }

        // A custom credential provider without explicit SharedKey/SAS must not
        // advertise presign support because the chain may yield BearerToken credentials.
        let chain = ProvideCredentialChain::new()
            .push(StaticCredentialProvider::new_shared_key("myaccount", &key));
        let custom_op = Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .credential_provider(chain),
        )
        .unwrap();
        let custom_cap = custom_op.info().capability();
        assert!(!custom_cap.presign());
        assert!(!custom_cap.presign_stat());
        assert!(!custom_cap.presign_read());
        assert!(!custom_cap.presign_write());
        let err = custom_op
            .presign_read("path/to/file.txt", std::time::Duration::from_secs(120))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        // Empty or "?" sas_token and skip_signature must not enable presign.
        for sas_token in ["", "?"] {
            let op = Operator::from_config(AzblobConfig {
                container: "test".to_string(),
                endpoint: Some("https://myaccount.blob.core.windows.net".to_string()),
                sas_token: Some(sas_token.to_string()),
                ..Default::default()
            })
            .unwrap();
            assert!(!op.info().capability().presign());
        }
        let skipped_op = Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .account_name("myaccount")
                .account_key(&key)
                .skip_signature(),
        )
        .unwrap();
        assert!(!skipped_op.info().capability().presign());
    }

    #[derive(Clone)]
    struct DelegationTransport {
        identity: &'static str,
        key: [u8; 32],
        requests: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    impl DelegationTransport {
        fn new(identity: &'static str, key: [u8; 32]) -> Self {
            Self {
                identity,
                key,
                requests: Arc::default(),
            }
        }
    }

    impl HttpTransport for DelegationTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
            assert_eq!(req.method(), http::Method::POST);
            let body = match req.uri().host() {
                Some("login.example.com") => {
                    assert_eq!(req.uri().path(), "/test-tenant/oauth2/v2.0/token");
                    self.requests.lock().unwrap().push("token");
                    Buffer::from(format!(
                        r#"{{"access_token":"{}","expires_in":3600}}"#,
                        self.identity
                    ))
                }
                Some("account1.blob.core.windows.net") => {
                    self.requests.lock().unwrap().push("delegation key");
                    assert_eq!(req.uri().path(), "/");
                    let query = parse_query_params(req.uri());
                    assert_eq!(query.get("restype").map(String::as_str), Some("service"));
                    assert_eq!(
                        query.get("comp").map(String::as_str),
                        Some("userdelegationkey")
                    );
                    assert_eq!(
                        req.headers()[http::header::AUTHORIZATION],
                        format!("Bearer {}", self.identity)
                    );
                    let now = reqsign_core::time::Timestamp::now();
                    let start = (now - Duration::from_secs(60)).format_rfc3339_zulu();
                    let expiry = (now + Duration::from_secs(3600)).format_rfc3339_zulu();
                    let version = req.headers()["x-ms-version"].to_str().unwrap();
                    let key = BASE64_STANDARD.encode(self.key);
                    let identity = self.identity;
                    Buffer::from(format!(
                        "<UserDelegationKey><SignedOid>{identity}</SignedOid><SignedTid>test-tid</SignedTid>\
                        <SignedStart>{start}</SignedStart><SignedExpiry>{expiry}</SignedExpiry>\
                        <SignedService>b</SignedService><SignedVersion>{version}</SignedVersion>\
                        <Value>{key}</Value></UserDelegationKey>"
                    ))
                }
                host => panic!("unexpected request host: {host:?}"),
            };
            Ok(http::Response::new(HttpBody::from_buffer(body)))
        }
    }

    fn assert_delegation_read(
        request: &PresignedRequest,
        transport: &DelegationTransport,
        wire_path: &str,
        blob: &str,
    ) -> std::collections::HashMap<String, String> {
        assert_eq!(request.method(), http::Method::GET);
        assert_eq!(request.uri().scheme_str(), Some("https"));
        assert_eq!(request.uri().host(), Some("account1.blob.core.windows.net"));
        assert_eq!(request.uri().path(), wire_path);
        assert!(!request.header().contains_key(http::header::AUTHORIZATION));
        let params = parse_query_params(request.uri());
        assert_eq!(params["sr"], "b");
        assert_eq!(params["sp"], "r");
        assert_eq!(params["spr"], "https");
        assert_eq!(params["skoid"], transport.identity);

        // Verify Azure's signature over the expected decoded resource name.
        let resource = format!("/blob/account1/test/{blob}");
        let string_to_sign = [
            "r",
            "",
            &params["se"],
            &resource,
            transport.identity,
            "test-tid",
            &params["skt"],
            &params["ske"],
            "b",
            &params["skv"],
            "",
            "",
            "",
            "",
            "https",
            &params["sv"],
            "b",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
        ]
        .join("\n");
        let signing_context = opendal_reqsign::context();
        let expected_signature = reqsign_core::hash::base64_hmac_sha256(
            signing_context.crypto_provider().unwrap(),
            &transport.key,
            string_to_sign.as_bytes(),
        )
        .unwrap();
        assert_eq!(params["sig"], expected_signature);
        params
    }

    #[tokio::test]
    async fn client_secret_presigns_only_blob_reads() {
        let transport = DelegationTransport::new("first-principal", [42; 32]);
        let op = Operator::new(
            AzblobBuilder::default()
                .root("/root path/")
                .container("test")
                .endpoint("https://account1.blob.core.windows.net/")
                .tenant_id("test-tenant")
                .client_id("test-client")
                .client_secret("test-secret")
                .authority_host("https://login.example.com"),
        )
        .unwrap()
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(transport.clone())),
        );
        let cap = op.info().capability();
        assert!(cap.presign());
        assert!(cap.presign_read());
        assert!(!cap.presign_stat());
        assert!(!cap.presign_write());
        assert!(!cap.presign_delete());

        let path = "folder/blob %.txt";
        let expiry = Duration::from_secs(120);
        for err in [
            op.presign_stat(path, expiry).await.unwrap_err(),
            op.presign_write(path, expiry).await.unwrap_err(),
            op.presign_delete(path, expiry).await.unwrap_err(),
            op.presign_read_with(path, expiry)
                .override_content_disposition("attachment")
                .await
                .unwrap_err(),
        ] {
            assert_eq!(err.kind(), ErrorKind::Unsupported);
        }
        assert!(transport.requests.lock().unwrap().is_empty());

        let before = reqsign_core::time::Timestamp::now();
        let request = op
            .presign_read_with(path, expiry)
            .if_match("\"etag\"")
            .await
            .unwrap();
        let after = reqsign_core::time::Timestamp::now();
        assert_eq!(request.header()[http::header::IF_MATCH], "\"etag\"");
        let params = assert_delegation_read(
            &request,
            &transport,
            "/test/root%20path/folder/blob%20%25.txt",
            "root path/folder/blob %.txt",
        );
        let signed_expiry = params["se"]
            .parse::<reqsign_core::time::Timestamp>()
            .unwrap();
        assert!(signed_expiry >= before + expiry - Duration::from_secs(1));
        assert!(signed_expiry <= after + expiry);
        assert_eq!(
            *transport.requests.lock().unwrap(),
            ["token", "delegation key"]
        );

        let second = op
            .presign_read("folder/other.txt", Duration::from_secs(60))
            .await
            .unwrap();
        let second_params = assert_delegation_read(
            &second,
            &transport,
            "/test/root%20path/folder/other.txt",
            "root path/folder/other.txt",
        );
        assert_ne!(params["sig"], second_params["sig"]);
        assert_eq!(
            *transport.requests.lock().unwrap(),
            ["token", "delegation key"]
        );
        assert_eq!(params["ske"], second_params["ske"]);

        let other_transport = DelegationTransport::new("second-principal", [43; 32]);
        let other_ctx = op
            .context()
            .with_http_transport(HttpTransporter::new(other_transport.clone()));
        let other = op.clone().with_context(other_ctx);
        let request = other.presign_read(path, expiry).await.unwrap();
        let other_params = assert_delegation_read(
            &request,
            &other_transport,
            "/test/root%20path/folder/blob%20%25.txt",
            "root path/folder/blob %.txt",
        );
        assert_ne!(params["sig"], other_params["sig"]);
        assert_eq!(
            *other_transport.requests.lock().unwrap(),
            ["token", "delegation key"]
        );
        assert_eq!(
            *transport.requests.lock().unwrap(),
            ["token", "delegation key"]
        );
    }

    #[tokio::test]
    async fn presign_honors_requested_expiration() {
        let key = BASE64_STANDARD.encode([42u8; 64]);
        let op = Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .account_name("myaccount")
                .account_key(&key),
        )
        .unwrap();

        let before = reqsign_core::time::Timestamp::now();
        let short_req = op
            .presign_read("a", std::time::Duration::from_secs(120))
            .await
            .unwrap();
        let long_req = op
            .presign_read("a", std::time::Duration::from_secs(600))
            .await
            .unwrap();
        let after = reqsign_core::time::Timestamp::now();

        let short_params = parse_query_params(short_req.uri());
        let long_params = parse_query_params(long_req.uri());

        let short_se: reqsign_core::time::Timestamp = short_params
            .get("se")
            .expect("se must exist")
            .parse()
            .unwrap();
        let long_se: reqsign_core::time::Timestamp = long_params
            .get("se")
            .expect("se must exist")
            .parse()
            .unwrap();

        assert!(
            short_se >= before + std::time::Duration::from_secs(115)
                && short_se <= after + std::time::Duration::from_secs(125),
            "expected ~120s expiration, got se={short_se:?} (before={before:?}, after={after:?})"
        );
        assert!(
            long_se >= before + std::time::Duration::from_secs(595)
                && long_se <= after + std::time::Duration::from_secs(605),
            "expected ~600s expiration, got se={long_se:?} (before={before:?}, after={after:?})"
        );
        assert!(long_se > short_se);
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
                    br#"{"access_token":"azblob-bearer-token","expires_in":3600}"#,
                ))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn sas_token_precedes_shared_key_only_when_present() {
        for sas_token in ["", "?", "?sv=dummy&sig=dummy"] {
            let separate_key = AzblobBuilder {
                config: AzblobConfig {
                    container: "test".to_string(),
                    endpoint: Some("https://account.blob.core.windows.net".to_string()),
                    account_name: Some("account".to_string()),
                    account_key: Some("a2V5".to_string()),
                    sas_token: Some(sas_token.to_string()),
                    ..Default::default()
                },
                credential_provider: None,
            };
            let connection_string = AzblobBuilder::from_connection_string(&format!(
                "AccountName=account;AccountKey=a2V5;BlobEndpoint=https://account.blob.core.windows.net;SharedAccessSignature={sas_token}"
            ))
            .unwrap()
            .container("test");

            for builder in [separate_key, connection_string] {
                let backend = builder.build_backend().unwrap();
                let signer = backend.core.signer_with_context(
                    opendal_reqsign::context().with_env(reqsign_core::StaticEnv::default()),
                );
                let (mut parts, _) =
                    http::Request::get("https://account.blob.core.windows.net/test/a")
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

    #[test]
    fn invalid_nonempty_account_key_is_rejected_at_build() {
        let error = Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://account.blob.core.windows.net")
                .account_key("*invalid*"),
        )
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
    }

    #[tokio::test]
    async fn empty_account_fields_follow_builder_credential_selection() -> Result<()> {
        const ENDPOINT: &str = "https://account.blob.core.windows.net";
        let mut mismatches = Vec::new();
        for (name, key, expected) in [
            ("", "a2V5", "SharedKey account:"),
            ("account", "", "Bearer azblob-bearer-token"),
        ] {
            let config = AzblobConfig {
                container: "test".to_owned(),
                endpoint: Some(ENDPOINT.to_owned()),
                account_name: Some(name.to_owned()),
                account_key: Some(key.to_owned()),
                ..Default::default()
            };
            let options = [
                ("container", "test"),
                ("endpoint", ENDPOINT),
                ("account_name", name),
                ("account_key", key),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned()));
            let uri = OperatorUri::new("azblob://test", options.clone())?;
            let connection = format!("AccountName={name};AccountKey={key};BlobEndpoint={ENDPOINT}");
            let builders = [
                (
                    "builder",
                    AzblobBuilder::default()
                        .container("test")
                        .endpoint(ENDPOINT)
                        .account_name(name)
                        .account_key(key),
                ),
                ("config", config.into_builder()),
                ("map", AzblobConfig::from_iter(options)?.into_builder()),
                ("uri", AzblobConfig::from_uri(&uri)?.into_builder()),
                (
                    "connection string",
                    AzblobBuilder::from_connection_string(&connection)?.container("test"),
                ),
            ];
            for (entry, builder) in builders {
                let backend = builder
                    .tenant_id("tenant-123")
                    .client_id("client-123")
                    .client_secret("dummy-client-secret")
                    .build_backend()?;
                let capability = backend.capability();
                let signer = backend.core.signer_with_context(
                    opendal_reqsign::context()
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
                    || !capability.presign_read()
                    || capability.presign_write() != !key.is_empty()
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

    #[test]
    fn placeholder_sas_token_keeps_user_delegation_presign() {
        let backend = AzblobBuilder::default()
            .container("test")
            .endpoint("https://myaccount.blob.core.windows.net")
            .client_id("client-123")
            .client_secret("secret-123")
            .tenant_id("tenant-123")
            .sas_token("?")
            .build_backend()
            .unwrap();

        assert!(backend.capability().presign_read());
    }

    #[tokio::test]
    async fn client_secret_credentials_use_configured_authority_and_tenant() {
        let builder = || {
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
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

            assert!(backend.capability().presign_read());

            let http = MockTokenHttpSend::default();
            let ctx = opendal_reqsign::context()
                .with_env(reqsign_core::StaticEnv::default())
                .with_http_send(http.clone());
            let signer = backend.core.signer_with_context(ctx);

            let (mut parts, _) =
                http::Request::get("https://myaccount.blob.core.windows.net/test/a")
                    .body(())
                    .unwrap()
                    .into_parts();
            signer.sign(&mut parts, None).await.unwrap();

            assert_eq!(
                parts.headers[http::header::AUTHORIZATION],
                "Bearer azblob-bearer-token"
            );
            let captured = http.captured.lock().unwrap();
            assert_eq!(captured.len(), 1);
            assert_eq!(
                captured[0].0,
                format!("{expected}/tenant-123/oauth2/v2.0/token")
            );
            assert!(captured[0].1.contains("client_id=client-123"));
            assert!(captured[0].1.contains("client_secret=secret-123"));
            assert!(captured[0].1.contains("grant_type=client_credentials"));
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[derive(Clone, Default, Debug)]
    struct MockAzCli {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[cfg(not(target_arch = "wasm32"))]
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

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn sign_ctx_wires_tokio_command_execute() {
        let backend = AzblobBuilder::default()
            .container("test")
            .endpoint("https://myaccount.blob.core.windows.net")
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

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn azure_cli_credential_signs_requests() {
        let backend = AzblobBuilder::default()
            .container("test")
            .endpoint("https://myaccount.blob.core.windows.net")
            .build_backend()
            .unwrap();

        let az_cli = MockAzCli::default();
        let ctx = opendal_reqsign::context()
            .with_env(reqsign_core::StaticEnv::default())
            .with_command_execute(az_cli.clone());
        let signer = backend.core.signer_with_context(ctx);

        let (mut parts, _) = http::Request::get("https://myaccount.blob.core.windows.net/test/a")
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

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn explicit_client_secret_precedes_azure_cli() {
        let backend = AzblobBuilder::default()
            .container("test")
            .endpoint("https://myaccount.blob.core.windows.net")
            .client_id("client-123")
            .client_secret("secret-123")
            .tenant_id("tenant-123")
            .authority_host("https://custom.authority.example")
            .build_backend()
            .unwrap();

        let http = MockTokenHttpSend::default();
        let az_cli = MockAzCli::default();
        let ctx = opendal_reqsign::context()
            .with_env(reqsign_core::StaticEnv::default())
            .with_http_send(http.clone())
            .with_command_execute(az_cli.clone());
        let signer = backend.core.signer_with_context(ctx);

        let (mut parts, _) = http::Request::get("https://myaccount.blob.core.windows.net/test/a")
            .body(())
            .unwrap()
            .into_parts();
        signer.sign(&mut parts, None).await.unwrap();

        assert_eq!(
            parts.headers[http::header::AUTHORIZATION],
            "Bearer azblob-bearer-token"
        );
        assert_eq!(az_cli.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(http.captured.lock().unwrap().len(), 1);
    }
}
