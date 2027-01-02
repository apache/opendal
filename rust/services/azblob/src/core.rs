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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Buf;
use bytes::Bytes;
use constants::X_MS_META_PREFIX;
use crc_fast::CrcAlgorithm;
use crc_fast::Digest as CrcDigest;
use http::HeaderValue;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header::CONTENT_LENGTH;
use http::header::CONTENT_TYPE;
use http::header::HeaderName;
use http::header::IF_MATCH;
use http::header::IF_MODIFIED_SINCE;
use http::header::IF_NONE_MATCH;
use http::header::IF_UNMODIFIED_SINCE;
use opendal_service_azure_common::with_azure_error_response_context;
use quick_xml::de;
use reqsign_azure_storage::{
    Credential, RequestSigner, UserDelegationSasGrant, UserDelegationSasGranter,
    UserDelegationSasPermissions,
};
use reqsign_core::{Context, Granter, ProvideCredentialDyn, SignRequest, Signer};
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use opendal_core::raw::*;
use opendal_core::*;
use opendal_reqsign::WeakHttpSendAdapter;
use opendal_reqsign::new_request_sign_error;

// Checkpoints use UUID text. Azure uses standard Base64 of the 16 raw bytes.
pub(crate) fn parse_block_id(id: &str) -> Result<Uuid> {
    Uuid::try_parse(id).map_err(|_| Error::new(ErrorKind::ConfigInvalid, "invalid Azure block ID"))
}

// Convert only temporary errors to persistent so permanent 4xx errors keep `is_permanent()`.
#[inline]
pub(crate) fn persist_if_temporary(err: Error) -> Error {
    let stop = err.is_temporary();
    err.with_persistent(stop)
}

fn encode_block_ids(blocks: &[(String, u64)]) -> Result<Vec<String>> {
    blocks
        .iter()
        .map(|(id, _)| Ok(BASE64_STANDARD.encode(parse_block_id(id)?.as_bytes())))
        .collect()
}

pub mod constants {
    pub const AZBLOB_COPY_MIN_BLOCK_SIZE: usize = 1;
    // Put Block and Put Block From URL support blocks up to 4,000 MiB with API
    // version 2019-12-12 and later, and Put Block List accepts up to 50,000 blocks.
    //
    // ref: <https://learn.microsoft.com/en-us/rest/api/storageservices/put-block>
    // ref: <https://learn.microsoft.com/en-us/rest/api/storageservices/put-block-from-url>
    pub const AZBLOB_COPY_MAX_BLOCK_SIZE: usize = 4000 * 1024 * 1024;
    pub const AZBLOB_WRITE_MAX_BLOCK_SIZE: u64 = 4000 * 1024 * 1024;
    pub const AZBLOB_WRITE_MAX_BLOCKS: u64 = 50_000;

    // Indicates the Blob Storage version that was used to execute the request
    pub const X_MS_VERSION: &str = "x-ms-version";

    pub const X_MS_BLOB_TYPE: &str = "x-ms-blob-type";
    pub const X_MS_COPY_SOURCE: &str = "x-ms-copy-source";
    pub const X_MS_COPY_SOURCE_AUTHORIZATION: &str = "x-ms-copy-source-authorization";
    pub const X_MS_COPY_SOURCE_RANGE: &str = "x-ms-source-range";
    pub const X_MS_BLOB_CACHE_CONTROL: &str = "x-ms-blob-cache-control";
    pub const X_MS_BLOB_CONTENT_TYPE: &str = "x-ms-blob-content-type";
    pub const X_MS_BLOB_CONDITION_APPENDPOS: &str = "x-ms-blob-condition-appendpos";
    pub const X_MS_META_PREFIX: &str = "x-ms-meta-";
    pub(crate) const X_MS_CONTENT_CRC64: &str = "x-ms-content-crc64";

    // indicates the version of the blob, and it can be used in subsequent requests to access the blob.
    pub const X_MS_VERSION_ID: &str = "x-ms-version-id";

    // Server-side encryption with customer-provided headers
    pub const X_MS_ENCRYPTION_KEY: &str = "x-ms-encryption-key";
    pub const X_MS_ENCRYPTION_KEY_SHA256: &str = "x-ms-encryption-key-sha256";
    pub const X_MS_ENCRYPTION_ALGORITHM: &str = "x-ms-encryption-algorithm";
}

fn format_crc64(body: &Buffer) -> String {
    let mut digest = CrcDigest::new(CrcAlgorithm::Crc64Nvme);
    body.clone().for_each(|part| digest.update(&part));

    // Azure Blob encodes the CRC64 as eight little-endian bytes.
    BASE64_STANDARD.encode(digest.finalize().to_le_bytes())
}

fn has_sas_signature(uri: &http::Uri) -> bool {
    uri.query().is_some_and(|query| {
        query.split('&').any(|pair| {
            pair.split_once('=')
                .is_some_and(|(key, _)| key.eq_ignore_ascii_case("sig"))
        })
    })
}

pub struct AzblobCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub container: String,
    pub root: String,
    pub endpoint: String,
    pub encryption_key: Option<HeaderValue>,
    pub encryption_key_sha256: Option<HeaderValue>,
    pub encryption_algorithm: Option<HeaderValue>,
    pub skip_signature: bool,
    pub sign_ctx: Context,
    pub credential_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>>,
    pub request_signer: Arc<RequestSigner>,
    pub user_delegation_account: Option<String>,
    pub signers: HttpTransportCache<Signer<Credential>>,
    pub user_delegation_granters:
        HttpTransportCache<(Granter<Credential>, UserDelegationSasGranter)>,
}

impl Debug for AzblobCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzblobCore")
            .field("container", &self.container)
            .field("root", &self.root)
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

impl AzblobCore {
    fn signer(&self, ctx: &OperationContext) -> Signer<Credential> {
        self.signers.get_or_init(ctx.http_transport(), |transport| {
            Signer::new(
                self.sign_ctx
                    .clone()
                    .with_http_send(WeakHttpSendAdapter(transport)),
                self.credential_provider.clone(),
                self.request_signer.clone(),
            )
        })
    }

    #[cfg(test)]
    pub(crate) fn signer_with_context(&self, ctx: Context) -> Signer<Credential> {
        Signer::new(
            ctx,
            self.credential_provider.clone(),
            self.request_signer.clone(),
        )
    }

    pub async fn sign_query<T>(
        &self,
        ctx: &OperationContext,
        req: Request<T>,
        args: &OpPresign,
    ) -> Result<Request<T>> {
        if self.skip_signature {
            return Ok(req);
        }

        let (mut parts, body) = req.into_parts();
        let signer = self.signer(ctx);
        let expires_in = Some(args.expire());
        let (content_type, cache_control) = match args.operation() {
            PresignOperation::Read(_, op) => {
                (op.override_content_type(), op.override_cache_control())
            }
            PresignOperation::Stat(op) => (op.override_content_type(), op.override_cache_control()),
            _ => (None, None),
        };
        if content_type.is_some() || cache_control.is_some() {
            // These fields are part of the Service SAS signature. A supplied SAS is already signed.
            let credential = signer
                .credential_for(expires_in)
                .await
                .map_err(|e| new_request_sign_error(e.into()))?;
            if matches!(credential, Credential::SharedKey { .. }) {
                let mut uri = parts.uri.to_string();
                for (key, value) in [("rsct", content_type), ("rscc", cache_control)] {
                    if let Some(value) = value {
                        uri.push(if uri.contains('?') { '&' } else { '?' });
                        uri.push_str(key);
                        uri.push('=');
                        uri.push_str(&percent_encode_path(value));
                    }
                }
                parts.uri = uri.parse().map_err(new_http_uri_invalid_error)?;
            }
            signer
                .sign_with_credential(&mut parts, &credential, expires_in)
                .await
        } else {
            signer.sign(&mut parts, expires_in).await
        }
        .map_err(|e| new_request_sign_error(e.into()))?;

        Ok(Request::from_parts(parts, body))
    }

    pub async fn sign_read_with_user_delegation(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
        account: &str,
        path: &str,
        duration: Duration,
    ) -> Result<Request<Buffer>> {
        // Reqsign's typed grant signs the blob name without response query overrides.
        if req.uri().query().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "azblob user delegation presign does not support read query options",
            ));
        }

        let grant = UserDelegationSasGrant::for_blob(
            &self.container,
            build_absolute_path(&self.root, path),
            UserDelegationSasPermissions::READ,
        );
        let (granter, operation) =
            self.user_delegation_granters
                .get_or_init(ctx.http_transport(), |transport| {
                    let operation = UserDelegationSasGranter::new(account, grant.clone())
                        .with_trusted_endpoint(&self.endpoint);
                    let granter = Granter::new(
                        self.sign_ctx
                            .clone()
                            .with_http_send(WeakHttpSendAdapter(transport)),
                        self.credential_provider.clone(),
                        operation.clone(),
                    );
                    (granter, operation)
                });
        // Bind the request's blob while retaining both Reqsign caches.
        let credential = granter
            .with_credential_granter(operation.with_grant(grant))
            .grant(Some(duration))
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;

        let (mut parts, body) = req.into_parts();
        self.request_signer
            .sign_request(&self.sign_ctx, &mut parts, Some(&credential), None)
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;
        Ok(Request::from_parts(parts, body))
    }

    pub async fn sign<T>(&self, ctx: &OperationContext, req: Request<T>) -> Result<Request<T>> {
        let (mut parts, body) = req.into_parts();

        // Insert x-ms-version header for normal requests.
        parts.headers.insert(
            HeaderName::from_static(constants::X_MS_VERSION),
            // 2022-11-02 is the version supported by Azurite V3 and
            // used by Azure Portal, We use this version to make
            // sure most our developer happy.
            //
            // In the future, we could allow users to configure this value.
            HeaderValue::from_static("2022-11-02"),
        );

        // x-ms-version must be set even when signing is skipped.
        if self.skip_signature {
            return Ok(Request::from_parts(parts, body));
        }

        self.signer(ctx)
            .sign(&mut parts, None)
            .await
            .map_err(|e| new_request_sign_error(e.into()))?;

        Ok(Request::from_parts(parts, body))
    }

    async fn batch_sign<T>(&self, ctx: &OperationContext, req: Request<T>) -> Result<Request<T>> {
        if self.skip_signature {
            return Ok(req);
        }

        let (mut parts, body) = req.into_parts();

        self.signer(ctx)
            .sign(&mut parts, None)
            .await
            .map_err(|e| new_request_sign_error(e.into()))?;

        Ok(Request::from_parts(parts, body))
    }

    #[inline]
    pub async fn send(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
    ) -> Result<Response<Buffer>> {
        ctx.http_transport().send(req).await
    }

    pub(crate) async fn send_source(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<Response<Buffer>> {
        self.send_source_with_transport(ctx.http_transport(), ctx, req, reader, range)
            .await
    }

    pub(crate) async fn send_source_with_transport(
        &self,
        transport: &HttpTransporter,
        ctx: &OperationContext,
        req: Request<Buffer>,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<Response<Buffer>> {
        let uri = req.uri().clone();
        send_write_source(transport, reader, range, uri, |uri, credentials| {
            let (mut parts, body) = req.clone().into_parts();
            async move {
                parts.uri = uri;
                parts.headers.insert(
                    HeaderName::from_static(constants::X_MS_VERSION),
                    HeaderValue::from_static("2022-11-02"),
                );
                if !credentials {
                    // Do not forward customer keys or silently weaken encryption across origins.
                    if parts.headers.values().any(http::HeaderValue::is_sensitive) {
                        return Err(Error::new(
                            ErrorKind::Unsupported,
                            "cannot redirect sensitive azblob headers across origins",
                        ));
                    }
                } else if !self.skip_signature && !has_sas_signature(&parts.uri) {
                    // Skip re-signing when a same-origin redirect Location already carries a
                    // SAS signature so we neither duplicate SAS query params nor mix auth modes.
                    self.signer(ctx)
                        .sign(&mut parts, None)
                        .await
                        .map_err(|e| new_request_sign_error(e.into()))?;
                }
                Ok(Request::from_parts(parts, body))
            }
        })
        .await
    }

    pub fn insert_sse_headers(&self, mut req: http::request::Builder) -> http::request::Builder {
        if let Some(v) = &self.encryption_key {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(HeaderName::from_static(constants::X_MS_ENCRYPTION_KEY), v)
        }

        if let Some(v) = &self.encryption_key_sha256 {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(constants::X_MS_ENCRYPTION_KEY_SHA256),
                v,
            )
        }

        if let Some(v) = &self.encryption_algorithm {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(constants::X_MS_ENCRYPTION_ALGORITHM),
                v,
            )
        }

        req
    }
}

impl AzblobCore {
    fn build_path_url(&self, path: &str) -> String {
        format!(
            "{}/{}/{}",
            self.endpoint,
            self.container,
            percent_encode_path(&build_absolute_path(&self.root, path))
        )
    }

    pub fn azblob_get_blob_request(
        &self,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Request<Buffer>> {
        let mut url = self.build_path_url(path);

        if let Some(override_content_disposition) = args.override_content_disposition() {
            url.push_str(&format!(
                "?rscd={}",
                percent_encode_path(override_content_disposition)
            ));
        }

        let mut req = Request::get(&url);

        // Set SSE headers.
        req = self.insert_sse_headers(req);

        if !range.is_full() {
            req = req.header(http::header::RANGE, range.to_header());
        }

        if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }

        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        if let Some(if_modified_since) = args.if_modified_since() {
            req = req.header(IF_MODIFIED_SINCE, format_http_date(if_modified_since));
        }

        if let Some(if_unmodified_since) = args.if_unmodified_since() {
            req = req.header(IF_UNMODIFIED_SINCE, format_http_date(if_unmodified_since));
        }

        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("GetBlob"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn azblob_get_blob(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let req = self.azblob_get_blob_request(path, range, args)?;
        let req = self.sign(ctx, req).await?;

        ctx.http_transport().fetch(req).await
    }

    pub fn azblob_put_blob_request(
        &self,
        path: &str,
        size: Option<u64>,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        let mut req = Request::put(self.build_path_url(path));

        req = req.header(
            HeaderName::from_static(constants::X_MS_BLOB_TYPE),
            "BlockBlob",
        );

        if let Some(size) = size {
            req = req.header(CONTENT_LENGTH, size)
        }

        if let Some(ty) = args.content_type() {
            req = req.header(CONTENT_TYPE, ty)
        }

        if let Some(disposition) = args.content_disposition() {
            req = req.header("x-ms-blob-content-disposition", disposition);
        }

        if let Some(encoding) = args.content_encoding() {
            req = req.header("x-ms-blob-content-encoding", encoding);
        }

        if let Some(language) = args.content_language() {
            req = req.header("x-ms-blob-content-language", language);
        }

        // Specify the wildcard character (*) to perform the operation only if
        // the resource does not exist, and fail the operation if it does exist.
        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        } else if let Some(v) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, v);
        }

        if let Some(v) = args.if_match() {
            req = req.header(IF_MATCH, v);
        }

        if let Some(cache_control) = args.cache_control() {
            req = req.header(constants::X_MS_BLOB_CACHE_CONTROL, cache_control);
        }

        // Set SSE headers.
        req = self.insert_sse_headers(req);

        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                req = req.header(format!("{X_MS_META_PREFIX}{key}"), value)
            }
        }

        if args.checksum().is_some() {
            req = req.header(constants::X_MS_CONTENT_CRC64, format_crc64(&body));
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("PutBlob"))
            .body(body)
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn azblob_put_blob(
        &self,
        ctx: &OperationContext,
        path: &str,
        size: Option<u64>,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        self.azblob_put_blob_guarded(ctx, path, size, args, body, &AtomicBool::new(false))
            .await
    }

    pub(crate) async fn azblob_put_blob_guarded(
        &self,
        ctx: &OperationContext,
        path: &str,
        size: Option<u64>,
        args: &OpWrite,
        body: Buffer,
        commit_attempted: &AtomicBool,
    ) -> Result<Response<Buffer>> {
        if commit_attempted.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "azblob commit outcome is unknown; refusing to replay PutBlob",
            )
            .set_persistent());
        }
        let req = self.azblob_put_blob_request(path, size, args, body)?;
        let req = self.sign(ctx, req).await?;
        if commit_attempted.swap(true, Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "azblob commit outcome is unknown; refusing to replay PutBlob",
            )
            .set_persistent());
        }
        // Once PutBlob is handed to the transport, a lost response, body read failure,
        // or dropped future leaves the commit outcome unknown, so callers must not replay it.
        let (parts, mut body) = ctx
            .http_transport()
            .fetch(req)
            .await
            .map_err(persist_if_temporary)?
            .into_parts();
        let body = body.to_buffer().await.map_err(persist_if_temporary)?;
        Ok(Response::from_parts(parts, body))
    }

    /// For appendable object, it could be created by `put` an empty blob
    /// with `x-ms-blob-type` header set to `AppendBlob`.
    /// And it's just initialized with empty content.
    ///
    /// If want to append content to it, we should use the following method `azblob_append_blob_request`.
    ///
    /// # Notes
    ///
    /// Appendable blob's custom header could only be set when it's created.
    ///
    /// The following custom header could be set:
    /// - `content-type`
    /// - `x-ms-blob-cache-control`
    /// - `x-ms-meta-*`
    ///
    /// # Reference
    ///
    /// https://learn.microsoft.com/en-us/rest/api/storageservices/put-blob
    fn azblob_init_appendable_blob_request(
        &self,
        path: &str,
        args: &OpWrite,
    ) -> Result<Request<Buffer>> {
        let mut req = Request::put(self.build_path_url(path));

        // Set SSE headers.
        req = self.insert_sse_headers(req);

        // The content-length header must be set to zero
        // when creating an appendable blob.
        req = req.header(CONTENT_LENGTH, 0);
        req = req.header(
            HeaderName::from_static(constants::X_MS_BLOB_TYPE),
            "AppendBlob",
        );

        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        } else if let Some(v) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, v);
        }

        if let Some(ty) = args.content_type() {
            req = req.header(CONTENT_TYPE, ty)
        }

        if let Some(cache_control) = args.cache_control() {
            req = req.header(constants::X_MS_BLOB_CACHE_CONTROL, cache_control);
        }

        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                req = req.header(format!("{X_MS_META_PREFIX}{key}"), value);
            }
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("PutBlob"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn azblob_init_appendable_blob(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpWrite,
    ) -> Result<Response<Buffer>> {
        let req = self.azblob_init_appendable_blob_request(path, args)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    /// Append content to an appendable blob.
    /// The content will be appended to the end of the blob.
    ///
    /// # Notes
    ///
    /// - The maximum size of the content could be appended is 4MB.
    /// - `Append Block` succeeds only if the blob already exists.
    ///
    /// # Reference
    ///
    /// https://learn.microsoft.com/en-us/rest/api/storageservices/append-block
    fn azblob_append_blob_request(
        &self,
        path: &str,
        position: u64,
        size: u64,
        args: &OpWrite,
        include_conditions: bool,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        let url = format!("{}?comp=appendblock", self.build_path_url(path));

        let mut req = Request::put(&url)
            .header(CONTENT_LENGTH, size)
            .header(constants::X_MS_BLOB_CONDITION_APPENDPOS, position);

        // Set SSE headers.
        req = self.insert_sse_headers(req);

        if include_conditions {
            if let Some(v) = args.if_match() {
                req = req.header(IF_MATCH, v);
            }
            if let Some(v) = args.if_none_match() {
                req = req.header(IF_NONE_MATCH, v);
            }
        }

        if args.checksum().is_some() {
            req = req.header(constants::X_MS_CONTENT_CRC64, format_crc64(&body));
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("AppendBlock"))
            .body(body)
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn azblob_append_blob(
        &self,
        ctx: &OperationContext,
        path: &str,
        position: u64,
        size: u64,
        args: &OpWrite,
        include_conditions: bool,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let req =
            self.azblob_append_blob_request(path, position, size, args, include_conditions, body)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub fn azblob_put_block_request(
        &self,
        path: &str,
        block_id: Uuid,
        size: Option<u64>,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        // To be written as part of a blob, a block must have been successfully written to the server in an earlier Put Block operation.
        // refer to https://learn.microsoft.com/en-us/rest/api/storageservices/put-block?tabs=microsoft-entra-id
        let url = QueryPairsWriter::new(&self.build_path_url(path))
            .push("comp", "block")
            .push(
                "blockid",
                &percent_encode_path(&BASE64_STANDARD.encode(block_id.as_bytes())),
            )
            .finish();

        let mut req = Request::put(&url);
        // Set SSE headers.
        req = self.insert_sse_headers(req);

        if let Some(cache_control) = args.cache_control() {
            req = req.header(constants::X_MS_BLOB_CACHE_CONTROL, cache_control);
        }
        if let Some(size) = size {
            req = req.header(CONTENT_LENGTH, size)
        }

        if let Some(ty) = args.content_type() {
            req = req.header(CONTENT_TYPE, ty)
        }

        if args.checksum().is_some() {
            req = req.header(constants::X_MS_CONTENT_CRC64, format_crc64(&body));
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("PutBlock"))
            .body(body)
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn azblob_put_block(
        &self,
        ctx: &OperationContext,
        path: &str,
        block_id: Uuid,
        size: Option<u64>,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let req = self.azblob_put_block_request(path, block_id, size, args, body)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub(crate) async fn azblob_put_block_source(
        &self,
        ctx: &OperationContext,
        path: &str,
        block_id: Uuid,
        args: &OpWrite,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<Response<Buffer>> {
        if args.checksum().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "azblob reader input does not support write checksums",
            ));
        }
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;
        if size == 0 || size > constants::AZBLOB_WRITE_MAX_BLOCK_SIZE {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "azblob Put Block requires a block size between 1 byte and 4000 MiB",
            ));
        }
        let req = self.azblob_put_block_request(path, block_id, Some(size), args, Buffer::new())?;
        self.send_source(ctx, req, reader, range).await
    }

    pub fn azblob_put_block_from_url_request(
        &self,
        source: &str,
        to: &str,
        block_id: Uuid,
        range: BytesRange,
    ) -> Result<Request<Buffer>> {
        let url = QueryPairsWriter::new(&self.build_path_url(to))
            .push("comp", "block")
            .push(
                "blockid",
                &percent_encode_path(&BASE64_STANDARD.encode(block_id.as_bytes())),
            )
            .finish();

        let mut source_header =
            HeaderValue::from_str(source).map_err(|err| new_request_build_error(err.into()))?;
        // The source URL can carry a SAS token in its query.
        source_header.set_sensitive(source.contains('?'));

        let mut req = Request::put(&url)
            .header(constants::X_MS_COPY_SOURCE, source_header)
            .header(CONTENT_LENGTH, 0);

        if !range.is_full() {
            req = req.header(constants::X_MS_COPY_SOURCE_RANGE, range.to_header());
        }

        let req = self.insert_sse_headers(req);
        let req = req
            .extension(Operation::Copy)
            .extension(ServiceOperation("PutBlockFromUrl"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn azblob_put_block_from_url(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        source_version: Option<&str>,
        block_id: Uuid,
        range: BytesRange,
    ) -> Result<Response<Buffer>> {
        let mut source_url = self.build_path_url(from);
        if let Some(version) = source_version {
            source_url = QueryPairsWriter::new(&source_url)
                .push("versionid", &percent_encode_path(version))
                .finish();
        }

        let (mut source, ()) = Request::get(source_url)
            .body(())
            .map_err(new_request_build_error)?
            .into_parts();
        let mut source_authorization = None;
        if !self.skip_signature {
            let signer = self.signer(ctx);
            let expires_in = Some(Duration::from_secs(3600));
            let credential = signer
                .credential_for(expires_in)
                .await
                .map_err(|err| new_request_sign_error(err.into()))?;
            match &credential {
                Credential::BearerToken { token, .. } => {
                    let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
                        .map_err(|err| new_request_build_error(err.into()))?;
                    value.set_sensitive(true);
                    source_authorization = Some(value);
                }
                _ => signer
                    .sign_with_credential(&mut source, &credential, expires_in)
                    .await
                    .map_err(|err| new_request_sign_error(err.into()))?,
            }
        }
        let mut req =
            self.azblob_put_block_from_url_request(&source.uri.to_string(), to, block_id, range)?;
        if let Some(value) = source_authorization {
            // Both URLs are built from the configured endpoint.
            if source.uri.scheme() != Some(&http::uri::Scheme::HTTPS)
                || req.uri().scheme() != Some(&http::uri::Scheme::HTTPS)
            {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "azblob segmented copy with bearer credentials requires an HTTPS endpoint",
                ));
            }
            req.headers_mut()
                .insert(constants::X_MS_COPY_SOURCE_AUTHORIZATION, value);
        }
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    fn azblob_complete_put_block_list_request(
        &self,
        path: &str,
        blocks: &[(String, u64)],
        args: &OpWrite,
    ) -> Result<Request<Buffer>> {
        let url = format!("{}?comp=blocklist", self.build_path_url(path));

        let req = Request::put(&url);

        // Set SSE headers.
        let mut req = self.insert_sse_headers(req);
        if let Some(cache_control) = args.cache_control() {
            req = req.header(constants::X_MS_BLOB_CACHE_CONTROL, cache_control);
        }

        // Put Block List is where Azure applies the blob's properties and metadata;
        // the headers on the individual Put Block requests are ignored.
        if let Some(ty) = args.content_type() {
            req = req.header(constants::X_MS_BLOB_CONTENT_TYPE, ty);
        }
        if let Some(disposition) = args.content_disposition() {
            req = req.header("x-ms-blob-content-disposition", disposition);
        }
        if let Some(encoding) = args.content_encoding() {
            req = req.header("x-ms-blob-content-encoding", encoding);
        }
        if let Some(language) = args.content_language() {
            req = req.header("x-ms-blob-content-language", language);
        }
        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                req = req.header(format!("{X_MS_META_PREFIX}{key}"), value);
            }
        }

        // Put Block List is the request that actually commits a blocked write, so the
        // write's preconditions have to be evaluated here rather than on Put Block.
        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        } else if let Some(v) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, v);
        }

        if let Some(v) = args.if_match() {
            req = req.header(IF_MATCH, v);
        }

        let ids = encode_block_ids(blocks)?;
        // Latest also matches committed blocks. Replaying a stale checkpoint
        // could otherwise replace the completed blob with just its prefix.
        let mut blocks = PutBlockListRequest::default();
        if args.resume_token().is_some() {
            blocks.uncommitted = ids;
        } else {
            blocks.latest = ids;
        }
        let content = quick_xml::se::to_string(&blocks)
            .map_err(|e| Error::new(ErrorKind::Unexpected, "serialize xml").set_source(e))?;

        req = req.header(CONTENT_LENGTH, content.len());

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("PutBlockList"))
            .body(Buffer::from(Bytes::from(content)))
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn azblob_complete_put_block_list(
        &self,
        ctx: &OperationContext,
        path: &str,
        blocks: &[(String, u64)],
        args: &OpWrite,
    ) -> Result<Response<Buffer>> {
        self.azblob_complete_put_block_list_guarded(
            ctx,
            path,
            blocks,
            args,
            &AtomicBool::new(false),
        )
        .await
    }

    pub(crate) async fn azblob_complete_put_block_list_guarded(
        &self,
        ctx: &OperationContext,
        path: &str,
        blocks: &[(String, u64)],
        args: &OpWrite,
        commit_attempted: &AtomicBool,
    ) -> Result<Response<Buffer>> {
        if commit_attempted.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "azblob commit outcome is unknown; refusing to replay PutBlockList",
            )
            .set_persistent());
        }
        let req = self.azblob_complete_put_block_list_request(path, blocks, args)?;
        let req = self.sign(ctx, req).await?;
        if commit_attempted.swap(true, Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "azblob commit outcome is unknown; refusing to replay PutBlockList",
            )
            .set_persistent());
        }
        // Once PutBlockList is handed to the transport, a lost response, body read failure,
        // or dropped future leaves the commit outcome unknown, so callers must not replay it.
        let (parts, mut body) = ctx
            .http_transport()
            .fetch(req)
            .await
            .map_err(persist_if_temporary)?
            .into_parts();
        let body = body.to_buffer().await.map_err(persist_if_temporary)?;
        Ok(Response::from_parts(parts, body))
    }

    fn azblob_complete_copy_block_list_request(
        &self,
        path: &str,
        blocks: &[(String, u64)],
        args: &OpCopy,
    ) -> Result<Request<Buffer>> {
        let url = format!("{}?comp=blocklist", self.build_path_url(path));

        let mut req = Request::put(&url);

        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        } else if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }
        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        let content = quick_xml::se::to_string(&PutBlockListRequest {
            latest: encode_block_ids(blocks)?,
            ..Default::default()
        })
        .map_err(|e| Error::new(ErrorKind::Unexpected, "serialize xml").set_source(e))?;

        req = req.header(CONTENT_LENGTH, content.len());

        let req = self.insert_sse_headers(req);
        let req = req
            .extension(Operation::Copy)
            .extension(ServiceOperation("PutBlockList"))
            .body(Buffer::from(Bytes::from(content)))
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn azblob_complete_copy_block_list(
        &self,
        ctx: &OperationContext,
        path: &str,
        blocks: &[(String, u64)],
        args: &OpCopy,
    ) -> Result<Response<Buffer>> {
        let req = self.azblob_complete_copy_block_list_request(path, blocks, args)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub fn azblob_head_blob_request(&self, path: &str, args: &OpStat) -> Result<Request<Buffer>> {
        // Azure succeeds when either condition holds. OpenDAL requires both to hold.
        if args.if_none_match().is_some() && args.if_modified_since().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "azblob does not support stat with both if_none_match and if_modified_since",
            )
            .with_operation(Operation::Stat));
        }

        let mut url = self.build_path_url(path);
        if let Some(version) = args.version() {
            url = QueryPairsWriter::new(&url)
                .push("versionid", &percent_encode_path(version))
                .finish();
        }

        let mut req = Request::head(url);

        // Set SSE headers.
        req = self.insert_sse_headers(req);

        if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }

        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        if let Some(if_modified_since) = args.if_modified_since() {
            req = req.header(IF_MODIFIED_SINCE, format_http_date(if_modified_since));
        }

        if let Some(if_unmodified_since) = args.if_unmodified_since() {
            req = req.header(IF_UNMODIFIED_SINCE, format_http_date(if_unmodified_since));
        }

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetBlobProperties"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn azblob_get_blob_properties(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpStat,
    ) -> Result<Response<Buffer>> {
        let req = self.azblob_head_blob_request(path, args)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    fn azblob_delete_blob_request(&self, path: &str, args: &OpDelete) -> Result<Request<Buffer>> {
        let mut req = Request::delete(self.build_path_url(path));
        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }
        if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }

        req.header(CONTENT_LENGTH, 0)
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteBlob"))
            .body(Buffer::new())
            .map_err(new_request_build_error)
    }

    pub async fn azblob_delete_blob(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpDelete,
    ) -> Result<Response<Buffer>> {
        let req = self.azblob_delete_blob_request(path, args)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azblob_copy_blob_request(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: &OpCopy,
    ) -> Result<Request<Buffer>> {
        let mut source = self.build_path_url(from);
        if let Some(version) = args.source_version() {
            source = QueryPairsWriter::new(&source)
                .push("versionid", &percent_encode_path(version))
                .finish();
        }
        let mut source_header = build_header_value(&source)?;
        if !self.skip_signature {
            // Only a SAS credential changes the URI; shared key and bearer
            // token authorize the source through the destination request.
            let (mut parts, ()) = Request::get(&source)
                .body(())
                .map_err(new_request_build_error)?
                .into_parts();
            let unsigned = parts.uri.clone();
            self.signer(ctx)
                .sign(&mut parts, None)
                .await
                .map_err(|e| new_request_sign_error(e.into()))?;
            if parts.uri != unsigned {
                source_header = build_header_value(&parts.uri.to_string())?;
                source_header.set_sensitive(true);
            }
        }
        let target = self.build_path_url(to);

        let mut req = Request::put(&target)
            .header(constants::X_MS_COPY_SOURCE, source_header)
            .header(CONTENT_LENGTH, 0);

        // Set SSE headers.
        req = self.insert_sse_headers(req);

        // Add if_not_exists condition using If-None-Match header
        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        } else if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }
        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        req.extension(Operation::Copy)
            .extension(ServiceOperation("CopyBlob"))
            .body(Buffer::new())
            .map_err(new_request_build_error)
    }

    pub async fn azblob_copy_blob(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Response<Buffer>> {
        let req = self.azblob_copy_blob_request(ctx, from, to, &args).await?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azblob_list_blobs(
        &self,
        ctx: &OperationContext,
        path: &str,
        next_marker: &str,
        delimiter: &str,
        limit: Option<usize>,
        include_deleted: bool,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);
        let mut url = QueryPairsWriter::new(&format!("{}/{}", self.endpoint, self.container))
            .push("restype", "container")
            .push("comp", "list");

        if !p.is_empty() {
            url = url.push("prefix", &percent_encode_path(&p));
        }
        if let Some(limit) = limit {
            url = url.push("maxresults", &limit.to_string());
        }
        if !delimiter.is_empty() {
            url = url.push("delimiter", delimiter);
        }
        if !next_marker.is_empty() {
            url = url.push("marker", &percent_encode_path(next_marker));
        }

        if include_deleted {
            url = url.push("include", "deleted");
        }

        let req = Request::get(url.finish())
            .extension(Operation::List)
            .extension(ServiceOperation("ListBlobs"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azblob_batch_delete(
        &self,
        ctx: &OperationContext,
        batch: &[(String, OpDelete)],
    ) -> Result<Response<Buffer>> {
        let url = format!(
            "{}/{}?restype=container&comp=batch",
            self.endpoint, self.container
        );

        let mut multipart = Multipart::new();

        for (idx, (path, args)) in batch.iter().enumerate() {
            let req = self.azblob_delete_blob_request(path, args)?;
            let req = self.batch_sign(ctx, req).await?;

            multipart = multipart.part(
                MixedPart::from_request(req).part_header("content-id".parse().unwrap(), idx.into()),
            );
        }

        let req = Request::post(url)
            .extension(Operation::Delete)
            .extension(ServiceOperation("BatchDeleteBlobs"));
        let req = multipart.apply(req)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }
}

/// Request of PutBlockListRequest
#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(default, rename = "BlockList", rename_all = "PascalCase")]
pub struct PutBlockListRequest {
    pub latest: Vec<String>,
    pub uncommitted: Vec<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct ListBlobsOutput {
    pub blobs: Blobs,
    #[serde(rename = "NextMarker")]
    pub next_marker: Option<String>,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct Blobs {
    pub blob: Vec<Blob>,
    pub blob_prefix: Vec<BlobPrefix>,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct BlobPrefix {
    pub name: String,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct Blob {
    pub properties: Properties,
    pub name: String,
    pub deleted: bool,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct Properties {
    #[serde(rename = "Content-Length")]
    pub content_length: u64,
    #[serde(rename = "Last-Modified")]
    pub last_modified: String,
    #[serde(rename = "Content-MD5")]
    pub content_md5: String,
    #[serde(rename = "Content-Type")]
    pub content_type: String,
    pub etag: String,
}

#[cfg(test)]
mod tests {
    use bytes::Buf;
    use bytes::Bytes;
    use quick_xml::de;

    use super::*;
    use std::collections::HashMap;

    use reqsign_azure_storage::StaticCredentialProvider;

    fn test_core() -> AzblobCore {
        AzblobCore {
            info: ServiceInfo::new("azblob", "/", "c"),
            capability: Capability::default(),
            container: "c".to_string(),
            root: "/".to_string(),
            endpoint: "https://acc.blob.core.windows.net".to_string(),
            encryption_key: None,
            encryption_key_sha256: None,
            encryption_algorithm: None,
            skip_signature: true,
            sign_ctx: opendal_reqsign::context(),
            credential_provider: Arc::new(StaticCredentialProvider::new_shared_key("acc", "a2V5")),
            request_signer: Arc::new(RequestSigner::new()),
            user_delegation_account: None,
            signers: HttpTransportCache::new(),
            user_delegation_granters: HttpTransportCache::new(),
        }
    }

    #[tokio::test]
    async fn test_copy_blob_source_carries_only_sas_credential() {
        let copy_source = async |credential: StaticCredentialProvider, args: OpCopy| {
            let core = AzblobCore {
                skip_signature: false,
                credential_provider: Arc::new(credential),
                ..test_core()
            };
            let req = core
                .azblob_copy_blob_request(&OperationContext::default(), "a", "b", &args)
                .await
                .expect("must build");
            let source = &req.headers()[constants::X_MS_COPY_SOURCE];
            (source.to_str().unwrap().to_string(), source.is_sensitive())
        };
        let sas = || StaticCredentialProvider::new_sas_token("sv=x&sig=y");
        let url = "https://acc.blob.core.windows.net/c/a";

        assert_eq!(
            copy_source(
                StaticCredentialProvider::new_shared_key("acc", "a2V5"),
                OpCopy::new()
            )
            .await,
            (url.to_string(), false)
        );
        assert_eq!(
            copy_source(sas(), OpCopy::new()).await,
            (format!("{url}?sv=x&sig=y"), true)
        );
        let versioned =
            OpCopy::from_options(&Capability::new().with_copy_with_source_version(true), {
                let mut options = options::CopyOptions::default();
                options.source_version = Some("v1".to_string());
                options
            })
            .unwrap();
        assert_eq!(
            copy_source(sas(), versioned).await,
            (format!("{url}?versionid=v1&sv=x&sig=y"), true)
        );
    }

    struct BearerCopyTransport;

    impl HttpTransport for BearerCopyTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            if req.method() == http::Method::PUT {
                assert_eq!(req.uri().scheme_str(), Some("https"));
                assert_eq!(req.uri().host(), Some("account.blob.core.windows.net"));
                assert_eq!(req.uri().path(), "/test/target");
                assert_eq!(
                    req.headers()[constants::X_MS_COPY_SOURCE],
                    "https://account.blob.core.windows.net/test/source"
                );
                let auth = &req.headers()[constants::X_MS_COPY_SOURCE_AUTHORIZATION];
                assert_eq!(auth, "Bearer dummy-bearer");
                assert!(auth.is_sensitive());
                assert_eq!(req.headers()[http::header::AUTHORIZATION], auth);
                return Ok(Response::new(HttpBody::empty()));
            }
            assert_eq!(req.method(), http::Method::POST);
            assert_eq!(req.uri().host(), Some("login.example.invalid"));
            assert_eq!(req.uri().path(), "/dummy-tenant/oauth2/v2.0/token");
            let token = Buffer::from(r#"{"access_token":"dummy-bearer","expires_in":3600}"#);
            Ok(Response::new(HttpBody::from_buffer(token)))
        }
    }

    #[tokio::test]
    async fn segmented_copy_sends_resolved_bearer_for_source() -> Result<()> {
        use crate::Azblob;

        let builder = || {
            Azblob::default()
                .container("test")
                .endpoint("https://account.blob.core.windows.net")
        };
        for (source, builder) in [
            (
                "client secret",
                builder()
                    .tenant_id("dummy-tenant")
                    .client_id("dummy-client")
                    .client_secret("dummy-secret")
                    .authority_host("https://login.example.invalid"),
            ),
            (
                "custom provider",
                builder()
                    .account_name("account")
                    .account_key("a2V5")
                    .credential_provider(StaticCredentialProvider::new_bearer_token(
                        "dummy-bearer",
                    )),
            ),
        ] {
            let ctx = OperationContext::new()
                .with_http_transport(HttpTransporter::new(BearerCopyTransport))
                .with_executor(Executor::with(
                    opendal_executor_tokio::TokioExecutor::default(),
                ));
            let op = Operator::new(builder)?.with_context(ctx);
            assert!(op.info().capability().copy_can_multi());
            let mut copier = op
                .copier_with("source", "target")
                .chunk(1024)
                .source_content_length_hint(2048)
                .await?;
            assert_eq!(copier.next().await?, Some(1024), "{source}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn segmented_copy_rejects_bearer_over_http() {
        let core = AzblobCore {
            endpoint: "http://account.blob.core.windows.net".into(),
            credential_provider: Arc::new(StaticCredentialProvider::new_bearer_token(
                "dummy-bearer",
            )),
            skip_signature: false,
            ..test_core()
        };
        let ctx =
            OperationContext::new().with_http_transport(HttpTransporter::new(BearerCopyTransport));
        let err = core
            .azblob_put_block_from_url(
                &ctx,
                "source",
                "target",
                None,
                Uuid::nil(),
                BytesRange::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(err.is_permanent());
    }

    #[test]
    fn block_queries_and_commit_lists_use_the_same_raw_uuid_bytes() -> Result<()> {
        let core = test_core();
        let id = "fbffffff-ffff-4fff-bfff-ffffffffffff";
        let blocks = [(id.to_owned(), 1)];
        let uuid = parse_block_id(id)?;
        let write = OpWrite::default();
        let copy = OpCopy::default();
        for request in [
            core.azblob_put_block_request("dest", uuid, Some(1), &write, Buffer::from("a"))?,
            core.azblob_put_block_from_url_request(
                "https://example.com/src",
                "dest",
                uuid,
                BytesRange::new(0, Some(1)),
            )?,
        ] {
            assert_eq!(
                request.uri().query(),
                Some("comp=block&blockid=%2B///////T/%2B//////////w%3D%3D")
            );
        }
        for request in [
            core.azblob_complete_put_block_list_request("dest", &blocks, &write)?,
            core.azblob_complete_copy_block_list_request("dest", &blocks, &copy)?,
        ] {
            let body = request.into_body().to_bytes();
            assert!(
                std::str::from_utf8(&body)
                    .unwrap()
                    .contains("<Latest>+///////T/+//////////w==</Latest>")
            );
        }
        Ok(())
    }

    #[test]
    fn test_put_block_from_url_source_is_sensitive_with_query() {
        let core = test_core();
        let source_url = "https://example.invalid/c/source%3Fblob";
        for (query, sensitive) in [
            ("?sv=placeholder&sig=placeholder%2Bsignature", true),
            ("?versionid=placeholder", true),
            ("", false),
        ] {
            let source = format!("{source_url}{query}");
            let req = core
                .azblob_put_block_from_url_request(
                    &source,
                    "target",
                    Uuid::nil(),
                    BytesRange::default(),
                )
                .unwrap();
            let header = req.headers().get(constants::X_MS_COPY_SOURCE).unwrap();
            assert_eq!(header.is_sensitive(), sensitive, "query {query:?}");
            assert_eq!(header.as_bytes(), source.as_bytes());

            let debug = format!("{req:?}");
            assert_eq!(debug.contains(source_url), !sensitive, "{debug}");
            assert!(!debug.contains("placeholder"), "{debug}");
        }
    }

    #[test]
    fn test_parse_xml() {
        let bs = bytes::Bytes::from(
            r#"
            <?xml version="1.0" encoding="utf-8"?>
            <EnumerationResults ServiceEndpoint="https://test.blob.core.windows.net/" ContainerName="myazurebucket">
                <Prefix>dir1/</Prefix>
                <Delimiter>/</Delimiter>
                <Blobs>
                    <Blob>
                        <Name>dir1/2f018bb5-466f-4af1-84fa-2b167374ee06</Name>
                        <Properties>
                            <Creation-Time>Sun, 20 Mar 2022 11:29:03 GMT</Creation-Time>
                            <Last-Modified>Sun, 20 Mar 2022 11:29:03 GMT</Last-Modified>
                            <Etag>0x8DA0A64D66790C3</Etag>
                            <Content-Length>3485277</Content-Length>
                            <Content-Type>application/octet-stream</Content-Type>
                            <Content-Encoding />
                            <Content-Language />
                            <Content-CRC64 />
                            <Content-MD5>llJ/+jOlx5GdA1sL7SdKuw==</Content-MD5>
                            <Cache-Control />
                            <Content-Disposition />
                            <BlobType>BlockBlob</BlobType>
                            <AccessTier>Hot</AccessTier>
                            <AccessTierInferred>true</AccessTierInferred>
                            <LeaseStatus>unlocked</LeaseStatus>
                            <LeaseState>available</LeaseState>
                            <ServerEncrypted>true</ServerEncrypted>
                        </Properties>
                        <OrMetadata />
                    </Blob>
                    <Blob>
                        <Name>dir1/5b9432b2-79c0-48d8-90c2-7d3e153826ed</Name>
                        <Properties>
                            <Creation-Time>Tue, 29 Mar 2022 01:54:07 GMT</Creation-Time>
                            <Last-Modified>Tue, 29 Mar 2022 01:54:07 GMT</Last-Modified>
                            <Etag>0x8DA112702D88FE4</Etag>
                            <Content-Length>2471869</Content-Length>
                            <Content-Type>application/octet-stream</Content-Type>
                            <Content-Encoding />
                            <Content-Language />
                            <Content-CRC64 />
                            <Content-MD5>xmgUltSnopLSJOukgCHFtg==</Content-MD5>
                            <Cache-Control />
                            <Content-Disposition />
                            <BlobType>BlockBlob</BlobType>
                            <AccessTier>Hot</AccessTier>
                            <AccessTierInferred>true</AccessTierInferred>
                            <LeaseStatus>unlocked</LeaseStatus>
                            <LeaseState>available</LeaseState>
                            <ServerEncrypted>true</ServerEncrypted>
                        </Properties>
                        <OrMetadata />
                    </Blob>
                    <Blob>
                        <Name>dir1/b2d96f8b-d467-40d1-bb11-4632dddbf5b5</Name>
                        <Properties>
                            <Creation-Time>Sun, 20 Mar 2022 11:31:57 GMT</Creation-Time>
                            <Last-Modified>Sun, 20 Mar 2022 11:31:57 GMT</Last-Modified>
                            <Etag>0x8DA0A653DC82981</Etag>
                            <Content-Length>1259677</Content-Length>
                            <Content-Type>application/octet-stream</Content-Type>
                            <Content-Encoding />
                            <Content-Language />
                            <Content-CRC64 />
                            <Content-MD5>AxTiFXHwrXKaZC5b7ZRybw==</Content-MD5>
                            <Cache-Control />
                            <Content-Disposition />
                            <BlobType>BlockBlob</BlobType>
                            <AccessTier>Hot</AccessTier>
                            <AccessTierInferred>true</AccessTierInferred>
                            <LeaseStatus>unlocked</LeaseStatus>
                            <LeaseState>available</LeaseState>
                            <ServerEncrypted>true</ServerEncrypted>
                        </Properties>
                        <OrMetadata />
                    </Blob>
                    <BlobPrefix>
                        <Name>dir1/dir2/</Name>
                    </BlobPrefix>
                    <BlobPrefix>
                        <Name>dir1/dir21/</Name>
                    </BlobPrefix>
                </Blobs>
                <NextMarker />
            </EnumerationResults>"#,
        );
        let out: ListBlobsOutput = de::from_reader(bs.reader()).expect("must success");

        assert_eq!(
            out.blobs
                .blob
                .iter()
                .map(|v| v.name.clone())
                .collect::<Vec<String>>(),
            [
                "dir1/2f018bb5-466f-4af1-84fa-2b167374ee06",
                "dir1/5b9432b2-79c0-48d8-90c2-7d3e153826ed",
                "dir1/b2d96f8b-d467-40d1-bb11-4632dddbf5b5"
            ]
        );
        assert_eq!(
            out.blobs
                .blob
                .iter()
                .map(|v| v.properties.content_length)
                .collect::<Vec<u64>>(),
            [3485277, 2471869, 1259677]
        );
        assert_eq!(
            out.blobs
                .blob
                .iter()
                .map(|v| v.properties.content_md5.clone())
                .collect::<Vec<String>>(),
            [
                "llJ/+jOlx5GdA1sL7SdKuw==".to_string(),
                "xmgUltSnopLSJOukgCHFtg==".to_string(),
                "AxTiFXHwrXKaZC5b7ZRybw==".to_string()
            ]
        );
        assert_eq!(
            out.blobs
                .blob
                .iter()
                .map(|v| v.properties.last_modified.clone())
                .collect::<Vec<String>>(),
            [
                "Sun, 20 Mar 2022 11:29:03 GMT".to_string(),
                "Tue, 29 Mar 2022 01:54:07 GMT".to_string(),
                "Sun, 20 Mar 2022 11:31:57 GMT".to_string()
            ]
        );
        assert_eq!(
            out.blobs
                .blob
                .iter()
                .map(|v| v.properties.etag.clone())
                .collect::<Vec<String>>(),
            [
                "0x8DA0A64D66790C3".to_string(),
                "0x8DA112702D88FE4".to_string(),
                "0x8DA0A653DC82981".to_string()
            ]
        );
        assert_eq!(
            out.blobs
                .blob_prefix
                .iter()
                .map(|v| v.name.clone())
                .collect::<Vec<String>>(),
            ["dir1/dir2/", "dir1/dir21/"]
        );
    }

    /// This case is copied from real environment for testing
    /// quick-xml overlapped-lists features. By default, quick-xml
    /// can't deserialize content with overlapped-lists.
    ///
    /// For example, this case list blobs in this way:
    ///
    /// ```xml
    /// <Blobs>
    ///     <Blob>xxx</Blob>
    ///     <BlobPrefix>yyy</BlobPrefix>
    ///     <Blob>zzz</Blob>
    /// </Blobs>
    /// ```
    ///
    /// If `overlapped-lists` feature not enabled, we will get error `duplicate field Blob`.
    #[test]
    fn test_parse_overlapped_lists() {
        let bs = "<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults ServiceEndpoint=\"https://test.blob.core.windows.net/\" ContainerName=\"test\"><Prefix>9f7075e1-84d0-45ca-8196-ab9b71a8ef97/x/</Prefix><Delimiter>/</Delimiter><Blobs><Blob><Name>9f7075e1-84d0-45ca-8196-ab9b71a8ef97/x/</Name><Properties><Creation-Time>Thu, 01 Sep 2022 07:26:49 GMT</Creation-Time><Last-Modified>Thu, 01 Sep 2022 07:26:49 GMT</Last-Modified><Etag>0x8DA8BEB55D0EA35</Etag><Content-Length>0</Content-Length><Content-Type>application/octet-stream</Content-Type><Content-Encoding /><Content-Language /><Content-CRC64 /><Content-MD5>1B2M2Y8AsgTpgAmY7PhCfg==</Content-MD5><Cache-Control /><Content-Disposition /><BlobType>BlockBlob</BlobType><AccessTier>Hot</AccessTier><AccessTierInferred>true</AccessTierInferred><LeaseStatus>unlocked</LeaseStatus><LeaseState>available</LeaseState><ServerEncrypted>true</ServerEncrypted></Properties><OrMetadata /></Blob><BlobPrefix><Name>9f7075e1-84d0-45ca-8196-ab9b71a8ef97/x/x/</Name></BlobPrefix><Blob><Name>9f7075e1-84d0-45ca-8196-ab9b71a8ef97/x/y</Name><Properties><Creation-Time>Thu, 01 Sep 2022 07:26:50 GMT</Creation-Time><Last-Modified>Thu, 01 Sep 2022 07:26:50 GMT</Last-Modified><Etag>0x8DA8BEB55D99C08</Etag><Content-Length>0</Content-Length><Content-Type>application/octet-stream</Content-Type><Content-Encoding /><Content-Language /><Content-CRC64 /><Content-MD5>1B2M2Y8AsgTpgAmY7PhCfg==</Content-MD5><Cache-Control /><Content-Disposition /><BlobType>BlockBlob</BlobType><AccessTier>Hot</AccessTier><AccessTierInferred>true</AccessTierInferred><LeaseStatus>unlocked</LeaseStatus><LeaseState>available</LeaseState><ServerEncrypted>true</ServerEncrypted></Properties><OrMetadata /></Blob></Blobs><NextMarker /></EnumerationResults>";

        de::from_reader(Bytes::from(bs).reader()).expect("must success")
    }

    /// This example is from https://learn.microsoft.com/en-us/rest/api/storageservices/put-block-list?tabs=microsoft-entra-id
    /// Put Block List is the commit point of a blocked write, and the only request
    /// in that sequence where Azure applies blob properties and metadata. azblob
    /// supports Content-Type on writes and declares `write_with_user_metadata`, so both
    /// have to be carried here as well as on the one-shot Put Blob path.
    #[test]
    fn test_put_block_list_carries_content_type_and_user_metadata() {
        let core = test_core();

        let mut meta = HashMap::new();
        meta.insert("k".to_string(), "v".to_string());
        let (args, _) =
            OpWrite::from_options(&Capability::new().with_write_with_user_metadata(true), {
                let mut options = options::WriteOptions::default();
                options.content_type = Some("application/json".to_owned());
                options.user_metadata = Some(meta);
                options
            })
            .unwrap();

        let req = core
            .azblob_complete_put_block_list_request("a.txt", &[(Uuid::nil().to_string(), 1)], &args)
            .expect("must build");

        assert_eq!(
            req.headers()
                .get(constants::X_MS_BLOB_CONTENT_TYPE)
                .map(|v| v.to_str().unwrap()),
            Some("application/json")
        );
        assert_eq!(
            req.headers()
                .get("x-ms-meta-k")
                .map(|v| v.to_str().unwrap()),
            Some("v")
        );
    }

    #[test]
    fn test_put_block_list_carries_content_disposition_encoding_and_language() {
        let core = test_core();
        let (args, _) = OpWrite::from_options(&Capability::new(), {
            let mut options = options::WriteOptions::default();
            options.content_disposition = Some("attachment".to_owned());
            options.content_encoding = Some("gzip".to_owned());
            options.content_language = Some("en-US".to_owned());
            options
        })
        .unwrap();

        let req = core
            .azblob_complete_put_block_list_request("a.txt", &[(Uuid::nil().to_string(), 1)], &args)
            .expect("must build");

        assert_eq!(
            req.headers()
                .get("x-ms-blob-content-disposition")
                .map(|v| v.to_str().unwrap()),
            Some("attachment")
        );
        assert_eq!(
            req.headers()
                .get("x-ms-blob-content-encoding")
                .map(|v| v.to_str().unwrap()),
            Some("gzip")
        );
        assert_eq!(
            req.headers()
                .get("x-ms-blob-content-language")
                .map(|v| v.to_str().unwrap()),
            Some("en-US")
        );
    }

    #[test]
    fn init_appendable_blob_carries_if_not_exists() {
        let core = test_core();
        let (args, _) =
            OpWrite::from_options(&Capability::new().with_write_with_if_not_exists(true), {
                let mut options = options::WriteOptions::default();
                options.if_not_exists = true;
                options
            })
            .expect("options must lower");

        let req = core
            .azblob_init_appendable_blob_request("a.txt", &args)
            .expect("request must build");

        assert_eq!(
            req.headers().get(IF_NONE_MATCH),
            Some(&HeaderValue::from_static("*"))
        );
    }

    #[test]
    fn init_appendable_blob_carries_user_metadata_and_if_none_match() {
        let core = test_core();
        let mut meta = HashMap::new();
        meta.insert("author".to_string(), "alice".to_string());
        let (args, _) = OpWrite::from_options(
            &Capability::new()
                .with_write_with_if_none_match(true)
                .with_write_with_user_metadata(true),
            {
                let mut options = options::WriteOptions::default();
                options.if_none_match = Some("\"etag-1\"".to_owned());
                options.user_metadata = Some(meta);
                options
            },
        )
        .expect("options must lower");

        let req = core
            .azblob_init_appendable_blob_request("a.txt", &args)
            .expect("request must build");

        assert_eq!(
            req.headers().get(IF_NONE_MATCH),
            Some(&HeaderValue::from_static("\"etag-1\""))
        );
        assert_eq!(
            req.headers().get("x-ms-meta-author"),
            Some(&HeaderValue::from_static("alice"))
        );
    }

    #[test]
    fn append_blob_request_attaches_conditions_only_when_requested() {
        let core = test_core();
        let (args, _) = OpWrite::from_options(
            &Capability::new()
                .with_write_with_if_match(true)
                .with_write_with_if_none_match(true),
            {
                let mut options = options::WriteOptions::default();
                options.if_match = Some("\"etag-1\"".to_owned());
                options.if_none_match = Some("\"etag-2\"".to_owned());
                options
            },
        )
        .expect("options must lower");

        let first = core
            .azblob_append_blob_request("a.txt", 0, 5, &args, true, Buffer::from("hello"))
            .expect("first append request must build");
        assert_eq!(
            first.headers().get(IF_MATCH),
            Some(&HeaderValue::from_static("\"etag-1\""))
        );
        assert_eq!(
            first.headers().get(IF_NONE_MATCH),
            Some(&HeaderValue::from_static("\"etag-2\""))
        );

        let second = core
            .azblob_append_blob_request("a.txt", 5, 5, &args, false, Buffer::from("world"))
            .expect("second append request must build");
        assert!(second.headers().get(IF_MATCH).is_none());
        assert!(second.headers().get(IF_NONE_MATCH).is_none());
    }

    #[tokio::test]
    async fn copy_blob_request_includes_sse_headers() {
        let mut core = test_core();
        core.encryption_key = Some(HeaderValue::from_static("dGVzdGtleQ=="));
        core.encryption_key_sha256 = Some(HeaderValue::from_static("c2hhMjU2"));
        core.encryption_algorithm = Some(HeaderValue::from_static("AES256"));

        let req = core
            .azblob_copy_blob_request(
                &OperationContext::default(),
                "src.txt",
                "dst.txt",
                &OpCopy::default(),
            )
            .await
            .expect("copy request must build");

        let key = req
            .headers()
            .get(constants::X_MS_ENCRYPTION_KEY)
            .expect("encryption key header must be set");
        assert_eq!(key, "dGVzdGtleQ==");
        assert!(key.is_sensitive());

        let sha = req
            .headers()
            .get(constants::X_MS_ENCRYPTION_KEY_SHA256)
            .expect("encryption key sha256 header must be set");
        assert_eq!(sha, "c2hhMjU2");
        assert!(sha.is_sensitive());

        let alg = req
            .headers()
            .get(constants::X_MS_ENCRYPTION_ALGORITHM)
            .expect("encryption algorithm header must be set");
        assert_eq!(alg, "AES256");
        assert!(alg.is_sensitive());
    }

    #[tokio::test]
    async fn if_not_exists_and_if_none_match_do_not_emit_duplicate_header() {
        let core = test_core();
        let (write_args, _) = OpWrite::from_options(
            &Capability::new()
                .with_write_with_if_not_exists(true)
                .with_write_with_if_none_match(true),
            {
                let mut options = options::WriteOptions::default();
                options.if_not_exists = true;
                options.if_none_match = Some("\"etag-1\"".to_owned());
                options
            },
        )
        .expect("write options must lower");

        for req in [
            core.azblob_put_blob_request("a.txt", Some(0), &write_args, Buffer::new())
                .expect("put blob request must build"),
            core.azblob_init_appendable_blob_request("a.txt", &write_args)
                .expect("init append request must build"),
            core.azblob_complete_put_block_list_request(
                "a.txt",
                &[(Uuid::nil().to_string(), 1)],
                &write_args,
            )
            .expect("put block list request must build"),
        ] {
            let values: Vec<_> = req.headers().get_all(IF_NONE_MATCH).iter().collect();
            assert_eq!(values, vec![&HeaderValue::from_static("*")]);
        }

        let copy_args = OpCopy::from_options(
            &Capability::new()
                .with_copy_with_if_not_exists(true)
                .with_copy_with_if_none_match(true),
            {
                let mut options = options::CopyOptions::default();
                options.if_not_exists = true;
                options.if_none_match = Some("\"etag-1\"".to_owned());
                options
            },
        )
        .expect("copy options must lower");

        for req in [
            core.azblob_copy_blob_request(
                &OperationContext::default(),
                "a.txt",
                "b.txt",
                &copy_args,
            )
            .await
            .expect("copy blob request must build"),
            core.azblob_complete_copy_block_list_request(
                "b.txt",
                &[(Uuid::nil().to_string(), 1)],
                &copy_args,
            )
            .expect("copy block list request must build"),
        ] {
            let values: Vec<_> = req.headers().get_all(IF_NONE_MATCH).iter().collect();
            assert_eq!(values, vec![&HeaderValue::from_static("*")]);
        }
    }

    #[test]
    fn test_serialize_put_block_list_request() {
        let req = PutBlockListRequest {
            latest: vec!["1".to_string(), "2".to_string(), "3".to_string()],
            ..Default::default()
        };

        let actual = quick_xml::se::to_string(&req).expect("must succeed");

        pretty_assertions::assert_eq!(
            actual,
            r#"
            <BlockList>
               <Latest>1</Latest>
               <Latest>2</Latest>
               <Latest>3</Latest>
            </BlockList>"#
                // Cleanup space and new line
                .replace([' ', '\n'], "")
                // Escape `"` by hand to address <https://github.com/tafia/quick-xml/issues/362>
                .replace('"', "&quot;")
        );

        let bs = "<?xml version=\"1.0\" encoding=\"utf-8\"?>
            <BlockList>
               <Latest>1</Latest>
               <Latest>2</Latest>
               <Latest>3</Latest>
            </BlockList>";

        let out: PutBlockListRequest =
            de::from_reader(Bytes::from(bs).reader()).expect("must success");
        assert_eq!(
            out.latest,
            vec!["1".to_string(), "2".to_string(), "3".to_string()]
        );
    }
}

/// AzblobError is the error returned by azure blob service.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct AzblobError {
    code: String,
    message: String,
    query_parameter_name: String,
    query_parameter_value: String,
    reason: String,
}

impl Debug for AzblobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut de = f.debug_struct("AzblobError");
        de.field("code", &self.code);
        // replace `\n` to ` ` for better reading.
        de.field("message", &self.message.replace('\n', " "));

        if !self.query_parameter_name.is_empty() {
            de.field("query_parameter_name", &self.query_parameter_name);
        }
        if !self.query_parameter_value.is_empty() {
            de.field("query_parameter_value", &self.query_parameter_value);
        }
        if !self.reason.is_empty() {
            de.field("reason", &self.reason);
        }

        de.finish()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ErrorContext {
    service_operation: ServiceOperation,
    caller_condition: bool,
    if_not_exists: bool,
    is_append_blob_initialization: bool,
    request_crc64: bool,
    redact_marker: bool,
}

impl ErrorContext {
    pub const fn new(service_operation: ServiceOperation) -> Self {
        Self {
            service_operation,
            caller_condition: false,
            if_not_exists: false,
            is_append_blob_initialization: false,
            request_crc64: false,
            redact_marker: false,
        }
    }

    pub(crate) fn for_list(marker: &str) -> Self {
        Self {
            redact_marker: !marker.is_empty(),
            ..Self::new(ServiceOperation("ListBlobs"))
        }
    }

    pub(crate) const fn with_request_crc64(mut self, request_crc64: bool) -> Self {
        self.request_crc64 = request_crc64;
        self
    }

    pub const fn with_caller_condition(mut self, caller_condition: bool) -> Self {
        self.caller_condition = caller_condition;
        self
    }

    pub const fn with_if_not_exists(mut self, if_not_exists: bool) -> Self {
        self.caller_condition = self.caller_condition || if_not_exists;
        self.if_not_exists = if_not_exists;
        self
    }

    pub const fn with_append_blob_initialization(
        mut self,
        is_append_blob_initialization: bool,
    ) -> Self {
        self.is_append_blob_initialization = is_append_blob_initialization;
        self
    }
}

pub(crate) fn parse_blob_metadata(path: &str, headers: &http::HeaderMap) -> Result<Metadata> {
    let mut meta = parse_into_metadata(path, headers)?.into_builder();
    if let Some(version_id) = parse_header_to_str(headers, constants::X_MS_VERSION_ID)? {
        meta.version(version_id);
    }

    let user_meta = parse_prefixed_headers(headers, X_MS_META_PREFIX);
    if !user_meta.is_empty() {
        meta.user_metadata(user_meta);
    }

    Ok(meta.build())
}

/// Parse error response into Error.
pub fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    parse_error_with_code(ctx, resp).0
}

/// Parse error response into Error together with its Azure error code if present.
pub(crate) fn parse_error_with_code(
    ctx: ErrorContext,
    resp: Response<Buffer>,
) -> (Error, Option<String>) {
    let (mut parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let bs_content = bs.chunk();
    let mut azblob_error = de::from_reader::<_, AzblobError>(bs_content.reader()).ok();

    if azblob_error.as_ref().is_none_or(|err| err.code.is_empty())
        && let Some(code) = parts
            .headers
            .get("x-ms-error-code")
            .and_then(|v| v.to_str().ok())
    {
        azblob_error.get_or_insert_with(AzblobError::default).code = code.to_string();
    }

    let (mut kind, mut retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        // Azure answers a missing, expired or invalid credential with 401
        // (e.g. `InvalidAuthenticationInfo`) and an insufficient one with 403.
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::NOT_MODIFIED | StatusCode::PRECONDITION_FAILED if ctx.caller_condition => {
            (ErrorKind::ConditionNotMatch, false)
        }
        StatusCode::RANGE_NOT_SATISFIABLE => (ErrorKind::RangeNotSatisfied, false),
        StatusCode::TOO_MANY_REQUESTS => (ErrorKind::RateLimited, true),
        StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let error_code = azblob_error
        .as_ref()
        .map(|err| err.code.as_str())
        .filter(|code| !code.is_empty())
        .map(str::to_owned);

    if let Some(code) = error_code.as_deref() {
        if let Some(classification) = parse_azblob_error_code(ctx, code, parts.status) {
            (kind, retryable) = classification;
        } else if matches!(
            parts.status,
            StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED
        ) {
            (kind, retryable) = (ErrorKind::Unexpected, false);
        }
    }

    // Block IDs can appear in both the request URI and Azure's error body.
    let message = match ctx.service_operation.0 {
        _ if ctx.redact_marker => {
            parts.extensions.remove::<http::Uri>();
            "ListBlobs failed with a continuation marker".to_string()
        }
        "PutBlock" | "PutBlockList" => {
            parts.extensions.remove::<http::Uri>();
            format!("{} failed ({})", ctx.service_operation.0, parts.status)
        }
        _ => azblob_error
            .map(|err| format!("{err:?}"))
            .unwrap_or_else(|| String::from_utf8_lossy(&bs).into_owned()),
    };

    let mut err =
        Error::new(kind, &message).with_context("service_operation", ctx.service_operation.0);

    err = with_azure_error_response_context(err, parts);

    if retryable {
        err = err.set_temporary();
    }

    (err, error_code)
}

/// Classify documented Blob Storage state errors by native code and status.
///
/// Reference: <https://learn.microsoft.com/rest/api/storageservices/blob-service-error-codes>
fn parse_azblob_error_code(
    ctx: ErrorContext,
    code: &str,
    status: StatusCode,
) -> Option<(ErrorKind, bool)> {
    match code {
        "Crc64Mismatch" if status == StatusCode::BAD_REQUEST && ctx.request_crc64 => {
            // Azure rejected the data before accepting the block or committing the write.
            Some((ErrorKind::ChecksumMismatch, true))
        }
        "ConditionNotMet" | "SourceConditionNotMet" | "TargetConditionNotMet"
            if ctx.caller_condition
                && matches!(
                    status,
                    StatusCode::NOT_MODIFIED | StatusCode::PRECONDITION_FAILED
                ) =>
        {
            Some((ErrorKind::ConditionNotMatch, false))
        }
        "BlobAlreadyExists" | "ContainerAlreadyExists" | "ResourceAlreadyExists" => {
            let classification = if ctx.if_not_exists {
                (ErrorKind::ConditionNotMatch, false)
            } else if ctx.is_append_blob_initialization {
                (ErrorKind::Conflict, true)
            } else {
                (ErrorKind::AlreadyExists, false)
            };
            Some(classification)
        }
        "DirectorySasNotSupportedVersion"
        | "FeatureVersionMismatch"
        | "PreviousSnapshotOperationNotSupported" => Some((ErrorKind::Unsupported, false)),
        "SnapshotOperationRateExceeded" => Some((ErrorKind::RateLimited, true)),
        "AppendPositionConditionNotMet"
        | "BlobArchived"
        | "BlobBeingRehydrated"
        | "BlobImmutableDueToLegalHold"
        | "BlobImmutableDueToPolicy"
        | "BlobNotArchived"
        | "BlobOperationNotSupported"
        | "BlobOverwritten"
        | "BlobTierInadequateForContentLength"
        | "BlockCountExceedsLimit"
        | "CannotChangeToLowerTier"
        | "ContainerBeingDeleted"
        | "ContainerDisabled"
        | "ContainerHasLegalHold"
        | "ContainerImmutabilityPolicyLocked"
        | "ContentLengthLargerThanTierLimit"
        | "CopyIdMismatch"
        | "IncrementalCopyBlobMismatch"
        | "IncrementalCopyOfEarlierSnapshotNotAllowed"
        | "IncrementalCopyOfEarlierVersionSnapshotNotAllowed"
        | "IncrementalCopySourceMustBeSnapshot"
        | "InvalidBlobType"
        | "InvalidSourceBlobType"
        | "InvalidSourceBlobUrl"
        | "LeaseAlreadyBroken"
        | "LeaseAlreadyPresent"
        | "LeaseIdMismatchWithBlobOperation"
        | "LeaseIdMismatchWithContainerOperation"
        | "LeaseIdMismatchWithLeaseOperation"
        | "LeaseIdMissing"
        | "LeaseIsBreakingAndCannotBeAcquired"
        | "LeaseIsBreakingAndCannotBeChanged"
        | "LeaseIsBrokenAndCannotBeRenewed"
        | "LeaseLost"
        | "LeaseNotPresentWithBlobOperation"
        | "LeaseNotPresentWithContainerOperation"
        | "LeaseNotPresentWithLeaseOperation"
        | "InfiniteLeaseDurationRequired"
        | "MaxBlobSizeConditionNotMet"
        | "NoPendingCopyOperation"
        | "OperationNotAllowedOnIncrementalCopyBlob"
        | "PendingCopyOperation"
        | "PreviousSnapshotNotFound"
        | "SequenceNumberConditionNotMet"
        | "SequenceNumberIncrementTooLarge"
        | "SnapshotCountExceeded"
        | "SnapshotsPresent"
        | "SystemInUse"
        | "ResourceTypeMismatch"
            if matches!(
                status,
                StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED
            ) =>
        {
            Some((ErrorKind::Conflict, false))
        }
        _ => None,
    }
}

#[cfg(test)]
mod error_tests {
    use super::*;

    #[test]
    fn block_errors_omit_ids_from_response_and_uri() {
        let resp = Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .extension(http::Uri::from_static(
                "https://example.com/blob?comp=block&blockid=private",
            ))
            .body(Buffer::from(
                "<Error><Code>InvalidBlockId</Code><Message>private</Message></Error>",
            ))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("PutBlock")), resp);
        assert!(!format!("{err:?} {err}").contains("private"));
    }

    #[test]
    fn test_parse_error_range_not_satisfiable() {
        let resp = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header("x-ms-error-code", "InvalidRange")
            .body(Buffer::new())
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("GetBlob")), resp);
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
    }

    #[test]
    fn append_blob_initialization_preserves_condition_and_retryability() {
        let conditional = ErrorContext::new(ServiceOperation("PutBlob"))
            .with_if_not_exists(true)
            .with_append_blob_initialization(true);
        assert_eq!(
            parse_azblob_error_code(conditional, "BlobAlreadyExists", StatusCode::CONFLICT),
            Some((ErrorKind::ConditionNotMatch, false))
        );

        let raced =
            ErrorContext::new(ServiceOperation("PutBlob")).with_append_blob_initialization(true);
        assert_eq!(
            parse_azblob_error_code(raced, "BlobAlreadyExists", StatusCode::CONFLICT),
            Some((ErrorKind::Conflict, true))
        );
    }

    #[test]
    fn unauthorized_and_forbidden_are_permission_denied() {
        for (status, code) in [
            (StatusCode::UNAUTHORIZED, "InvalidAuthenticationInfo"),
            (StatusCode::FORBIDDEN, "AuthorizationPermissionMismatch"),
        ] {
            let resp = Response::builder()
                .status(status)
                .header("x-ms-error-code", code)
                .body(Buffer::new())
                .unwrap();
            let err = parse_error(ErrorContext::new(ServiceOperation("GetBlob")), resp);
            assert_eq!(err.kind(), ErrorKind::PermissionDenied, "status {status}");
            assert!(!err.is_temporary(), "status {status}");
        }
    }
}
