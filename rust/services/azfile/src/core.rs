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

use std::collections::VecDeque;
use std::fmt::Debug;
use std::sync::Arc;

use http::HeaderName;
use http::HeaderValue;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header::CONTENT_DISPOSITION;
use http::header::CONTENT_LENGTH;
use http::header::CONTENT_TYPE;
use http::header::RANGE;
use reqsign_azure_storage::{Credential, RequestSigner};
use reqsign_core::{Context, ProvideCredentialDyn, Signer};

use opendal_core::raw::*;
use opendal_core::*;

const X_MS_VERSION: &str = "x-ms-version";
const X_MS_WRITE: &str = "x-ms-write";
const X_MS_FILE_RENAME_SOURCE: &str = "x-ms-file-rename-source";
const X_MS_CONTENT_LENGTH: &str = "x-ms-content-length";
const X_MS_TYPE: &str = "x-ms-type";
const X_MS_FILE_RENAME_REPLACE_IF_EXISTS: &str = "x-ms-file-rename-replace-if-exists";
pub const X_MS_META_PREFIX: &str = "x-ms-meta-";

pub struct AzfileCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub root: String,
    pub endpoint: String,
    pub share_name: String,
    pub skip_signature: bool,
    pub sign_ctx: Context,
    pub credential_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>>,
    pub request_signer: Arc<RequestSigner>,
    pub signers: HttpTransportCache<Signer<Credential>>,
}

impl Debug for AzfileCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzfileCore")
            .field("root", &self.root)
            .field("endpoint", &crate::config::redact_endpoint(&self.endpoint))
            .field("share_name", &self.share_name)
            .finish_non_exhaustive()
    }
}

impl AzfileCore {
    fn signer(&self, ctx: &OperationContext) -> Signer<Credential> {
        self.signers.get_or_init(ctx.http_transport(), |transport| {
            Signer::new(
                self.sign_ctx.clone().with_http_send(transport),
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

    pub async fn sign<T>(&self, ctx: &OperationContext, req: Request<T>) -> Result<Request<T>> {
        let (mut parts, body) = req.into_parts();

        // Insert x-ms-version header for normal requests.
        parts.headers.insert(
            HeaderName::from_static(X_MS_VERSION),
            // consistent with azdls and azblob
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

    #[inline]
    pub async fn send(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
    ) -> Result<Response<Buffer>> {
        ctx.http_transport().send(req).await
    }

    pub async fn azfile_read(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
    ) -> Result<Response<HttpBody>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );

        let mut req = Request::get(&url);

        if !range.is_full() {
            req = req.header(RANGE, range.to_header());
        }

        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("GetFile"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        ctx.http_transport().fetch(req).await
    }

    pub async fn azfile_create_file(
        &self,
        ctx: &OperationContext,
        path: &str,
        size: usize,
        args: &OpWrite,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_start_matches('/')
            .to_string();
        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );

        let mut req = Request::put(&url);

        // x-ms-content-length specifies the maximum size for the file, up to 4 tebibytes (TiB)
        // https://learn.microsoft.com/en-us/rest/api/storageservices/create-file
        req = req.header(X_MS_CONTENT_LENGTH, size);

        req = req.header(X_MS_TYPE, "file");

        // Content length must be 0 for create request.
        req = req.header(CONTENT_LENGTH, 0);

        if let Some(ty) = args.content_type() {
            req = req.header(CONTENT_TYPE, ty);
        }

        if let Some(pos) = args.content_disposition() {
            req = req.header(CONTENT_DISPOSITION, pos);
        }

        // Set user metadata headers.
        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                req = req.header(format!("{X_MS_META_PREFIX}{key}"), value);
            }
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("CreateFile"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azfile_update(
        &self,
        ctx: &OperationContext,
        path: &str,
        size: u64,
        position: u64,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_start_matches('/')
            .to_string();

        let url = format!(
            "{}/{}/{}?comp=range",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );

        let mut req = Request::put(&url);

        req = req.header(CONTENT_LENGTH, size);

        req = req.header(X_MS_WRITE, "update");

        req = req.header(
            RANGE,
            BytesRange::from(position..position + size).to_header(),
        );

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("PutRange"));

        let req = req.body(body).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azfile_get_file_properties(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);
        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );

        let req = Request::head(&url);

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetFileProperties"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azfile_get_directory_properties(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "{}/{}/{}?restype=directory",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );

        let req = Request::head(&url);

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetDirectoryProperties"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azfile_rename_request(
        &self,
        ctx: &OperationContext,
        path: &str,
        new_path: &str,
        if_not_exists: bool,
    ) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_start_matches('/')
            .to_string();

        let new_p = build_absolute_path(&self.root, new_path)
            .trim_start_matches('/')
            .to_string();

        let url = if path.ends_with('/') {
            format!(
                "{}/{}/{}?restype=directory&comp=rename",
                self.endpoint,
                self.share_name,
                percent_encode_path(&new_p)
            )
        } else {
            format!(
                "{}/{}/{}?comp=rename",
                self.endpoint,
                self.share_name,
                percent_encode_path(&new_p)
            )
        };

        let mut req = Request::put(&url);

        req = req.header(CONTENT_LENGTH, 0);

        // x-ms-file-rename-source specifies the file or directory to be renamed.
        // the value must be a URL style path
        // the official document does not mention the URL style path
        // find the solution from the community FAQ and implementation of the Java-SDK
        // ref: https://learn.microsoft.com/en-us/answers/questions/799611/azure-file-service-rest-api(rename)?page=1
        let source_url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );
        let mut source = build_header_value(&source_url)?;
        if !self.skip_signature {
            // Only a SAS credential changes the URI; shared key and bearer
            // token authorize the source through the rename request.
            let (mut parts, ()) = Request::get(&source_url)
                .body(())
                .map_err(new_request_build_error)?
                .into_parts();
            let unsigned = parts.uri.clone();
            self.signer(ctx)
                .sign(&mut parts, None)
                .await
                .map_err(|e| new_request_sign_error(e.into()))?;
            if parts.uri != unsigned {
                source = build_header_value(&parts.uri.to_string())?;
                source.set_sensitive(true);
            }
        }

        req = req.header(X_MS_FILE_RENAME_SOURCE, source);

        // Azure Files replaces an existing destination by default. Disabling
        // replacement makes a conflicting destination fail with ResourceAlreadyExists.
        req = req.header(
            X_MS_FILE_RENAME_REPLACE_IF_EXISTS,
            if if_not_exists { "false" } else { "true" },
        );

        req.extension(Operation::Rename)
            .extension(ServiceOperation("Rename"))
            .body(Buffer::new())
            .map_err(new_request_build_error)
    }

    pub async fn azfile_rename(
        &self,
        ctx: &OperationContext,
        path: &str,
        new_path: &str,
        if_not_exists: bool,
    ) -> Result<Response<Buffer>> {
        let req = self
            .azfile_rename_request(ctx, path, new_path, if_not_exists)
            .await?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azfile_create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_start_matches('/')
            .to_string();

        let url = format!(
            "{}/{}/{}?restype=directory",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );

        let mut req = Request::put(&url);

        req = req.header(CONTENT_LENGTH, 0);

        let req = req
            .extension(Operation::CreateDir)
            .extension(ServiceOperation("CreateDirectory"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azfile_delete_file(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_start_matches('/')
            .to_string();

        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );

        let req = Request::delete(&url);

        let req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteFile"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azfile_delete_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_start_matches('/')
            .to_string();

        let url = format!(
            "{}/{}/{}?restype=directory",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p)
        );

        let req = Request::delete(&url);

        let req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteDirectory"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azfile_list(
        &self,
        ctx: &OperationContext,
        path: &str,
        limit: &Option<usize>,
        continuation: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_start_matches('/')
            .to_string();

        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.share_name,
            percent_encode_path(&p),
        );

        let mut url = QueryPairsWriter::new(&url)
            .push("restype", "directory")
            .push("comp", "list")
            .push("include", "Timestamps,ETag");

        if !continuation.is_empty() {
            url = url.push("marker", &percent_encode_path(continuation));
        }

        if let Some(limit) = limit {
            url = url.push("maxresults", &limit.to_string());
        }

        let req = Request::get(url.finish());

        let req = req
            .extension(Operation::List)
            .extension(ServiceOperation("ListDirectoriesAndFiles"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn ensure_parent_dir_exists(&self, ctx: &OperationContext, path: &str) -> Result<()> {
        let mut dirs = VecDeque::default();
        // azure file service does not support recursive directory creation
        let mut p = path;
        while p != "/" {
            p = get_parent(p);
            dirs.push_front(p);
        }

        let mut pop_dir_count = dirs.len();
        for dir in dirs.iter().rev() {
            let resp = self.azfile_get_directory_properties(ctx, dir).await?;
            if resp.status() == StatusCode::NOT_FOUND {
                pop_dir_count -= 1;
                continue;
            }
            break;
        }

        for dir in dirs.iter().skip(pop_dir_count) {
            let resp = self.azfile_create_dir(ctx, dir).await?;

            if resp.status() == StatusCode::CREATED {
                continue;
            }

            if resp
                .headers()
                .get("x-ms-error-code")
                .map(|value| value.to_str().unwrap_or(""))
                .unwrap_or_else(|| "")
                == "ResourceAlreadyExists"
            {
                continue;
            }

            return Err(parse_error(
                ErrorContext::new(ServiceOperation("CreateDirectory")),
                resp,
            ));
        }

        Ok(())
    }
}

use bytes::Buf;
use opendal_core::raw::ServiceOperation;
use opendal_service_azure_common::with_azure_error_response_context;
use quick_xml::de;
use serde::Deserialize;

/// AzfileError is the error returned by azure file service.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct AzfileError {
    code: String,
    message: String,
    query_parameter_name: String,
    query_parameter_value: String,
    reason: String,
}

impl Debug for AzfileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut de = f.debug_struct("AzfileError");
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

/// Context needed to classify an error from this service.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ErrorContext {
    service_operation: ServiceOperation,
    conditional: bool,
}

impl ErrorContext {
    pub(crate) const fn new(service_operation: ServiceOperation) -> Self {
        Self {
            service_operation,
            conditional: false,
        }
    }

    pub(crate) const fn with_conditional(mut self, conditional: bool) -> Self {
        self.conditional = conditional;
        self
    }
}

/// Parse an error response using its service request context.
pub(crate) fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let mut azfile_error = de::from_reader::<_, AzfileError>(bs.clone().reader()).ok();
    if azfile_error.as_ref().is_none_or(|err| err.code.is_empty())
        && let Some(code) = parts
            .headers
            .get("x-ms-error-code")
            .and_then(|value| value.to_str().ok())
    {
        azfile_error.get_or_insert_with(AzfileError::default).code = code.to_string();
    }

    let (mut kind, mut retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::RANGE_NOT_SATISFIABLE => (ErrorKind::RangeNotSatisfied, false),
        StatusCode::TOO_MANY_REQUESTS => (ErrorKind::RateLimited, true),
        StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    if let Some(azfile_error) = &azfile_error {
        match azfile_error.code.as_str() {
            "ParentNotFound" => {
                (kind, retryable) = (ErrorKind::NotFound, false);
            }
            "ResourceAlreadyExists" if ctx.conditional => {
                (kind, retryable) = (ErrorKind::ConditionNotMatch, false);
            }
            "ResourceAlreadyExists" => {
                (kind, retryable) = (ErrorKind::AlreadyExists, false);
            }
            "DeletePending" | "ShareBeingDeleted"
                if ctx.service_operation == ServiceOperation("CreateDirectory") =>
            {
                (kind, retryable) = (ErrorKind::Conflict, true);
            }
            "CannotDeleteFileOrDirectory"
            | "ContainerQuotaDowngradeNotAllowed"
            | "DeletePending"
            | "DeleteShareWhenSnapshotLeased"
            | "DirectoryNotEmpty"
            | "FileGenerationMismatch"
            | "FileLockConflict"
            | "FileOpenBySmbClient"
            | "LeaseAcquireDuringShareDelete"
            | "LeaseIdMismatchWithFileLeaseOperation"
            | "LeaseIdMismatchWithFileOperation"
            | "LeaseIdMismatchWithFileShareLeaseOperation"
            | "LeaseIdMismatchWithFileShareOperation"
            | "LeaseIdMissingWithFileOperation"
            | "LeaseIdMissingWithFileShareOperation"
            | "LeaseLostWithFileOperation"
            | "LeaseLostWithFileShareOperation"
            | "LeaseNotPresentWithFileLeaseOperation"
            | "LeaseNotPresentWithFileOperation"
            | "LeaseNotPresentWithFileShareLeaseOperation"
            | "LeaseNotPresentWithFileShareOperation"
            | "PreviousSnapshotNotFound"
            | "PreviousSnapshotOperationNotSupported"
            | "ReadOnlyAttribute"
            | "RenameCannotOverwriteDestinationFile"
            | "RenameCycle"
            | "RenameDirectoryHasOpenFiles"
            | "ShareAlreadyExists"
            | "ShareBeingDeleted"
            | "ShareHasSnapshots"
            | "ShareSnapshotInProgress"
            | "SharingViolation" => {
                (kind, retryable) = (ErrorKind::Conflict, false);
            }
            _ if matches!(
                parts.status,
                StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED
            ) =>
            {
                (kind, retryable) = (ErrorKind::Unexpected, false);
            }
            _ => {}
        }
    }

    let message = azfile_error
        .map(|err| format!("{err:?}"))
        .unwrap_or_else(|| String::from_utf8_lossy(&bs).into_owned());

    let mut err = Error::new(kind, &message);

    err = err.with_context("service_operation", ctx.service_operation.0);
    err = with_azure_error_response_context(err, parts);

    if retryable {
        err = err.set_temporary();
    }

    err
}

#[cfg(test)]
mod tests {
    use reqsign_azure_storage::StaticCredentialProvider;

    use super::*;

    #[tokio::test]
    async fn test_rename_source_carries_only_sas_credential() {
        let rename_source = async |credential: StaticCredentialProvider, skip_signature: bool| {
            let core = AzfileCore {
                info: ServiceInfo::new("azfile", "/", ""),
                capability: Capability::default(),
                root: "/".to_string(),
                endpoint: "https://acc.file.core.windows.net".to_string(),
                share_name: "share".to_string(),
                skip_signature,
                sign_ctx: opendal_core::raw::reqsign_context(),
                credential_provider: Arc::new(credential),
                request_signer: Arc::new(RequestSigner::new()),
                signers: HttpTransportCache::new(),
            };
            let req = core
                .azfile_rename_request(&OperationContext::default(), "a", "b", false)
                .await
                .expect("must build");
            let source = &req.headers()[X_MS_FILE_RENAME_SOURCE];
            (source.to_str().unwrap().to_string(), source.is_sensitive())
        };
        let key = || StaticCredentialProvider::new_shared_key("acc", "a2V5");
        let sas = || StaticCredentialProvider::new_sas_token("sv=x&sig=y");
        let url = "https://acc.file.core.windows.net/share/a";

        assert_eq!(rename_source(key(), false).await, (url.to_string(), false));
        assert_eq!(
            rename_source(sas(), false).await,
            (format!("{url}?sv=x&sig=y"), true)
        );
        assert_eq!(rename_source(sas(), true).await, (url.to_string(), false));
    }

    #[tokio::test]
    async fn test_rename_replace_if_exists_header_for_file_and_directory() {
        let credential = StaticCredentialProvider::new_shared_key("acc", "a2V5");
        let core = AzfileCore {
            info: ServiceInfo::new("azfile", "/", ""),
            capability: Capability::default(),
            root: "/".to_string(),
            endpoint: "https://acc.file.core.windows.net".to_string(),
            share_name: "share".to_string(),
            skip_signature: true,
            sign_ctx: opendal_core::raw::reqsign_context(),
            credential_provider: Arc::new(credential),
            request_signer: Arc::new(RequestSigner::new()),
            signers: HttpTransportCache::new(),
        };
        let ctx = OperationContext::default();

        for (from, to, expected_url) in [
            (
                "a",
                "b",
                "https://acc.file.core.windows.net/share/b?comp=rename",
            ),
            (
                "dir/",
                "new_dir/",
                "https://acc.file.core.windows.net/share/new_dir/?restype=directory&comp=rename",
            ),
        ] {
            for (if_not_exists, expected) in [(false, "true"), (true, "false")] {
                let req = core
                    .azfile_rename_request(&ctx, from, to, if_not_exists)
                    .await
                    .expect("must build");

                assert_eq!(req.uri().to_string(), expected_url);
                assert_eq!(
                    req.headers()[X_MS_FILE_RENAME_REPLACE_IF_EXISTS]
                        .to_str()
                        .unwrap(),
                    expected,
                    "if_not_exists={if_not_exists}, path={from}"
                );
            }
        }
    }

    fn parse_native_error(operation: &'static str, status: StatusCode, code: &str) -> Error {
        let resp = Response::builder()
            .status(status)
            .header("x-ms-error-code", code)
            .body(Buffer::new())
            .expect("response must build");
        parse_error(ErrorContext::new(ServiceOperation(operation)), resp)
    }

    #[test]
    fn test_parse_native_conflict_codes() {
        let err = parse_native_error("CreateDirectory", StatusCode::CONFLICT, "DeletePending");
        assert_eq!(err.kind(), ErrorKind::Conflict);
        assert!(err.is_temporary());

        let err = parse_native_error("PutRange", StatusCode::CONFLICT, "FileLockConflict");
        assert_eq!(err.kind(), ErrorKind::Conflict);
        assert!(!err.is_temporary());

        let err = parse_native_error(
            "GetFileProperties",
            StatusCode::PRECONDITION_FAILED,
            "LeaseIdMismatchWithFileOperation",
        );
        assert_eq!(err.kind(), ErrorKind::Conflict);
        assert!(!err.is_temporary());
    }

    #[test]
    fn test_parse_error_range_not_satisfiable() {
        // Real Azure Files response observed in Nightly Tier B behavior tests:
        // GET with a range past EOF returns 416 with x-ms-error-code InvalidRange.
        let body = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\
             <Error><Code>InvalidRange</Code>\
             <Message>The range specified is invalid for the current size of the resource.</Message>\
             </Error>";
        let resp = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header("content-length", "249")
            .header("content-type", "application/xml")
            .header("content-range", "bytes */6")
            .header("server", "Windows-Azure-File/1.0 Microsoft-HTTPAPI/2.0")
            .header("x-ms-version", "2022-11-02")
            .header("x-ms-error-code", "InvalidRange")
            .body(Buffer::from(body.to_string()))
            .expect("response must build");

        let err = parse_error(ErrorContext::new(ServiceOperation("GetFile")), resp);
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
    }

    #[test]
    fn test_parse_non_conflict_native_codes() {
        assert_eq!(
            parse_native_error(
                "CreateDirectory",
                StatusCode::CONFLICT,
                "ResourceAlreadyExists"
            )
            .kind(),
            ErrorKind::AlreadyExists
        );
        assert_eq!(
            parse_native_error("CreateDirectory", StatusCode::NOT_FOUND, "ParentNotFound").kind(),
            ErrorKind::NotFound
        );
        assert_eq!(
            parse_native_error(
                "GetFileProperties",
                StatusCode::PRECONDITION_FAILED,
                "UnknownPrecondition"
            )
            .kind(),
            ErrorKind::Unexpected
        );
    }

    #[test]
    fn test_parse_resource_already_exists_for_conditional_rename() {
        let xml_body = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\
             <Error><Code>ResourceAlreadyExists</Code>\
             <Message>The specified resource already exists.</Message>\
             </Error>";

        for (body, header_code) in [(xml_body, None), ("", Some("ResourceAlreadyExists"))] {
            let resp = || {
                let mut builder = Response::builder().status(StatusCode::CONFLICT);
                if let Some(code) = header_code {
                    builder = builder.header("x-ms-error-code", code);
                }
                builder
                    .body(Buffer::from(body.to_string()))
                    .expect("response must build")
            };

            let err = parse_error(
                ErrorContext::new(ServiceOperation("Rename")).with_conditional(true),
                resp(),
            );
            assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
            assert!(!err.is_temporary());

            let err = parse_error(ErrorContext::new(ServiceOperation("Rename")), resp());
            assert_eq!(err.kind(), ErrorKind::AlreadyExists);
            assert!(!err.is_temporary());
        }
    }

    #[test]
    fn debug_redacts_endpoint_credentials() {
        for prefix in ["", " ", "\t"] {
            let core = AzfileCore {
                info: ServiceInfo::new("azfile", "/", ""),
                capability: Capability::default(),
                root: "/projects".to_string(),
                endpoint: format!(
                    "{prefix}https://alice:endpoint-secret@example.com?token=query-secret"
                ),
                share_name: "share".to_string(),
                skip_signature: true,
                sign_ctx: opendal_core::raw::reqsign_context(),
                credential_provider: Arc::new(StaticCredentialProvider::new_shared_key(
                    "acc", "a2V5",
                )),
                request_signer: Arc::new(RequestSigner::new()),
                signers: HttpTransportCache::new(),
            };

            let debug = format!("{core:?}");
            for secret in ["alice", "endpoint-secret", "query-secret"] {
                assert!(!debug.contains(secret), "{debug}");
            }
            assert!(debug.contains("https://[REDACTED]@example.com"), "{debug}");
            assert!(debug.contains("share"), "{debug}");
            assert!(debug.contains("/projects"), "{debug}");
        }
    }
}
