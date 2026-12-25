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

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use http::HeaderName;
use http::HeaderValue;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header::CONTENT_DISPOSITION;
use http::header::CONTENT_LENGTH;
use http::header::CONTENT_TYPE;
use http::header::IF_MATCH;
use http::header::IF_MODIFIED_SINCE;
use http::header::IF_NONE_MATCH;
use http::header::IF_UNMODIFIED_SINCE;
use reqsign_azure_storage::{Credential, RequestSigner};
use reqsign_core::{Context, ProvideCredentialDyn, Signer};

use opendal_core::raw::*;
use opendal_core::*;

const X_MS_RENAME_SOURCE: &str = "x-ms-rename-source";
const X_MS_VERSION: &str = "x-ms-version";
pub const X_MS_VERSION_ID: &str = "x-ms-version-id";
const X_MS_CONTINUATION: &str = "x-ms-continuation";
pub const DIRECTORY: &str = "directory";
pub const FILE: &str = "file";
// Format: `n1=base64(v1),n2=base64(v2),...`.
// See https://learn.microsoft.com/en-us/rest/api/storageservices/datalakestoragegen2/path/create
const X_MS_PROPERTIES: &str = "x-ms-properties";

pub struct AzdlsCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub filesystem: String,
    pub root: String,
    pub endpoint: String,
    pub enable_hns: bool,

    pub sign_ctx: Context,
    pub credential_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>>,
    pub request_signer: Arc<RequestSigner>,
    pub signers: HttpTransportCache<Signer<Credential>>,
}

impl Debug for AzdlsCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzdlsCore")
            .field("filesystem", &self.filesystem)
            .field("root", &self.root)
            .field("endpoint", &super::config::redact_endpoint(&self.endpoint))
            .field("enable_hns", &self.enable_hns)
            .finish_non_exhaustive()
    }
}

impl AzdlsCore {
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
            // 2022-11-02 is the version supported by Azurite V3 and
            // used by Azure Portal, We use this version to make
            // sure most our developer happy.
            //
            // In the future, we could allow users to configure this value.
            HeaderValue::from_static("2022-11-02"),
        );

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
}

impl AzdlsCore {
    pub async fn azdls_read(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.filesystem,
            percent_encode_path(&p)
        );

        let mut req = Request::get(&url);

        if !range.is_full() {
            req = req.header(http::header::RANGE, range.to_header());
        }

        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }
        if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }
        if let Some(if_modified_since) = args.if_modified_since() {
            req = req.header(IF_MODIFIED_SINCE, if_modified_since.format_http_date());
        }
        if let Some(if_unmodified_since) = args.if_unmodified_since() {
            req = req.header(IF_UNMODIFIED_SINCE, if_unmodified_since.format_http_date());
        }

        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("ReadFile"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let req = self.sign(ctx, req).await?;
        ctx.http_transport().fetch(req).await
    }

    /// resource should be one of `file` or `directory`
    ///
    /// ref: https://learn.microsoft.com/en-us/rest/api/storageservices/datalakestoragegen2/path/create
    pub async fn azdls_create(
        &self,
        ctx: &OperationContext,
        path: &str,
        resource: &str,
        args: &OpWrite,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();

        let url = format!(
            "{}/{}/{}?resource={resource}",
            self.endpoint,
            self.filesystem,
            percent_encode_path(&p)
        );

        let mut req = Request::put(&url);

        // Content length must be 0 for create request.
        req = req.header(CONTENT_LENGTH, 0);

        if let Some(ty) = args.content_type() {
            req = req.header(CONTENT_TYPE, ty)
        }

        if let Some(pos) = args.content_disposition() {
            req = req.header(CONTENT_DISPOSITION, pos)
        }

        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        } else if let Some(v) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, v);
        }

        if let Some(user_metadata) = args.user_metadata()
            && !user_metadata.is_empty()
        {
            let user_metadata = user_metadata
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value.to_owned()))
                .collect();
            req = req.header(X_MS_PROPERTIES, encode_user_metadata(&user_metadata));
        }

        let operation = if resource == DIRECTORY {
            Operation::CreateDir
        } else {
            Operation::Write
        };
        let service_operation = if resource == DIRECTORY {
            ServiceOperation("CreateDirectory")
        } else {
            ServiceOperation("CreateFile")
        };

        let req = req
            .extension(operation)
            .extension(service_operation)
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azdls_rename_request(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
    ) -> Result<Request<Buffer>> {
        let source = build_absolute_path(&self.root, from);
        let target = build_absolute_path(&self.root, to);

        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.filesystem,
            percent_encode_path(&target)
        );

        let source_path = format!("/{}/{}", self.filesystem, percent_encode_path(&source));
        let req = Request::put(&url)
            .header(X_MS_RENAME_SOURCE, build_header_value(&source_path)?)
            .header(CONTENT_LENGTH, 0)
            .extension(Operation::Rename)
            .extension(ServiceOperation("RenamePath"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let had_query = req.uri().query().is_some();
        let mut req = self.sign(ctx, req).await?;
        // Header-mode signing adds a query only for SAS. Use the same token
        // for the source to avoid resolving credentials twice for one rename.
        if !had_query && let Some(sas) = req.uri().query() {
            let mut rename_source = build_header_value(&format!("{source_path}?{sas}"))?;
            rename_source.set_sensitive(true);
            req.headers_mut()
                .insert(HeaderName::from_static(X_MS_RENAME_SOURCE), rename_source);
        }
        Ok(req)
    }

    pub async fn azdls_rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
    ) -> Result<Response<Buffer>> {
        let req = self.azdls_rename_request(ctx, from, to).await?;
        self.send(ctx, req).await
    }

    /// ref: https://learn.microsoft.com/en-us/rest/api/storageservices/datalakestoragegen2/path/update
    #[allow(clippy::too_many_arguments)]
    pub async fn azdls_append(
        &self,
        ctx: &OperationContext,
        path: &str,
        size: Option<u64>,
        position: u64,
        flush: bool,
        close: bool,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let mut url = format!(
            "{}/{}/{}?action=append&position={}",
            self.endpoint,
            self.filesystem,
            percent_encode_path(&p),
            position
        );

        if flush {
            url.push_str("&flush=true");
        }
        if close {
            url.push_str("&close=true");
        }

        let mut req = Request::patch(&url);

        if let Some(size) = size {
            req = req.header(CONTENT_LENGTH, size)
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("AppendData"))
            .body(body)
            .map_err(new_request_build_error)?;

        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    /// Flush pending data appended by [`azdls_append`].
    pub async fn azdls_flush(
        &self,
        ctx: &OperationContext,
        path: &str,
        position: u64,
        close: bool,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let mut url = format!(
            "{}/{}/{}?action=flush&position={}",
            self.endpoint,
            self.filesystem,
            percent_encode_path(&p),
            position
        );

        if close {
            url.push_str("&close=true");
        }

        let req = Request::patch(&url)
            .header(CONTENT_LENGTH, 0)
            .extension(Operation::Write)
            .extension(ServiceOperation("FlushData"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azdls_get_properties(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpStat,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();

        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.filesystem,
            percent_encode_path(&p)
        );

        let mut req = Request::head(&url);

        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }
        if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }
        if let Some(if_modified_since) = args.if_modified_since() {
            req = req.header(IF_MODIFIED_SINCE, if_modified_since.format_http_date());
        }
        if let Some(if_unmodified_since) = args.if_unmodified_since() {
            req = req.header(IF_UNMODIFIED_SINCE, if_unmodified_since.format_http_date());
        }

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetPathProperties"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azdls_stat_metadata(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpStat,
    ) -> Result<Metadata> {
        let resp = self.azdls_get_properties(ctx, path, args).await?;

        if resp.status() != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("GetPathProperties"))
                    .with_caller_condition(args.is_conditional()),
                resp,
            ));
        }

        let headers = resp.headers();
        let mut meta = parse_into_metadata(path, headers)?.into_builder();

        if let Some(version_id) = parse_header_to_str(headers, X_MS_VERSION_ID)? {
            meta.version(version_id);
        }

        if let Some(value) = parse_header_to_str(headers, X_MS_PROPERTIES)? {
            let user_meta = decode_user_metadata(value);
            if !user_meta.is_empty() {
                meta.user_metadata(user_meta);
            }
        }

        let resource = resp
            .headers()
            .get("x-ms-resource-type")
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "azdls should return x-ms-resource-type header, but it's missing",
                )
            })?
            .to_str()
            .map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    "azdls should return x-ms-resource-type header, but it's not a valid string",
                )
                .set_source(err)
            })?;

        match resource {
            FILE => {
                let content_length = parse_content_length(headers)?.ok_or_else(|| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "azdls file response does not contain content length",
                    )
                })?;
                meta.set_file(content_length);
                Ok(meta.build())
            }
            DIRECTORY => {
                meta.set_dir();
                Ok(meta.build())
            }
            v => Err(Error::new(
                ErrorKind::Unexpected,
                "azdls returns an unknown x-ms-resource-type",
            )
            .with_context("resource", v)),
        }
    }

    pub async fn azdls_delete(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpDelete,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();

        let url = format!(
            "{}/{}/{}",
            self.endpoint,
            self.filesystem,
            percent_encode_path(&p)
        );

        let mut req = Request::delete(&url);

        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        let req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeletePath"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azdls_recursive_delete(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpDelete,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();

        let base = format!(
            "{}/{}/{}",
            self.endpoint,
            self.filesystem,
            percent_encode_path(&p)
        );

        let mut continuation = String::new();

        loop {
            let mut url = QueryPairsWriter::new(&base).push("recursive", "true");

            if self.enable_hns {
                url = url.push("paginated", "true");
            }

            if !continuation.is_empty() {
                url = url.push("continuation", &percent_encode_path(&continuation));
            }

            let mut req = Request::delete(url.finish());

            if let Some(if_match) = args.if_match() {
                req = req.header(IF_MATCH, if_match);
            }

            let req = req
                .extension(Operation::Delete)
                .extension(ServiceOperation("RecursiveDeletePath"))
                .body(Buffer::new())
                .map_err(new_request_build_error)?;

            let req = self.sign(ctx, req).await?;
            let resp = self.send(ctx, req).await?;

            let status = resp.status();
            match status {
                StatusCode::OK | StatusCode::ACCEPTED | StatusCode::NOT_FOUND => {}
                _ => {
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("RecursiveDeletePath"))
                            .with_delete_match_condition(args.if_match().is_some()),
                        resp,
                    ));
                }
            }

            let next = resp
                .headers()
                .get(X_MS_CONTINUATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .trim();

            if next.is_empty() {
                return Ok(resp);
            }

            continuation = next.to_string();
        }
    }

    pub async fn azdls_list(
        &self,
        ctx: &OperationContext,
        path: &str,
        continuation: &str,
        limit: Option<usize>,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();

        let mut url = QueryPairsWriter::new(&format!("{}/{}", self.endpoint, self.filesystem))
            .push("resource", "filesystem")
            .push("recursive", "false");
        if !p.is_empty() {
            url = url.push("directory", &percent_encode_path(&p));
        }
        if let Some(limit) = limit {
            url = url.push("maxResults", &limit.to_string());
        }
        if !continuation.is_empty() {
            url = url.push("continuation", &percent_encode_path(continuation));
        }

        let req = Request::get(url.finish())
            .extension(Operation::List)
            .extension(ServiceOperation("ListPaths"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let req = self.sign(ctx, req).await?;
        self.send(ctx, req).await
    }

    pub async fn azdls_ensure_parent_path(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Option<Response<Buffer>>> {
        let abs_target_path = path.trim_end_matches('/').to_string();
        let abs_target_path = abs_target_path.as_str();
        let mut parts: Vec<&str> = abs_target_path
            .split('/')
            .filter(|x| !x.is_empty())
            .collect();

        if !parts.is_empty() {
            parts.pop();
        }

        if !parts.is_empty() {
            let parent_path = parts.join("/");
            let resp = self
                .azdls_create(ctx, &parent_path, DIRECTORY, &OpWrite::default())
                .await?;

            Ok(Some(resp))
        } else {
            Ok(None)
        }
    }
}

fn encode_user_metadata(metadata: &HashMap<String, String>) -> String {
    metadata
        .iter()
        .map(|(k, v)| format!("{k}={}", BASE64_STANDARD.encode(v)))
        .collect::<Vec<_>>()
        .join(",")
}

fn decode_user_metadata(value: &str) -> HashMap<String, String> {
    value
        .split(',')
        .filter_map(|pair| {
            let (key, encoded) = pair.split_once('=')?;
            let bytes = BASE64_STANDARD.decode(encoded.trim()).ok()?;
            let decoded = String::from_utf8(bytes).ok()?;
            Some((key.trim().to_string(), decoded))
        })
        .collect()
}

use bytes::Buf;
use opendal_core::raw::ServiceOperation;
use opendal_service_azure_common::with_azure_error_response_context;
use quick_xml::de;
use serde::Deserialize;

/// AzdlsJsonErrorWrapper parses JSON error responses returned by the ADLS Gen2 DFS API.
#[derive(Deserialize)]
struct AzdlsJsonErrorWrapper {
    error: AzdlsJsonError,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct AzdlsJsonError {
    code: String,
    message: String,
}

/// AzdlsError is the error returned by azure dfs service.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct AzdlsError {
    code: String,
    message: String,
    query_parameter_name: String,
    query_parameter_value: String,
    reason: String,
}

impl Debug for AzdlsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut de = f.debug_struct("AzdlsError");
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
    caller_condition: bool,
    if_not_exists: bool,
    delete_match_condition: bool,
}

impl ErrorContext {
    pub(crate) const fn new(service_operation: ServiceOperation) -> Self {
        Self {
            service_operation,
            caller_condition: false,
            if_not_exists: false,
            delete_match_condition: false,
        }
    }

    pub(crate) const fn with_caller_condition(mut self, caller_condition: bool) -> Self {
        self.caller_condition = caller_condition;
        self
    }

    /// Marks a create request that carries an `If-None-Match` precondition
    /// (`*` or a specific ETag), where ADLS may report precondition failure
    /// as `409 PathAlreadyExists`.
    pub(crate) const fn with_if_not_exists(mut self, if_not_exists: bool) -> Self {
        self.caller_condition = self.caller_condition || if_not_exists;
        self.if_not_exists = if_not_exists;
        self
    }

    pub(crate) const fn with_delete_match_condition(
        mut self,
        delete_match_condition: bool,
    ) -> Self {
        self.caller_condition = self.caller_condition || delete_match_condition;
        self.delete_match_condition = delete_match_condition;
        self
    }
}

/// Parse an error response using its service request context.
pub(crate) fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let mut azdls_error = serde_json::from_slice::<AzdlsJsonErrorWrapper>(&bs)
        .ok()
        .map(|wrapper| AzdlsError {
            code: wrapper.error.code,
            message: wrapper.error.message,
            ..Default::default()
        })
        .filter(|err| !err.code.is_empty() || !err.message.is_empty())
        .or_else(|| {
            de::from_reader::<_, AzdlsError>(bs.clone().reader())
                .ok()
                .filter(|err| {
                    !err.code.is_empty() || !err.message.is_empty() || !err.reason.is_empty()
                })
        });
    if azdls_error.as_ref().is_none_or(|err| err.code.is_empty())
        && let Some(code) = parts
            .headers
            .get("x-ms-error-code")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|code| !code.is_empty())
    {
        let err = azdls_error.get_or_insert_with(|| AzdlsError {
            message: String::from_utf8_lossy(&bs).into_owned(),
            ..Default::default()
        });
        err.code = code.to_string();
    }

    let (mut kind, mut retryable) = match parts.status {
        StatusCode::NOT_FOUND if ctx.delete_match_condition => {
            (ErrorKind::ConditionNotMatch, false)
        }
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::PRECONDITION_FAILED | StatusCode::NOT_MODIFIED if ctx.caller_condition => {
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

    if let Some(azdls_error) = &azdls_error
        && !azdls_error.code.is_empty()
    {
        match azdls_error.code.as_str() {
            "ConditionNotMet" if ctx.caller_condition => {
                (kind, retryable) = (ErrorKind::ConditionNotMatch, false);
            }
            "PathAlreadyExists" if ctx.if_not_exists => {
                (kind, retryable) = (ErrorKind::ConditionNotMatch, false);
            }
            "PathAlreadyExists" => {
                (kind, retryable) = (ErrorKind::AlreadyExists, false);
            }
            "DestinationPathIsBeingDeleted"
            | "DirectoryNotEmpty"
            | "FilesystemBeingDeleted"
            | "InvalidDestinationPath"
            | "InvalidFlushOperation"
            | "LeaseAlreadyPresent"
            | "LeaseIdMismatchWithLeaseOperation"
            | "LeaseIdMismatchWithPathOperation"
            | "LeaseIdMissing"
            | "LeaseIsAlreadyBroken"
            | "LeaseIsBreakingAndCannotBeAcquired"
            | "LeaseIsBreakingAndCannotBeChanged"
            | "LeaseIsBrokenAndCannotBeRenewed"
            | "LeaseNotPresentWithLeaseOperation"
            | "PathConflict"
            | "ResourceTypeMismatch"
            | "SourcePathIsBeingDeleted" => {
                (kind, retryable) = (ErrorKind::Conflict, false);
            }
            _ if parts.status == StatusCode::CONFLICT
                || (parts.status == StatusCode::PRECONDITION_FAILED && !ctx.caller_condition) =>
            {
                (kind, retryable) = (ErrorKind::Unexpected, false);
            }
            _ => {}
        }
    }

    let message = azdls_error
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
        let rename_source = async |credential: StaticCredentialProvider| {
            let core = AzdlsCore {
                info: ServiceInfo::new("azdls", "/", ""),
                capability: Capability::default(),
                filesystem: "fs".to_string(),
                root: "/".to_string(),
                endpoint: "https://acc.dfs.core.windows.net".to_string(),
                enable_hns: false,
                sign_ctx: reqsign_context(),
                credential_provider: Arc::new(credential),
                request_signer: Arc::new(RequestSigner::new()),
                signers: HttpTransportCache::new(),
            };
            let req = core
                .azdls_rename_request(&OperationContext::default(), "a", "b")
                .await
                .expect("must build");
            let source = &req.headers()[X_MS_RENAME_SOURCE];
            (source.to_str().unwrap().to_string(), source.is_sensitive())
        };

        assert_eq!(
            rename_source(StaticCredentialProvider::new_shared_key("acc", "a2V5")).await,
            ("/fs/a".to_string(), false)
        );
        assert_eq!(
            rename_source(StaticCredentialProvider::new_sas_token("sv=x&sig=y")).await,
            ("/fs/a?sv=x&sig=y".to_string(), true)
        );
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn test_rename_reuses_the_resolved_sas() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        use reqsign_core::time::Timestamp;
        use reqsign_core::{ProvideCredential, ProvideCredentialChain};

        use crate::Azdls;
        use crate::backend::test_util::{ScriptedTransport, test_operator_with_builder};

        const SAS: &str = "sv=2022-11-02&sig=dummy%2B%3D";

        #[derive(Debug)]
        struct RotatingCredential(Arc<AtomicUsize>);

        impl ProvideCredential for RotatingCredential {
            type Credential = Credential;

            async fn provide_credential(
                &self,
                _: &Context,
            ) -> reqsign_core::Result<Option<Credential>> {
                let credential = if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    // Usable for this request, but already due for proactive refresh.
                    Credential::with_sas_token_expires_at(
                        SAS,
                        Timestamp::now() + Duration::from_secs(12),
                    )
                } else {
                    Credential::with_shared_key("dummy", "a2V5")
                };
                Ok(Some(credential))
            }
        }

        let loads = Arc::new(AtomicUsize::new(0));
        let transport = ScriptedTransport::new(vec![
            Response::builder()
                .status(StatusCode::CREATED)
                .body(bytes::Bytes::new())
                .unwrap(),
        ]);
        let builder = Azdls::default().credential_provider(
            ProvideCredentialChain::new().push(RotatingCredential(loads.clone())),
        );
        let op = test_operator_with_builder(builder, transport.clone());
        op.rename("source file", "target file").await.unwrap();

        let requests = transport.requests();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        let uri: http::Uri = request.uri.parse().unwrap();
        let source = &request.headers[X_MS_RENAME_SOURCE];
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert!(uri.query() == Some(SAS), "destination must use the SAS");
        assert!(source == &format!("/test/source%20file?{SAS}"));
        assert!(source.is_sensitive());
        assert!(!request.headers.contains_key(http::header::AUTHORIZATION));
    }

    #[test]
    fn test_parse_error_range_not_satisfiable() {
        let resp = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header("x-ms-error-code", "InvalidRange")
            .body(Buffer::new())
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("ReadFile")), resp);
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
    }

    #[test]
    fn user_metadata_roundtrips_as_comma_separated_base64_values() {
        let metadata = HashMap::from([
            ("owner".to_string(), "opendal".to_string()),
            ("tag".to_string(), "a=b,c".to_string()),
            ("greeting".to_string(), "你好".to_string()),
        ]);

        let encoded = encode_user_metadata(&metadata);
        let mut entries: Vec<_> = encoded.split(',').collect();
        entries.sort_unstable();
        assert_eq!(
            entries,
            ["greeting=5L2g5aW9", "owner=b3BlbmRhbA==", "tag=YT1iLGM="]
        );
        assert_eq!(decode_user_metadata(&encoded), metadata);
    }

    #[test]
    fn decode_silently_skips_malformed_entries_and_keeps_valid_ones() {
        let header = format!(
            "good=Z29vZA==,no_equals,bad_b64=!!!,k={}",
            BASE64_STANDARD.encode([0xFF, 0xFE])
        );
        let decoded = decode_user_metadata(&header);
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded.get("good"), Some(&"good".to_string()));
    }

    #[test]
    fn test_parse_missing_target_uses_operation_context() {
        let parse_missing = |ctx| {
            let resp = Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Buffer::new())
                .expect("response must build");
            parse_error(ctx, resp).kind()
        };

        let read_ctx = ErrorContext::new(ServiceOperation("ReadFile")).with_caller_condition(true);
        assert_eq!(parse_missing(read_ctx), ErrorKind::NotFound);

        let delete_ctx =
            ErrorContext::new(ServiceOperation("DeletePath")).with_delete_match_condition(true);
        assert_eq!(parse_missing(delete_ctx), ErrorKind::ConditionNotMatch);
    }

    #[test]
    fn test_parse_conflict_uses_native_code_and_operation_context() {
        let parse_conflict = |ctx, code: &str| {
            let body = Buffer::from(format!(
                "<Error><Code>{code}</Code><Message>test</Message></Error>"
            ));
            let resp = Response::builder()
                .status(StatusCode::CONFLICT)
                .body(body)
                .expect("response must build");
            parse_error(ctx, resp)
        };

        let conditional =
            ErrorContext::new(ServiceOperation("CreateFile")).with_if_not_exists(true);
        assert_eq!(
            parse_conflict(conditional, "PathAlreadyExists").kind(),
            ErrorKind::ConditionNotMatch
        );

        let unconditional = ErrorContext::new(ServiceOperation("CreateFile"));
        assert_eq!(
            parse_conflict(unconditional, "PathAlreadyExists").kind(),
            ErrorKind::AlreadyExists
        );
        for code in [
            "DestinationPathIsBeingDeleted",
            "PathConflict",
            "ResourceTypeMismatch",
        ] {
            assert_eq!(
                parse_conflict(unconditional, code).kind(),
                ErrorKind::Conflict,
                "native code {code}"
            );
        }
        assert_eq!(
            parse_conflict(unconditional, "UnknownConflict").kind(),
            ErrorKind::Unexpected
        );
    }

    #[test]
    fn test_parse_error_json_dfs_payload_and_fallbacks() {
        let json_body = r#"{"error":{"code":"PathNotFound","message":"The specified path does not exist.\nRequestId:abc"}}"#;

        // JSON payload with x-ms-error-code header preserves message.
        let resp = Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header("x-ms-error-code", "PathNotFound")
            .body(Buffer::from(json_body))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("ReadFile")), resp);
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert!(err.to_string().contains("PathNotFound"));
        assert!(
            err.to_string()
                .contains("The specified path does not exist.")
        );

        // JSON payload without x-ms-error-code header still extracts code and message.
        let resp = Response::builder()
            .status(StatusCode::CONFLICT)
            .body(Buffer::from(
                r#"{"error":{"code":"DirectoryNotEmpty","message":"The directory is not empty."}}"#,
            ))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("DeletePath")), resp);
        assert_eq!(err.kind(), ErrorKind::Conflict);
        assert!(err.to_string().contains("DirectoryNotEmpty"));
        assert!(err.to_string().contains("The directory is not empty."));

        // JSON payload without code falls back to x-ms-error-code without dropping message.
        let resp = Response::builder()
            .status(StatusCode::CONFLICT)
            .header("x-ms-error-code", "PathConflict")
            .body(Buffer::from(
                r#"{"error":{"message":"Conflicting path update."}}"#,
            ))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("CreateFile")), resp);
        assert_eq!(err.kind(), ErrorKind::Conflict);
        assert!(err.to_string().contains("PathConflict"));
        assert!(err.to_string().contains("Conflicting path update."));

        // Unstructured body with x-ms-error-code preserves raw body message.
        let resp = Response::builder()
            .status(StatusCode::CONFLICT)
            .header("x-ms-error-code", "PathConflict")
            .body(Buffer::from("plain conflict message"))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("CreateFile")), resp);
        assert_eq!(err.kind(), ErrorKind::Conflict);
        assert!(err.to_string().contains("PathConflict"));
        assert!(err.to_string().contains("plain conflict message"));

        // XML fallback still parses code and message.
        let resp = Response::builder()
            .status(StatusCode::CONFLICT)
            .body(Buffer::from(
                "<Error><Code>PathAlreadyExists</Code><Message>xml exists detail</Message></Error>",
            ))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("CreateFile")), resp);
        assert_eq!(err.kind(), ErrorKind::AlreadyExists);
        assert!(err.to_string().contains("xml exists detail"));
    }

    #[test]
    fn test_parse_error_precondition_failed() {
        let conditional_ctx =
            ErrorContext::new(ServiceOperation("ReadFile")).with_caller_condition(true);
        for code in [
            "ConditionNotMet",
            "SourceConditionNotMet",
            "TargetConditionNotMet",
            "AppendPositionConditionNotMet",
            "UnsatisfiableCondition",
        ] {
            let body =
                format!(r#"{{"error":{{"code":"{code}","message":"precondition failed"}}}}"#);
            let resp = Response::builder()
                .status(StatusCode::PRECONDITION_FAILED)
                .header("x-ms-error-code", code)
                .body(Buffer::from(body))
                .unwrap();
            let err = parse_error(conditional_ctx, resp);
            assert_eq!(
                err.kind(),
                ErrorKind::ConditionNotMatch,
                "412 with caller condition and code {code} must stay ConditionNotMatch"
            );
            assert!(!err.is_temporary());
        }

        // Known lease conflict codes still classify as Conflict on 412.
        let resp = Response::builder()
            .status(StatusCode::PRECONDITION_FAILED)
            .header("x-ms-error-code", "LeaseIdMismatchWithPathOperation")
            .body(Buffer::from(
                r#"{"error":{"code":"LeaseIdMismatchWithPathOperation","message":"lease mismatch"}}"#,
            ))
            .unwrap();
        let err = parse_error(conditional_ctx, resp);
        assert_eq!(err.kind(), ErrorKind::Conflict);

        // Without caller condition, 412 ConditionNotMet / SourceConditionNotMet maps to Unexpected.
        let unconditional_ctx = ErrorContext::new(ServiceOperation("ReadFile"));
        for code in ["ConditionNotMet", "SourceConditionNotMet"] {
            let resp = Response::builder()
                .status(StatusCode::PRECONDITION_FAILED)
                .header("x-ms-error-code", code)
                .body(Buffer::new())
                .unwrap();
            let err = parse_error(unconditional_ctx, resp);
            assert_eq!(err.kind(), ErrorKind::Unexpected);
        }
    }

    #[test]
    fn debug_redacts_endpoint_credentials() {
        for prefix in ["", " ", "\t"] {
            let endpoint =
                format!("{prefix}https://alice:endpoint-secret@example.com?token=query-secret");
            let core = AzdlsCore {
                info: ServiceInfo::new("azdls", "/", ""),
                capability: Capability::default(),
                filesystem: "fs".to_string(),
                root: "/".to_string(),
                endpoint,
                enable_hns: false,
                sign_ctx: reqsign_context(),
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
            let expected = format!(
                "endpoint: {:?}",
                format!("{prefix}https://[REDACTED]@example.com?token=[REDACTED]")
            );
            assert!(debug.contains(&expected), "{debug}");
        }
    }
}
