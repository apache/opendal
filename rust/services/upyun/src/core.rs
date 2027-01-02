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

use http::HeaderMap;
use http::Request;
use http::Response;
use http::header;
use opendal_core::raw::*;
use opendal_core::*;
use opendal_reqsign::new_request_sign_error;
use opendal_reqsign::reqsign_core::{ErrorKind as ReqsignErrorKind, Signer};
use reqsign_upyun::Credential;
use serde::Deserialize;

use self::constants::*;

pub(super) mod constants {
    pub const X_UPYUN_FILE_TYPE: &str = "x-upyun-file-type";
    pub const X_UPYUN_FILE_SIZE: &str = "x-upyun-file-size";
    pub const X_UPYUN_META_PREFIX: &str = "x-upyun-meta-";
    pub const X_UPYUN_CACHE_CONTROL: &str = "x-upyun-meta-cache-control";
    pub const X_UPYUN_CONTENT_DISPOSITION: &str = "x-upyun-meta-content-disposition";
    pub const X_UPYUN_MULTI_STAGE: &str = "X-Upyun-Multi-Stage";
    pub const X_UPYUN_MULTI_TYPE: &str = "X-Upyun-Multi-Type";
    pub const X_UPYUN_MULTI_DISORDER: &str = "X-Upyun-Multi-Disorder";
    pub const X_UPYUN_MULTI_UUID: &str = "X-Upyun-Multi-Uuid";
    pub const X_UPYUN_PART_ID: &str = "X-Upyun-Part-Id";
    pub const X_UPYUN_FOLDER: &str = "x-upyun-folder";
    pub const X_UPYUN_MOVE_SOURCE: &str = "X-Upyun-Move-Source";
    pub const X_UPYUN_COPY_SOURCE: &str = "X-Upyun-Copy-Source";
    pub const X_UPYUN_METADATA_DIRECTIVE: &str = "X-Upyun-Metadata-Directive";
    pub const X_UPYUN_LIST_ITER: &str = "x-list-iter";
    pub const X_UPYUN_LIST_LIMIT: &str = "X-List-Limit";
    pub const X_UPYUN_LIST_MAX_LIMIT: usize = 4096;
    pub const X_UPYUN_LIST_DEFAULT_LIMIT: usize = 256;
}

#[derive(Clone)]
pub struct UpyunCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    /// The root of this core.
    pub root: String,
    /// The operator name supplied by the caller.
    pub operator: String,
    /// The bucket of this backend.
    pub bucket: String,
    pub signer: Signer<Credential>,
}

/// Build the folder key for a directory path, without its trailing slash.
///
/// `build_absolute_path` returns an empty string for the root of a service whose root is `/`, so
/// slicing off the last byte underflows there. `Operator::create_dir` only checks that the path
/// ends with `/`, and `/` does, so the root reaches this code and a library call panics instead of
/// returning an error. `trim_end_matches` is what the sibling services use and is total.
fn folder_path(root: &str, path: &str) -> String {
    build_absolute_path(root, path)
        .trim_end_matches('/')
        .to_string()
}

impl Debug for UpyunCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpyunCore")
            .field("root", &self.root)
            .field("bucket", &self.bucket)
            .field("operator", &self.operator)
            .finish_non_exhaustive()
    }
}

impl UpyunCore {
    #[inline]
    pub async fn send(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
    ) -> Result<Response<Buffer>> {
        let req = self.sign(req).await?;
        ctx.http_transport().send(req).await
    }

    async fn sign(&self, req: Request<Buffer>) -> Result<Request<Buffer>> {
        // Header values can contain non-ASCII bytes. Keep rejecting those in the operator name.
        build_header_value(&self.operator)?
            .to_str()
            .map_err(|err| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "authorization header contains non-ASCII characters",
                )
                .with_operation("UpyunCore::sign")
                .set_source(err)
            })?;

        let (mut parts, body) = req.into_parts();
        self.signer.sign(&mut parts, None).await.map_err(|err| {
            if err.kind() == ReqsignErrorKind::CredentialInvalid {
                return Error::new(ErrorKind::ConfigInvalid, "invalid Upyun credentials")
                    .with_operation("UpyunCore::sign")
                    .set_source(err);
            }
            new_request_sign_error(err.into())
        })?;
        Ok(Request::from_parts(parts, body))
    }
}

impl UpyunCore {
    pub async fn download_file(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
    ) -> Result<Response<HttpBody>> {
        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&path)
        );

        let req = Request::get(url);

        let req = req
            .header(header::RANGE, range.to_header())
            .extension(Operation::Read)
            .extension(ServiceOperation("DownloadFile"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let req = self.sign(req).await?;
        ctx.http_transport().fetch(req).await
    }

    pub async fn info(&self, ctx: &OperationContext, path: &str) -> Result<Response<Buffer>> {
        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&path)
        );

        let req = Request::head(url);

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetFileInfo"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub fn upload(
        &self,
        path: &str,
        size: Option<u64>,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&p)
        );

        let mut req = Request::put(&url);

        if let Some(size) = size {
            req = req.header(header::CONTENT_LENGTH, size.to_string())
        }

        if let Some(mime) = args.content_type() {
            req = req.header(header::CONTENT_TYPE, mime)
        }

        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                req = req.header(format!("{X_UPYUN_META_PREFIX}{key}"), value)
            }
        }

        if let Some(pos) = args.content_disposition() {
            req = req.header(X_UPYUN_CONTENT_DISPOSITION, pos)
        }

        if let Some(cache_control) = args.cache_control() {
            req = req.header(X_UPYUN_CACHE_CONTROL, cache_control)
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadFile"));

        req.body(body).map_err(new_request_build_error)
    }

    pub async fn delete(&self, ctx: &OperationContext, path: &str) -> Result<Response<Buffer>> {
        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&path)
        );

        let req = Request::delete(url);

        let req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteFile"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
    ) -> Result<Response<Buffer>> {
        let from = format!("/{}/{}", self.bucket, build_absolute_path(&self.root, from));
        let to = build_absolute_path(&self.root, to);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&to)
        );

        let mut req = Request::put(url);

        req = req.header(header::CONTENT_LENGTH, "0");

        req = req.header(X_UPYUN_COPY_SOURCE, from.as_bytes());

        req = req.header(X_UPYUN_METADATA_DIRECTIVE, "copy");

        let req = req
            .extension(Operation::Copy)
            .extension(ServiceOperation("CopyFile"));

        // Set body
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn move_object(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
    ) -> Result<Response<Buffer>> {
        let from = format!("/{}/{}", self.bucket, build_absolute_path(&self.root, from));
        let to = build_absolute_path(&self.root, to);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&to)
        );

        let mut req = Request::put(url);

        req = req.header(header::CONTENT_LENGTH, "0");

        req = req.header(X_UPYUN_MOVE_SOURCE, from.as_bytes());

        req = req.header(X_UPYUN_METADATA_DIRECTIVE, "copy");

        let req = req
            .extension(Operation::Rename)
            .extension(ServiceOperation("MoveFile"));

        // Set body
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn create_dir(&self, ctx: &OperationContext, path: &str) -> Result<Response<Buffer>> {
        let path = folder_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&path)
        );

        let mut req = Request::post(url);

        req = req.header("folder", "true");

        req = req.header(X_UPYUN_FOLDER, "true");

        let req = req
            .extension(Operation::CreateDir)
            .extension(ServiceOperation("CreateFolder"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn initiate_multipart_upload(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpWrite,
    ) -> Result<Response<Buffer>> {
        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&path)
        );

        let mut req = Request::put(url);

        req = req.header(X_UPYUN_MULTI_STAGE, "initiate");

        req = req.header(X_UPYUN_MULTI_DISORDER, "true");

        if let Some(content_type) = args.content_type() {
            req = req.header(X_UPYUN_MULTI_TYPE, content_type);
        }

        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                req = req.header(format!("{X_UPYUN_META_PREFIX}{key}"), value)
            }
        }

        if let Some(content_disposition) = args.content_disposition() {
            req = req.header(X_UPYUN_CONTENT_DISPOSITION, content_disposition)
        }

        if let Some(cache_control) = args.cache_control() {
            req = req.header(X_UPYUN_CACHE_CONTROL, cache_control)
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("InitiateMultipartUpload"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub fn upload_part(
        &self,
        path: &str,
        upload_id: &str,
        part_number: usize,
        size: u64,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&p),
        );

        let mut req = Request::put(&url);

        req = req.header(header::CONTENT_LENGTH, size);

        req = req.header(X_UPYUN_MULTI_STAGE, "upload");

        req = req.header(X_UPYUN_MULTI_UUID, upload_id);

        req = req.header(X_UPYUN_PART_ID, part_number);

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadPart"));

        req.body(body).map_err(new_request_build_error)
    }

    pub async fn complete_multipart_upload(
        &self,
        ctx: &OperationContext,
        path: &str,
        upload_id: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&p),
        );

        let mut req = Request::put(url);

        req = req.header(X_UPYUN_MULTI_STAGE, "complete");

        req = req.header(X_UPYUN_MULTI_UUID, upload_id);

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("CompleteMultipartUpload"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn list_objects(
        &self,
        ctx: &OperationContext,
        path: &str,
        iter: &str,
        limit: Option<usize>,
    ) -> Result<Response<Buffer>> {
        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://v0.api.upyun.com/{}/{}",
            self.bucket,
            percent_encode_path(&path),
        );

        let mut req = Request::get(url.clone());

        req = req.header(header::ACCEPT, "application/json");

        if !iter.is_empty() {
            req = req.header(X_UPYUN_LIST_ITER, iter);
        }

        if let Some(mut limit) = limit {
            if limit > X_UPYUN_LIST_MAX_LIMIT {
                limit = X_UPYUN_LIST_DEFAULT_LIMIT;
            }
            req = req.header(X_UPYUN_LIST_LIMIT, limit);
        }

        let req = req
            .extension(Operation::List)
            .extension(ServiceOperation("ListObjects"));

        // Set body
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }
}

pub(super) fn parse_info(headers: &HeaderMap) -> Result<Metadata> {
    let mode = if parse_header_to_str(headers, X_UPYUN_FILE_TYPE)? == Some("file") {
        EntryMode::FILE
    } else {
        EntryMode::DIR
    };

    let size = parse_header_to_str(headers, X_UPYUN_FILE_SIZE)?
        .map(|value| {
            value.parse::<u64>().map_err(|e| {
                Error::new(ErrorKind::Unexpected, "header value is not valid integer")
                    .with_operation("parse_info")
                    .set_source(e)
            })
        })
        .transpose()?;
    let mut m = if mode == EntryMode::FILE {
        MetadataBuilder::file(size.ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "upyun response does not contain file size",
            )
        })?)
    } else {
        MetadataBuilder::dir()
    };

    if let Some(v) = parse_content_type(headers)? {
        m.content_type(v);
    }

    if let Some(v) = parse_content_md5(headers)? {
        m.content_md5(v);
    }

    if let Some(v) = parse_header_to_str(headers, X_UPYUN_CACHE_CONTROL)? {
        m.cache_control(v);
    }

    if let Some(v) = parse_header_to_str(headers, X_UPYUN_CONTENT_DISPOSITION)? {
        m.content_disposition(v);
    }

    let mut user_meta = parse_prefixed_headers(headers, X_UPYUN_META_PREFIX);
    user_meta.remove("cache-control");
    user_meta.remove("content-disposition");
    if !user_meta.is_empty() {
        m.user_metadata(user_meta);
    }

    Ok(m.build())
}

#[derive(Debug, Deserialize)]
pub(super) struct File {
    #[serde(rename = "type")]
    pub type_field: String,
    pub name: String,
    pub length: u64,
    pub last_modified: i64,
}

#[derive(Debug, Deserialize)]
pub(super) struct ListObjectsResponse {
    pub iter: String,
    pub files: Vec<File>,
}

use bytes::Buf;
use quick_xml::de;

/// UpyunError is the error returned by upyun service.
#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct UpyunError {
    code: i64,
    msg: String,
    id: String,
}

/// Context needed to classify an error from this service.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ErrorContext {
    service_operation: ServiceOperation,
}

impl ErrorContext {
    pub(crate) const fn new(service_operation: ServiceOperation) -> Self {
        Self { service_operation }
    }
}

/// Parse an error response using its service request context.
pub(crate) fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let (kind, retryable) = match parts.status.as_u16() {
        403 => (ErrorKind::PermissionDenied, false),
        404 => (ErrorKind::NotFound, false),
        304 | 412 => (ErrorKind::ConditionNotMatch, false),
        // Service like Upyun could return 499 error with a message like:
        // Client Disconnect, we should retry it.
        499 => (ErrorKind::Unexpected, true),
        500 | 502 | 503 | 504 => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let (message, _upyun_err) = de::from_reader::<_, UpyunError>(bs.clone().reader())
        .map(|upyun_err| (format!("{upyun_err:?}"), Some(upyun_err)))
        .unwrap_or_else(|_| (String::from_utf8_lossy(&bs).into_owned(), None));

    let mut err = Error::new(kind, message);

    err = err.with_context("service_operation", ctx.service_operation.0);
    err = with_error_response_context(err, parts);

    if retryable {
        err = err.set_temporary();
    }

    err
}

#[cfg(test)]
mod tests {

    use http::StatusCode;

    use super::*;

    #[test]
    fn test_parse_error() {
        let body = Buffer::from("<Error><Code>40300010</Code><Msg>file type error</Msg></Error>");
        let resp = Response::builder()
            .status(StatusCode::FORBIDDEN)
            .body(body)
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("Test")), resp);
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(err.to_string().contains("file type error"));
    }

    #[tokio::test]
    async fn sign_rejects_invalid_operator_without_panicking() {
        use crate::backend::UpyunBuilder;

        struct UnexpectedTransport;

        impl HttpTransport for UnexpectedTransport {
            async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
                panic!("invalid credentials must fail before dispatch");
            }
        }

        let ctx =
            OperationContext::new().with_http_transport(HttpTransporter::new(UnexpectedTransport));
        for invalid_operator in ["op\r\n", "操作员"] {
            let op = Operator::new(
                UpyunBuilder::default()
                    .bucket("bucket")
                    .operator(invalid_operator)
                    .password("secret"),
            )
            .unwrap()
            .with_context(ctx.clone());
            let err = op
                .stat("a.txt")
                .await
                .expect_err("invalid operator must return an error instead of panicking");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
    }

    #[test]
    fn parse_info_extracts_user_metadata() {
        let mut headers = HeaderMap::new();
        headers.insert("x-upyun-file-type", http::HeaderValue::from_static("file"));
        headers.insert("x-upyun-file-size", http::HeaderValue::from_static("3"));
        headers.insert(
            "x-upyun-meta-location",
            http::HeaderValue::from_static("everywhere"),
        );
        headers.insert(
            "x-upyun-meta-cache-control",
            http::HeaderValue::from_static("no-cache"),
        );

        let meta = parse_info(&headers).unwrap();
        assert_eq!(meta.cache_control(), Some("no-cache"));
        let user_meta: std::collections::HashMap<String, String> = meta
            .user_metadata()
            .unwrap()
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        assert_eq!(
            user_meta,
            std::collections::HashMap::from([("location".to_string(), "everywhere".to_string())])
        );
    }

    #[test]
    fn parse_info_without_user_metadata() {
        let mut headers = HeaderMap::new();
        headers.insert("x-upyun-file-type", http::HeaderValue::from_static("file"));
        headers.insert("x-upyun-file-size", http::HeaderValue::from_static("3"));

        let meta = parse_info(&headers).unwrap();
        assert!(meta.user_metadata().is_none());
    }

    #[test]
    fn folder_path_handles_the_service_root() {
        // build_absolute_path yields "" here; the previous `path[..path.len() - 1]` underflowed.
        assert_eq!(folder_path("/", "/"), "");
    }

    #[test]
    fn folder_path_drops_the_trailing_slash() {
        assert_eq!(folder_path("/", "a/b/"), "a/b");
        assert_eq!(folder_path("/prefix/", "a/"), "prefix/a");
    }
}
