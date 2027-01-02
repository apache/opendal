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
use std::fmt::Write;
use std::sync::LazyLock;

use asyncband::mutex::Mutex;
use bytes::Buf;
use bytes::Bytes;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header;
use http::header::CONTENT_LENGTH;
use http::header::CONTENT_TYPE;
use reqsign_core::Context;
use reqsign_core::SignRequest;
use reqsign_dropbox::Credential;
use reqsign_dropbox::RequestSigner;
use reqsign_oauth2::AccessToken;
use serde::Deserialize;
use serde::Serialize;
use url::form_urlencoded;

use opendal_core::raw::*;
use opendal_core::*;
use opendal_reqsign::new_request_sign_error;

pub struct DropboxCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub root: String,
    pub(super) session: Mutex<DropboxSession>,
}

impl Debug for DropboxCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DropboxCore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl DropboxCore {
    fn build_path(&self, path: &str) -> String {
        let path = build_rooted_absolute_path(&self.root, path);
        // For dropbox, even the path is a directory,
        // we still need to remove the trailing slash.
        path.trim_end_matches('/').to_string()
    }

    async fn sign(
        &self,
        ctx: &OperationContext,
        request: Request<Buffer>,
    ) -> Result<Request<Buffer>> {
        static SIGNING_CONTEXT: LazyLock<Context> = LazyLock::new(Context::new);

        let mut session = self.session.lock().await;
        if session.access_token.is_empty() || session.expires_at <= Timestamp::now() {
            let form = form_urlencoded::Serializer::new(String::new())
                .append_pair("grant_type", "refresh_token")
                .append_pair("refresh_token", &session.refresh_token)
                .append_pair("client_id", &session.client_id)
                .append_pair("client_secret", &session.client_secret)
                .finish();
            let request = Request::post("https://api.dropboxapi.com/oauth2/token")
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(CONTENT_LENGTH, form.len())
                .body(Buffer::from(form))
                .map_err(new_request_build_error)?;

            let resp = ctx.http_transport().send(request).await?;
            let status = resp.status();
            if !status.is_success() {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Dropbox OAuth token request failed",
                )
                .with_context("service_operation", "RefreshToken")
                .with_context("status", status.as_u16()));
            }

            // The response body and JSON errors can contain credentials.
            let token: DropboxTokenResponse = serde_json::from_reader(resp.into_body().reader())
                .map_err(|err| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "deserialize Dropbox OAuth token response",
                    )
                    .with_context("service_operation", "RefreshToken")
                    .with_context("line", err.line())
                    .with_context("column", err.column())
                })?;

            session.access_token = token.access_token;
            session.expires_at =
                Timestamp::now() + Duration::from_secs(token.expires_in) - Duration::from_secs(120);
        }

        // The session owns expiry. Use a freshly exchanged token for this request even
        // when its lifetime is shorter than the refresh window.
        let access_token = AccessToken::new(session.access_token.as_str(), None)
            .map_err(|err| new_request_sign_error(err.into()))?;
        drop(session);
        let credential = Credential::new(access_token);
        let (mut parts, body) = request.into_parts();
        RequestSigner
            .sign_request(&SIGNING_CONTEXT, &mut parts, Some(&credential), None)
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;
        Ok(Request::from_parts(parts, body))
    }

    pub async fn dropbox_get(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        _: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let url: String = "https://content.dropboxapi.com/2/files/download".to_string();
        let download_args = DropboxDownloadArgs {
            path: build_rooted_absolute_path(&self.root, path),
        };
        let mut req = Request::post(&url)
            .header("Dropbox-API-Arg", serialize_api_arg(&download_args)?)
            .header(CONTENT_LENGTH, 0);

        if !range.is_full() {
            req = req.header(header::RANGE, range.to_header());
        }

        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("DownloadFile"));

        let request = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;
        ctx.http_transport().fetch(request).await
    }

    pub async fn dropbox_update(
        &self,
        ctx: &OperationContext,
        path: &str,
        size: Option<usize>,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let url = "https://content.dropboxapi.com/2/files/upload".to_string();
        let dropbox_update_args = DropboxUploadArgs {
            path: build_rooted_absolute_path(&self.root, path),
            ..Default::default()
        };
        let mut request_builder = Request::post(&url);
        if let Some(size) = size {
            request_builder = request_builder.header(CONTENT_LENGTH, size);
        }
        request_builder = request_builder.header(
            CONTENT_TYPE,
            args.content_type().unwrap_or("application/octet-stream"),
        );

        let request_builder = request_builder
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadFile"));

        let request = request_builder
            .header("Dropbox-API-Arg", serialize_api_arg(&dropbox_update_args)?)
            .body(body)
            .map_err(new_request_build_error)?;

        let request = self.sign(ctx, request).await?;
        ctx.http_transport().send(request).await
    }

    pub async fn dropbox_delete(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let url = "https://api.dropboxapi.com/2/files/delete_v2".to_string();
        let args = DropboxDeleteArgs {
            path: self.build_path(path),
        };

        let bs = Bytes::from(serde_json::to_string(&args).map_err(new_json_serialize_error)?);

        let request = Request::post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, bs.len())
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteFile"))
            .body(Buffer::from(bs))
            .map_err(new_request_build_error)?;

        let request = self.sign(ctx, request).await?;
        ctx.http_transport().send(request).await
    }

    pub async fn dropbox_create_folder(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<RpCreateDir> {
        let url = "https://api.dropboxapi.com/2/files/create_folder_v2".to_string();
        let args = DropboxCreateFolderArgs {
            path: self.build_path(path),
        };

        let bs = Bytes::from(serde_json::to_string(&args).map_err(new_json_serialize_error)?);

        let request = Request::post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, bs.len())
            .extension(Operation::CreateDir)
            .extension(ServiceOperation("CreateFolder"))
            .body(Buffer::from(bs))
            .map_err(new_request_build_error)?;

        let request = self.sign(ctx, request).await?;
        let resp = ctx.http_transport().send(request).await?;
        let status = resp.status();
        match status {
            StatusCode::OK => Ok(RpCreateDir::default()),
            _ => {
                let err = parse_error(ErrorContext::new(ServiceOperation("CreateFolder")), resp);
                match err.kind() {
                    ErrorKind::AlreadyExists => Ok(RpCreateDir::default()),
                    _ => Err(err),
                }
            }
        }
    }

    pub async fn dropbox_list(
        &self,
        ctx: &OperationContext,
        path: &str,
        recursive: bool,
        limit: Option<usize>,
    ) -> Result<Response<Buffer>> {
        let url = "https://api.dropboxapi.com/2/files/list_folder".to_string();

        // The default settings here align with the DropboxAPI default settings.
        // Refer: https://www.dropbox.com/developers/documentation/http/documentation#files-list_folder
        let args = DropboxListArgs {
            path: self.build_path(path),
            recursive,
            limit: limit.unwrap_or(1000),
        };

        let bs = Bytes::from(serde_json::to_string(&args).map_err(new_json_serialize_error)?);

        let request = Request::post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, bs.len())
            .extension(Operation::List)
            .extension(ServiceOperation("ListFolder"))
            .body(Buffer::from(bs))
            .map_err(new_request_build_error)?;

        let request = self.sign(ctx, request).await?;
        ctx.http_transport().send(request).await
    }

    pub async fn dropbox_list_continue(
        &self,
        ctx: &OperationContext,
        cursor: &str,
    ) -> Result<Response<Buffer>> {
        let url = "https://api.dropboxapi.com/2/files/list_folder/continue".to_string();

        let args = DropboxListContinueArgs {
            cursor: cursor.to_string(),
        };

        let bs = Bytes::from(serde_json::to_string(&args).map_err(new_json_serialize_error)?);

        let request = Request::post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, bs.len())
            .extension(Operation::List)
            .extension(ServiceOperation("ListFolderContinue"))
            .body(Buffer::from(bs))
            .map_err(new_request_build_error)?;

        let request = self.sign(ctx, request).await?;
        ctx.http_transport().send(request).await
    }

    pub async fn dropbox_copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
    ) -> Result<Response<Buffer>> {
        let url = "https://api.dropboxapi.com/2/files/copy_v2".to_string();

        let args = DropboxCopyArgs {
            from_path: self.build_path(from),
            to_path: self.build_path(to),
        };

        let bs = Bytes::from(serde_json::to_string(&args).map_err(new_json_serialize_error)?);

        let request = Request::post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, bs.len())
            .extension(Operation::Copy)
            .extension(ServiceOperation("CopyFile"))
            .body(Buffer::from(bs))
            .map_err(new_request_build_error)?;

        let request = self.sign(ctx, request).await?;
        ctx.http_transport().send(request).await
    }

    pub async fn dropbox_move(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
    ) -> Result<Response<Buffer>> {
        let url = "https://api.dropboxapi.com/2/files/move_v2".to_string();

        let args = DropboxMoveArgs {
            from_path: self.build_path(from),
            to_path: self.build_path(to),
        };

        let bs = Bytes::from(serde_json::to_string(&args).map_err(new_json_serialize_error)?);

        let request = Request::post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, bs.len())
            .extension(Operation::Rename)
            .extension(ServiceOperation("MoveFile"))
            .body(Buffer::from(bs))
            .map_err(new_request_build_error)?;

        let request = self.sign(ctx, request).await?;
        ctx.http_transport().send(request).await
    }

    pub async fn dropbox_get_metadata(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let url = "https://api.dropboxapi.com/2/files/get_metadata".to_string();
        let args = DropboxMetadataArgs {
            path: self.build_path(path),
            ..Default::default()
        };

        let bs = Bytes::from(serde_json::to_string(&args).map_err(new_json_serialize_error)?);

        let request = Request::post(&url)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, bs.len())
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetMetadata"))
            .body(Buffer::from(bs))
            .map_err(new_request_build_error)?;

        let request = self.sign(ctx, request).await?;

        ctx.http_transport().send(request).await
    }
}

pub(super) struct DropboxSession {
    pub(super) client_id: String,
    pub(super) client_secret: String,
    pub(super) refresh_token: String,

    pub(super) access_token: String,
    pub(super) expires_at: Timestamp,
}

impl Default for DropboxSession {
    fn default() -> Self {
        Self {
            refresh_token: String::new(),
            client_id: String::new(),
            client_secret: String::new(),
            access_token: String::new(),
            expires_at: Timestamp::MIN,
        }
    }
}

fn serialize_api_arg(args: &impl Serialize) -> Result<String> {
    let json = serde_json::to_string(args).map_err(new_json_serialize_error)?;
    // Dropbox requires JSON escapes for DEL and non-ASCII in Dropbox-API-Arg.
    // https://docs.dropboxapi.com/dropbox-api/docs/technical-reference/json-encoding
    if json.bytes().all(|byte| byte < 0x7f) {
        return Ok(json);
    }

    let mut escaped = String::with_capacity(json.len());
    for ch in json.chars() {
        if ch < '\x7f' {
            escaped.push(ch);
        } else {
            for unit in ch.encode_utf16(&mut [0; 2]) {
                write!(&mut escaped, "\\u{unit:04x}").expect("writing to String must succeed");
            }
        }
    }
    Ok(escaped)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DropboxDownloadArgs {
    path: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DropboxUploadArgs {
    path: String,
    mode: String,
    mute: bool,
    autorename: bool,
    strict_conflict: bool,
}

impl Default for DropboxUploadArgs {
    fn default() -> Self {
        DropboxUploadArgs {
            mode: "overwrite".to_string(),
            path: "".to_string(),
            mute: true,
            autorename: false,
            strict_conflict: false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DropboxDeleteArgs {
    path: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DropboxCreateFolderArgs {
    path: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DropboxListArgs {
    path: String,
    recursive: bool,
    limit: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DropboxListContinueArgs {
    cursor: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DropboxCopyArgs {
    from_path: String,
    to_path: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct DropboxMoveArgs {
    from_path: String,
    to_path: String,
}

#[derive(Default, Clone, Debug, Deserialize, Serialize)]
struct DropboxMetadataArgs {
    include_deleted: bool,
    include_has_explicit_shared_members: bool,
    include_media_info: bool,
    path: String,
}

#[derive(Clone, Deserialize)]
struct DropboxTokenResponse {
    access_token: String,
    expires_in: u64,
}

#[derive(Deserialize)]
pub(crate) struct DropboxRelocationResult {
    pub(crate) metadata: DropboxMetadataResponse,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default)]
pub struct DropboxMetadataResponse {
    #[serde(rename(deserialize = ".tag"))]
    pub tag: String,
    pub client_modified: String,
    pub content_hash: Option<String>,
    pub file_lock_info: Option<DropboxMetadataFileLockInfo>,
    pub has_explicit_shared_members: Option<bool>,
    pub id: String,
    pub is_downloadable: Option<bool>,
    pub name: String,
    pub path_display: String,
    pub path_lower: String,
    pub property_groups: Option<Vec<DropboxMetadataPropertyGroup>>,
    pub rev: Option<String>,
    pub server_modified: Option<String>,
    pub sharing_info: Option<DropboxMetadataSharingInfo>,
    pub size: Option<u64>,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default)]
pub struct DropboxMetadataFileLockInfo {
    pub created: Option<String>,
    pub is_lockholder: bool,
    pub lockholder_name: Option<String>,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default)]
pub struct DropboxMetadataPropertyGroup {
    pub fields: Vec<DropboxMetadataPropertyGroupField>,
    pub template_id: String,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default)]
pub struct DropboxMetadataPropertyGroupField {
    pub name: String,
    pub value: String,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default)]
pub struct DropboxMetadataSharingInfo {
    pub modified_by: Option<String>,
    pub parent_shared_folder_id: Option<String>,
    pub read_only: Option<bool>,
    pub shared_folder_id: Option<String>,
    pub traverse_only: Option<bool>,
    pub no_access: Option<bool>,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default)]
pub struct DropboxListResponse {
    pub entries: Vec<DropboxMetadataResponse>,
    pub cursor: String,
    pub has_more: bool,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default)]
pub struct DropboxErrorResponse {
    pub error_summary: String,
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

    let (mut kind, mut retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::TOO_MANY_REQUESTS => (ErrorKind::RateLimited, true),
        StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let (message, dropbox_err) = serde_json::from_slice::<DropboxErrorResponse>(&bs)
        .map(|dropbox_err| (format!("{dropbox_err:?}"), Some(dropbox_err)))
        .unwrap_or_else(|_| (String::from_utf8_lossy(&bs).into_owned(), None));

    if let Some(dropbox_err) = dropbox_err {
        (kind, retryable) =
            parse_dropbox_error_summary(&dropbox_err.error_summary).unwrap_or((kind, retryable));
    }

    let mut err = Error::new(kind, message);

    err = err.with_context("service_operation", ctx.service_operation.0);
    err = with_error_response_context(err, parts);

    if retryable {
        err = err.set_temporary();
    }

    err
}

/// We cannot get the error type from the response header when the status code is 409.
/// Because Dropbox API v2 will put error summary in the response body,
/// we need to parse it to get the correct error type and then error kind.
///
/// See <https://www.dropbox.com/developers/documentation/http/documentation#error-handling>
pub fn parse_dropbox_error_summary(summary: &str) -> Option<(ErrorKind, bool)> {
    if summary.starts_with("path/not_found")
        || summary.starts_with("path_lookup/not_found")
        || summary.starts_with("from_lookup/not_found")
    {
        Some((ErrorKind::NotFound, false))
    } else if summary == "to/conflict/folder" || summary.starts_with("to/conflict/folder/") {
        Some((ErrorKind::IsADirectory, false))
    } else if summary.starts_with("path/conflict") {
        Some((ErrorKind::AlreadyExists, false))
    } else if summary.starts_with("too_many_write_operations") {
        Some((ErrorKind::RateLimited, true))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use http::header::{AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE};
    use http::{Method, Request, Response, StatusCode};
    use opendal_core::*;

    use crate::Dropbox;

    const REFRESH_TOKEN: &str = "refresh+/= &%";
    const CLIENT_ID: &str = "client&=+ id";
    const CLIENT_SECRET: &str = "secret%+&= é";
    const TOKEN_RESPONSE: &str = r#"{"access_token":"fixture-access","expires_in":3600}"#;

    type Requests = Arc<Mutex<Vec<Request<Buffer>>>>;

    struct DropboxTransport {
        token_status: StatusCode,
        token_body: &'static str,
        requests: Requests,
    }

    impl HttpTransport for DropboxTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let (status, body) = match req.uri().path() {
                "/oauth2/token" => (self.token_status, self.token_body),
                "/2/files/download" => (StatusCode::OK, "fixture-file"),
                "/2/files/upload" => (
                    StatusCode::OK,
                    r#"{"size":1,"client_modified":"2026-01-01T00:00:00Z"}"#,
                ),
                path => panic!("unexpected Dropbox request to {path}"),
            };
            self.requests.lock().unwrap().push(req);
            Ok(Response::builder()
                .status(status)
                .header(CONTENT_LENGTH, body.len())
                .body(HttpBody::from_buffer(Buffer::from(body)))
                .unwrap())
        }
    }

    fn operator(
        root: &str,
        token_status: StatusCode,
        token_body: &'static str,
    ) -> Result<(Operator, Requests)> {
        let requests = Requests::default();
        let op = Operator::new(
            Dropbox::default()
                .root(root)
                .refresh_token(REFRESH_TOKEN)
                .client_id(CLIENT_ID)
                .client_secret(CLIENT_SECRET),
        )?
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(DropboxTransport {
                token_status,
                token_body,
                requests: requests.clone(),
            })),
        );
        Ok((op, requests))
    }

    #[tokio::test]
    async fn content_requests_use_header_safe_json() -> Result<()> {
        let (op, requests) = operator("/日本/", StatusCode::OK, TOKEN_RESPONSE)?;
        let path = "nested/Öl \"😀\"\u{7f}.txt";
        let read = op.read(path).await;
        let write = op.write(path, "x").await;
        assert!(
            read.is_ok() && write.is_ok(),
            "read: {read:?}, write: {write:?}"
        );

        let requests = requests.lock().unwrap();
        let [_, download, upload] = requests.as_slice() else {
            panic!("expected a download and an upload after authentication");
        };
        let rooted_path = "/日本/nested/Öl \"😀\"\u{7f}.txt";
        let download_args = serde_json::json!({"path": rooted_path});
        let upload_args = serde_json::json!({
            "path": rooted_path,
            "mode": "overwrite",
            "mute": true,
            "autorename": false,
            "strict_conflict": false,
        });
        for (request, expected) in [(download, download_args), (upload, upload_args)] {
            let header = request.headers()["Dropbox-API-Arg"].as_bytes();
            assert!(header.iter().all(|byte| (0x20..=0x7e).contains(byte)));
            let args: serde_json::Value = serde_json::from_slice(header).unwrap();
            assert_eq!(args, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn refresh_form_encodes_credentials_and_caches_access_token() -> Result<()> {
        let (op, requests) = operator("/", StatusCode::OK, TOKEN_RESPONSE)?;
        op.read("file.txt").await?;
        op.clone().read("other.txt").await?;

        let requests = requests.lock().unwrap();
        let [refresh, first_read, second_read] = requests.as_slice() else {
            panic!("expected one token request and two download requests");
        };
        assert_eq!(refresh.method(), Method::POST);
        assert_eq!(refresh.uri(), "https://api.dropboxapi.com/oauth2/token");
        assert_eq!(
            refresh.headers()[CONTENT_TYPE],
            "application/x-www-form-urlencoded"
        );
        assert_eq!(
            refresh.headers()[CONTENT_LENGTH],
            refresh.body().len().to_string()
        );
        assert!(refresh.headers().get(AUTHORIZATION).is_none());
        let body = refresh.body().to_bytes();
        let form = std::str::from_utf8(&body).unwrap();
        let fields: Vec<_> = form.split('&').map(|field| field.split_once('=')).collect();
        assert_eq!(
            fields,
            [
                Some(("grant_type", "refresh_token")),
                Some(("refresh_token", "refresh%2B%2F%3D+%26%25")),
                Some(("client_id", "client%26%3D%2B+id")),
                Some(("client_secret", "secret%25%2B%26%3D+%C3%A9")),
            ]
        );
        for read in [first_read, second_read] {
            assert_eq!(
                read.uri(),
                "https://content.dropboxapi.com/2/files/download"
            );
            assert_eq!(read.headers()[AUTHORIZATION], "Bearer fixture-access");
        }
        Ok(())
    }

    #[tokio::test]
    async fn refresh_rejects_non_success_status_before_reading_token_fields() -> Result<()> {
        let (op, requests) = operator("/", StatusCode::SERVICE_UNAVAILABLE, TOKEN_RESPONSE)?;
        let err = op.read("file.txt").await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        assert!(err.to_string().contains("status: 503"));
        assert!(!format!("{err}\n{err:#?}").contains("fixture-access"));
        assert_eq!(requests.lock().unwrap().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn invalid_refresh_response_omits_credentials_from_error() -> Result<()> {
        let (op, requests) = operator(
            "/",
            StatusCode::OK,
            r#"{"access_token":"fixture-access","expires_in":"echoed-oauth-credential"}"#,
        )?;
        let err = op.read("file.txt").await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        let diagnostics = format!("{err}\n{err:#?}");
        for secret in [
            "fixture-access",
            "echoed-oauth-credential",
            REFRESH_TOKEN,
            CLIENT_ID,
            CLIENT_SECRET,
        ] {
            assert!(!diagnostics.contains(secret));
        }
        assert!(err.message().contains("OAuth token response"));
        assert_eq!(requests.lock().unwrap().len(), 1);
        Ok(())
    }

    struct FixedConflictTransport {
        body: String,
    }

    impl HttpTransport for FixedConflictTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            assert!(
                matches!(req.uri().path(), "/2/files/copy_v2" | "/2/files/move_v2"),
                "unexpected Dropbox request to {}",
                req.uri().path()
            );
            Ok(Response::builder()
                .status(StatusCode::CONFLICT)
                .header(CONTENT_LENGTH, self.body.len())
                .body(HttpBody::from_buffer(Buffer::from(self.body.clone())))
                .unwrap())
        }
    }

    fn operator_with_conflict(body: String) -> Result<Operator> {
        Ok(
            Operator::new(Dropbox::default().root("/").access_token("fixture-access"))?
                .with_context(
                    OperationContext::new()
                        .with_http_transport(HttpTransporter::new(FixedConflictTransport { body })),
                ),
        )
    }

    #[tokio::test]
    async fn copy_and_rename_map_folder_conflict_to_is_a_directory() -> Result<()> {
        for summary in [
            "to/conflict/folder",
            "to/conflict/folder/",
            "to/conflict/folder/..",
        ] {
            let body = serde_json::json!({
                "error_summary": summary,
                "error": {
                    ".tag": "to",
                    "to": {
                        ".tag": "conflict",
                        "conflict": { ".tag": "folder" }
                    }
                }
            })
            .to_string();
            let op = operator_with_conflict(body)?;

            let copy_err = op.copy("src", "p").await.unwrap_err();
            assert_eq!(copy_err.kind(), ErrorKind::IsADirectory, "{summary}");
            assert!(!copy_err.is_temporary(), "{summary}");

            let rename_err = op.rename("src", "p").await.unwrap_err();
            assert_eq!(rename_err.kind(), ErrorKind::IsADirectory, "{summary}");
            assert!(rename_err.is_permanent(), "{summary}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn folder_conflict_mapping_preserves_unrelated_errors() -> Result<()> {
        for (summary, expected_kind) in [
            ("to/conflict/file/", ErrorKind::Unexpected),
            ("to/conflict/file_ancestor/", ErrorKind::Unexpected),
            ("to/conflict/folder_other/", ErrorKind::Unexpected),
            ("from_lookup/not_found/", ErrorKind::NotFound),
        ] {
            let body = serde_json::json!({ "error_summary": summary }).to_string();
            let op = operator_with_conflict(body)?;

            let copy_err = op.copy("src", "p").await.unwrap_err();
            assert_eq!(copy_err.kind(), expected_kind, "{summary}");
            assert!(!copy_err.is_temporary(), "{summary}");

            let rename_err = op.rename("src", "p").await.unwrap_err();
            assert_eq!(rename_err.kind(), expected_kind, "{summary}");
            assert!(rename_err.is_permanent(), "{summary}");
        }

        struct CreateDirConflictTransport;

        impl HttpTransport for CreateDirConflictTransport {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                let body = match req.uri().path() {
                    "/2/files/get_metadata" => r#"{"error_summary":"path/not_found/"}"#,
                    "/2/files/create_folder_v2" => r#"{"error_summary":"path/conflict/folder/"}"#,
                    path => panic!("unexpected Dropbox request to {path}"),
                };
                Ok(Response::builder()
                    .status(StatusCode::CONFLICT)
                    .header(CONTENT_LENGTH, body.len())
                    .body(HttpBody::from_buffer(Buffer::from(body)))
                    .unwrap())
            }
        }

        let op = Operator::new(Dropbox::default().root("/").access_token("fixture-access"))?
            .with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(CreateDirConflictTransport)),
            );
        op.create_dir("p/").await?;
        Ok(())
    }
}
