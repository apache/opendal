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
use std::sync::LazyLock;
use std::time::Duration;

use asyncband::mutex::Mutex;
use bytes::Buf;
use bytes::Bytes;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header;
use reqsign_core::Context;
use reqsign_core::SignRequest;
use reqsign_oauth2::AccessToken;
use reqsign_onedrive::Credential;
use reqsign_onedrive::RequestSigner;

use opendal_core::raw::*;
use opendal_core::*;
use opendal_reqsign::new_request_sign_error;

use super::graph_model::*;

pub struct OneDriveCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub root: String,
    pub(super) session: Mutex<OneDriveSession>,
}

impl Debug for OneDriveCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneDriveCore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

// OneDrive returns 400 when try to access a dir with the POSIX special directory entries
const SPECIAL_POSIX_ENTRIES: [&str; 3] = [".", "/", ""];

// organizes a few core module functions
impl OneDriveCore {
    // OneDrive personal's base URL. `me` is an alias that represents the user's "Drive".
    pub(crate) const DRIVE_ROOT_URL: &'static str =
        "https://graph.microsoft.com/v1.0/me/drive/root";

    /// Get a URL to an OneDrive item
    pub(crate) fn onedrive_item_url(&self, path: &str) -> String {
        // OneDrive requires the root to be the same as `DRIVE_ROOT_URL`.
        // For files under the root, the URL pattern becomes `https://graph.microsoft.com/v1.0/me/drive/root:<path>:`
        if self.root == "/" && SPECIAL_POSIX_ENTRIES.contains(&path) {
            Self::DRIVE_ROOT_URL.to_string()
        } else {
            // OneDrive returns 400 when try to access a folder with a ending slash
            let rooted_path = build_rooted_absolute_path(&self.root, path);
            let absolute_path = rooted_path
                .strip_suffix('/')
                .unwrap_or(rooted_path.as_str())
                .to_string();
            format!(
                "{}:{}",
                Self::DRIVE_ROOT_URL,
                percent_encode_path(&absolute_path),
            )
        }
    }

    /// Get the children collection URL for an OneDrive folder.
    ///
    /// Root is addressed as `root/children`, not the path form `root:/children`.
    pub(crate) fn onedrive_children_url(&self, path: &str) -> String {
        let item_url = self.onedrive_item_url(path);
        if item_url == Self::DRIVE_ROOT_URL {
            format!("{item_url}/children")
        } else {
            format!("{item_url}:/children")
        }
    }

    /// Send a simplest stat request about a particular path
    ///
    /// See also: [`onedrive_stat()`].
    pub(crate) async fn onedrive_get_stat_plain(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let url: String = format!("{}?{}", self.onedrive_item_url(path), GENERAL_SELECT_PARAM);
        let request = Request::get(&url);

        let request = request
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetItem"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;

        ctx.http_transport().send(request).await
    }

    /// Create a directory at path if not exist, return the metadata about the folder
    ///
    /// When the folder exist, this function works exactly the same as [`onedrive_get_stat_plain()`].
    ///
    /// * `path` - a relative folder path
    pub(crate) async fn ensure_directory(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<OneDriveItem> {
        let response = self.onedrive_get_stat_plain(ctx, path).await?;
        let item: OneDriveItem = match response.status() {
            StatusCode::OK => {
                let bytes = response.into_body();
                serde_json::from_reader(bytes.reader()).map_err(new_json_deserialize_error)?
            }
            StatusCode::NOT_FOUND => {
                // We must create directory for the destination
                let response = self.onedrive_create_dir(ctx, path).await?;
                match response.status() {
                    StatusCode::CREATED | StatusCode::OK => {
                        let bytes = response.into_body();
                        serde_json::from_reader(bytes.reader())
                            .map_err(new_json_deserialize_error)?
                    }
                    _ => {
                        return Err(parse_error(
                            ErrorContext::new(ServiceOperation("CreateFolder")),
                            response,
                        ));
                    }
                }
            }
            _ => {
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("GetItem")),
                    response,
                ));
            }
        };

        Ok(item)
    }

    async fn sign(
        &self,
        ctx: &OperationContext,
        request: Request<Buffer>,
    ) -> Result<Request<Buffer>> {
        static SIGNING_CONTEXT: LazyLock<Context> = LazyLock::new(Context::new);

        let mut session = self.session.lock().await;
        if session.access_token.is_empty() || session.refresh_at <= Timestamp::now() {
            session.refresh_tokens(ctx).await?;
        }

        // The session owns expiry. The current request can use a freshly exchanged
        // token even when its lifetime is shorter than the refresh window.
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
}

// OneDrive API parameters allows using with a parameter of:
//
// - ID
// - file path
//
// `services-onedrive` uses the file path based API for simplicity.
// Read more at https://learn.microsoft.com/en-us/graph/onedrive-addressing-driveitems
impl OneDriveCore {
    /// Send a stat request about a particular path.
    pub(crate) async fn onedrive_stat(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpStat,
    ) -> Result<Metadata> {
        let url: String = self.onedrive_item_url(path);

        let mut request = Request::get(&url);
        if let Some(etag) = args.if_none_match() {
            request = request.header(header::IF_NONE_MATCH, etag);
        }

        let request = request
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetItem"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;

        let response = ctx.http_transport().send(request).await?;
        if !response.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("GetItem"))
                    .with_caller_condition(args.is_conditional()),
                response,
            ));
        }

        let bytes = response.into_body();
        let decoded_response: OneDriveItem =
            serde_json::from_reader(bytes.reader()).map_err(new_json_deserialize_error)?;

        let entry_mode: EntryMode = match decoded_response.item_type {
            ItemType::Folder { .. } => EntryMode::DIR,
            ItemType::File { .. } => EntryMode::FILE,
        };

        let mut meta = if entry_mode == EntryMode::FILE {
            MetadataBuilder::file(decoded_response.size.max(0) as u64)
        } else {
            MetadataBuilder::dir()
        };
        meta.etag(decoded_response.e_tag);

        let last_modified = decoded_response.last_modified_date_time;
        let date_utc_last_modified = parse_timestamp(&last_modified)?;
        meta.last_modified(date_utc_last_modified);

        Ok(meta.build())
    }

    /// Return versions of an item
    ///
    /// A folder has no versions.
    ///
    /// * `path` - a relative path
    pub(crate) async fn onedrive_list_versions(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Vec<OneDriveItemVersion>> {
        // don't `$select` this endpoint to get the download URL.
        let url: String = format!(
            "{}:/versions?{}",
            self.onedrive_item_url(path),
            VERSION_SELECT_PARAM
        );

        let request = Request::get(url)
            .extension(Operation::List)
            .extension(ServiceOperation("ListVersions"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;

        let response = ctx.http_transport().send(request).await?;
        if !response.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("ListVersions")),
                response,
            ));
        }
        let decoded_response: GraphApiOneDriveVersionsResponse =
            serde_json::from_reader(response.into_body().reader())
                .map_err(new_json_deserialize_error)?;
        Ok(decoded_response.value)
    }

    pub(crate) fn onedrive_list_request(
        &self,
        path: &str,
        limit: Option<usize>,
    ) -> Result<Request<Buffer>> {
        let mut url = format!(
            "{}?{GENERAL_SELECT_PARAM}",
            self.onedrive_children_url(path)
        );
        if let Some(limit) = limit {
            url += &format!("&$top={limit}");
        }

        Request::get(&url)
            .extension(Operation::List)
            .extension(ServiceOperation("ListChildren"))
            .body(Buffer::new())
            .map_err(new_request_build_error)
    }

    pub(crate) async fn onedrive_list(
        &self,
        ctx: &OperationContext,
        path: &str,
        limit: Option<usize>,
    ) -> Result<Response<Buffer>> {
        let request = self.onedrive_list_request(path, limit)?;
        let request = self.sign(ctx, request).await?;

        ctx.http_transport().send(request).await
    }

    pub(crate) async fn onedrive_get_next_list_page(
        &self,
        ctx: &OperationContext,
        url: &str,
    ) -> Result<Response<Buffer>> {
        let request = Request::get(url)
            .extension(Operation::List)
            .extension(ServiceOperation("ListChildren"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;

        ctx.http_transport().send(request).await
    }

    /// Download a file
    ///
    /// OneDrive handles a download in 2 steps:
    /// 1. Returns a 302 with a presigned URL. If `If-None-Match` succeed, returns 304.
    /// 2. With the presigned URL, we can send a GET:
    ///   1. When getting an item succeed with a `Range` header, we get a 206 Partial Content response.
    ///   2. When succeed, we get a 200 response.
    ///
    /// Read more at https://learn.microsoft.com/en-us/graph/api/driveitem-get-content
    pub(crate) async fn onedrive_get_content(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        // We can't "select" the OneDrive API response fields when reading because "select" shadows not found error
        let url: String = format!("{}:/content", self.onedrive_item_url(path));

        let mut request = Request::get(&url);
        if !range.is_full() {
            request = request.header(header::RANGE, range.to_header());
        }
        if let Some(etag) = args.if_none_match() {
            request = request.header(header::IF_NONE_MATCH, etag);
        }

        let request = request
            .extension(Operation::Read)
            .extension(ServiceOperation("DownloadContent"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;

        ctx.http_transport().fetch(request).await
    }

    /// Download a file range directly via a previously resolved [`HttpRedirect`].
    ///
    /// Keeps the Graph `/content` URL on the request for diagnostics and does
    /// not attach the Graph `Authorization` header because the redirected
    /// storage URL carries its own pre-authenticated token.
    pub(crate) async fn onedrive_get_content_with_redirect(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        redirect: HttpRedirect,
    ) -> Result<Response<HttpBody>> {
        let url: String = format!("{}:/content", self.onedrive_item_url(path));

        let mut request = Request::get(&url);
        if !range.is_full() {
            request = request.header(header::RANGE, range.to_header());
        }
        let request = request
            .extension(Operation::Read)
            .extension(ServiceOperation("DownloadContent"))
            .extension(redirect)
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        ctx.http_transport().fetch(request).await
    }

    pub(crate) fn onedrive_upload_simple_uri(&self, path: &str) -> Result<http::Uri> {
        format!(
            "{}:/content?@microsoft.graph.conflictBehavior={}&{}",
            self.onedrive_item_url(path),
            REPLACE_EXISTING_ITEM_WHEN_CONFLICT,
            GENERAL_SELECT_PARAM
        )
        .parse()
        .map_err(|err| {
            Error::new(ErrorKind::ConfigInvalid, "invalid OneDrive upload URI").set_source(err)
        })
    }

    pub(crate) async fn onedrive_upload_simple_request(
        &self,
        ctx: &OperationContext,
        uri: http::Uri,
        credentials: bool,
        args: &OpWrite,
        size: u64,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        // OneDrive upload API documentation requires "text/plain" as the content type.
        // In practice, OneDrive ignores the content type,
        // but decides the type (when stating) based on the extension name.
        // Also, when the extension name is unknown to OneDrive,
        // OneDrive sets the content type as "application/octet-stream".
        // We keep the content type according to the documentation.
        let mut request = Request::put(uri)
            .header(header::CONTENT_LENGTH, size)
            .header(header::CONTENT_TYPE, "text/plain");

        // when creating a new file, `IF-Match` has no effect.
        // when updating a file with the `If-Match`, and if the ETag mismatched,
        // OneDrive will return 412 Precondition Failed
        if let Some(if_match) = args.if_match() {
            request = request.header(header::IF_MATCH, if_match);
        }

        let request = request
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadContent"))
            .body(body)
            .map_err(new_request_build_error)?;
        if credentials {
            self.sign(ctx, request).await
        } else {
            Ok(request)
        }
    }

    /// Upload a file
    ///
    /// When creating a file,
    ///
    /// * OneDrive returns 201 if the file is new.
    /// * OneDrive returns 200 if successfully overwrote the file successfully.
    ///
    /// Read more at https://learn.microsoft.com/en-us/onedrive/developer/rest-api/api/driveitem_put_content
    ///
    /// This function is different than uploading a file with chunks.
    /// See also [`create_upload_session()`] and [`OneDriveWriter::write_chunked`].
    pub async fn onedrive_upload_simple(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let uri = self.onedrive_upload_simple_uri(path)?;
        let size = body.len() as u64;
        let request = self
            .onedrive_upload_simple_request(ctx, uri, true, args, size, body)
            .await?;

        ctx.http_transport().send(request).await
    }

    pub(crate) fn onedrive_chunked_upload_request(
        &self,
        uri: http::Uri,
        args: &OpWrite,
        offset: u64,
        chunk_end: u64,
        total_len: u64,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        let mut request = Request::put(uri);

        let range = format!("bytes {offset}-{chunk_end}/{total_len}");
        request = request.header(header::CONTENT_RANGE, range);

        let size = chunk_end - offset + 1;
        request = request.header(header::CONTENT_LENGTH, size);

        if let Some(mime) = args.content_type() {
            request = request.header(header::CONTENT_TYPE, mime);
        }

        // OneDrive documentation requires not sending the `Authorization` header
        request
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadFragment"))
            .body(body)
            .map_err(new_request_build_error)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn onedrive_chunked_upload(
        &self,
        ctx: &OperationContext,
        url: &str,
        args: &OpWrite,
        offset: usize,
        chunk_end: usize,
        total_len: usize,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let uri: http::Uri = url.parse().map_err(|err| {
            Error::new(ErrorKind::Unexpected, "invalid OneDrive upload session URI").set_source(err)
        })?;
        let request = self.onedrive_chunked_upload_request(
            uri,
            args,
            offset as u64,
            chunk_end as u64,
            total_len as u64,
            body,
        )?;

        ctx.http_transport().send(request).await
    }

    /// Create a upload session for chunk uploads
    ///
    /// This endpoint supports `If-None-Match` but [`onedrive_upload_simple()`] doesn't.
    ///
    /// Read more at https://learn.microsoft.com/en-us/onedrive/developer/rest-api/api/driveitem_createuploadsession?view=odsp-graph-online#upload-bytes-to-the-upload-session
    pub(crate) async fn onedrive_create_upload_session(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpWrite,
    ) -> Result<Response<Buffer>> {
        let file_name = get_basename(path);
        let url = format!("{}:/createUploadSession", self.onedrive_item_url(path));
        let mut request = Request::post(url).header(header::CONTENT_TYPE, "application/json");

        if let Some(if_match) = args.if_match() {
            request = request.header(header::IF_MATCH, if_match);
        }

        let body = OneDriveUploadSessionCreationRequestBody::new(file_name.to_string());
        let body_bytes = serde_json::to_vec(&body).map_err(new_json_serialize_error)?;
        let body = Buffer::from(Bytes::from(body_bytes));
        let request = request
            .extension(Operation::Write)
            .extension(ServiceOperation("CreateUploadSession"))
            .body(body)
            .map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;

        ctx.http_transport().send(request).await
    }

    pub(crate) fn onedrive_create_dir_request(&self, path: &str) -> Result<Request<Buffer>> {
        let parent_path = get_parent(path);
        let basename = get_basename(path);
        let folder_name = basename.strip_suffix('/').unwrap_or(basename);

        let url = format!(
            "{}?{}",
            self.onedrive_children_url(parent_path),
            GENERAL_SELECT_PARAM
        );

        let payload = CreateDirPayload::new(folder_name.to_string());
        let body_bytes = serde_json::to_vec(&payload).map_err(new_json_serialize_error)?;
        let body = Buffer::from(bytes::Bytes::from(body_bytes));

        Request::post(url)
            .header(header::CONTENT_TYPE, "application/json")
            .extension(Operation::CreateDir)
            .extension(ServiceOperation("CreateFolder"))
            .body(body)
            .map_err(new_request_build_error)
    }

    /// Create a directory
    ///
    /// When creating a folder, OneDrive returns a status code with 201.
    /// When using `microsoft.graph.conflictBehavior=replace` to replace a folder, OneDrive returns 200.
    ///
    /// * `path` - the path to the folder without the root
    pub(crate) async fn onedrive_create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let request = self.onedrive_create_dir_request(path)?;
        let request = self.sign(ctx, request).await?;

        ctx.http_transport().send(request).await
    }

    /// Delete a `DriveItem`
    ///
    /// This moves the items to the recycle bin.
    pub(crate) async fn onedrive_delete(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let url = self.onedrive_item_url(path);

        let request = Request::delete(&url)
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteItem"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;

        ctx.http_transport().send(request).await
    }

    pub(crate) async fn onedrive_move(
        &self,
        ctx: &OperationContext,
        source: &str,
        destination: &str,
    ) -> Result<()> {
        // We must validate if the source exists.
        let response = self.onedrive_get_stat_plain(ctx, source).await?;
        if !response.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("GetItem")),
                response,
            ));
        }

        // We want a parent reference about the destination's parent, or the destination folder itself.
        let destination_parent = get_parent(destination).to_string();
        let basename = get_basename(destination);

        let item = self.ensure_directory(ctx, &destination_parent).await?;
        let body = OneDrivePatchRequestBody {
            parent_reference: ParentReference {
                path: "".to_string(), // irrelevant for update
                // reusing `ParentReference` for convenience. The API requires this value to be correct.
                drive_id: item.parent_reference.drive_id,
                id: item.id,
            },
            name: basename.to_string(),
        };
        let body_bytes = serde_json::to_vec(&body).map_err(new_json_serialize_error)?;
        let buffer = Buffer::from(Bytes::from(body_bytes));
        let url: String = format!(
            "{}?@microsoft.graph.conflictBehavior={}&$select=id",
            self.onedrive_item_url(source),
            REPLACE_EXISTING_ITEM_WHEN_CONFLICT
        );
        let request = Request::patch(&url)
            .header(header::CONTENT_TYPE, "application/json")
            .extension(Operation::Rename)
            .extension(ServiceOperation("MoveItem"))
            .body(buffer)
            .map_err(new_request_build_error)?;
        let request = self.sign(ctx, request).await?;

        let response = ctx.http_transport().send(request).await?;
        match response.status() {
            // can get etag, metadata, etc...
            StatusCode::OK => Ok(()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("MoveItem")),
                response,
            )),
        }
    }
}

pub(super) struct OneDriveSession {
    pub client_id: String,
    pub client_secret: String,
    pub refresh_token: String,

    pub access_token: String,
    pub refresh_at: Timestamp,
}

// OneDrive is part of Graph API hence shares the same authentication and authorization processes.
// `common` applies to account types:
//
// - consumers
// - work and school account
//
// set to `common` for simplicity
const ONEDRIVE_REFRESH_TOKEN: &str = "https://login.microsoftonline.com/common/oauth2/v2.0/token";

impl OneDriveSession {
    pub fn new() -> Self {
        Self {
            client_id: String::new(),
            client_secret: String::new(),
            refresh_token: String::new(),
            access_token: String::new(),
            refresh_at: Timestamp::MIN,
        }
    }

    async fn refresh_tokens(&mut self, ctx: &OperationContext) -> Result<()> {
        // OneDrive users must provide at least this required permission scope
        let encoded_payload = format!(
            "client_id={}&client_secret={}&scope=offline_access%20Files.ReadWrite&refresh_token={}&grant_type=refresh_token",
            percent_encode_path(self.client_id.as_str()),
            percent_encode_path(self.client_secret.as_str()),
            percent_encode_path(self.refresh_token.as_str())
        );
        let request = Request::post(ONEDRIVE_REFRESH_TOKEN)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(Buffer::from(encoded_payload))
            .map_err(new_request_build_error)?;

        let response = ctx.http_transport().send(request).await?;
        match response.status() {
            StatusCode::OK => {
                let resp_body = response.into_body();
                let data: GraphOAuthRefreshTokenResponseBody =
                    serde_json::from_reader(resp_body.reader())
                        .map_err(new_json_deserialize_error)?;
                self.access_token = data.access_token;
                self.refresh_token = data.refresh_token;
                self.refresh_at = Timestamp::now() + Duration::from_secs(data.expires_in)
                    - Duration::from_secs(120);
                Ok(())
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("RefreshAccessToken")),
                response,
            )),
        }
    }
}

use crate::graph_model::GraphErrorResponse;

/// Context needed to classify an error from this service.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ErrorContext {
    service_operation: ServiceOperation,
    caller_condition: bool,
}

impl ErrorContext {
    pub(crate) const fn new(service_operation: ServiceOperation) -> Self {
        Self {
            service_operation,
            caller_condition: false,
        }
    }

    pub(crate) const fn with_caller_condition(mut self, caller_condition: bool) -> Self {
        self.caller_condition = caller_condition;
        self
    }
}

/// Parse an error response using its service request context.
pub(crate) fn parse_error(ctx: ErrorContext, response: Response<Buffer>) -> Error {
    let (parts, body) = response.into_parts();
    let bs = body.to_bytes();

    let graph_error = serde_json::from_slice::<GraphErrorResponse>(&bs).ok();
    let graph_code = graph_error
        .as_ref()
        .map(|response| response.error.code.as_str());
    let consistency_lag =
        parts.status == StatusCode::BAD_REQUEST && graph_code == Some("invalidRequest");

    let (kind, mut retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        StatusCode::CONFLICT if graph_code == Some("Directory_ConcurrencyViolation") => {
            (ErrorKind::Conflict, true)
        }
        StatusCode::CONFLICT if graph_code == Some("nameAlreadyExists") => {
            (ErrorKind::Conflict, false)
        }
        StatusCode::CONFLICT => (ErrorKind::Unexpected, false),
        StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::RANGE_NOT_SATISFIABLE => (ErrorKind::RangeNotSatisfied, false),
        StatusCode::TOO_MANY_REQUESTS => (ErrorKind::RateLimited, true),
        StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => (ErrorKind::Unexpected, true),
        StatusCode::NOT_MODIFIED | StatusCode::PRECONDITION_FAILED if ctx.caller_condition => {
            (ErrorKind::ConditionNotMatch, false)
        }
        _ => (ErrorKind::Unexpected, false),
    };

    if consistency_lag {
        retryable = true;
    }

    let message = String::from_utf8_lossy(&bs);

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
    use std::sync::Arc;

    use bytes::Bytes;
    use http::StatusCode;
    use opendal_core::raw::oio::List;

    use super::super::lister::OneDriveLister;
    use super::*;

    const ROOT_STAT_RESPONSE: &str = r#"{"id":"0","name":"root","lastModifiedDateTime":"2026-01-01T00:00:00Z","eTag":"aTag","size":0,"parentReference":{"path":"","driveId":"d","id":"p"},"folder":{"childCount":1}}"#;
    const ROOT_CHILDREN_RESPONSE: &str = r#"{"value":[{"id":"1","name":"test.txt","lastModifiedDateTime":"2026-01-01T00:00:00Z","eTag":"aTag","size":5,"parentReference":{"path":"/drive/root:","driveId":"d","id":"p"},"file":{"mimeType":"text/plain"}}]}"#;

    #[derive(Clone)]
    struct MockHttpTransport;

    impl HttpTransport for MockHttpTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let url = req.uri().to_string();
            let root_url = OneDriveCore::DRIVE_ROOT_URL;

            let (status, body) = if url == format!("{root_url}/children?{GENERAL_SELECT_PARAM}") {
                (StatusCode::OK, ROOT_CHILDREN_RESPONSE)
            } else if url == root_url {
                (StatusCode::OK, ROOT_STAT_RESPONSE)
            } else {
                (
                    StatusCode::NOT_FOUND,
                    r#"{"error":{"code":"itemNotFound","message":"Item not found"}}"#,
                )
            };

            let data = Bytes::from_static(body.as_bytes());
            let size = data.len() as u64;
            Ok(Response::builder()
                .status(status)
                .header(header::CONTENT_LENGTH, size)
                .body(HttpBody::from_buffer(Buffer::from(data)))
                .unwrap())
        }
    }

    fn test_ctx() -> OperationContext {
        OperationContext::new().with_http_transport(HttpTransporter::new(MockHttpTransport))
    }

    fn test_core(root: &str) -> Arc<OneDriveCore> {
        let info = ServiceInfo::new("onedrive", root, "");

        let mut session = OneDriveSession::new();
        session.access_token = "token".to_string();
        session.refresh_at = Timestamp::MAX;

        Arc::new(OneDriveCore {
            info,
            capability: Capability::default(),
            root: root.to_string(),
            session: Mutex::new(session),
        })
    }

    #[test]
    fn list_request_for_root_targets_drive_root_children() {
        let core = test_core("/");
        let request = core.onedrive_list_request("/", None).unwrap();
        assert_eq!(
            request.uri().to_string(),
            format!(
                "{}/children?{}",
                OneDriveCore::DRIVE_ROOT_URL,
                GENERAL_SELECT_PARAM
            )
        );
    }

    #[test]
    fn list_request_for_nested_path_uses_path_addressing() {
        let core = test_core("/");
        let request = core.onedrive_list_request("foo/", Some(10)).unwrap();
        assert_eq!(
            request.uri().to_string(),
            format!(
                "{}:/foo:/children?{}&$top=10",
                OneDriveCore::DRIVE_ROOT_URL,
                GENERAL_SELECT_PARAM
            )
        );
    }

    #[test]
    fn list_request_for_root_under_custom_root_uses_path_addressing() {
        let core = test_core("/base/");
        let request = core.onedrive_list_request("", None).unwrap();
        assert_eq!(
            request.uri().to_string(),
            format!(
                "{}:/base:/children?{}",
                OneDriveCore::DRIVE_ROOT_URL,
                GENERAL_SELECT_PARAM
            )
        );
    }

    #[tokio::test]
    async fn list_root_returns_entries() {
        let core = test_core("/");
        let ctx = test_ctx();
        let lister = OneDriveLister::new("/".to_string(), core, ctx, &OpList::default());
        let mut lister = oio::PageLister::new(lister);

        let mut entries = Vec::new();
        while let Some(entry) = lister.next().await.unwrap() {
            entries.push(entry);
        }

        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].mode(), EntryMode::DIR);
        assert_eq!(entries[1].path(), "test.txt");
        assert_eq!(entries[1].mode(), EntryMode::FILE);
    }

    #[test]
    fn range_not_satisfiable_is_permanent_range_not_satisfied() {
        let response = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .body(Buffer::new())
            .unwrap();

        let err = parse_error(
            ErrorContext::new(ServiceOperation("DownloadContent")),
            response,
        );

        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
    }

    #[test]
    fn invalid_request_is_temporary() {
        let response = Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Buffer::from(r#"{"error":{"code":"invalidRequest"}}"#))
            .unwrap();

        let err = parse_error(
            ErrorContext::new(ServiceOperation("CreateFolder")),
            response,
        );

        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
    }

    #[test]
    fn too_many_requests_is_temporary_rate_limited() {
        let body = Buffer::from(
            r#"{
                "error": {
                    "code": "activityLimitReached",
                    "innerError": {
                        "code": "throttledRequest",
                        "innerError": { "code": "quota" }
                    },
                    "message": "The request has been throttled",
                    "retryAfterSeconds": 33,
                    "@error.X-ClientErrorCode": "quota"
                }
            }"#,
        );
        let response = Response::builder()
            .status(StatusCode::TOO_MANY_REQUESTS)
            .header(header::RETRY_AFTER, "33")
            .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
            .body(body)
            .unwrap();

        let err = parse_error(
            ErrorContext::new(ServiceOperation("DownloadContent")),
            response,
        );

        assert_eq!(err.kind(), ErrorKind::RateLimited);
        assert!(err.is_temporary());
    }

    #[test]
    fn conflict_classification_uses_native_code() {
        let parse_conflict = |code: &str, operation| {
            let body = Buffer::from(format!(r#"{{"error":{{"code":"{code}"}}}}"#));
            let response = Response::builder()
                .status(StatusCode::CONFLICT)
                .body(body)
                .expect("response must build");
            parse_error(ErrorContext::new(operation), response)
        };

        let concurrent = parse_conflict(
            "Directory_ConcurrencyViolation",
            ServiceOperation("CreateFolder"),
        );
        assert_eq!(concurrent.kind(), ErrorKind::Conflict);
        assert!(concurrent.is_temporary());

        let name_conflict = parse_conflict("nameAlreadyExists", ServiceOperation("UploadFragment"));
        assert_eq!(name_conflict.kind(), ErrorKind::Conflict);
        assert!(!name_conflict.is_temporary());

        assert_eq!(
            parse_conflict("unknownConflict", ServiceOperation("MoveItem")).kind(),
            ErrorKind::Unexpected
        );
    }

    #[test]
    fn precondition_failed_requires_caller_condition() {
        let response = || {
            Response::builder()
                .status(StatusCode::PRECONDITION_FAILED)
                .body(Buffer::new())
                .expect("response must build")
        };
        let caller =
            ErrorContext::new(ServiceOperation("UploadContent")).with_caller_condition(true);
        assert_eq!(
            parse_error(caller, response()).kind(),
            ErrorKind::ConditionNotMatch
        );
        let no_condition = ErrorContext::new(ServiceOperation("UploadFragment"));
        assert_eq!(
            parse_error(no_condition, response()).kind(),
            ErrorKind::Unexpected
        );
    }

    #[test]
    fn create_dir_request_for_top_level_under_default_root_targets_drive_root_children() {
        let core = test_core("/");
        let request = core.onedrive_create_dir_request("foo/").unwrap();
        assert_eq!(request.method(), http::Method::POST);
        assert_eq!(
            request.uri().to_string(),
            format!(
                "{}/children?{}",
                OneDriveCore::DRIVE_ROOT_URL,
                GENERAL_SELECT_PARAM
            )
        );
        let body: serde_json::Value =
            serde_json::from_slice(&request.into_body().to_bytes()).unwrap();
        assert_eq!(body["name"], "foo");
    }

    #[test]
    fn create_dir_request_for_nested_folder_uses_path_addressing() {
        let core = test_core("/");
        let request = core.onedrive_create_dir_request("foo/bar/").unwrap();
        assert_eq!(request.method(), http::Method::POST);
        assert_eq!(
            request.uri().to_string(),
            format!(
                "{}:/foo:/children?{}",
                OneDriveCore::DRIVE_ROOT_URL,
                GENERAL_SELECT_PARAM
            )
        );
        let body: serde_json::Value =
            serde_json::from_slice(&request.into_body().to_bytes()).unwrap();
        assert_eq!(body["name"], "bar");
    }

    #[test]
    fn create_dir_request_under_custom_root_uses_path_addressing() {
        let core = test_core("/base/");
        let request = core.onedrive_create_dir_request("foo/").unwrap();
        assert_eq!(request.method(), http::Method::POST);
        assert_eq!(
            request.uri().to_string(),
            format!(
                "{}:/base:/children?{}",
                OneDriveCore::DRIVE_ROOT_URL,
                GENERAL_SELECT_PARAM
            )
        );
        let body: serde_json::Value =
            serde_json::from_slice(&request.into_body().to_bytes()).unwrap();
        assert_eq!(body["name"], "foo");
    }

    #[tokio::test]
    async fn onedrive_move_preserves_stat_error_classification_and_context() {
        #[derive(Clone)]
        struct FixedStatTransport {
            status: StatusCode,
            body: &'static str,
        }

        impl HttpTransport for FixedStatTransport {
            async fn fetch(&self, _req: Request<Buffer>) -> Result<Response<HttpBody>> {
                let data = Bytes::from_static(self.body.as_bytes());
                let size = data.len() as u64;
                Ok(Response::builder()
                    .status(self.status)
                    .header(header::CONTENT_LENGTH, size)
                    .body(HttpBody::from_buffer(Buffer::from(data)))
                    .unwrap())
            }
        }

        let cases = [
            (
                StatusCode::NOT_FOUND,
                r#"{"error":{"code":"itemNotFound","message":"Item not found"}}"#,
                ErrorKind::NotFound,
                false,
                "itemNotFound",
            ),
            (
                StatusCode::FORBIDDEN,
                r#"{"error":{"code":"accessDenied","message":"Access denied"}}"#,
                ErrorKind::PermissionDenied,
                false,
                "accessDenied",
            ),
            (
                StatusCode::UNAUTHORIZED,
                r#"{"error":{"code":"InvalidAuthenticationToken","message":"Token expired"}}"#,
                ErrorKind::Unexpected,
                false,
                "InvalidAuthenticationToken",
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                r#"{"error":{"code":"serviceNotAvailable","message":"Try again later"}}"#,
                ErrorKind::Unexpected,
                true,
                "serviceNotAvailable",
            ),
            (
                StatusCode::TOO_MANY_REQUESTS,
                r#"{"error":{"code":"activityLimitReached","message":"Throttled"}}"#,
                ErrorKind::RateLimited,
                true,
                "activityLimitReached",
            ),
            (
                StatusCode::BAD_REQUEST,
                r#"{"error":{"code":"invalidRequest","message":"Temporary lag"}}"#,
                ErrorKind::Unexpected,
                true,
                "invalidRequest",
            ),
        ];

        let core = test_core("/");
        for (status, body, expected_kind, expected_temporary, expected_code) in cases {
            let ctx = OperationContext::new()
                .with_http_transport(HttpTransporter::new(FixedStatTransport { status, body }));
            let err = core
                .onedrive_move(&ctx, "src.txt", "dst.txt")
                .await
                .unwrap_err();
            assert_eq!(err.kind(), expected_kind, "status={status}");
            assert_eq!(err.is_temporary(), expected_temporary, "status={status}");
            let rendered = format!("{err:?}");
            assert!(
                rendered.contains(expected_code),
                "expected Graph error body `{expected_code}` in {rendered}"
            );
            assert!(
                rendered.contains(status.as_str()),
                "expected HTTP status `{status}` in {rendered}"
            );
        }
    }

    #[tokio::test]
    async fn onedrive_move_creates_top_level_destination_dir_under_root() {
        use std::sync::Mutex as StdMutex;

        #[derive(Clone, Default)]
        struct MoveTransport {
            requests: Arc<StdMutex<Vec<(http::Method, String)>>>,
        }

        impl HttpTransport for MoveTransport {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                let method = req.method().clone();
                let url = req.uri().to_string();
                self.requests
                    .lock()
                    .unwrap()
                    .push((method.clone(), url.clone()));

                let root_url = OneDriveCore::DRIVE_ROOT_URL;
                let (status, body) = if method == http::Method::GET
                    && url == format!("{root_url}:/src.txt?{GENERAL_SELECT_PARAM}")
                {
                    (
                        StatusCode::OK,
                        r#"{"id":"src-id","name":"src.txt","lastModifiedDateTime":"2026-01-01T00:00:00Z","eTag":"t","size":3,"parentReference":{"path":"/drive/root:","driveId":"d","id":"root-id"},"file":{"mimeType":"text/plain"}}"#,
                    )
                } else if method == http::Method::GET
                    && url == format!("{root_url}:/newdir?{GENERAL_SELECT_PARAM}")
                {
                    (
                        StatusCode::NOT_FOUND,
                        r#"{"error":{"code":"itemNotFound","message":"Not found"}}"#,
                    )
                } else if method == http::Method::POST
                    && url == format!("{root_url}/children?{GENERAL_SELECT_PARAM}")
                {
                    (
                        StatusCode::CREATED,
                        r#"{"id":"dir-id","name":"newdir","lastModifiedDateTime":"2026-01-01T00:00:00Z","eTag":"t","size":0,"parentReference":{"path":"/drive/root:","driveId":"d","id":"root-id"},"folder":{"childCount":0}}"#,
                    )
                } else if method == http::Method::PATCH
                    && url
                        == format!(
                            "{root_url}:/src.txt?@microsoft.graph.conflictBehavior={REPLACE_EXISTING_ITEM_WHEN_CONFLICT}&$select=id"
                        )
                {
                    (StatusCode::OK, r#"{"id":"src-id"}"#)
                } else {
                    panic!("unexpected request: {method} {url}");
                };

                let data = Bytes::from_static(body.as_bytes());
                let size = data.len() as u64;
                Ok(Response::builder()
                    .status(status)
                    .header(header::CONTENT_LENGTH, size)
                    .body(HttpBody::from_buffer(Buffer::from(data)))
                    .unwrap())
            }
        }

        let transport = MoveTransport::default();
        let ctx =
            OperationContext::new().with_http_transport(HttpTransporter::new(transport.clone()));
        let core = test_core("/");

        core.onedrive_move(&ctx, "src.txt", "newdir/dst.txt")
            .await
            .unwrap();

        let recorded = transport.requests.lock().unwrap();
        assert_eq!(recorded.len(), 4);
        assert_eq!(recorded[2].0, http::Method::POST);
        assert_eq!(
            recorded[2].1,
            format!(
                "{}/children?{}",
                OneDriveCore::DRIVE_ROOT_URL,
                GENERAL_SELECT_PARAM
            )
        );
    }
}
