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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Debug;

use asyncband::rwlock::RwLock;
use bytes::Buf;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header;
use reqsign_b2::{Credential, RequestSigner};
use reqsign_core::{Context, SignRequest};
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

use self::constants::X_BZ_CONTENT_SHA1;
use self::constants::X_BZ_FILE_NAME;
use constants::X_BZ_PART_NUMBER;
use opendal_core::raw::*;
use opendal_core::*;

pub(super) mod constants {
    pub const X_BZ_FILE_NAME: &str = "X-Bz-File-Name";
    pub const X_BZ_CONTENT_SHA1: &str = "X-Bz-Content-Sha1";
    pub const X_BZ_PART_NUMBER: &str = "X-Bz-Part-Number";
    pub const X_BZ_INFO_PREFIX: &str = "X-Bz-Info-";
    pub const CACHE_CONTROL_FILE_INFO_KEY: &str = "b2-cache-control";
    pub const CONTENT_DISPOSITION_FILE_INFO_KEY: &str = "b2-content-disposition";
    pub const CONTENT_ENCODING_FILE_INFO_KEY: &str = "b2-content-encoding";
    pub const CONTENT_LANGUAGE_FILE_INFO_KEY: &str = "b2-content-language";
}

/// Core of [b2](https://www.backblaze.com/cloud-storage) services support.
pub struct B2Core {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub(super) authorization: AccountAuthorization,

    /// The root of this core.
    pub root: String,
    /// The bucket name of this backend.
    pub bucket: String,
    /// The bucket id of this backend.
    pub bucket_id: String,
}

impl Debug for B2Core {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("B2Core")
            .field("root", &self.root)
            .field("bucket", &self.bucket)
            .field("bucket_id", &self.bucket_id)
            .finish_non_exhaustive()
    }
}

impl B2Core {
    #[inline]
    pub async fn send(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
    ) -> Result<Response<Buffer>> {
        ctx.http_transport().send(req).await
    }

    pub async fn download_file_by_name(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        _args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let path = build_absolute_path(&self.root, path);

        let credential = self.authorization.credential(ctx).await?;

        // Construct headers to add to the request
        let url = format!(
            "{}/file/{}/{}",
            credential.download_url(),
            self.bucket,
            percent_encode_path(&path)
        );

        let mut req = Request::get(&url);

        if !range.is_full() {
            req = req.header(header::RANGE, range.to_header());
        }

        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("DownloadFileByName"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        let req = self.authorization.sign(req, &credential).await?;
        ctx.http_transport().fetch(req).await
    }

    pub(super) async fn download_file_by_id(
        &self,
        ctx: &OperationContext,
        file_id: &str,
        range: BytesRange,
    ) -> Result<Response<HttpBody>> {
        let credential = self.authorization.credential(ctx).await?;
        let url = format!(
            "{}/b2api/v4/b2_download_file_by_id?fileId={}",
            credential.download_url(),
            percent_encode_path(file_id)
        );
        let mut request = Request::get(url)
            .extension(Operation::Read)
            .extension(ServiceOperation("DownloadFileById"));
        if !range.is_full() {
            request = request.header(header::RANGE, range.to_header());
        }
        let request = request
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let request = self.authorization.sign(request, &credential).await?;
        ctx.http_transport().fetch(request).await
    }

    pub(super) async fn get_upload_url(
        &self,
        ctx: &OperationContext,
    ) -> Result<GetUploadUrlResponse> {
        let credential = self.authorization.credential(ctx).await?;

        let url = format!(
            "{}/b2api/v2/b2_get_upload_url?bucketId={}",
            credential.api_url(),
            self.bucket_id
        );

        let req = Request::get(&url)
            .extension(Operation::Write)
            .extension(ServiceOperation("GetUploadUrl"));

        // Set body
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        let req = self.authorization.sign(req, &credential).await?;
        let resp = self.send(ctx, req).await?;
        let status = resp.status();
        match status {
            StatusCode::OK => {
                let resp_body = resp.into_body();
                let resp = serde_json::from_reader(resp_body.reader())
                    .map_err(new_json_deserialize_error)?;
                Ok(resp)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetUploadUrl")),
                resp,
            )),
        }
    }

    pub(super) async fn presign_download(
        &self,
        ctx: &OperationContext,
        path: &str,
        expire: Duration,
        range: BytesRange,
        overrides: DownloadResponseOverrides<'_>,
    ) -> Result<RpPresign> {
        let path = build_absolute_path(&self.root, path);
        let credential = self.authorization.credential(ctx).await?;

        // B2 requires the same override values when issuing and using the download token.
        let response_overrides: BTreeMap<_, _> = [
            ("b2ContentType", overrides.content_type),
            ("b2ContentDisposition", overrides.content_disposition),
            ("b2CacheControl", overrides.cache_control),
        ]
        .into_iter()
        .filter_map(|(name, value)| value.map(|value| (name, value)))
        .collect();
        let authorization = GetDownloadAuthorizationRequest {
            bucket_id: &self.bucket_id,
            file_name_prefix: &path,
            valid_duration_in_seconds: expire.as_secs(),
            response_overrides: &response_overrides,
        };
        let body = serde_json::to_vec(&authorization).map_err(new_json_serialize_error)?;
        let request = Request::post(format!(
            "{}/b2api/v2/b2_get_download_authorization",
            credential.api_url()
        ))
        .body(Buffer::from(body))
        .map_err(new_request_build_error)?;
        let request = self.authorization.sign(request, &credential).await?;
        let response = self.send(ctx, request).await?;
        if response.status() != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("GetDownloadAuthorization")),
                response,
            ));
        }
        let authorization: GetDownloadAuthorizationResponse =
            serde_json::from_reader(response.into_body().reader())
                .map_err(new_json_deserialize_error)?;

        let mut url = format!(
            "{}/file/{}/{}?Authorization={}",
            credential.download_url(),
            self.bucket,
            percent_encode_path(&path),
            authorization.authorization_token
        );
        for (name, value) in response_overrides {
            url.push('&');
            url.push_str(name);
            url.push('=');
            url.push_str(&percent_encode_path(value));
        }

        let mut request = Request::get(url);
        if !range.is_full() {
            request = request.header(header::RANGE, range.to_header());
        }
        let request = request.body(()).map_err(new_request_build_error)?;
        let (parts, _) = request.into_parts();
        Ok(RpPresign::new(PresignedRequest::new(
            parts.method,
            parts.uri,
            parts.headers,
        )))
    }

    pub async fn upload_file(
        &self,
        ctx: &OperationContext,
        path: &str,
        size: u64,
        args: &OpWrite,
        checksum: Option<&str>,
        body: Buffer,
    ) -> Result<Response<HttpBody>> {
        let resp = self.get_upload_url(ctx).await?;

        let p = build_absolute_path(&self.root, path);

        let mut req = Request::post(resp.upload_url);

        req = req.header(X_BZ_FILE_NAME, percent_encode_path(&p));

        req = req.header(header::AUTHORIZATION, resp.authorization_token);

        req = req.header(X_BZ_CONTENT_SHA1, checksum.unwrap_or("do_not_verify"));
        req = req.header(header::CONTENT_LENGTH, size.to_string());

        if let Some(mime) = args.content_type() {
            req = req.header(header::CONTENT_TYPE, mime)
        } else {
            req = req.header(header::CONTENT_TYPE, "b2/x-auto")
        }

        let disposition_key = constants::CONTENT_DISPOSITION_FILE_INFO_KEY;
        let content_disposition = args.content_disposition();
        if let Some(value) = content_disposition {
            req = req.header(
                format!("{}{disposition_key}", constants::X_BZ_INFO_PREFIX),
                percent_encode_path(value),
            );
        }

        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                if content_disposition.is_some() && key.eq_ignore_ascii_case(disposition_key) {
                    continue;
                }
                req = req.header(
                    format!("{}{}", constants::X_BZ_INFO_PREFIX, key),
                    percent_encode_path(value),
                );
            }
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadFile"));

        // Set body
        let req = req.body(body).map_err(new_request_build_error)?;

        ctx.http_transport().fetch(req).await
    }

    pub async fn start_large_file(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpWrite,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let credential = self.authorization.credential(ctx).await?;

        let url = format!("{}/b2api/v2/b2_start_large_file", credential.api_url());

        let req = Request::post(&url);

        let mut start_large_file_request = StartLargeFileRequest {
            bucket_id: self.bucket_id.clone(),
            file_name: percent_encode_path(&p),
            content_type: "b2/x-auto".to_owned(),
            file_info: None,
        };

        if let Some(mime) = args.content_type() {
            mime.clone_into(&mut start_large_file_request.content_type)
        }

        // Set user metadata in file_info.
        // B2 uses fileInfo field for custom file info in start_large_file API.
        if let Some(user_metadata) = args.user_metadata() {
            let file_info: HashMap<String, String> = user_metadata
                .into_iter()
                .map(|(k, v)| (k.to_string(), percent_encode_path(v)))
                .collect();
            start_large_file_request.file_info = Some(file_info);
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("StartLargeFile"));

        let body =
            serde_json::to_vec(&start_large_file_request).map_err(new_json_serialize_error)?;
        let body = bytes::Bytes::from(body);

        let req = req
            .body(Buffer::from(body))
            .map_err(new_request_build_error)?;

        let req = self.authorization.sign(req, &credential).await?;
        self.send(ctx, req).await
    }

    pub async fn get_upload_part_url(
        &self,
        ctx: &OperationContext,
        file_id: &str,
    ) -> Result<GetUploadPartUrlResponse> {
        let credential = self.authorization.credential(ctx).await?;

        let url = format!(
            "{}/b2api/v2/b2_get_upload_part_url?fileId={}",
            credential.api_url(),
            file_id
        );

        let req = Request::get(&url)
            .extension(Operation::Write)
            .extension(ServiceOperation("GetUploadPartUrl"));

        // Set body
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        let req = self.authorization.sign(req, &credential).await?;
        let resp = self.send(ctx, req).await?;

        let status = resp.status();
        match status {
            StatusCode::OK => {
                let resp_body = resp.into_body();
                let resp = serde_json::from_reader(resp_body.reader())
                    .map_err(new_json_deserialize_error)?;
                Ok(resp)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetUploadPartUrl")),
                resp,
            )),
        }
    }

    pub async fn upload_part(
        &self,
        ctx: &OperationContext,
        file_id: &str,
        part_number: usize,
        size: u64,
        checksum: Option<&str>,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let resp = self.get_upload_part_url(ctx, file_id).await?;

        let mut req = Request::post(resp.upload_url);

        req = req.header(X_BZ_PART_NUMBER, part_number.to_string());

        req = req.header(header::CONTENT_LENGTH, size.to_string());

        req = req.header(header::AUTHORIZATION, resp.authorization_token);

        req = req.header(X_BZ_CONTENT_SHA1, checksum.unwrap_or("do_not_verify"));

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadPart"));

        // Set body
        let req = req.body(body).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn finish_large_file(
        &self,
        ctx: &OperationContext,
        file_id: &str,
        part_sha1_array: Vec<String>,
    ) -> Result<Response<Buffer>> {
        let credential = self.authorization.credential(ctx).await?;

        let url = format!("{}/b2api/v2/b2_finish_large_file", credential.api_url());

        let req = Request::post(&url)
            .extension(Operation::Write)
            .extension(ServiceOperation("FinishLargeFile"));

        let body = serde_json::to_vec(&FinishLargeFileRequest {
            file_id: file_id.to_owned(),
            part_sha1_array,
        })
        .map_err(new_json_serialize_error)?;
        let body = bytes::Bytes::from(body);

        // Set body
        let req = req
            .body(Buffer::from(body))
            .map_err(new_request_build_error)?;

        let req = self.authorization.sign(req, &credential).await?;
        self.send(ctx, req).await
    }

    pub async fn cancel_large_file(
        &self,
        ctx: &OperationContext,
        file_id: &str,
    ) -> Result<Response<Buffer>> {
        let credential = self.authorization.credential(ctx).await?;

        let url = format!("{}/b2api/v2/b2_cancel_large_file", credential.api_url());

        let req = Request::post(&url)
            .extension(Operation::Write)
            .extension(ServiceOperation("CancelLargeFile"));

        let body = serde_json::to_vec(&CancelLargeFileRequest {
            file_id: file_id.to_owned(),
        })
        .map_err(new_json_serialize_error)?;
        let body = bytes::Bytes::from(body);

        // Set body
        let req = req
            .body(Buffer::from(body))
            .map_err(new_request_build_error)?;

        let req = self.authorization.sign(req, &credential).await?;
        self.send(ctx, req).await
    }

    pub async fn get_file_info(
        &self,
        ctx: &OperationContext,
        path: &str,
        delimiter: Option<&str>,
    ) -> Result<File> {
        let abs_path = build_absolute_path(&self.root, path);
        let resp = self
            .list_file_names_raw(ctx, Some(path), delimiter, None, None, Operation::Stat)
            .await?;

        let status = resp.status();
        match status {
            StatusCode::OK => {
                let bs = resp.into_body();
                let mut resp: ListFileNamesResponse =
                    serde_json::from_reader(bs.reader()).map_err(new_json_deserialize_error)?;

                if resp.files.is_empty() {
                    return Err(Error::new(ErrorKind::NotFound, "no such file or directory"));
                }

                let file = resp.files.swap_remove(0);
                if file.file_name != abs_path {
                    return Err(Error::new(ErrorKind::NotFound, "no such file or directory"));
                }

                Ok(file)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("ListFileNames")),
                resp,
            )),
        }
    }

    pub async fn list_file_names(
        &self,
        ctx: &OperationContext,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        limit: Option<usize>,
        start_after: Option<String>,
    ) -> Result<Response<Buffer>> {
        self.list_file_names_raw(ctx, prefix, delimiter, limit, start_after, Operation::List)
            .await
    }

    async fn list_file_names_raw(
        &self,
        ctx: &OperationContext,
        prefix: Option<&str>,
        delimiter: Option<&str>,
        limit: Option<usize>,
        start_after: Option<String>,
        operation: Operation,
    ) -> Result<Response<Buffer>> {
        let credential = self.authorization.credential(ctx).await?;

        let url = format!("{}/b2api/v2/b2_list_file_names", credential.api_url());

        let mut url = QueryPairsWriter::new(&url);
        url = url.push("bucketId", &self.bucket_id);

        if let Some(prefix) = prefix {
            let prefix = build_absolute_path(&self.root, prefix);
            if !prefix.is_empty() {
                url = url.push("prefix", &percent_encode_path(&prefix));
            }
        }

        if let Some(limit) = limit {
            url = url.push("maxFileCount", &limit.to_string());
        }

        if let Some(start_after) = start_after {
            url = url.push("startFileName", &percent_encode_path(&start_after));
        }

        if let Some(delimiter) = delimiter {
            url = url.push("delimiter", delimiter);
        }

        let req = Request::get(url.finish())
            .extension(operation)
            .extension(ServiceOperation("ListFileNames"));

        // Set body
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        let req = self.authorization.sign(req, &credential).await?;
        self.send(ctx, req).await
    }

    pub(super) async fn list_file_versions<T: DeserializeOwned>(
        &self,
        ctx: &OperationContext,
        request: ListFileVersionsRequest<'_>,
        operation: Operation,
    ) -> Result<ListFileVersionsResponse<T>> {
        let credential = self.authorization.credential(ctx).await?;
        let body = serde_json::to_vec(&request).map_err(new_json_serialize_error)?;
        let req = Request::post(format!(
            "{}/b2api/v2/b2_list_file_versions",
            credential.api_url()
        ))
        .header(header::CONTENT_TYPE, "application/json")
        .extension(operation)
        .extension(ServiceOperation("ListFileVersions"))
        .body(Buffer::from(body))
        .map_err(new_request_build_error)?;
        let req = self.authorization.sign(req, &credential).await?;
        let resp = self.send(ctx, req).await?;
        match resp.status() {
            StatusCode::OK => serde_json::from_reader(resp.into_body().reader())
                .map_err(new_json_deserialize_error)
                .map_err(Error::set_temporary),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("ListFileVersions")),
                resp,
            )),
        }
    }

    pub async fn get_data_version(
        &self,
        ctx: &OperationContext,
        key: &str,
        file_id: &str,
        operation: Operation,
    ) -> Result<Buffer> {
        let credential = self.authorization.credential(ctx).await?;
        let body = serde_json::json!({ "fileId": file_id });
        let body = serde_json::to_vec(&body).map_err(new_json_serialize_error)?;
        let req = Request::post(format!(
            "{}/b2api/v2/b2_get_file_info",
            credential.api_url()
        ))
        .header(header::CONTENT_TYPE, "application/json")
        .extension(operation)
        .extension(ServiceOperation("GetFileInfo"))
        .body(Buffer::from(body))
        .map_err(new_request_build_error)?;
        let req = self.authorization.sign(req, &credential).await?;
        let resp = self.send(ctx, req).await?;
        if resp.status() != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("GetFileInfo")),
                resp,
            ));
        }

        let body = resp.into_body();
        let version: FileVersion =
            serde_json::from_reader(body.clone().reader()).map_err(new_json_deserialize_error)?;
        if version.bucket_id != self.bucket_id
            || version.file_name != key
            || !matches!(
                version.action,
                FileVersionAction::Upload | FileVersionAction::Copy
            )
        {
            return Err(Error::new(
                ErrorKind::NotFound,
                "no such data version for this path",
            ));
        }
        if version.file_id != file_id {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "B2 returned a different file ID",
            ));
        }
        Ok(body)
    }

    pub async fn delete_file_version_request(
        &self,
        ctx: &OperationContext,
        key: &str,
        file_id: &str,
    ) -> Result<Request<Buffer>> {
        let credential = self.authorization.credential(ctx).await?;
        let body = serde_json::json!({ "fileName": key, "fileId": file_id });
        let body = serde_json::to_vec(&body).map_err(new_json_serialize_error)?;
        let req = Request::post(format!(
            "{}/b2api/v2/b2_delete_file_version",
            credential.api_url()
        ))
        .header(header::CONTENT_TYPE, "application/json")
        .extension(Operation::Restore)
        .extension(ServiceOperation("DeleteFileVersion"))
        .body(Buffer::from(body))
        .map_err(new_request_build_error)?;
        self.authorization.sign(req, &credential).await
    }

    pub async fn copy_file_request(
        &self,
        ctx: &OperationContext,
        source_file_id: &str,
        to: &str,
        operation: Operation,
    ) -> Result<Request<Buffer>> {
        let to = build_absolute_path(&self.root, to);
        let credential = self.authorization.credential(ctx).await?;
        let body = CopyFileRequest {
            source_file_id,
            file_name: to,
        };
        let body = serde_json::to_vec(&body).map_err(new_json_serialize_error)?;
        let req = Request::post(format!("{}/b2api/v2/b2_copy_file", credential.api_url()))
            .extension(operation)
            .extension(ServiceOperation("CopyFile"))
            .body(Buffer::from(body))
            .map_err(new_request_build_error)?;
        self.authorization.sign(req, &credential).await
    }

    pub async fn hide_file(&self, ctx: &OperationContext, path: &str) -> Result<Response<Buffer>> {
        let path = build_absolute_path(&self.root, path);

        let credential = self.authorization.credential(ctx).await?;

        let url = format!("{}/b2api/v2/b2_hide_file", credential.api_url());

        let req = Request::post(url)
            .extension(Operation::Delete)
            .extension(ServiceOperation("HideFile"));

        let body = HideFileRequest {
            bucket_id: self.bucket_id.clone(),
            file_name: path.to_string(),
        };

        let body = serde_json::to_vec(&body).map_err(new_json_serialize_error)?;
        let body = bytes::Bytes::from(body);

        // Set body
        let req = req
            .body(Buffer::from(body))
            .map_err(new_request_build_error)?;

        let req = self.authorization.sign(req, &credential).await?;
        self.send(ctx, req).await
    }
}

pub(super) struct AccountAuthorization {
    application_key_id: String,
    application_key: String,
    cached: RwLock<Option<CachedAccountCredential>>,
    sign_context: Context,
}

struct CachedAccountCredential {
    credential: Credential,
    refresh_at: Timestamp,
}

impl AccountAuthorization {
    pub(super) fn new(application_key_id: String, application_key: String) -> Self {
        Self {
            application_key_id,
            application_key,
            cached: RwLock::new(None),
            sign_context: Context::new(),
        }
    }

    async fn credential(&self, ctx: &OperationContext) -> Result<Credential> {
        if let Some(cached) = self.cached.read().await.as_ref()
            && !cached.credential.authorization_token().is_empty()
            && cached.refresh_at > Timestamp::now()
        {
            return Ok(cached.credential.clone());
        }

        let mut cached = self.cached.write().await;
        // Multi-Bucket Application Keys require v4.
        let req = Request::get("https://api.backblazeb2.com/b2api/v4/b2_authorize_account")
            .header(
                header::AUTHORIZATION,
                format_authorization_by_basic(&self.application_key_id, &self.application_key)?,
            )
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let resp = ctx.http_transport().send(req).await?;
        if resp.status() != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("AuthorizeAccount")),
                resp,
            ));
        }

        let authorization: AuthorizeAccountResponse =
            serde_json::from_reader(resp.into_body().reader())
                .map_err(new_json_deserialize_error)?;
        let storage_api = authorization.api_info.storage_api;
        let credential = Credential::new(
            authorization.authorization_token,
            storage_api.api_url,
            storage_api.download_url,
        );
        // A refresh replaces the cached credential while in-flight requests
        // keep the credential they already resolved.
        *cached = Some(CachedAccountCredential {
            credential: credential.clone(),
            refresh_at: Timestamp::now() + Duration::from_secs(20 * 60 * 60),
        });
        Ok(credential)
    }

    async fn sign(&self, req: Request<Buffer>, credential: &Credential) -> Result<Request<Buffer>> {
        let (mut parts, body) = req.into_parts();
        RequestSigner
            .sign_request(&self.sign_context, &mut parts, Some(credential), None)
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;
        Ok(Request::from_parts(parts, body))
    }
}

/// Request of [b2_start_large_file](https://www.backblaze.com/apidocs/b2-start-large-file).
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartLargeFileRequest {
    pub bucket_id: String,
    pub file_name: String,
    pub content_type: String,
    /// Custom file info (user metadata) to store with the file.
    /// Keys should NOT include the `X-Bz-Info-` prefix.
    /// Values should be URL-encoded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_info: Option<HashMap<String, String>>,
}

/// Response of [b2_start_large_file](https://www.backblaze.com/apidocs/b2-start-large-file).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartLargeFileResponse {
    pub file_id: String,
}

/// Response of [b2_authorize_account](https://www.backblaze.com/apidocs/b2-authorize-account).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizeAccountResponse {
    /// An authorization token to use with all calls, other than b2_authorize_account, that need an Authorization header. This authorization token is valid for at most 24 hours.
    /// So we should call b2_authorize_account every 24 hours.
    pub authorization_token: String,
    /// The information needed for each API suite, as returned by API v3 and later.
    pub api_info: ApiInfo,
}

/// API information returned by `b2_authorize_account`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiInfo {
    /// The information needed for the B2 Native API.
    pub storage_api: StorageApiInfo,
}

/// B2 Native API information returned by `b2_authorize_account`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageApiInfo {
    /// The base URL to use for all API calls except for uploading and downloading files.
    pub api_url: String,
    /// The base URL to use for downloading files.
    pub download_url: String,
}

/// Response of [b2_get_upload_url](https://www.backblaze.com/apidocs/b2-get-upload-url).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetUploadUrlResponse {
    /// The authorizationToken that must be used when uploading files to this bucket.
    /// This token is valid for 24 hours or until the uploadUrl endpoint rejects an upload, see b2_upload_file
    pub authorization_token: String,
    pub upload_url: String,
}

/// Response of [b2_get_upload_url](https://www.backblaze.com/apidocs/b2-get-upload-part-url).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetUploadPartUrlResponse {
    /// The authorizationToken that must be used when uploading files to this bucket.
    /// This token is valid for 24 hours or until the uploadUrl endpoint rejects an upload, see b2_upload_file
    pub authorization_token: String,
    pub upload_url: String,
}

/// Response of [b2_upload_part](https://www.backblaze.com/apidocs/b2-upload-part).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadPartResponse {
    pub content_sha1: String,
}

/// Response of [b2_finish_large_file](https://www.backblaze.com/apidocs/b2-finish-large-file).
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FinishLargeFileRequest {
    pub file_id: String,
    pub part_sha1_array: Vec<String>,
}

/// Response of [b2_cancel_large_file](https://www.backblaze.com/apidocs/b2-cancel-large-file).
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelLargeFileRequest {
    pub file_id: String,
}

/// Response of [list_file_names](https://www.backblaze.com/apidocs/b2-list-file-names).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListFileNamesResponse {
    pub files: Vec<File>,
    pub next_file_name: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ListFileVersionsRequest<'a> {
    pub bucket_id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    pub prefix: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_file_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_file_name: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_file_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delimiter: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ListFileVersionsResponse<T> {
    pub files: Vec<T>,
    pub next_file_name: Option<String>,
    pub next_file_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileVersion {
    pub action: FileVersionAction,
    pub bucket_id: String,
    pub file_name: String,
    pub file_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FileVersionAction {
    Upload,
    Copy,
    Hide,
    Start,
}

/// Response of `b2_upload_file` or `b2_finish_large_file`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadResponse {
    pub content_length: u64,
    pub content_sha1: Option<String>,
    pub content_md5: Option<String>,
    pub content_type: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct File {
    pub file_id: Option<String>,
    pub content_length: u64,
    pub content_md5: Option<String>,
    pub content_type: Option<String>,
    pub file_name: String,
    /// File info keys are lowercase and omit the `X-Bz-Info-` prefix.
    /// B2 decodes the percent-encoded upload values before returning them in JSON.
    #[serde(default)]
    pub file_info: HashMap<String, String>,
}

pub(super) fn parse_file_info(file: &File) -> MetadataBuilder {
    if file.file_name.ends_with('/') {
        return MetadataBuilder::dir();
    }

    let mut metadata = MetadataBuilder::file(file.content_length);

    if let Some(file_id) = &file.file_id {
        metadata.version(file_id);
    }

    if let Some(content_md5) = &file.content_md5 {
        metadata.content_md5(content_md5);
    }

    if let Some(content_type) = &file.content_type {
        metadata.content_type(content_type);
    }

    if let Some(cache_control) = file.file_info.get(constants::CACHE_CONTROL_FILE_INFO_KEY) {
        metadata.cache_control(cache_control);
    }

    if let Some(content_disposition) = file
        .file_info
        .get(constants::CONTENT_DISPOSITION_FILE_INFO_KEY)
    {
        metadata.content_disposition(content_disposition);
    }

    // Preserve the legacy user metadata decoding for existing callers.
    if !file.file_info.is_empty() {
        let user_metadata: HashMap<String, String> = file
            .file_info
            .iter()
            .map(|(k, v)| (k.to_lowercase(), percent_decode_path(v)))
            .collect();
        if !user_metadata.is_empty() {
            metadata.user_metadata(user_metadata);
        }
    }

    metadata
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CopyFileRequest<'a> {
    source_file_id: &'a str,
    file_name: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HideFileRequest {
    pub bucket_id: String,
    pub file_name: String,
}

pub(super) struct DownloadResponseOverrides<'a> {
    pub content_type: Option<&'a str>,
    pub content_disposition: Option<&'a str>,
    pub cache_control: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GetDownloadAuthorizationRequest<'a> {
    bucket_id: &'a str,
    file_name_prefix: &'a str,
    valid_duration_in_seconds: u64,
    #[serde(flatten)]
    response_overrides: &'a BTreeMap<&'static str, &'a str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GetDownloadAuthorizationResponse {
    authorization_token: String,
}

/// the error response of b2
#[derive(Default, Debug, Deserialize)]
#[allow(dead_code)]
struct B2Error {
    status: u32,
    code: String,
    message: String,
}

/// Context needed to classify an error from this service.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ErrorContext {
    service_operation: ServiceOperation,
    verify_checksum: bool,
}

impl ErrorContext {
    pub(crate) const fn new(service_operation: ServiceOperation) -> Self {
        Self {
            service_operation,
            verify_checksum: false,
        }
    }

    pub(crate) const fn with_checksum(mut self, verify_checksum: bool) -> Self {
        self.verify_checksum = verify_checksum;
        self
    }
}

/// Parse an error response using its service request context.
pub(crate) fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let (mut kind, mut retryable) = match parts.status.as_u16() {
        403 => (ErrorKind::PermissionDenied, false),
        404 => (ErrorKind::NotFound, false),
        416 => (ErrorKind::RangeNotSatisfied, false),
        304 | 412 => (ErrorKind::ConditionNotMatch, false),
        // Service b2 could return 403, show the authorization error
        401 => (ErrorKind::PermissionDenied, true),
        429 => (ErrorKind::RateLimited, true),
        500 | 502 | 503 | 504 => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let (message, b2_err) = serde_json::from_reader::<_, B2Error>(bs.clone().reader())
        .map(|b2_err| (format!("{b2_err:?}"), Some(b2_err)))
        .unwrap_or_else(|_| (String::from_utf8_lossy(&bs).into_owned(), None));

    if let Some(b2_err) = b2_err {
        (kind, retryable) = parse_b2_error_code(b2_err.code.as_str())
            .or_else(|| parse_b2_checksum_error(ctx, parts.status, &b2_err))
            .unwrap_or((kind, retryable));
    };

    let mut err = Error::new(kind, message);

    err = err.with_context("service_operation", ctx.service_operation.0);
    err = with_error_response_context(err, parts);

    if retryable {
        err = err.set_temporary();
    }

    err
}

/// Returns the `Error kind` of this code and whether the error is retryable.
pub(crate) fn parse_b2_error_code(code: &str) -> Option<(ErrorKind, bool)> {
    match code {
        "already_hidden" => Some((ErrorKind::AlreadyExists, false)),
        "no_such_file" | "file_not_present" => Some((ErrorKind::NotFound, false)),
        _ => None,
    }
}

fn parse_b2_checksum_error(
    ctx: ErrorContext,
    status: StatusCode,
    error: &B2Error,
) -> Option<(ErrorKind, bool)> {
    if !ctx.verify_checksum || status != StatusCode::BAD_REQUEST || error.code != "bad_request" {
        return None;
    }
    let retryable = match ctx.service_operation.0 {
        // The upload was rejected and MultipartWriter retains its body.
        "UploadFile" | "UploadPart"
            if error
                .message
                .eq_ignore_ascii_case("Checksum did not match data received") =>
        {
            true
        }
        // Retrying completion would send the same rejected digest list.
        "FinishLargeFile" if is_finish_sha1_mismatch(&error.message) => false,
        _ => return None,
    };
    Some((ErrorKind::ChecksumMismatch, retryable))
}

fn is_finish_sha1_mismatch(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    let Some((number, digests)) = message
        .strip_prefix("part ")
        .and_then(|message| message.split_once(": expected sha1 "))
    else {
        return false;
    };
    number.parse::<usize>().is_ok()
        && digests
            .split_once(" but found ")
            .is_some_and(|(expected, actual)| {
                [expected, actual].into_iter().all(|digest| {
                    digest.len() == 2 * ChecksumAlgo::Sha1.digest_len()
                        && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
            })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use http::StatusCode;

    use super::*;

    #[test]
    fn test_parse_error_range_not_satisfiable() {
        let resp = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .body(Buffer::from(r#"{"status":416,"code":"range_not_satisfiable","message":"byte range bytes=6-7 for a file of length 6"}"#))
            .unwrap();
        let err = parse_error(
            ErrorContext::new(ServiceOperation("DownloadFileByName")),
            resp,
        );
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
    }

    #[test]
    fn test_parse_b2_error_code() {
        let code = "already_hidden";
        assert_eq!(
            parse_b2_error_code(code),
            Some((opendal_core::ErrorKind::AlreadyExists, false))
        );

        let code = "no_such_file";
        assert_eq!(
            parse_b2_error_code(code),
            Some((opendal_core::ErrorKind::NotFound, false))
        );

        let code = "not_found";
        assert_eq!(parse_b2_error_code(code), None);
    }

    #[test]
    fn unrelated_bad_requests_are_not_checksum_mismatches() {
        let upload_message = "checksum did not match data received";
        let finish_message = concat!(
            "Part 1: expected sha1 61b8d6600ac94d912874f569a9341120f680c9f8 ",
            "but found fbf5f2a2875b3bb65b8e3b23e6cc01d58ca30447",
        );
        for (operation, verify_checksum, code, message) in [
            ("UploadFile", false, "bad_request", upload_message),
            ("UploadFile", true, "bad_request", "invalid content length"),
            ("UploadFile", true, "bad_request", finish_message),
            ("UploadPart", true, "invalid_parameter", upload_message),
            ("FinishLargeFile", true, "bad_request", upload_message),
            ("StartLargeFile", true, "bad_request", upload_message),
        ] {
            let response = Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Buffer::from(
                    serde_json::json!({"status": 400, "code": code, "message": message})
                        .to_string(),
                ))
                .unwrap();
            let context =
                ErrorContext::new(ServiceOperation(operation)).with_checksum(verify_checksum);
            let error = parse_error(context, response);
            assert_eq!(
                error.kind(),
                ErrorKind::Unexpected,
                "{operation}: {message}"
            );
            assert!(!error.is_temporary());
        }
    }

    #[test]
    fn test_authorize_account_v4_response() {
        // v4 response shape, including a Multi-Bucket Application Key scope.
        let resp: AuthorizeAccountResponse = serde_json::from_str(
            r#"{
                "accountId": "account-id",
                "authorizationToken": "auth-token",
                "apiInfo": {
                    "storageApi": {
                        "apiUrl": "https://api001.backblazeb2.com",
                        "downloadUrl": "https://f001.backblazeb2.com",
                        "allowed": {
                            "buckets": [
                                {"id": "bucket-id-1", "name": "bucket-1"},
                                {"id": "bucket-id-2", "name": "bucket-2"}
                            ],
                            "capabilities": ["listFiles", "readFiles", "writeFiles"],
                            "namePrefix": null
                        }
                    }
                }
            }"#,
        )
        .unwrap();

        assert_eq!(resp.authorization_token, "auth-token");
        assert_eq!(
            resp.api_info.storage_api.api_url,
            "https://api001.backblazeb2.com"
        );
        assert_eq!(
            resp.api_info.storage_api.download_url,
            "https://f001.backblazeb2.com"
        );
    }

    #[tokio::test]
    async fn test_parse_error() {
        let err_res = vec![
            (
                r#"{"status": 403, "code": "access_denied", "message":"The provided customer-managed encryption key is wrong."}"#,
                ErrorKind::PermissionDenied,
                StatusCode::FORBIDDEN,
            ),
            (
                r#"{"status": 404, "code": "not_found", "message":"File is not in B2 Cloud Storage."}"#,
                ErrorKind::NotFound,
                StatusCode::NOT_FOUND,
            ),
            (
                r#"{"status": 401, "code": "bad_auth_token", "message":"The auth token used is not valid. Call b2_authorize_account again to either get a new one, or an error message describing the problem."}"#,
                ErrorKind::PermissionDenied,
                StatusCode::UNAUTHORIZED,
            ),
        ];

        for res in err_res {
            let bs = bytes::Bytes::from(res.0);
            let body = Buffer::from(bs);
            let resp = Response::builder().status(res.2).body(body).unwrap();

            let err = parse_error(ErrorContext::new(ServiceOperation("Test")), resp);

            assert_eq!(err.kind(), res.1);
        }
    }

    pub(crate) fn test_core(root: &str) -> Arc<B2Core> {
        let root = normalize_root(root);
        let bucket = "test-bucket".to_string();
        Arc::new(B2Core {
            info: ServiceInfo::new(crate::B2_SCHEME, &root, &bucket),
            capability: Capability::default(),
            authorization: AccountAuthorization {
                cached: RwLock::new(Some(CachedAccountCredential {
                    credential: Credential::new(
                        "test-token",
                        "https://api001.backblazeb2.com",
                        "https://f001.backblazeb2.com",
                    ),
                    refresh_at: Timestamp::now() + Duration::from_secs(3600),
                })),
                ..AccountAuthorization::new("key-id".to_string(), "key-secret".to_string())
            },
            root,
            bucket,
            bucket_id: "bucket-id-1".to_string(),
        })
    }

    struct RecordingTransport {
        body: String,
        requests: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl HttpTransport for RecordingTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.requests.lock().unwrap().push(req.uri().to_string());
            let buf = Buffer::from(self.body.clone());
            let len = buf.len() as u64;
            Response::builder()
                .status(StatusCode::OK)
                .body(HttpBody::new(futures::stream::iter([Ok(buf)]), Some(len)))
                .map_err(new_request_build_error)
        }
    }

    #[tokio::test]
    async fn ordinary_upload_sets_content_disposition_file_info() -> Result<()> {
        struct UploadTransport {
            expected_disposition: &'static str,
        }

        impl HttpTransport for UploadTransport {
            async fn fetch(&self, request: Request<Buffer>) -> Result<Response<HttpBody>> {
                let body = match request.uri().path() {
                    "/b2api/v2/b2_get_upload_url" => {
                        r#"{"uploadUrl":"https://upload.example/file","authorizationToken":"file-token"}"#
                    }
                    "/file" => {
                        let headers = request.headers();
                        assert!(!headers.contains_key(header::CONTENT_DISPOSITION));
                        let dispositions: Vec<_> = headers
                            .get_all("x-bz-info-b2-content-disposition")
                            .iter()
                            .map(|value| value.to_str().unwrap())
                            .collect();
                        assert_eq!(dispositions, [self.expected_disposition]);
                        assert_eq!(
                            headers["x-bz-info-application-validation"],
                            "r%C3%A9sum%C3%A9%20%2B%20%25"
                        );
                        assert_eq!(headers["x-bz-info-content-disposition"], "custom");
                        ""
                    }
                    path => panic!("unexpected path: {path}"),
                };
                Ok(Response::new(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    Some(body.len() as u64),
                )))
            }
        }

        let core = test_core("/");
        for (disposition, expected_disposition) in [
            (
                Some(r#"attachment; filename="a + %20.txt""#),
                "attachment%3B%20filename%3D%22a%20%2B%20%2520.txt%22",
            ),
            (None, "inline"),
        ] {
            let (args, _) = OpWrite::from_options(
                &Capability::new().with_write_with_user_metadata(true),
                options::WriteOptions {
                    content_disposition: disposition.map(str::to_owned),
                    user_metadata: Some(
                        [
                            ("B2-Content-Disposition", "inline"),
                            ("Content-Disposition", "custom"),
                            ("Application-Validation", "résumé + %"),
                        ]
                        .map(|(key, value)| (key.to_owned(), value.to_owned()))
                        .into(),
                    ),
                    ..Default::default()
                },
            )?;
            let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(
                UploadTransport {
                    expected_disposition,
                },
            ));
            core.upload_file(&ctx, "file", 3, &args, None, Buffer::from("abc"))
                .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn account_signing_keeps_the_resolved_credential_after_refresh() -> Result<()> {
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let transport = RecordingTransport {
            body: r#"{
                "authorizationToken":"new-token",
                "apiInfo":{"storageApi":{
                    "apiUrl":"https://api-new.example",
                    "downloadUrl":"https://download-new.example"
                }}
            }"#
            .to_string(),
            requests: requests.clone(),
        };
        let core = test_core("/");
        let ctx = OperationContext::default().with_http_transport(HttpTransporter::new(transport));
        let authorization = &core.authorization;
        let previous = authorization.credential(&ctx).await?;
        authorization
            .cached
            .write()
            .await
            .as_mut()
            .unwrap()
            .refresh_at = Timestamp::MIN;
        let current = authorization.credential(&ctx).await?;

        for (credential, host, token) in [
            (&previous, "f001.backblazeb2.com", "test-token"),
            (&current, "download-new.example", "new-token"),
        ] {
            let request = Request::get(format!("{}/file/bucket/file", credential.download_url()))
                .body(Buffer::new())
                .map_err(new_request_build_error)?;
            let request = authorization.sign(request, credential).await?;
            assert_eq!(request.uri().host(), Some(host));
            assert_eq!(request.headers()[header::AUTHORIZATION], token);
        }
        assert_eq!(
            requests.lock().unwrap().as_slice(),
            ["https://api.backblazeb2.com/b2api/v4/b2_authorize_account"],
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_get_file_info_exact_match_and_max_file_count() {
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let transport = RecordingTransport {
            body: r#"{
                "files": [{
                    "fileId": "4_z123",
                    "fileName": "sub/foo",
                    "contentLength": 42,
                    "contentType": "text/plain",
                    "contentMd5": "abc123",
                    "fileInfo": {"author": "Alice%20Smith"}
                }],
                "nextFileName": null
            }"#
            .to_string(),
            requests: requests.clone(),
        };
        let core = test_core("/sub/");
        let ctx = OperationContext::default().with_http_transport(HttpTransporter::new(transport));

        let file = core.get_file_info(&ctx, "foo", None).await.unwrap();
        assert_eq!(file.file_name, "sub/foo");
        assert_eq!(file.file_id.as_deref(), Some("4_z123"));
        assert_eq!(file.content_length, 42);

        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert!(recorded[0].contains("prefix=sub/foo"));
    }

    #[tokio::test]
    async fn test_get_file_info_rejects_prefix_mismatch_for_file() {
        for returned_name in ["foobar", "foo/bar.txt"] {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let transport = RecordingTransport {
                body: format!(
                    r#"{{"files":[{{"fileId":"4_z999","fileName":"{returned_name}","contentLength":10}}],"nextFileName":null}}"#
                ),
                requests,
            };
            let core = test_core("/");
            let ctx =
                OperationContext::default().with_http_transport(HttpTransporter::new(transport));

            let err = core.get_file_info(&ctx, "foo", None).await.unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::NotFound,
                "returned {returned_name} must not match stat(\"foo\")"
            );
        }
    }
}
