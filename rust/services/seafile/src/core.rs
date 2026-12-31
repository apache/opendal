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

use asyncband::once::OnceCell;
use bytes::Buf;
use bytes::Bytes;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header;
use reqsign_core::HttpSend;
use reqsign_core::ProvideCredentialDyn;
use reqsign_core::Signer;
use reqsign_seafile::AccountTokenCredentialProvider;
use reqsign_seafile::Credential;
use reqsign_seafile::RequestSigner;
use serde::Deserialize;

use opendal_core::raw::*;
use opendal_core::*;
use opendal_reqsign::WeakHttpSendAdapter;
use opendal_reqsign::new_request_sign_error;

/// Core of [seafile](https://www.seafile.com) services support.
pub struct SeafileCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub root: String,
    pub endpoint: String,
    pub repo_name: String,
    pub(super) credential_provider: SeafileCredentialProvider,
    pub(super) auth_info: HttpTransportCache<Arc<OnceCell<AuthInfo>>>,
}

pub(super) enum SeafileCredentialProvider {
    Account(AccountTokenCredentialProvider),
    Custom(Arc<dyn ProvideCredentialDyn<Credential = Credential>>),
}

#[derive(Clone)]
pub(super) struct AuthInfo {
    repo_id: String,
    signer: Signer<Credential>,
}

impl Debug for SeafileCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeafileCore")
            .field("root", &self.root)
            .field("endpoint", &self.endpoint)
            .field("repo_name", &self.repo_name)
            .finish_non_exhaustive()
    }
}

impl SeafileCore {
    async fn get_auth_info(&self, ctx: &OperationContext) -> Result<AuthInfo> {
        let auth_cell = self
            .auth_info
            .get_or_init(ctx.http_transport(), |_| Arc::new(OnceCell::new()));
        let auth_info = auth_cell
            .get_or_try_init(async || {
                // A failed or cancelled lookup must discard the signer's cached token.
                let transport =
                    WeakHttpSendAdapter(WeakHttpTransporter::downgrade(ctx.http_transport()));
                let sign_ctx = opendal_reqsign::context();
                let signer = match &self.credential_provider {
                    SeafileCredentialProvider::Account(provider) => Signer::new(
                        sign_ctx.with_http_send(AccountTokenTransport(transport)),
                        provider.clone(),
                        RequestSigner,
                    ),
                    SeafileCredentialProvider::Custom(provider) => Signer::new(
                        sign_ctx.with_http_send(transport),
                        provider.clone(),
                        RequestSigner,
                    ),
                };

                let req = Request::get(format!("{}/api2/repos", self.endpoint))
                    .body(Buffer::new())
                    .map_err(new_request_build_error)?;
                let resp = send_api(ctx, &signer, req).await?;
                if resp.status() != StatusCode::OK {
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("ListRepositories")),
                        resp,
                    ));
                }

                let libraries: Vec<ListLibraryResponse> =
                    serde_json::from_reader(resp.into_body().reader())
                        .map_err(new_json_deserialize_error)?;
                let repo_id = libraries
                    .into_iter()
                    .find(|library| library.name == self.repo_name)
                    .map(|library| library.id)
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::NotFound,
                            format!("repo {} not found", self.repo_name),
                        )
                    })?;

                Ok(AuthInfo { repo_id, signer })
            })
            .await?;
        Ok(auth_info.clone())
    }
}

async fn send_api(
    ctx: &OperationContext,
    signer: &Signer<Credential>,
    req: Request<Buffer>,
) -> Result<Response<Buffer>> {
    let (mut parts, body) = req.into_parts();
    signer
        .sign(&mut parts, None)
        .await
        .map_err(map_sign_error)?;
    ctx.http_transport()
        .send(Request::from_parts(parts, body))
        .await
}

impl SeafileCore {
    /// get upload url
    async fn get_upload_url(&self, ctx: &OperationContext) -> Result<String> {
        let auth_info = self.get_auth_info(ctx).await?;

        let req = Request::get(format!(
            "{}/api2/repos/{}/upload-link/",
            self.endpoint, auth_info.repo_id
        ));

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("GetUploadLink"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = send_api(ctx, &auth_info.signer, req).await?;
        let status = resp.status();

        match status {
            StatusCode::OK => {
                let resp_body = resp.into_body();
                let upload_url = serde_json::from_reader(resp_body.reader())
                    .map_err(new_json_deserialize_error)?;
                Ok(upload_url)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetUploadLink")),
                resp,
            )),
        }
    }

    pub async fn upload_file(
        &self,
        ctx: &OperationContext,
        path: &str,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let upload_url = self.get_upload_url(ctx).await?;

        let req = Request::post(upload_url)
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadFile"));

        let (filename, relative_path) = if path.ends_with('/') {
            ("", build_absolute_path(&self.root, path))
        } else {
            let (filename, relative_path) = (get_basename(path), get_parent(path));
            (filename, build_absolute_path(&self.root, relative_path))
        };

        let disposition = format!("form-data; name=\"file\"; filename=\"{filename}\"");
        // Multipart filenames can contain UTF-8 bytes outside the ASCII header string grammar.
        let disposition = header::HeaderValue::from_bytes(disposition.as_bytes())
            .map_err(|err| new_request_build_error(err.into()))?;
        let file_part = FormDataPart::new("file")
            .header(header::CONTENT_DISPOSITION, disposition)
            .content(body);

        let multipart = Multipart::new()
            .part(FormDataPart::new("parent_dir").content("/"))
            .part(FormDataPart::new("relative_path").content(relative_path.clone()))
            .part(FormDataPart::new("replace").content("1"))
            .part(file_part);

        let req = multipart.apply(req)?;

        ctx.http_transport().send(req).await
    }

    pub async fn create_dir(&self, ctx: &OperationContext, path: &str) -> Result<()> {
        if path == "/" {
            return Ok(());
        }

        let path = build_rooted_absolute_path(&self.root, path);
        let path = percent_encode_path(path.trim_end_matches('/'));

        let auth_info = self.get_auth_info(ctx).await?;
        let body = Buffer::from(Bytes::from_static(b"operation=mkdir&create_parents=true"));

        let req = Request::post(format!(
            "{}/api2/repos/{}/dir/?p={}",
            self.endpoint, auth_info.repo_id, path
        ));

        let req = req
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .extension(Operation::CreateDir)
            .extension(ServiceOperation("Mkdir"))
            .body(body)
            .map_err(new_request_build_error)?;

        let resp = send_api(ctx, &auth_info.signer, req).await?;

        match resp.status() {
            StatusCode::OK | StatusCode::CREATED => Ok(()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("Mkdir")),
                resp,
            )),
        }
    }

    /// get download
    async fn get_download_url(&self, ctx: &OperationContext, path: &str) -> Result<String> {
        let path = build_absolute_path(&self.root, path);
        let path = percent_encode_path(&path);

        let auth_info = self.get_auth_info(ctx).await?;

        let req = Request::get(format!(
            "{}/api2/repos/{}/file/?p={}",
            self.endpoint, auth_info.repo_id, path
        ));

        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("GetDownloadLink"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = send_api(ctx, &auth_info.signer, req).await?;
        let status = resp.status();

        match status {
            StatusCode::OK => {
                let resp_body = resp.into_body();
                let download_url = serde_json::from_reader(resp_body.reader())
                    .map_err(new_json_deserialize_error)?;

                Ok(download_url)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetDownloadLink")),
                resp,
            )),
        }
    }

    /// download file
    pub async fn download_file(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
    ) -> Result<Response<HttpBody>> {
        let download_url = self.get_download_url(ctx, path).await?;

        let req = Request::get(download_url);

        let req = req
            .header(header::RANGE, range.to_header())
            .extension(Operation::Read)
            .extension(ServiceOperation("DownloadFile"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        ctx.http_transport().fetch(req).await
    }

    /// file detail
    pub async fn file_detail(&self, ctx: &OperationContext, path: &str) -> Result<FileDetail> {
        let path = build_absolute_path(&self.root, path);
        let path = percent_encode_path(&path);

        let auth_info = self.get_auth_info(ctx).await?;

        let req = Request::get(format!(
            "{}/api2/repos/{}/file/detail/?p={}",
            self.endpoint, auth_info.repo_id, path
        ));

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetFileDetail"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = send_api(ctx, &auth_info.signer, req).await?;
        let status = resp.status();

        match status {
            StatusCode::OK => {
                let resp_body = resp.into_body();
                let file_detail: FileDetail = serde_json::from_reader(resp_body.reader())
                    .map_err(new_json_deserialize_error)?;
                Ok(file_detail)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetFileDetail")),
                resp,
            )),
        }
    }

    /// dir detail
    pub async fn dir_detail(&self, ctx: &OperationContext, path: &str) -> Result<DirDetail> {
        let path = build_absolute_path(&self.root, path);
        let path = percent_encode_path(&path);

        let auth_info = self.get_auth_info(ctx).await?;

        let req = Request::get(format!(
            "{}/api/v2.1/repos/{}/dir/detail/?path={}",
            self.endpoint, auth_info.repo_id, path
        ));

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetDirDetail"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = send_api(ctx, &auth_info.signer, req).await?;
        let status = resp.status();

        match status {
            StatusCode::OK => {
                let resp_body = resp.into_body();
                let dir_detail: DirDetail = serde_json::from_reader(resp_body.reader())
                    .map_err(new_json_deserialize_error)?;
                Ok(dir_detail)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetDirDetail")),
                resp,
            )),
        }
    }

    /// delete file or dir
    pub async fn delete(&self, ctx: &OperationContext, path: &str) -> Result<()> {
        let path = build_absolute_path(&self.root, path);
        let encoded_path = percent_encode_path(&path);

        let auth_info = self.get_auth_info(ctx).await?;

        let url = if path.ends_with('/') {
            format!(
                "{}/api2/repos/{}/dir/?p={}",
                self.endpoint, auth_info.repo_id, encoded_path
            )
        } else {
            format!(
                "{}/api2/repos/{}/file/?p={}",
                self.endpoint, auth_info.repo_id, encoded_path
            )
        };

        let req = Request::delete(url);

        let req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("Delete"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = send_api(ctx, &auth_info.signer, req).await?;

        parse_delete_response(&path, resp)
    }

    pub async fn list(&self, ctx: &OperationContext, path: &str) -> Result<ListResponse> {
        let rooted_abs_path = build_rooted_absolute_path(&self.root, path);

        let auth_info = self.get_auth_info(ctx).await?;

        let url = format!(
            "{}/api2/repos/{}/dir/?p={}",
            self.endpoint,
            auth_info.repo_id,
            percent_encode_path(&rooted_abs_path)
        );

        let req = Request::get(url);

        let req = req
            .extension(Operation::List)
            .extension(ServiceOperation("ListDir"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = send_api(ctx, &auth_info.signer, req).await?;

        match resp.status() {
            StatusCode::OK => {
                let resp_body = resp.into_body();
                let infos: Vec<Info> = serde_json::from_reader(resp_body.reader())
                    .map_err(new_json_deserialize_error)?;
                Ok(ListResponse {
                    infos: Some(infos),
                    rooted_abs_path,
                })
            }
            // return nothing when not exist
            StatusCode::NOT_FOUND => Ok(ListResponse {
                infos: None,
                rooted_abs_path,
            }),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("ListDir")),
                resp,
            )),
        }
    }
}

#[derive(Deserialize)]
pub struct FileDetail {
    pub last_modified: String,
    pub size: u64,
}

#[derive(Debug, Deserialize)]
pub struct DirDetail {
    mtime: String,
}

pub fn parse_dir_detail(dir_detail: DirDetail) -> Result<Metadata> {
    let mut md = MetadataBuilder::dir();

    md.last_modified(parse_timestamp(&dir_detail.mtime)?);

    Ok(md.build())
}

pub fn parse_file_detail(file_detail: FileDetail) -> Result<Metadata> {
    let mut md = MetadataBuilder::file(file_detail.size);
    md.last_modified(parse_timestamp(&file_detail.last_modified)?);

    Ok(md.build())
}

#[derive(Deserialize)]
pub struct ListLibraryResponse {
    pub name: String,
    pub id: String,
}

#[derive(Debug, Deserialize)]
pub struct Info {
    #[serde(rename = "type")]
    pub type_field: String,
    pub mtime: i64,
    pub size: Option<u64>,
    pub name: String,
}

pub struct ListResponse {
    pub infos: Option<Vec<Info>>,
    pub rooted_abs_path: String,
}

/// the error response of seafile
#[derive(Default, Debug, Deserialize)]
struct SeafileError {
    error_msg: String,
}

/// Context needed to classify an error from this service.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ErrorContext {
    AuthToken,
    Operation(ServiceOperation),
}

impl ErrorContext {
    pub(crate) const fn new(service_operation: ServiceOperation) -> Self {
        Self::Operation(service_operation)
    }
}

// Reqsign's provider does not expose non-200 responses to the caller. Parse
// them here so the signer's error retains OpenDAL's account exchange diagnostics.
#[derive(Debug)]
struct AccountTokenTransport(WeakHttpSendAdapter);

impl HttpSend for AccountTokenTransport {
    async fn http_send(&self, req: Request<Bytes>) -> reqsign_core::Result<Response<Bytes>> {
        let resp = self.0.http_send(req).await?;
        let status = resp.status();
        if status == StatusCode::OK {
            return Ok(resp);
        }

        let error = parse_error(ErrorContext::AuthToken, resp.map(Buffer::from));
        Err(
            reqsign_core::Error::unexpected(format!("Seafile AuthToken returned HTTP {status}"))
                .set_retryable(error.is_temporary())
                .with_source(error),
        )
    }
}

fn map_sign_error(err: reqsign_core::Error) -> Error {
    let source = std::error::Error::source(&err).and_then(|source| source.downcast_ref::<Error>());
    let (kind, message) = if let Some(source) = source {
        (source.kind(), source.message())
    } else if err.kind() == reqsign_core::ErrorKind::PermissionDenied {
        (ErrorKind::PermissionDenied, "signing Seafile API request")
    } else {
        return new_request_sign_error(err.into());
    };
    Error::new(kind, message)
        .with_temporary(err.is_retryable())
        .with_persistent(source.is_some_and(Error::is_persistent))
        .set_source(err)
}

fn parse_delete_response(path: &str, resp: Response<Buffer>) -> Result<()> {
    if resp.status() == StatusCode::OK {
        return Ok(());
    }

    // Seafile also returns 404 for a missing library. Only the requested folder may be absent.
    if resp.status() == StatusCode::NOT_FOUND
        && path.ends_with('/')
        && let Ok(error) = serde_json::from_slice::<SeafileError>(&resp.body().to_bytes())
        && error.error_msg == format!("Folder {path} not found.")
    {
        return Ok(());
    }

    Err(parse_error(
        ErrorContext::new(ServiceOperation("Delete")),
        resp,
    ))
}

/// Parse an error response using its service request context.
pub(crate) fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let body = body.to_bytes();
    let (kind, retryable) = match parts.status.as_u16() {
        403 => (ErrorKind::PermissionDenied, false),
        404 => (ErrorKind::NotFound, false),
        416 => (ErrorKind::RangeNotSatisfied, false),
        // Seafile documents retries for transient backend failures, including its own 520.
        500 | 502 | 503 | 504 | 520 => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let error = match ctx {
        ErrorContext::AuthToken => {
            Error::new(kind, account_token_error_message(&parts.headers, &body))
                .with_context("service_operation", "AuthToken")
                .with_context("status", parts.status)
        }
        ErrorContext::Operation(operation) => {
            let message = serde_json::from_slice::<SeafileError>(&body)
                .map(|seafile_error| format!("{seafile_error:?}"))
                .unwrap_or_else(|_| String::from_utf8_lossy(&body).into_owned());
            let error = Error::new(kind, message).with_context("service_operation", operation.0);
            with_error_response_context(error, parts)
        }
    };
    error.with_temporary(retryable)
}

fn account_token_error_message(headers: &http::HeaderMap, body: &[u8]) -> &'static str {
    if headers.contains_key("x-seafile-otp") {
        return "Seafile requires two-factor authentication for account login";
    }

    #[derive(Deserialize)]
    struct AccountTokenError {
        error_msg: Option<String>,
        #[serde(default)]
        non_field_errors: Vec<String>,
    }

    // A login failure can echo credentials in its body or carry session headers.
    // Use only fixed Seafile diagnostics for this endpoint.
    let fallback = "Seafile account token exchange failed";
    let Ok(error) = serde_json::from_slice::<AccountTokenError>(body) else {
        return fallback;
    };
    [
        "Unable to login with provided credentials.",
        "User account is disabled.",
    ]
    .into_iter()
    .find(|message| {
        error.error_msg.as_deref() == Some(*message)
            || error
                .non_field_errors
                .iter()
                .any(|detail| detail == *message)
    })
    .unwrap_or(fallback)
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::Future;
    use std::task::Context;
    use std::task::Waker;

    use asyncband::mutex::Mutex;
    use asyncband::semaphore::Semaphore;
    use http::StatusCode;

    use super::*;

    #[test]
    fn delete_only_accepts_a_missing_target_directory() {
        let missing = |body| {
            Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Buffer::from(body))
                .unwrap()
        };
        let folder = r#"{"error_msg":"Folder root/a b/ not found."}"#;
        parse_delete_response("root/a b/", missing(folder)).unwrap();

        for (path, body) in [
            ("root/other/", folder),
            ("root/a b/", r#"{"error_msg":"Library repo-id not found."}"#),
            ("root/a b", r#"{"error_msg":"Folder root/a b not found."}"#),
        ] {
            let err = parse_delete_response(path, missing(body)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotFound);
        }
    }

    #[test]
    fn test_parse_error_range_not_satisfiable() {
        let resp = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .body(Buffer::from(""))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("DownloadFile")), resp);
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
    }

    type AuthResponse = (&'static str, Option<&'static str>, &'static str);

    #[derive(Clone)]
    struct AuthTransport {
        responses: Arc<Mutex<VecDeque<AuthResponse>>>,
        repositories: Arc<Semaphore>,
        status: StatusCode,
        headers: http::HeaderMap,
    }

    impl AuthTransport {
        fn new(responses: &[AuthResponse]) -> Self {
            Self {
                responses: Arc::new(Mutex::new(responses.iter().copied().collect())),
                repositories: Arc::new(Semaphore::new(0)),
                status: StatusCode::OK,
                headers: http::HeaderMap::new(),
            }
        }

        fn context(&self) -> OperationContext {
            OperationContext::new().with_http_transport(HttpTransporter::new(self.clone()))
        }
    }

    impl HttpTransport for AuthTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let (path, authorization, body) = self.responses.lock().await.pop_front().unwrap();
            assert_eq!(req.uri().path(), path);
            let header = req.headers().get(header::AUTHORIZATION);
            assert_eq!(header.map(|value| value.to_str().unwrap()), authorization);
            if path == "/api2/repos" {
                drop(self.repositories.acquire(1).await);
            }
            let mut response = Response::builder()
                .status(self.status)
                .body(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(Bytes::from_static(body.as_bytes())))]),
                    Some(body.len() as u64),
                ))
                .unwrap();
            response.headers_mut().clone_from(&self.headers);
            Ok(response)
        }
    }

    fn auth_core() -> SeafileCore {
        let endpoint = "http://example.com";
        SeafileCore {
            info: ServiceInfo::new("seafile", "/", ""),
            capability: Capability::default(),
            root: "/".to_string(),
            endpoint: endpoint.to_string(),
            repo_name: "test".to_string(),
            credential_provider: SeafileCredentialProvider::Account(
                AccountTokenCredentialProvider::new(endpoint, "user", "example-secret"),
            ),
            auth_info: HttpTransportCache::new(),
        }
    }

    #[tokio::test]
    async fn custom_provider_error_reaches_the_caller() {
        #[derive(Debug)]
        struct FailingProvider;

        impl reqsign_core::ProvideCredential for FailingProvider {
            type Credential = Credential;

            async fn provide_credential(
                &self,
                _ctx: &reqsign_core::Context,
            ) -> reqsign_core::Result<Option<Self::Credential>> {
                Err(reqsign_core::Error::unexpected("custom provider failed").set_retryable(true))
            }
        }

        let op = opendal_core::Operator::new(
            crate::Seafile::default()
                .endpoint("https://seafile.example.com")
                .repo_name("test")
                .credential_provider(FailingProvider),
        )
        .unwrap()
        .with_context(AuthTransport::new(&[]).context());
        let error = op.stat("file.txt").await.unwrap_err();
        assert!(error.is_temporary());
        assert!(error.to_string().contains("custom provider failed"));
    }

    #[tokio::test]
    async fn test_upload_filename_header() {
        let upload_link = (
            "/api2/repos/repo-id/upload-link/",
            Some("Token first"),
            r#""http://example.com/upload""#,
        );
        let transport = AuthTransport::new(&[
            ("/api2/auth-token/", None, r#"{"token":"first"}"#),
            (
                "/api2/repos",
                Some("Token first"),
                r#"[{"name":"test","id":"repo-id"}]"#,
            ),
            upload_link,
            upload_link,
            ("/upload", None, ""),
        ]);
        transport.repositories.release(1);
        let core = auth_core();
        let ctx = transport.context();
        let err = core
            .upload_file(&ctx, "private\nname", Buffer::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert!(!format!("{err:?}").contains("private"));
        let source = std::error::Error::source(&err)
            .unwrap()
            .downcast_ref::<http::Error>()
            .unwrap();
        assert!(source.is::<header::InvalidHeaderValue>());

        core.upload_file(&ctx, "中文.txt", Buffer::new())
            .await
            .unwrap();
        assert!(transport.responses.lock().await.is_empty());
    }

    #[tokio::test]
    async fn test_auth_info_retries_after_missing_repository() {
        let transport = AuthTransport::new(&[
            ("/api2/auth-token/", None, r#"{"token":"first"}"#),
            ("/api2/repos", Some("Token first"), "[]"),
            ("/api2/auth-token/", None, r#"{"token":"second"}"#),
            (
                "/api2/repos",
                Some("Token second"),
                r#"[{"name":"test","id":"repo-id"}]"#,
            ),
        ]);
        transport.repositories.release(1);
        let core = auth_core();
        let ctx = transport.context();

        let err = core.get_auth_info(&ctx).await.err().unwrap();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        let auth = core.get_auth_info(&ctx).await.unwrap();
        assert_eq!(auth.repo_id, "repo-id");
        assert!(transport.responses.lock().await.is_empty());
    }

    #[tokio::test]
    async fn test_auth_info_retries_after_initialization_is_cancelled() {
        let transport = AuthTransport::new(&[
            ("/api2/auth-token/", None, r#"{"token":"first"}"#),
            (
                "/api2/repos",
                Some("Token first"),
                r#"[{"name":"test","id":"repo-id"}]"#,
            ),
            ("/api2/auth-token/", None, r#"{"token":"second"}"#),
            (
                "/api2/repos",
                Some("Token second"),
                r#"[{"name":"test","id":"repo-id"}]"#,
            ),
        ]);
        let core = auth_core();
        let ctx = transport.context();
        let mut first = Box::pin(core.get_auth_info(&ctx));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        drop(first);

        transport.repositories.release(1);
        let auth = core.get_auth_info(&ctx).await.unwrap();
        assert_eq!(auth.repo_id, "repo-id");
        assert!(transport.responses.lock().await.is_empty());
    }

    #[tokio::test]
    async fn test_auth_info_shares_complete_initialization() {
        let transport = AuthTransport::new(&[
            ("/api2/auth-token/", None, r#"{"token":"shared"}"#),
            (
                "/api2/repos",
                Some("Token shared"),
                r#"[{"name":"test","id":"repo-id"}]"#,
            ),
            ("/api2/repos/repo-id/dir/", Some("Token shared"), "[]"),
        ]);
        let core = auth_core();
        let ctx = transport.context();
        let cloned_ctx = ctx.clone();
        let mut first = Box::pin(core.get_auth_info(&ctx));
        let mut second = Box::pin(core.get_auth_info(&cloned_ctx));
        let mut cancelled = Box::pin(core.get_auth_info(&ctx));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut cx).is_pending());
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert!(cancelled.as_mut().poll(&mut cx).is_pending());
        drop(cancelled);

        transport.repositories.release(1);
        let (first, second) = tokio::join!(first, second);
        for auth in [first, second, core.get_auth_info(&ctx).await] {
            assert_eq!(auth.unwrap().repo_id, "repo-id");
        }
        core.list(&cloned_ctx, "/").await.unwrap();
        assert!(transport.responses.lock().await.is_empty());
    }

    #[tokio::test]
    async fn test_auth_info_isolated_by_transport() {
        let first = AuthTransport::new(&[
            ("/api2/auth-token/", None, r#"{"token":"first"}"#),
            (
                "/api2/repos",
                Some("Token first"),
                r#"[{"name":"test","id":"first-repo"}]"#,
            ),
            ("/api2/repos/first-repo/dir/", Some("Token first"), "[]"),
            ("/api2/repos/first-repo/dir/", Some("Token first"), "[]"),
        ]);
        let second = AuthTransport::new(&[
            ("/api2/auth-token/", None, r#"{"token":"second"}"#),
            (
                "/api2/repos",
                Some("Token second"),
                r#"[{"name":"test","id":"second-repo"}]"#,
            ),
            ("/api2/repos/second-repo/dir/", Some("Token second"), "[]"),
        ]);
        first.repositories.release(1);
        second.repositories.release(1);
        let core = auth_core();
        let first_ctx = first.context();
        let second_ctx = second.context();

        core.list(&first_ctx, "/").await.unwrap();
        core.list(&second_ctx, "/").await.unwrap();
        core.list(&first_ctx, "/").await.unwrap();
        assert!(first.responses.lock().await.is_empty());
        assert!(second.responses.lock().await.is_empty());
    }

    #[tokio::test]
    async fn test_account_exchange_errors() {
        let core = auth_core();
        for (status, kind, retryable, body, otp_required, expected) in [
            (
                StatusCode::BAD_REQUEST,
                ErrorKind::Unexpected,
                false,
                r#"{"non_field_errors":["Unable to login with provided credentials."],"token":"body-canary"}"#,
                false,
                "Unable to login with provided credentials.",
            ),
            (
                StatusCode::BAD_REQUEST,
                ErrorKind::Unexpected,
                false,
                "",
                true,
                "Seafile requires two-factor authentication for account login",
            ),
            (
                StatusCode::FORBIDDEN,
                ErrorKind::PermissionDenied,
                false,
                r#"{"error_msg":"User account is disabled."}"#,
                false,
                "User account is disabled.",
            ),
            (
                StatusCode::NOT_FOUND,
                ErrorKind::NotFound,
                false,
                "<html>body-canary</html>",
                false,
                "Seafile account token exchange failed",
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorKind::Unexpected,
                true,
                r#"{"error_msg":"body-canary"}"#,
                false,
                "Seafile account token exchange failed",
            ),
            (
                StatusCode::from_u16(520).unwrap(),
                ErrorKind::Unexpected,
                true,
                "",
                false,
                "Seafile account token exchange failed",
            ),
        ] {
            let mut transport = AuthTransport::new(&[("/api2/auth-token/", None, body)]);
            transport.status = status;
            let value = header::HeaderValue::from_static("header-canary");
            transport.headers.insert("x-seafile-s2fa", value.clone());
            if otp_required {
                transport.headers.insert("x-seafile-otp", value);
            }
            let err = core
                .get_auth_info(&transport.context())
                .await
                .err()
                .unwrap();
            assert_eq!(err.kind(), kind);
            assert_eq!(err.is_temporary(), retryable);
            assert_eq!(err.message(), expected);
            let display = err.to_string();
            assert!(display.contains(expected));
            assert!(display.contains(status.as_str()));
            assert!(display.contains("AuthToken"));
            for diagnostic in [display, format!("{err:?}"), format!("{err:#?}")] {
                assert!(!diagnostic.contains("body-canary"));
                assert!(!diagnostic.contains("header-canary"));
            }
            assert!(transport.responses.lock().await.is_empty());
        }
    }

    #[tokio::test]
    async fn test_login_preserves_transport_error() {
        struct FailedLoginTransport {
            temporary: bool,
        }

        impl HttpTransport for FailedLoginTransport {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                assert_eq!(req.uri().path(), "/api2/auth-token/");
                Err(
                    Error::new(ErrorKind::RateLimited, "fixture transport is throttled")
                        .with_temporary(self.temporary)
                        .with_persistent(!self.temporary)
                        .set_source(std::io::Error::other("fixture transport cause")),
                )
            }
        }

        let core = auth_core();
        for temporary in [true, false] {
            let transport = HttpTransporter::new(FailedLoginTransport { temporary });
            let ctx = OperationContext::new().with_http_transport(transport);
            let err = core.get_auth_info(&ctx).await.err().unwrap();
            assert_eq!(err.kind(), ErrorKind::RateLimited);
            assert_eq!(err.message(), "fixture transport is throttled");
            assert_eq!(err.is_temporary(), temporary);
            assert_eq!(err.is_persistent(), !temporary);
            assert!(format!("{err:?}").contains("fixture transport cause"));
        }
    }

    #[tokio::test]
    async fn test_parse_error() {
        let err_res = vec![
            (
                r#"{"error_msg": "Permission denied"}"#,
                ErrorKind::PermissionDenied,
                StatusCode::FORBIDDEN,
            ),
            (
                r#"{"error_msg": "Folder /e982e75a-fead-487c-9f41-63094d9bf0de/a9d867b9-778d-4612-b674-47e674c14c28/ not found."}"#,
                ErrorKind::NotFound,
                StatusCode::NOT_FOUND,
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
}
