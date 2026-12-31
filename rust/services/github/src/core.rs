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

use std::borrow::Cow;
use std::fmt::Debug;

use base64::Engine;
use bytes::Buf;
use bytes::Bytes;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header;
use reqsign_core::{Context, SignRequest};
use reqsign_github::{Credential, RequestSigner};
use serde::Deserialize;
use serde::Serialize;

use opendal_core::raw::*;
use opendal_core::*;
use opendal_reqsign::new_request_sign_error;

/// Core of [github contents](https://docs.github.com/en/rest/repos/contents?apiVersion=2022-11-28#create-or-update-file-contents) services support.
#[derive(Clone)]
pub struct GithubCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    /// The root of this core.
    pub root: String,
    pub(super) credential: Credential,
    pub(super) sign_context: Context,
    /// Github repo owner.
    pub owner: String,
    /// Github repo name.
    pub repo: String,
}

impl Debug for GithubCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GithubCore")
            .field("root", &self.root)
            .field("owner", &self.owner)
            .field("repo", &self.repo)
            .finish_non_exhaustive()
    }
}

impl GithubCore {
    async fn sign(&self, req: Request<Buffer>) -> Result<Request<Buffer>> {
        let (mut parts, body) = req.into_parts();
        parts.headers.insert(
            header::USER_AGENT,
            build_header_value(&format!("opendal-{VERSION}"))?,
        );
        parts.headers.insert(
            "x-github-api-version",
            header::HeaderValue::from_static("2022-11-28"),
        );
        RequestSigner
            .sign_request(&self.sign_context, &mut parts, Some(&self.credential), None)
            .await
            .map_err(|err| new_request_sign_error(err.into()))?;
        Ok(Request::from_parts(parts, body))
    }

    async fn send(&self, ctx: &OperationContext, req: Request<Buffer>) -> Result<Response<Buffer>> {
        let req = self.sign(req).await?;
        ctx.http_transport().send(req).await
    }

    pub async fn get_file_sha(&self, ctx: &OperationContext, path: &str) -> Result<Option<String>> {
        if self.credential.is_anonymous() {
            return Err(Error::new(
                ErrorKind::PermissionDenied,
                "Github access_token is not set",
            ));
        }

        let resp = self.stat(ctx, path).await?;

        match resp.status() {
            StatusCode::OK => {
                let body = resp.into_body();
                let resp: Entry =
                    serde_json::from_reader(body.reader()).map_err(new_json_deserialize_error)?;

                Ok(Some(resp.sha))
            }
            StatusCode::NOT_FOUND => Ok(None),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetRepositoryContent")),
                resp,
            )),
        }
    }

    pub async fn stat(&self, ctx: &OperationContext, path: &str) -> Result<Response<Buffer>> {
        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://api.github.com/repos/{}/{}/contents/{}",
            self.owner,
            self.repo,
            percent_encode_path(&path)
        );

        let req = Request::get(url);

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetRepositoryContent"))
            .header("Accept", "application/vnd.github.object+json")
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn get(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://api.github.com/repos/{}/{}/contents/{}",
            self.owner,
            self.repo,
            percent_encode_path(&path)
        );

        let req = Request::get(url);

        let mut req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("GetRepositoryContent"))
            .header(header::ACCEPT, "application/vnd.github.raw+json")
            .header(header::RANGE, range.to_header());

        if let Some(etag) = args.if_none_match() {
            req = req.header(header::IF_NONE_MATCH, format_if_none_match(etag).as_bytes());
        }

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;
        let req = self.sign(req).await?;

        ctx.http_transport().fetch(req).await
    }

    pub async fn upload(
        &self,
        ctx: &OperationContext,
        path: &str,
        bs: Buffer,
    ) -> Result<Response<Buffer>> {
        let sha = self.get_file_sha(ctx, path).await?;

        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://api.github.com/repos/{}/{}/contents/{}",
            self.owner,
            self.repo,
            percent_encode_path(&path)
        );

        let req = Request::put(url);

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("CreateOrUpdateFileContents"));

        let mut req_body = CreateOrUpdateContentsRequest {
            message: format!("Write {} at {} via opendal", path, Timestamp::now()),
            content: base64::engine::general_purpose::STANDARD.encode(bs.to_bytes()),
            sha: None,
        };

        if let Some(sha) = sha {
            req_body.sha = Some(sha);
        }

        let req_body = serde_json::to_vec(&req_body).map_err(new_json_serialize_error)?;

        let req = req
            .header("Accept", "application/vnd.github+json")
            .body(Buffer::from(req_body))
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn delete(&self, ctx: &OperationContext, path: &str, args: &OpDelete) -> Result<()> {
        // If path is a directory, we should delete path/.gitkeep
        let formatted_path = format!("{path}.gitkeep");
        let p = if path.ends_with('/') {
            formatted_path.as_str()
        } else {
            path
        };

        let sha = match args.if_match() {
            Some(sha) => sha.to_string(),
            None => match self.get_file_sha(ctx, p).await? {
                Some(sha) => sha,
                None => return Ok(()),
            },
        };

        let path = build_absolute_path(&self.root, p);

        let url = format!(
            "https://api.github.com/repos/{}/{}/contents/{}",
            self.owner,
            self.repo,
            percent_encode_path(&path)
        );

        let req = Request::delete(url);

        let req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteFile"));

        let req_body = DeleteContentsRequest {
            message: format!("Delete {} at {} via opendal", path, Timestamp::now()),
            sha,
        };

        let req_body = serde_json::to_vec(&req_body).map_err(new_json_serialize_error)?;

        let req = req
            .header("Accept", "application/vnd.github.object+json")
            .body(Buffer::from(Bytes::from(req_body)))
            .map_err(new_request_build_error)?;

        let resp = self.send(ctx, req).await?;

        match resp.status() {
            StatusCode::OK => Ok(()),
            StatusCode::NOT_FOUND if args.if_match().is_some() => Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "delete precondition requires a live target",
            )),
            StatusCode::NOT_FOUND => Ok(()),
            StatusCode::CONFLICT if args.if_match().is_some() => Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "delete sha does not match the current blob",
            )),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("DeleteFile")),
                resp,
            )),
        }
    }

    pub async fn list(&self, ctx: &OperationContext, path: &str) -> Result<Option<ListResponse>> {
        let path = build_absolute_path(&self.root, path);

        let url = format!(
            "https://api.github.com/repos/{}/{}/contents/{}",
            self.owner,
            self.repo,
            percent_encode_path(&path)
        );

        let req = Request::get(url);

        let req = req
            .extension(Operation::List)
            .extension(ServiceOperation("GetRepositoryContent"))
            .header("Accept", "application/vnd.github.object+json")
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = self.send(ctx, req).await?;

        match resp.status() {
            StatusCode::OK => {
                let body = resp.into_body();
                let resp: ListResponse =
                    serde_json::from_reader(body.reader()).map_err(new_json_deserialize_error)?;

                Ok(Some(resp))
            }
            StatusCode::NOT_FOUND => Ok(None),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetRepositoryContent")),
                resp,
            )),
        }
    }

    /// We use git_url to call github's Tree based API.
    pub async fn list_with_recursive(
        &self,
        ctx: &OperationContext,
        git_url: &str,
    ) -> Result<Vec<Tree>> {
        let url = format!("{git_url}?recursive=true");

        let req = Request::get(url);

        let req = req
            .extension(Operation::List)
            .extension(ServiceOperation("GetTree"))
            .header("Accept", "application/vnd.github.object+json")
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = self.send(ctx, req).await?;

        match resp.status() {
            StatusCode::OK => {
                let body = resp.into_body();
                let resp: ListTreeResponse =
                    serde_json::from_reader(body.reader()).map_err(new_json_deserialize_error)?;

                Ok(resp.tree)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetTree")),
                resp,
            )),
        }
    }
}

fn format_if_none_match(value: &str) -> Cow<'_, str> {
    // Stat exposes the bare blob SHA. Raw downloads use a quoted ETag.
    if value.len() == 40 && value.as_bytes().iter().all(u8::is_ascii_hexdigit) {
        return Cow::Owned(format!("\"{value}\""));
    }

    // Anonymous downloads can ignore weak tags. Removing the prefix from a
    // single entity-tag preserves If-None-Match's weak comparison (RFC 9110).
    if let Some(quoted) = value.trim_matches([' ', '\t']).strip_prefix("W/")
        && let [b'"', opaque @ .., b'"'] = quoted.as_bytes()
        && opaque
            .iter()
            .all(|&byte| matches!(byte, b'!' | b'#'..=b'~' | 0x80..=0xff))
    {
        return Cow::Borrowed(quoted);
    }

    Cow::Borrowed(value)
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct CreateOrUpdateContentsRequest {
    pub message: String,
    pub content: String,
    pub sha: Option<String>,
}

#[derive(Default, Debug, Clone, Serialize)]
pub struct DeleteContentsRequest {
    pub message: String,
    pub sha: String,
}

#[derive(Default, Debug, Clone, Deserialize)]
pub struct ListTreeResponse {
    pub tree: Vec<Tree>,
}

#[derive(Default, Debug, Clone, Deserialize)]
pub struct Tree {
    pub path: String,
    #[serde(rename = "type")]
    pub type_field: String,
    pub size: Option<u64>,
    pub sha: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum ListResponse {
    #[serde(rename = "dir")]
    Directory {
        git_url: String,
        entries: Vec<Entry>,
    },
    #[serde(other)]
    Other,
}

#[derive(Default, Debug, Clone, Deserialize)]
pub struct Entry {
    pub path: String,
    pub sha: String,
    pub git_url: Option<String>,
    pub size: u64,
    #[serde(rename = "type")]
    pub type_field: String,
}

#[derive(Default, Debug, Clone, Deserialize)]
pub struct ContentResponse {
    pub content: Entry,
}

#[derive(Deserialize)]
struct GithubError {
    message: String,
    // Preserve optional diagnostics such as documentation_url, status and validation errors.
    #[serde(flatten)]
    details: serde_json::Map<String, serde_json::Value>,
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
        401 | 403 => (ErrorKind::PermissionDenied, false),
        404 => (ErrorKind::NotFound, false),
        416 => (ErrorKind::RangeNotSatisfied, false),
        // https://github.com/apache/opendal/issues/4146
        // https://developer.mozilla.org/en-US/docs/Web/HTTP/Status/423
        // We should retry it when we get 423 error.
        423 => (ErrorKind::RateLimited, true),
        499 => (ErrorKind::Unexpected, true),
        500 | 502 | 503 | 504 => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let message = match serde_json::from_slice::<GithubError>(&bs) {
        Ok(GithubError { message, details }) if details.is_empty() => message,
        Ok(GithubError { message, details }) => {
            format!("{message} {}", serde_json::Value::Object(details))
        }
        Err(_) => String::from_utf8_lossy(&bs).into_owned(),
    };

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
    fn test_parse_error_range_not_satisfiable() {
        let resp = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .body(Buffer::new())
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("Get")), resp);
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
    }

    #[test]
    fn test_parse_error() {
        let body = r#"{
            "message": "Not Found",
            "documentation_url": "https://docs.github.com/rest/repos/contents#get-repository-content",
            "status": "404"
        }"#;
        let resp = Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Buffer::from(body))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("Test")), resp);
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert!(err.is_permanent());
        assert!(err.message().starts_with("Not Found"));
        assert!(
            err.message()
                .contains("https://docs.github.com/rest/repos/contents#get-repository-content")
        );
        assert!(err.message().contains("404"));

        for (body, expected) in [
            (r#"{"message":"Unavailable"}"#, "Unavailable"),
            ("Bad gateway", "Bad gateway"),
        ] {
            let resp = Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Buffer::from(body))
                .unwrap();
            let err = parse_error(ErrorContext::new(ServiceOperation("Test")), resp);
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(err.is_temporary());
            assert_eq!(err.message(), expected);
        }
    }
}
