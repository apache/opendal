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
use std::collections::HashMap;
use std::fmt::Debug;

use http::Request;
use http::Response;
use http::header;
use opendal_core::raw::*;
use opendal_core::*;
use serde::Deserialize;

pub struct LakefsCore {
    pub info: ServiceInfo,
    pub capability: Capability,
    pub endpoint: String,
    pub repository: String,
    pub branch: String,
    pub root: String,
    pub username: String,
    pub password: String,
}

impl Debug for LakefsCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LakefsCore")
            .field("endpoint", &self.endpoint)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .field("root", &self.root)
            .field("repository", &self.repository)
            .field("branch", &self.branch)
            .finish_non_exhaustive()
    }
}

impl LakefsCore {
    pub async fn get_object_metadata(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();

        let url = format!(
            "{}/api/v1/repositories/{}/refs/{}/objects/stat?path={}",
            self.endpoint,
            self.repository,
            self.branch,
            percent_encode_path(&p)
        );

        let mut req = Request::get(&url);

        let auth_header_content = format_authorization_by_basic(&self.username, &self.password)?;
        req = req.header(header::AUTHORIZATION, auth_header_content);
        // Inject operation to the request.
        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("StatObject"));
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        ctx.http_transport().send(req).await
    }

    pub async fn get_object_content(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();

        let url = format!(
            "{}/api/v1/repositories/{}/refs/{}/objects?path={}",
            self.endpoint,
            self.repository,
            self.branch,
            percent_encode_path(&p)
        );

        let mut req = Request::get(&url);

        let auth_header_content = format_authorization_by_basic(&self.username, &self.password)?;
        req = req.header(header::AUTHORIZATION, auth_header_content);

        if let Some(etag) = args.if_none_match() {
            req = req.header(header::IF_NONE_MATCH, format_etag(etag).as_ref());
        }
        if !range.is_full() {
            req = req.header(header::RANGE, range.to_header());
        }
        // Inject operation to the request.
        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("GetObject"));
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        ctx.http_transport().fetch(req).await
    }

    pub async fn list_objects(
        &self,
        ctx: &OperationContext,
        path: &str,
        delimiter: &str,
        amount: &Option<usize>,
        after: Option<String>,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let mut url = format!(
            "{}/api/v1/repositories/{}/refs/{}/objects/ls?",
            self.endpoint, self.repository, self.branch
        );

        if !p.is_empty() {
            url.push_str(&format!("&prefix={}", percent_encode_path(&p)));
        }

        if !delimiter.is_empty() {
            url.push_str(&format!("&delimiter={delimiter}"));
        }

        if let Some(amount) = amount {
            url.push_str(&format!("&amount={amount}"));
        }

        if let Some(after) = after {
            url.push_str(&format!("&after={}", percent_encode_path(&after)));
        }

        let mut req = Request::get(&url);

        let auth_header_content = format_authorization_by_basic(&self.username, &self.password)?;
        req = req.header(header::AUTHORIZATION, auth_header_content);
        // Inject operation to the request.
        let req = req
            .extension(Operation::List)
            .extension(ServiceOperation("ListObjects"));
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        ctx.http_transport().send(req).await
    }

    pub async fn upload_object(
        &self,
        ctx: &OperationContext,
        path: &str,
        _args: &OpWrite,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();

        let url = format!(
            "{}/api/v1/repositories/{}/branches/{}/objects?path={}",
            self.endpoint,
            self.repository,
            self.branch,
            percent_encode_path(&p)
        );

        let mut req = Request::post(&url);

        let auth_header_content = format_authorization_by_basic(&self.username, &self.password)?;
        req = req.header(header::AUTHORIZATION, auth_header_content);
        // Inject operation to the request.
        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadObject"));
        let req = req.body(body).map_err(new_request_build_error)?;

        ctx.http_transport().send(req).await
    }

    pub async fn delete_object(
        &self,
        ctx: &OperationContext,
        path: &str,
        _args: &OpDelete,
    ) -> Result<Response<Buffer>> {
        // A directory prefix and the object without its trailing slash can coexist.
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "{}/api/v1/repositories/{}/branches/{}/objects?path={}",
            self.endpoint,
            self.repository,
            self.branch,
            percent_encode_path(&p)
        );

        let mut req = Request::delete(&url);

        let auth_header_content = format_authorization_by_basic(&self.username, &self.password)?;
        req = req.header(header::AUTHORIZATION, auth_header_content);
        // Inject operation to the request.
        let req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteObject"));
        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        ctx.http_transport().send(req).await
    }

    pub async fn copy_object(
        &self,
        ctx: &OperationContext,
        path: &str,
        dest: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path)
            .trim_end_matches('/')
            .to_string();
        let d = build_absolute_path(&self.root, dest)
            .trim_end_matches('/')
            .to_string();

        let url = format!(
            "{}/api/v1/repositories/{}/branches/{}/objects/copy?dest_path={}",
            self.endpoint,
            self.repository,
            self.branch,
            percent_encode_path(&d)
        );

        let mut req = Request::post(&url);

        let auth_header_content = format_authorization_by_basic(&self.username, &self.password)?;
        req = req.header(header::AUTHORIZATION, auth_header_content);
        req = req.header(header::CONTENT_TYPE, "application/json");
        let mut map = HashMap::new();
        map.insert("src_path", p);

        let req = req
            // Inject operation to the request.
            .extension(Operation::Copy)
            .extension(ServiceOperation("CopyObject"))
            .body(serde_json::to_vec(&map).unwrap().into())
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }

    /// Parse LakefsStatus into Metadata
    pub fn parse_lakefs_status_into_metadata(status: &LakefsStatus) -> Result<Metadata> {
        // Determine entry mode based on path_type
        // "common_prefix" indicates a directory in list operations
        let mode = if status.path_type == "common_prefix" {
            EntryMode::DIR
        } else {
            EntryMode::FILE
        };

        let mut meta = if mode == EntryMode::FILE {
            MetadataBuilder::file(status.size_bytes.ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "lakefs response does not contain file size",
                )
            })?)
        } else {
            MetadataBuilder::dir()
        };

        // Set checksum as etag
        if !status.checksum.is_empty() {
            meta.etag(&status.checksum);
        }

        // Set content type
        if let Some(ref content_type) = status.content_type {
            meta.content_type(content_type);
        }

        // Set last modified time
        if let Ok(timestamp) = Timestamp::from_second(status.mtime) {
            meta.last_modified(timestamp);
        }

        Ok(meta.build())
    }
}

// lakeFS returns bare checksums in object metadata and quoted ETags in GET headers.
pub(super) fn format_etag(etag: &str) -> Cow<'_, str> {
    if etag.starts_with('"') && etag.ends_with('"') {
        Cow::Borrowed(etag)
    } else {
        Cow::Owned(format!("\"{etag}\""))
    }
}

#[derive(Deserialize, Eq, PartialEq, Debug)]
pub(super) struct LakefsStatus {
    pub path: String,
    pub path_type: String,
    pub physical_address: String,
    pub checksum: String,
    pub size_bytes: Option<u64>,
    pub mtime: i64,
    pub content_type: Option<String>,
}

#[derive(Deserialize, Eq, PartialEq, Debug)]
pub(super) struct LakefsListResponse {
    pub pagination: Pagination,
    pub results: Vec<LakefsStatus>,
}

#[derive(Deserialize, Eq, PartialEq, Debug)]
pub(super) struct Pagination {
    pub has_more: bool,
    pub max_per_page: u64,
    pub next_offset: String,
    pub results: u64,
}

use http::StatusCode;

/// LakefsError is the error returned by Lakefs File System.
#[derive(Default, Deserialize)]
struct LakefsError {
    error: String,
}

impl Debug for LakefsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LakefsError")
            .field("message", &self.error.replace('\n', " "))
            .finish()
    }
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

    let (kind, retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::PRECONDITION_FAILED => (ErrorKind::ConditionNotMatch, false),
        StatusCode::RANGE_NOT_SATISFIABLE => (ErrorKind::RangeNotSatisfied, false),
        StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let message = match serde_json::from_slice::<LakefsError>(&bs) {
        Ok(hf_error) => format!("{:?}", hf_error.error),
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
    use super::*;

    use std::sync::{Arc, Mutex};

    #[derive(Default, Clone)]
    struct Capture(Arc<Mutex<Vec<Request<Buffer>>>>);

    impl HttpTransport for Capture {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.0.lock().unwrap().push(req);
            Err(Error::new(ErrorKind::Unexpected, "request captured"))
        }
    }

    fn capturing_operator() -> Result<(Operator, Capture)> {
        let capture = Capture::default();
        let op = Operator::new(
            crate::Lakefs::default()
                .endpoint("https://lakefs.example/")
                .repository("repo")
                .branch("main")
                .username("user")
                .password("secret")
                .root("sub"),
        )?
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(capture.clone())),
        );

        Ok((op, capture))
    }

    #[test]
    fn info_reports_normalized_root_and_repository() -> Result<()> {
        let (op, _) = capturing_operator()?;
        assert_eq!(op.info().root(), "/sub/");
        assert_eq!(op.info().name(), "repo");
        Ok(())
    }

    #[tokio::test]
    async fn requests_identify_storage_operations() -> Result<()> {
        let (op, capture) = capturing_operator()?;
        op.stat("a").await.unwrap_err();
        op.list("/").await.unwrap_err();
        // Skip the source stat so the capture reaches CopyObject.
        op.copy_with("a", "b")
            .source_content_length_hint(1)
            .await
            .unwrap_err();

        let requests = capture.0.lock().unwrap();
        assert_eq!(
            requests[0].uri().to_string(),
            "https://lakefs.example/api/v1/repositories/repo/refs/main/objects/stat?path=sub/a"
        );
        let operations: Vec<_> = requests
            .iter()
            .map(|req| {
                let ext = req.extensions();
                (
                    ext.get::<ServiceOperation>().unwrap().0,
                    *ext.get::<Operation>().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            operations,
            [
                ("StatObject", Operation::Stat),
                ("ListObjects", Operation::List),
                ("CopyObject", Operation::Copy)
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn delete_preserves_directory_keys() -> Result<()> {
        let (op, capture) = capturing_operator()?;
        op.delete("a/").await.unwrap_err();
        op.delete("/").await.unwrap_err();
        let requests = capture.0.lock().unwrap();
        let queries: Vec<_> = requests
            .iter()
            .map(|req| {
                assert_eq!(req.method(), http::Method::DELETE);
                req.uri().query().unwrap()
            })
            .collect();
        assert_eq!(queries, ["path=sub/a/", "path=sub/"]);
        Ok(())
    }

    #[test]
    fn parse_error_extracts_unauthorized_message() {
        let resp = Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .body(Buffer::from(r#"{"error":"Invalid username or password."}"#))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("StatObject")), resp);

        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(!err.is_temporary());
        assert_eq!(
            err.message().trim_matches('"'),
            "Invalid username or password."
        );
    }
}
