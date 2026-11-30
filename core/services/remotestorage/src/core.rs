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

use http::Request;
use http::Response;
use http::StatusCode;
use http::header;
use percent_encoding::AsciiSet;
use percent_encoding::NON_ALPHANUMERIC;
use percent_encoding::utf8_percent_encode;
use serde::Deserialize;

use opendal_core::raw::*;
use opendal_core::*;

/// Characters left unencoded in request paths: the RFC 3986 unreserved
/// characters except `~`, plus `/`.
///
/// A percent-encoded `~` is equivalent to a raw one (RFC 3986 section 2.3),
/// so encoding it is always safe.
const PATH_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'/');

pub struct RemoteStorageCore {
    pub info: ServiceInfo,
    pub capability: Capability,

    /// Storage root URL without a trailing `/`.
    pub endpoint: String,
    pub root: String,
    pub authorization: Option<String>,
    /// Sent as the `Origin` header for servers that bind tokens to the
    /// origin of the application they were granted to.
    pub origin: Option<String>,
}

impl Debug for RemoteStorageCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteStorageCore")
            .field("endpoint", &self.endpoint)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl RemoteStorageCore {
    fn url(&self, path: &str) -> String {
        let p = build_rooted_absolute_path(&self.root, path);
        format!(
            "{}{}",
            self.endpoint,
            utf8_percent_encode(&p, PATH_ENCODE_SET)
        )
    }

    fn with_credentials(&self, mut req: http::request::Builder) -> http::request::Builder {
        if let Some(auth) = &self.authorization {
            req = req.header(header::AUTHORIZATION, auth);
        }
        if let Some(origin) = &self.origin {
            req = req.header(header::ORIGIN, origin);
        }
        req
    }

    pub async fn get(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let mut req = self.with_credentials(Request::get(self.url(path)));

        if let Some(if_none_match) = args.if_none_match() {
            req = req.header(header::IF_NONE_MATCH, if_none_match);
        }

        if !range.is_full() {
            let range_header = range.to_header();
            if range_header.is_empty() {
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range has no valid HTTP Range header representation",
                )
                .with_context("offset", range.offset()));
            }
            req = req.header(header::RANGE, range_header);
        }

        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("Get"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        ctx.http_transport().fetch(req).await
    }

    pub async fn head(&self, ctx: &OperationContext, path: &str) -> Result<Response<Buffer>> {
        let req = self
            .with_credentials(Request::head(self.url(path)))
            .extension(Operation::Stat)
            .extension(ServiceOperation("Head"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }

    pub async fn put(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let content_type = args.content_type().unwrap_or("application/octet-stream");
        let mut req = self
            .with_credentials(Request::put(self.url(path)))
            .header(header::CONTENT_TYPE, content_type)
            .header(header::CONTENT_LENGTH, body.len());
        if let Some(if_match) = args.if_match() {
            req = req.header(header::IF_MATCH, if_match);
        }
        if args.if_not_exists() {
            req = req.header(header::IF_NONE_MATCH, "*");
        }
        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("Put"))
            .body(body)
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }

    pub async fn delete(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpDelete,
    ) -> Result<Response<Buffer>> {
        let mut req = self.with_credentials(Request::delete(self.url(path)));
        if let Some(if_match) = args.if_match() {
            req = req.header(header::IF_MATCH, if_match);
        }
        let req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("Delete"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }

    /// Fetch the folder description of a folder path ending in `/`.
    ///
    /// Servers answer an empty or missing folder with an empty listing, so
    /// the caller cannot tell the two apart. The specification treats them
    /// as the same thing.
    pub async fn list_folder(
        &self,
        ctx: &OperationContext,
        operation: Operation,
        path: &str,
    ) -> Result<FolderDescription> {
        debug_assert!(path.ends_with('/'), "folder path must end with /");

        let req = self
            .with_credentials(Request::get(self.url(path)))
            .extension(operation)
            .extension(ServiceOperation("GetFolder"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let resp = ctx.http_transport().send(req).await?;

        match resp.status() {
            StatusCode::OK => serde_json::from_slice(&resp.into_body().to_bytes())
                .map_err(new_json_deserialize_error),
            // Some servers answer a missing folder with 404 instead of an
            // empty listing.
            StatusCode::NOT_FOUND => Ok(FolderDescription::default()),
            _ => Err(parse_error(ServiceOperation("GetFolder"), resp)),
        }
    }
}

/// Folder description returned by a GET on a folder (draft -02 and later).
///
/// Keys of `items` are item names, not URI encoded. Folder names end in `/`.
#[derive(Debug, Default, Deserialize)]
pub struct FolderDescription {
    #[serde(default)]
    pub items: HashMap<String, FolderItem>,
}

#[derive(Debug, Deserialize)]
pub struct FolderItem {
    #[serde(rename = "ETag")]
    pub etag: Option<String>,
    #[serde(rename = "Content-Type")]
    pub content_type: Option<String>,
    #[serde(rename = "Content-Length")]
    pub content_length: Option<u64>,
    /// Present from draft -11 on.
    #[serde(rename = "Last-Modified")]
    pub last_modified: Option<String>,
}

pub fn parse_error(service_operation: ServiceOperation, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let (kind, retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        // 401 means the token is missing, invalid or expired; retrying
        // cannot help and the user must authorize again.
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::PRECONDITION_FAILED | StatusCode::NOT_MODIFIED => {
            (ErrorKind::ConditionNotMatch, false)
        }
        StatusCode::RANGE_NOT_SATISFIABLE => (ErrorKind::RangeNotSatisfied, false),
        // A document and a folder cannot share a name (draft section 5).
        StatusCode::CONFLICT => (ErrorKind::Conflict, false),
        StatusCode::TOO_MANY_REQUESTS
        | StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let mut err = Error::new(kind, String::from_utf8_lossy(&bs))
        .with_context("service_operation", service_operation.0);
    err = with_error_response_context(err, parts);
    if retryable {
        err = err.set_temporary();
    }
    err
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_core() -> RemoteStorageCore {
        RemoteStorageCore {
            info: ServiceInfo::new("remotestorage", "/", ""),
            capability: Capability::default(),
            endpoint: "https://storage.example.com/alice".to_string(),
            root: "/apps/".to_string(),
            authorization: None,
            origin: None,
        }
    }

    #[test]
    fn url_encodes_everything_but_unreserved_characters() {
        let core = test_core();
        assert_eq!(
            core.url("my notes?/b ~@.json"),
            "https://storage.example.com/alice/apps/my%20notes%3F/b%20%7E%40.json"
        );
    }

    #[test]
    fn folder_description_parses_draft_22_listing() {
        let body = r#"{
            "@context": "http://remotestorage.io/spec/folder-description",
            "items": {
                "a b.txt": {"ETag": "\"e1\"", "Content-Type": "text/plain", "Content-Length": 12,
                            "Last-Modified": "Sat, 28 Nov 2026 16:19:39 GMT"},
                "sub/": {"ETag": "e2"}
            }
        }"#;
        let desc: FolderDescription = serde_json::from_str(body).unwrap();
        assert_eq!(desc.items.len(), 2);
        assert_eq!(desc.items["a b.txt"].content_length, Some(12));
        assert!(desc.items["sub/"].content_length.is_none());
    }
}
