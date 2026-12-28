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

use http::HeaderMap;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header;
use percent_encoding::AsciiSet;
use percent_encoding::NON_ALPHANUMERIC;
use percent_encoding::utf8_percent_encode;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;

use opendal_core::raw::*;
use opendal_core::*;

/// Encode all characters except RFC 3986 unreserved characters (`-`, `.`, `_`) and `/`.
const PATH_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'/');

/// Encode all characters except `-`, `.`, `_` for single URL segments and query parameter values.
const SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_');

/// AIStore HEAD v2 requested property set (`api/apc/lsmsg.go`).
const HEAD_V2_PROPS: &str = "checksum,atime,version,custom,last-modified,etag";

/// AIStore list-objects requested property set.
const LIST_PROPS: &str = "name,size,checksum,atime,version";

/// Go `time.RFC3339` layout requested in `ListObjectsMsg.time_format`.
const LIST_TIME_FORMAT: &str = "2006-01-02T15:04:05Z07:00";

/// AIStore `apc.LsNoRecursion` (`1 << 11 = 2048`).
pub const LS_FLAG_NO_RECURSION: &str = "2048";

/// AIStore `apc.EntryIsDir` (`1 << 8 = 256`).
pub const ENTRY_IS_DIR: u16 = 1 << 8;

/// Prefix applied to OpenDAL user metadata keys stored in `Ais-Custom-Md` so
/// system attributes such as `Content-Type` or remote checksums stay separate.
const USER_META_PREFIX: &str = "opendal-user-meta-";

const HDR_AIS_CUSTOM_MD: &str = "Ais-Custom-Md";
const HDR_AIS_VERSION: &str = "Ais-Version";
const HDR_AIS_ERROR: &str = "Hdr-Error";

pub struct AistoreCore {
    pub info: ServiceInfo,
    pub capability: Capability,

    pub endpoint: String,
    pub root: String,
    pub bucket: String,
    pub provider: String,
    pub namespace: Option<String>,
    pub authorization: Option<String>,
}

impl Debug for AistoreCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AistoreCore")
            .field("root", &self.root)
            .field("bucket", &self.bucket)
            .field("provider", &self.provider)
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

impl AistoreCore {
    fn bucket_query(&self) -> String {
        let mut q = format!(
            "provider={}",
            utf8_percent_encode(&self.provider, SEGMENT_ENCODE_SET)
        );
        if let Some(ns) = &self.namespace {
            q.push_str("&namespace=");
            q.push_str(&utf8_percent_encode(ns, SEGMENT_ENCODE_SET).to_string());
        }
        q
    }

    pub fn object_url(&self, path: &str, extra_query: Option<&str>) -> String {
        let abs_path = build_absolute_path(&self.root, path);
        let encoded_bucket = utf8_percent_encode(&self.bucket, SEGMENT_ENCODE_SET);
        let encoded_obj = utf8_percent_encode(&abs_path, PATH_ENCODE_SET);
        let base_query = self.bucket_query();
        match extra_query {
            Some(extra) if !extra.is_empty() => format!(
                "{}/v1/objects/{}/{}?{}&{}",
                self.endpoint, encoded_bucket, encoded_obj, base_query, extra
            ),
            _ => format!(
                "{}/v1/objects/{}/{}?{}",
                self.endpoint, encoded_bucket, encoded_obj, base_query
            ),
        }
    }

    pub fn bucket_url(&self) -> String {
        let encoded_bucket = utf8_percent_encode(&self.bucket, SEGMENT_ENCODE_SET);
        format!(
            "{}/v1/buckets/{}?{}",
            self.endpoint,
            encoded_bucket,
            self.bucket_query()
        )
    }

    /// Formats the AIStore destination `uname` (`{provider}/{ns_uname}/{bucket}/{objname}`)
    /// expected by `PUT /v1/objects/...?object_to=<uname>` (`cmn/bck.go`).
    pub fn copy_dst_uname(&self, dst_path: &str) -> String {
        let abs_dst = build_absolute_path(&self.root, dst_path);
        let ns_uname = match self.namespace.as_deref() {
            None | Some("") => "@#".to_string(),
            Some(ns) if ns.starts_with('@') => ns.to_string(),
            Some(ns) if ns.starts_with('#') => format!("@{ns}"),
            Some(ns) => format!("@#{ns}"),
        };
        format!("{}/{}/{}/{}", self.provider, ns_uname, self.bucket, abs_dst)
    }

    fn with_auth(&self, mut req: http::request::Builder) -> http::request::Builder {
        if let Some(auth) = &self.authorization {
            req = req.header(header::AUTHORIZATION, auth);
        }
        req
    }

    pub async fn head(&self, ctx: &OperationContext, path: &str) -> Result<Response<Buffer>> {
        let extra = format!("props={HEAD_V2_PROPS}");
        let url = self.object_url(path, Some(&extra));
        let req = self
            .with_auth(Request::head(url))
            .extension(Operation::Stat)
            .extension(ServiceOperation("HeadObject"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }

    pub async fn get(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
    ) -> Result<Response<HttpBody>> {
        let url = self.object_url(path, None);
        let mut req = self.with_auth(Request::get(url));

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
            .extension(ServiceOperation("GetObject"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        ctx.http_transport().fetch(req).await
    }

    pub async fn put(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpWrite,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let url = self.object_url(path, None);
        let mut req = self
            .with_auth(Request::put(url))
            .header(header::CONTENT_LENGTH, body.len());

        if let Some(content_type) = args.content_type() {
            if content_type.contains('=') {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "AIStore custom metadata does not support '=' in Content-Type",
                ));
            }
            req = req
                .header(header::CONTENT_TYPE, content_type)
                .header(HDR_AIS_CUSTOM_MD, format!("Content-Type={content_type}"));
        }

        if let Some(user_meta) = args.user_metadata() {
            for (k, v) in user_meta {
                if k.contains('=') || v.contains('=') {
                    return Err(Error::new(
                        ErrorKind::Unsupported,
                        "AIStore custom metadata keys and values cannot contain '='",
                    ));
                }
                req = req.header(HDR_AIS_CUSTOM_MD, format!("{USER_META_PREFIX}{k}={v}"));
            }
        }

        let req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("PutObject"))
            .body(body)
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }

    pub async fn delete(&self, ctx: &OperationContext, path: &str) -> Result<Response<Buffer>> {
        let url = self.object_url(path, None);
        let req = self
            .with_auth(Request::delete(url))
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteObject"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }

    pub async fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
    ) -> Result<Response<Buffer>> {
        let dst_uname = self.copy_dst_uname(to);
        let extra = format!(
            "object_to={}",
            utf8_percent_encode(&dst_uname, SEGMENT_ENCODE_SET)
        );
        let url = self.object_url(from, Some(&extra));
        let req = self
            .with_auth(Request::put(url))
            .header(header::CONTENT_LENGTH, 0)
            .extension(Operation::Copy)
            .extension(ServiceOperation("CopyObject"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }

    pub async fn list_page(
        &self,
        ctx: &OperationContext,
        msg: &ListObjectsMsg,
    ) -> Result<Response<Buffer>> {
        let payload = serde_json::to_vec(&ActMsg {
            action: "list",
            value: msg,
        })
        .map_err(new_json_serialize_error)?;

        let req = self
            .with_auth(Request::get(self.bucket_url()))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json")
            .header(header::CONTENT_LENGTH, payload.len())
            .extension(Operation::List)
            .extension(ServiceOperation("ListObjects"))
            .body(Buffer::from(payload))
            .map_err(new_request_build_error)?;
        ctx.http_transport().send(req).await
    }
}

pub fn parse_object_metadata(headers: &HeaderMap, size_override: Option<u64>) -> Result<Metadata> {
    let size = match size_override {
        Some(len) => Some(len),
        None => parse_content_length(headers)?,
    };

    let mut meta = match size {
        Some(len) => MetadataBuilder::file(len),
        None => MetadataBuilder::unknown(),
    };

    if let Some(content_type) = parse_content_type(headers)? {
        meta.content_type(content_type);
    }

    if let Some(etag) = parse_etag(headers)? {
        meta.etag(etag);
    }

    if let Some(last_modified) = parse_last_modified(headers)? {
        meta.last_modified(last_modified);
    }

    if let Some(ver_val) = headers.get(HDR_AIS_VERSION) {
        let ver = ver_val.to_str().map_err(|err| {
            Error::new(ErrorKind::Unexpected, "invalid Ais-Version response header").set_source(err)
        })?;
        if !ver.is_empty() {
            meta.version(ver);
        }
    }

    let mut user_meta = HashMap::new();
    for val in headers.get_all(HDR_AIS_CUSTOM_MD) {
        if let Ok(entry) = val.to_str()
            && let Some((raw_key, value)) = entry.split_once('=')
            && let Some(user_key) = raw_key.strip_prefix(USER_META_PREFIX)
            && !user_key.is_empty()
        {
            user_meta.insert(user_key.to_string(), value.to_string());
        }
    }
    if !user_meta.is_empty() {
        meta.user_metadata(user_meta);
    }

    Ok(meta.build())
}

#[derive(Debug, Deserialize)]
struct AisErrHttp {
    #[serde(default)]
    message: String,
}

pub fn parse_error(service_operation: ServiceOperation, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let (kind, retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::PRECONDITION_FAILED | StatusCode::NOT_MODIFIED => {
            (ErrorKind::ConditionNotMatch, false)
        }
        StatusCode::RANGE_NOT_SATISFIABLE => (ErrorKind::RangeNotSatisfied, false),
        StatusCode::CONFLICT => (ErrorKind::Conflict, false),
        StatusCode::TOO_MANY_REQUESTS => (ErrorKind::RateLimited, true),
        StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let raw_message = if !bs.is_empty() {
        serde_json::from_slice::<AisErrHttp>(&bs)
            .ok()
            .filter(|e| !e.message.is_empty())
            .map(|e| e.message)
            .unwrap_or_else(|| String::from_utf8_lossy(&bs).into_owned())
    } else if let Some(hdr_err) = parts
        .headers
        .get(HDR_AIS_ERROR)
        .and_then(|v| v.to_str().ok())
    {
        serde_json::from_str::<AisErrHttp>(hdr_err)
            .ok()
            .filter(|e| !e.message.is_empty())
            .map(|e| e.message)
            .unwrap_or_else(|| hdr_err.to_string())
    } else {
        parts.status.to_string()
    };

    let mut err =
        Error::new(kind, raw_message).with_context("service_operation", service_operation.0);
    err = with_error_response_context(err, parts);
    if retryable {
        err = err.set_temporary();
    }
    err
}

#[derive(Serialize)]
struct ActMsg<'a, T> {
    action: &'a str,
    value: &'a T,
}

#[derive(Debug, Serialize)]
pub struct ListObjectsMsg {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub prefix: String,
    pub props: &'static str,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub uuid: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub continuation_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pagesize: Option<usize>,
    pub flags: &'static str,
    pub time_format: &'static str,
}

impl ListObjectsMsg {
    pub fn new(
        prefix: String,
        uuid: String,
        continuation_token: String,
        pagesize: Option<usize>,
        recursive: bool,
    ) -> Self {
        Self {
            prefix,
            props: LIST_PROPS,
            uuid,
            continuation_token,
            pagesize,
            flags: if recursive { "0" } else { LS_FLAG_NO_RECURSION },
            time_format: LIST_TIME_FORMAT,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ListObjectsResponse {
    #[serde(default)]
    pub uuid: String,
    #[serde(default)]
    pub continuation_token: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub entries: Vec<ListObjectEntry>,
}

#[derive(Debug, Deserialize)]
pub struct ListObjectEntry {
    pub name: String,
    #[serde(default, deserialize_with = "deserialize_u64_from_opt_str")]
    pub size: u64,
    #[serde(default)]
    pub atime: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub flags: u16,
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    let opt = Option::<T>::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

fn deserialize_u64_from_opt_str<'de, D>(deserializer: D) -> std::result::Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum StrOrNum {
        Str(String),
        Num(u64),
    }

    match Option::<StrOrNum>::deserialize(deserializer)? {
        None => Ok(0),
        Some(StrOrNum::Num(n)) => Ok(n),
        Some(StrOrNum::Str(s)) if s.is_empty() => Ok(0),
        Some(StrOrNum::Str(s)) => s.parse::<u64>().map_err(serde::de::Error::custom),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_core(namespace: Option<&str>) -> AistoreCore {
        AistoreCore {
            info: ServiceInfo::new("aistore", "/root/", "datasets"),
            capability: Capability::default(),
            endpoint: "http://127.0.0.1:8080".to_string(),
            root: "/root/".to_string(),
            bucket: "datasets".to_string(),
            provider: "ais".to_string(),
            namespace: namespace.map(String::from),
            authorization: None,
        }
    }

    #[test]
    fn object_url_encodes_special_chars_and_query_params() {
        let core = test_core(Some("#ns"));
        assert_eq!(
            core.object_url("dir/a b?#+.txt", Some("props=name,size")),
            "http://127.0.0.1:8080/v1/objects/datasets/root/dir/a%20b%3F%23%2B.txt?provider=ais&namespace=%23ns&props=name,size"
        );
    }

    #[test]
    fn copy_dst_uname_formats_global_local_and_remote_namespaces() {
        assert_eq!(
            test_core(None).copy_dst_uname("dst/file.bin"),
            "ais/@#/datasets/root/dst/file.bin"
        );
        assert_eq!(
            test_core(Some("#team")).copy_dst_uname("dst/file.bin"),
            "ais/@#team/datasets/root/dst/file.bin"
        );
        assert_eq!(
            test_core(Some("@remote#team")).copy_dst_uname("dst/file.bin"),
            "ais/@remote#team/datasets/root/dst/file.bin"
        );
    }

    #[test]
    fn parses_list_response_with_null_or_string_sizes_and_dir_flags() {
        let empty: ListObjectsResponse =
            serde_json::from_str(r#"{"uuid":"u1","continuation_token":"","entries":null}"#)
                .unwrap();
        assert!(empty.entries.is_empty());

        let page: ListObjectsResponse = serde_json::from_str(
            r#"{
                "uuid": "u2",
                "continuation_token": "tok",
                "entries": [
                    {"name": "dir/hello.txt", "size": "13", "flags": 64, "version": "1"},
                    {"name": "dir/sub/", "flags": 256}
                ]
            }"#,
        )
        .unwrap();
        assert_eq!(page.entries.len(), 2);
        assert_eq!(page.entries[0].size, 13);
        assert_eq!(page.entries[1].size, 0);
        assert_ne!(page.entries[1].flags & ENTRY_IS_DIR, 0);
    }
}
