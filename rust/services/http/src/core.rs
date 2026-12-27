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

use http::Request;
use http::Response;
use http::header;
use http::header::IF_MATCH;
use http::header::IF_MODIFIED_SINCE;
use http::header::IF_NONE_MATCH;
use http::header::IF_UNMODIFIED_SINCE;

use opendal_core::raw::*;
use opendal_core::*;

pub struct HttpCore {
    pub info: ServiceInfo,
    pub capability: Capability,

    pub endpoint: String,
    pub root: String,

    pub authorization: Option<String>,
}

impl Debug for HttpCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpCore")
            .field("endpoint", &self.endpoint)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl HttpCore {
    pub fn has_authorization(&self) -> bool {
        self.authorization.is_some()
    }

    pub fn http_get_request(
        &self,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Request<Buffer>> {
        let p = build_rooted_absolute_path(&self.root, path);

        let url = format!("{}{}", self.endpoint, percent_encode_path(&p));

        let mut req = Request::get(&url);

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

        if let Some(auth) = &self.authorization {
            req = req.header(header::AUTHORIZATION, auth.clone())
        }

        if !range.is_full() {
            let range_header = range.to_header();
            if range_header.is_empty() {
                let mut err = Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range has no valid HTTP Range header representation",
                )
                .with_context("offset", range.offset());
                if let Some(size) = range.size() {
                    err = err.with_context("size", size);
                }
                return Err(err);
            }
            req = req.header(header::RANGE, range_header);
        }

        let req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("Get"));

        req.body(Buffer::new()).map_err(new_request_build_error)
    }

    pub async fn http_get(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let req = self.http_get_request(path, range, args)?;
        ctx.http_transport().fetch(req).await
    }

    pub fn http_head_request(&self, path: &str, args: &OpStat) -> Result<Request<Buffer>> {
        let p = build_rooted_absolute_path(&self.root, path);

        let url = format!("{}{}", self.endpoint, percent_encode_path(&p));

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

        if let Some(auth) = &self.authorization {
            req = req.header(header::AUTHORIZATION, auth.clone())
        }

        let req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("Head"));

        req.body(Buffer::new()).map_err(new_request_build_error)
    }

    pub async fn http_head(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpStat,
    ) -> Result<Response<Buffer>> {
        let req = self.http_head_request(path, args)?;
        ctx.http_transport().send(req).await
    }
}

use http::StatusCode;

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
pub(crate) fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let (kind, retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::PRECONDITION_FAILED | StatusCode::NOT_MODIFIED if ctx.caller_condition => {
            (ErrorKind::ConditionNotMatch, false)
        }
        StatusCode::RANGE_NOT_SATISFIABLE => (ErrorKind::RangeNotSatisfied, false),
        StatusCode::TOO_MANY_REQUESTS
        | StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let message = String::from_utf8_lossy(&bs);

    let mut err = Error::new(kind, message);

    err = err.with_context("service_operation", ctx.service_operation.0);
    err = with_error_response_context(err, parts);

    if retryable {
        err = err.set_temporary();
    }

    err
}

/// Enforce OpenDAL's conjunction contract on 200 OK / 206 Partial Content
/// responses when HTTP servers skip or relax preconditions:
///
/// - RFC 9110 section 13.1.4 requires origin servers (such as Caddy) to ignore
///   `If-Unmodified-Since` when `If-Match` is present and matches.
/// - RFC 9110 section 13.1.2 requires origin servers (such as Nginx and Caddy)
///   to ignore `If-Modified-Since` when `If-None-Match` is present.
/// - Nginx's default `if_modified_since exact;` returns 200/206 instead of 304
///   when `If-Modified-Since` is later than `Last-Modified`, and skips
///   `If-None-Match` when `If-Modified-Since` evaluates to modified.
pub(crate) fn check_preconditions_on_success(
    headers: &http::HeaderMap,
    if_match: Option<&str>,
    if_none_match: Option<&str>,
    if_modified_since: Option<Timestamp>,
    if_unmodified_since: Option<Timestamp>,
) -> Result<()> {
    if let Some(if_none_match) = if_none_match {
        if if_none_match.trim_matches([' ', '\t']) == "*" {
            return Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "resource exists for If-None-Match wildcard",
            ));
        }
        if let Some(etag) = parse_etag(headers)?
            && if_none_match_matches(if_none_match, etag)
        {
            return Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "resource ETag matches If-None-Match",
            ));
        }
    }

    if let Some(cutoff) = if_unmodified_since {
        match parse_last_modified(headers)? {
            Some(last_modified) if last_modified > cutoff => {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "resource was modified after If-Unmodified-Since",
                ));
            }
            Some(_) => {}
            None if if_match.is_some() => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot verify If-Unmodified-Since with If-Match without Last-Modified",
                ));
            }
            None => {}
        }
    }

    if let Some(cutoff) = if_modified_since {
        match parse_last_modified(headers)? {
            Some(last_modified) if last_modified <= cutoff => {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "resource was not modified after If-Modified-Since",
                ));
            }
            Some(_) => {}
            None if if_none_match.is_some() => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot verify If-Modified-Since with If-None-Match without Last-Modified",
                ));
            }
            None => {}
        }
    }

    Ok(())
}

/// Parse an RFC 9110 section 8.8.3 entity-tag (`"opaque"` or `W/"opaque"`) and
/// return its unquoted opaque-tag bytes for weak comparison (section 8.8.3.2).
fn parse_entity_tag_opaque(s: &str) -> Option<&[u8]> {
    let s = s.trim_matches([' ', '\t']);
    let quoted = s.strip_prefix("W/").unwrap_or(s);
    let [b'"', opaque @ .., b'"'] = quoted.as_bytes() else {
        return None;
    };
    opaque
        .iter()
        .all(|&b| matches!(b, b'!' | b'#'..=b'~' | 0x80..=0xff))
        .then_some(opaque)
}

/// Evaluate RFC 9110 section 13.1.2 `If-None-Match` weak comparison against a
/// response `ETag` header value.
fn if_none_match_matches(condition: &str, response_etag: &str) -> bool {
    let condition = condition.trim_matches([' ', '\t']);
    if condition == "*" {
        return true;
    }

    let Some(target_opaque) = parse_entity_tag_opaque(response_etag) else {
        return condition == response_etag.trim_matches([' ', '\t']);
    };

    let mut rest = condition.as_bytes();
    let mut matched = false;
    while !rest.is_empty() {
        while matches!(rest.first(), Some(b' ' | b'\t' | b',')) {
            rest = &rest[1..];
        }
        if rest.is_empty() {
            break;
        }
        if rest.starts_with(b"W/") {
            rest = &rest[2..];
        }
        let Some((&b'"', after_open)) = rest.split_first() else {
            return false;
        };
        let Some(close_idx) = after_open.iter().position(|&b| b == b'"') else {
            return false;
        };
        let candidate = &after_open[..close_idx];
        if !candidate
            .iter()
            .all(|&b| matches!(b, b'!' | b'#'..=b'~' | 0x80..=0xff))
        {
            return false;
        }
        rest = &after_open[close_idx + 1..];
        while matches!(rest.first(), Some(b' ' | b'\t')) {
            rest = &rest[1..];
        }
        if !rest.is_empty() {
            if rest[0] != b',' {
                return false;
            }
            rest = &rest[1..];
        }
        if candidate == target_opaque {
            matched = true;
        }
    }

    matched
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_core() -> HttpCore {
        HttpCore {
            info: ServiceInfo::new("http", "/", ""),
            capability: Capability::default(),
            endpoint: "https://example.com".to_string(),
            root: "/".to_string(),
            authorization: None,
        }
    }

    #[test]
    fn test_parse_range_not_satisfiable() {
        let resp = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .body(Buffer::new())
            .expect("response must be valid");

        let err = parse_error(ErrorContext::new(ServiceOperation("Get")), resp);
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
    }

    #[test]
    fn test_parse_precondition_statuses_require_caller_condition() {
        for status in [StatusCode::PRECONDITION_FAILED, StatusCode::NOT_MODIFIED] {
            let uncond_resp = Response::builder()
                .status(status)
                .body(Buffer::new())
                .expect("response must be valid");
            let uncond_err = parse_error(ErrorContext::new(ServiceOperation("Get")), uncond_resp);
            assert_eq!(
                uncond_err.kind(),
                ErrorKind::Unexpected,
                "unsolicited {status} without caller condition must be Unexpected"
            );
            assert!(!uncond_err.is_temporary());

            let cond_resp = Response::builder()
                .status(status)
                .body(Buffer::new())
                .expect("response must be valid");
            let cond_err = parse_error(
                ErrorContext::new(ServiceOperation("Get")).with_caller_condition(true),
                cond_resp,
            );
            assert_eq!(
                cond_err.kind(),
                ErrorKind::ConditionNotMatch,
                "{status} with caller condition must be ConditionNotMatch"
            );
            assert!(!cond_err.is_temporary());
        }
    }

    #[test]
    fn test_if_none_match_weak_and_list_matching() {
        assert!(if_none_match_matches("*", "\"e1\""));
        assert!(if_none_match_matches(" * ", "W/\"e1\""));
        assert!(if_none_match_matches("\"e1\"", "\"e1\""));
        assert!(if_none_match_matches("W/\"e1\"", "\"e1\""));
        assert!(if_none_match_matches("\"e1\"", "W/\"e1\""));
        assert!(if_none_match_matches("W/\"a,1\", \"e1\"", "\"e1\""));
        assert!(!if_none_match_matches("\"other\"", "\"e1\""));
        assert!(!if_none_match_matches("invalid_etag", "\"e1\""));
        assert!(!if_none_match_matches("\"e1\" garbage", "\"e1\""));
        assert!(!if_none_match_matches("\"e1\", garbage", "\"e1\""));
    }

    #[test]
    fn test_http_get_request_rejects_unrepresentable_range() {
        let core = test_core();
        let cases = [
            BytesRange::new(u64::MAX, Some(2)),
            BytesRange::new(u64::MAX - 5, Some(10)),
            BytesRange::new(2, Some(u64::MAX)),
            BytesRange::new(0, Some(0)),
            BytesRange::new(5, Some(0)),
        ];

        for range in cases {
            let err = core
                .http_get_request("file.txt", range, &OpRead::default())
                .expect_err(&format!(
                    "unrepresentable range {range:?} must be rejected instead of sending empty Range header"
                ));
            assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied, "{range:?}");
            assert!(!err.is_temporary(), "{range:?}");
        }
    }

    #[test]
    fn test_http_get_request_range_header_boundaries() {
        let core = test_core();

        for full_range in [BytesRange::from(..), BytesRange::from(0..)] {
            let req = core
                .http_get_request("file.txt", full_range, &OpRead::default())
                .expect("full range request must build");
            assert!(
                req.headers().get(header::RANGE).is_none(),
                "full range {full_range:?} must not set Range header"
            );
        }

        let cases = [
            (
                BytesRange::new(u64::MAX, Some(1)),
                "bytes=18446744073709551615-18446744073709551615",
            ),
            (
                BytesRange::new(1, Some(u64::MAX)),
                "bytes=1-18446744073709551615",
            ),
            (
                BytesRange::new(u64::MAX, None),
                "bytes=18446744073709551615-",
            ),
            (BytesRange::suffix(4), "bytes=-4"),
        ];

        for (range, expected) in cases {
            let req = core
                .http_get_request("file.txt", range, &OpRead::default())
                .expect("valid range request must build");
            assert_eq!(
                req.headers()
                    .get(header::RANGE)
                    .and_then(|v| v.to_str().ok()),
                Some(expected),
                "{range:?}"
            );
        }
    }
}
