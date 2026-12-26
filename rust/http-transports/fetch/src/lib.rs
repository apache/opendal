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

#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
#![deny(missing_docs)]

#[cfg(target_arch = "wasm32")]
mod wasm {
    use std::fmt::{Display, Formatter};

    use http::header::{HeaderName, HeaderValue};
    use http::{HeaderMap, Request, Response, StatusCode};
    use js_sys::{Array, Function, Promise, Reflect, Uint8Array};
    use opendal_core::{
        Buffer, Error, ErrorKind, HttpBody, HttpRedirect, HttpTransport, HttpTransporter, HttpUri,
        Result,
    };
    use wasm_bindgen::JsCast;
    use wasm_bindgen::JsValue;
    use wasm_bindgen_futures::JsFuture;
    use web_sys::{
        AbortController, Blob, DomException, Headers, ReadableStreamDefaultReader, RequestInit,
        RequestRedirect, Window, WorkerGlobalScope,
    };

    use crate::shared::{
        parse_http_uri, redact_error_urls, resolve_content_length, strip_cross_origin_headers,
    };

    /// An HTTP transport backed by the Web Fetch API on `wasm32-unknown-unknown`.
    #[derive(Clone, Copy, Debug, Default)]
    pub struct FetchTransport {
        _private: (),
    }

    impl FetchTransport {
        /// Create a new Web Fetch transport.
        pub fn new() -> Self {
            Self::default()
        }
    }

    /// Install the process-wide default Web Fetch transport.
    #[doc(hidden)]
    pub fn install_default() {
        HttpTransporter::install_default(FetchTransport::default());
    }

    impl HttpTransport for FetchTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let uri = req.uri().clone();
            let is_head = req.method() == http::Method::HEAD;
            let (mut parts, body) = req.into_parts();

            let original = uri.to_string();
            let target = parts
                .extensions
                .get::<HttpRedirect>()
                .map(|redirect| redirect.uri().original_uri())
                .unwrap_or(&original);

            let target_uri = parse_http_uri(target, &uri)?;
            if parts.extensions.get::<HttpRedirect>().is_some() {
                let original_uri = parse_http_uri(&original, &uri)?;
                strip_cross_origin_headers(&original_uri, &target_uri, &mut parts.headers);
            }

            let headers = Headers::new().map_err(|err| {
                request_error("create request headers", "fetch::fetch", &uri, false, err)
            })?;
            for (name, value) in &parts.headers {
                let value_str = value.to_str().map_err(|err| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "request header value is not valid UTF-8",
                    )
                    .with_operation("fetch::fetch")
                    .with_context("url", HttpUri::new(uri.to_string()).redacted_uri())
                    .set_source(err)
                })?;
                headers.append(name.as_str(), value_str).map_err(|err| {
                    request_error("append request header", "fetch::fetch", &uri, false, err)
                })?;
            }

            let init = RequestInit::new();
            init.set_method(parts.method.as_str());
            init.set_headers(&headers);
            init.set_redirect(RequestRedirect::Follow);

            if !body.is_empty() {
                // Wrap chunks in a `Blob` so Fetch can replay the body across
                // 307/308 redirects without detaching a single `Uint8Array`
                // buffer, and without copying multi-chunk `Buffer`s in Rust.
                let parts = Array::new();
                for chunk in body {
                    parts.push(&Uint8Array::from(chunk.as_ref()));
                }
                let blob = Blob::new_with_u8_array_sequence(&parts).map_err(|err| {
                    request_error("create request body blob", "fetch::fetch", &uri, false, err)
                })?;
                init.set_body(&blob);
            }

            let controller = AbortController::new().map_err(|err| {
                request_error("create abort controller", "fetch::fetch", &uri, false, err)
            })?;
            init.set_signal(Some(&controller.signal()));
            let mut abort_guard = AbortOnDrop::new(controller);

            let request =
                web_sys::Request::new_with_str_and_init(target, &init).map_err(|err| {
                    abort_guard.disarm();
                    request_error("request url is invalid", "fetch::fetch", &uri, false, err)
                })?;

            let promise = call_global_fetch(&request).map_err(|err| {
                abort_guard.disarm();
                err.with_context("url", HttpUri::new(uri.to_string()).redacted_uri())
            })?;

            let resp_value = JsFuture::from(promise).await.map_err(|err| {
                let temporary = is_temporary_js_error(&err);
                abort_guard.disarm();
                request_error("send http request", "fetch::send", &uri, temporary, err)
            })?;

            let resp: web_sys::Response = resp_value.dyn_into().map_err(|err| {
                abort_guard.disarm();
                request_error(
                    "unexpected fetch return value",
                    "fetch::fetch",
                    &uri,
                    false,
                    err,
                )
            })?;

            let status = StatusCode::from_u16(resp.status()).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "invalid http status code")
                    .with_operation("fetch::fetch")
                    .with_context("url", HttpUri::new(uri.to_string()).redacted_uri())
                    .set_source(err)
            })?;

            let mut hr = Response::builder().status(status).extension(uri.clone());
            copy_response_headers(&resp.headers(), hr.headers_mut().unwrap(), &uri)?;

            let content_length =
                resolve_content_length(is_head, status, hr.headers_ref().unwrap())?;

            let resp_url = resp.url();
            if !resp_url.is_empty()
                && let Ok(target) = resp_url.parse::<http::Uri>()
                && target != uri
            {
                let redirect = parts
                    .extensions
                    .get::<HttpRedirect>()
                    .filter(|redirect| redirect.uri().original_uri() == resp_url)
                    .cloned()
                    .unwrap_or_else(|| HttpRedirect::new(target));
                hr = hr.extension(redirect);
            }

            let Some(stream) = resp.body() else {
                abort_guard.disarm();
                let bs = HttpBody::new(futures::stream::empty(), content_length);
                return Ok(hr.body(bs).expect("response must build succeed"));
            };

            let reader: ReadableStreamDefaultReader =
                stream.get_reader().dyn_into().map_err(|err| {
                    request_error(
                        "create response body reader",
                        "fetch::fetch",
                        &uri,
                        false,
                        err.into(),
                    )
                })?;

            let state = BodyState {
                reader,
                abort_guard,
                uri,
            };

            let body_stream = Box::pin(futures::stream::unfold(Some(state), |state| async move {
                let mut state = state?;
                loop {
                    let read_result = match JsFuture::from(state.reader.read()).await {
                        Ok(value) => value,
                        Err(err) => {
                            let temporary = is_temporary_js_error(&err);
                            let err = request_error(
                                "read data from http response",
                                "fetch::fetch",
                                &state.uri,
                                temporary,
                                err,
                            );
                            return Some((Err(err), None));
                        }
                    };

                    let done = match Reflect::get(&read_result, &JsValue::from_str("done")) {
                        Ok(value) => value.as_bool().unwrap_or(false),
                        Err(err) => {
                            let err = request_error(
                                "read response stream state",
                                "fetch::fetch",
                                &state.uri,
                                false,
                                err,
                            );
                            return Some((Err(err), None));
                        }
                    };
                    if done {
                        state.abort_guard.disarm();
                        state.reader.release_lock();
                        return None;
                    }

                    let value = match Reflect::get(&read_result, &JsValue::from_str("value")) {
                        Ok(value) => value,
                        Err(err) => {
                            let err = request_error(
                                "read response stream chunk",
                                "fetch::fetch",
                                &state.uri,
                                false,
                                err,
                            );
                            return Some((Err(err), None));
                        }
                    };
                    if value.is_undefined() || value.is_null() {
                        continue;
                    }

                    let chunk = match value.dyn_into::<Uint8Array>() {
                        Ok(chunk) => chunk,
                        Err(err) => {
                            let err = request_error(
                                "response chunk is not Uint8Array",
                                "fetch::fetch",
                                &state.uri,
                                false,
                                err,
                            );
                            return Some((Err(err), None));
                        }
                    };
                    let len = chunk.byte_length() as usize;
                    if len == 0 {
                        continue;
                    }
                    let mut buf = vec![0u8; len];
                    chunk.copy_to(&mut buf);
                    return Some((Ok(Buffer::from(buf)), Some(state)));
                }
            }));

            let bs = HttpBody::new(body_stream, content_length);
            Ok(hr.body(bs).expect("response must build succeed"))
        }
    }

    struct AbortOnDrop {
        controller: Option<AbortController>,
    }

    impl AbortOnDrop {
        fn new(controller: AbortController) -> Self {
            Self {
                controller: Some(controller),
            }
        }

        fn disarm(&mut self) {
            self.controller = None;
        }
    }

    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            if let Some(controller) = self.controller.take() {
                controller.abort();
            }
        }
    }

    struct BodyState {
        reader: ReadableStreamDefaultReader,
        abort_guard: AbortOnDrop,
        uri: http::Uri,
    }

    #[derive(Debug)]
    struct JsErrorMessage(String);

    impl Display for JsErrorMessage {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }

    impl std::error::Error for JsErrorMessage {}

    fn call_global_fetch(request: &web_sys::Request) -> Result<Promise> {
        let global = js_sys::global();
        if let Some(window) = global.dyn_ref::<Window>() {
            return Ok(window.fetch_with_request(request));
        }
        if let Some(worker) = global.dyn_ref::<WorkerGlobalScope>() {
            return Ok(worker.fetch_with_request(request));
        }

        // Fall back to globalThis.fetch for non-browser JS runtimes such as Node.js,
        // Deno, and Cloudflare Workers.
        let fetch = Reflect::get(&global, &JsValue::from_str("fetch"))
            .ok()
            .and_then(|value| value.dyn_into::<Function>().ok())
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unsupported,
                    "global fetch function is unavailable in this runtime",
                )
                .with_operation("fetch::fetch")
            })?;

        fetch
            .call1(&global, request.as_ref())
            .and_then(JsCast::dyn_into::<Promise>)
            .map_err(|err| {
                Error::new(ErrorKind::Unexpected, "invoke global fetch")
                    .with_operation("fetch::fetch")
                    .set_source(JsErrorMessage(format_js_error(&err)))
            })
    }

    fn copy_response_headers(src: &Headers, dst: &mut HeaderMap, uri: &http::Uri) -> Result<()> {
        let iter = js_sys::try_iter(src)
            .map_err(|err| {
                request_error("iterate response headers", "fetch::fetch", uri, false, err)
            })?
            .ok_or_else(|| {
                Error::new(ErrorKind::Unexpected, "response headers are not iterable")
                    .with_operation("fetch::fetch")
                    .with_context("url", HttpUri::new(uri.to_string()).redacted_uri())
            })?;

        for entry in iter {
            let pair = entry
                .and_then(|value| value.dyn_into::<Array>())
                .map_err(|err| {
                    request_error(
                        "read response header entry",
                        "fetch::fetch",
                        uri,
                        false,
                        err,
                    )
                })?;
            let Some(name) = pair.get(0).as_string() else {
                continue;
            };
            let Some(value) = pair.get(1).as_string() else {
                continue;
            };

            let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "response header name is invalid")
                    .with_operation("fetch::fetch")
                    .with_context("url", HttpUri::new(uri.to_string()).redacted_uri())
                    .set_source(err)
            })?;
            let header_value = HeaderValue::from_bytes(value.as_bytes()).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "response header value is invalid")
                    .with_operation("fetch::fetch")
                    .with_context("url", HttpUri::new(uri.to_string()).redacted_uri())
                    .set_source(err)
            })?;
            dst.append(header_name, header_value);
        }

        Ok(())
    }

    fn is_temporary_js_error(value: &JsValue) -> bool {
        if value.is_instance_of::<js_sys::TypeError>() {
            return true;
        }
        if let Some(exc) = value.dyn_ref::<DomException>() {
            return matches!(
                exc.name().as_str(),
                "AbortError" | "TimeoutError" | "NetworkError"
            );
        }
        false
    }

    fn format_js_error(value: &JsValue) -> String {
        redact_error_urls(&format_js_error_inner(value, 0))
    }

    fn format_js_error_inner(value: &JsValue, depth: u8) -> String {
        if let Some(exc) = value.dyn_ref::<DomException>() {
            let name = exc.name();
            let msg = exc.message();
            if msg.is_empty() {
                name
            } else {
                format!("{name}: {msg}")
            }
        } else if let Some(err) = value.dyn_ref::<js_sys::Error>() {
            let msg = String::from(err.to_string());
            let base = if msg.is_empty() {
                String::from(err.message())
            } else {
                msg
            };
            if depth < 4
                && let Ok(cause) = Reflect::get(err.as_ref(), &JsValue::from_str("cause"))
                && !cause.is_undefined()
                && !cause.is_null()
            {
                format!("{base} ({})", format_js_error_inner(&cause, depth + 1))
            } else {
                base
            }
        } else {
            value
                .as_string()
                .unwrap_or_else(|| "unknown JS error".to_string())
        }
    }

    fn request_error(
        message: &'static str,
        operation: &'static str,
        uri: &http::Uri,
        temporary: bool,
        err: JsValue,
    ) -> Error {
        Error::new(ErrorKind::Unexpected, message)
            .with_operation(operation)
            .with_context("url", HttpUri::new(uri.to_string()).redacted_uri())
            .with_temporary(temporary)
            .set_source(JsErrorMessage(format_js_error(&err)))
    }
}

#[cfg(target_arch = "wasm32")]
pub use wasm::{FetchTransport, install_default};

#[cfg(any(target_arch = "wasm32", test))]
mod shared {
    use http::{HeaderMap, StatusCode, Uri};
    use opendal_core::raw::{parse_content_encoding, parse_content_length};
    use opendal_core::{Error, ErrorKind, HttpUri, Result};

    const SENSITIVE_REDIRECT_HEADERS: [&str; 5] = [
        "authorization",
        "proxy-authorization",
        "cookie",
        "cookie2",
        "www-authenticate",
    ];

    pub(crate) fn parse_http_uri(target: &str, context_uri: &Uri) -> Result<Uri> {
        let parsed = target.parse::<Uri>().map_err(|err| {
            Error::new(ErrorKind::Unexpected, "request url is invalid")
                .with_operation("fetch::fetch")
                .with_context("url", HttpUri::new(context_uri.to_string()).redacted_uri())
                .set_source(err)
        })?;
        if http_origin(&parsed).is_none() {
            return Err(Error::new(ErrorKind::Unexpected, "request url is invalid")
                .with_operation("fetch::fetch")
                .with_context("url", HttpUri::new(context_uri.to_string()).redacted_uri()));
        }
        Ok(parsed)
    }

    pub(crate) fn http_origin(uri: &Uri) -> Option<(bool, String, u16)> {
        let scheme = uri.scheme_str()?;
        let is_https = if scheme.eq_ignore_ascii_case("https") {
            true
        } else if scheme.eq_ignore_ascii_case("http") {
            false
        } else {
            return None;
        };
        let authority = uri.authority()?;
        let host = authority.host();
        if host.is_empty() {
            return None;
        }
        let port = authority
            .port_u16()
            .unwrap_or(if is_https { 443 } else { 80 });
        Some((is_https, host.to_ascii_lowercase(), port))
    }

    pub(crate) fn strip_cross_origin_headers(
        original: &Uri,
        target: &Uri,
        headers: &mut HeaderMap,
    ) {
        if http_origin(original) != http_origin(target) {
            for name in SENSITIVE_REDIRECT_HEADERS {
                headers.remove(name);
            }
        }
    }

    pub(crate) fn resolve_content_length(
        is_head: bool,
        status: StatusCode,
        headers: &HeaderMap,
    ) -> Result<Option<u64>> {
        // RFC 9110 §8.6: HEAD and 304 responses may carry the Content-Length
        // of the selected representation even though they have no body.
        let is_bodyless = is_head || status == StatusCode::NOT_MODIFIED;
        if is_bodyless || parse_content_encoding(headers)?.is_some() {
            Ok(None)
        } else {
            parse_content_length(headers)
        }
    }

    #[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
    pub(crate) fn redact_error_urls(message: &str) -> String {
        let mut out = String::with_capacity(message.len());
        let mut rest = message;
        while let Some(pos) = rest.find("http://").or_else(|| rest.find("https://")) {
            let (prefix, after) = rest.split_at(pos);
            out.push_str(prefix);
            let end = after
                .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ']' | '>'))
                .unwrap_or(after.len());
            let (raw_url, tail) = after.split_at(end);
            out.push_str(HttpUri::new(raw_url).redacted_uri());
            rest = tail;
        }
        out.push_str(rest);
        out
    }

    #[cfg(test)]
    mod tests {
        use http::HeaderValue;
        use http::header::{AUTHORIZATION, CONTENT_ENCODING, CONTENT_LENGTH, COOKIE, LOCATION};

        use super::*;

        #[test]
        fn parse_http_uri_rejects_relative_and_redacts_context() {
            let relative: Uri = "/object?access_token=fixture-value&version=3"
                .parse()
                .unwrap();
            let err = parse_http_uri(&relative.to_string(), &relative).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(!err.is_temporary());
            assert_eq!(err.message(), "request url is invalid");
            let rendered = err.to_string();
            assert!(rendered.contains("/object?access_token=[REDACTED]&version=3"));
            assert!(!rendered.contains("fixture-value"));
        }

        #[test]
        fn origin_comparison_normalizes_scheme_host_and_default_ports() {
            let a: Uri = "HTTP://Example.COM:80/one".parse().unwrap();
            let b: Uri = "http://example.com/two".parse().unwrap();
            let c: Uri = "https://example.com/two".parse().unwrap();
            let d: Uri = "http://example.com:8080/two".parse().unwrap();
            assert_eq!(http_origin(&a), http_origin(&b));
            assert_ne!(http_origin(&b), http_origin(&c));
            assert_ne!(http_origin(&b), http_origin(&d));
        }

        #[test]
        fn strip_cross_origin_headers_preserves_same_origin_and_strips_cross_origin() {
            let orig: Uri = "https://storage.example/a".parse().unwrap();
            let same: Uri = "https://STORAGE.example:443/b".parse().unwrap();
            let cross: Uri = "https://cdn.example/b".parse().unwrap();

            let mut headers = HeaderMap::new();
            headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer token"));
            headers.insert(COOKIE, HeaderValue::from_static("sid=1"));
            headers.insert("x-custom", HeaderValue::from_static("keep"));

            strip_cross_origin_headers(&orig, &same, &mut headers);
            assert!(headers.contains_key(AUTHORIZATION));
            assert!(headers.contains_key(COOKIE));
            assert!(headers.contains_key("x-custom"));

            strip_cross_origin_headers(&orig, &cross, &mut headers);
            assert!(!headers.contains_key(AUTHORIZATION));
            assert!(!headers.contains_key(COOKIE));
            assert_eq!(headers.get("x-custom").unwrap(), "keep");
        }

        #[test]
        fn resolve_content_length_ignores_head_304_and_encoded_responses() {
            let mut headers = HeaderMap::new();
            headers.insert(CONTENT_LENGTH, HeaderValue::from_static("42"));
            assert_eq!(
                resolve_content_length(false, StatusCode::OK, &headers).unwrap(),
                Some(42)
            );
            assert_eq!(
                resolve_content_length(true, StatusCode::OK, &headers).unwrap(),
                None
            );
            assert_eq!(
                resolve_content_length(false, StatusCode::NOT_MODIFIED, &headers).unwrap(),
                None
            );

            headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            assert_eq!(
                resolve_content_length(false, StatusCode::OK, &headers).unwrap(),
                None
            );
            let _ = LOCATION;
        }

        #[test]
        fn redact_error_urls_masks_signed_queries() {
            let msg = "fetch failed for https://example.com/obj?X-Amz-Signature=secret-sig&foo=bar";
            let redacted = redact_error_urls(msg);
            assert!(!redacted.contains("secret-sig"));
            assert!(redacted.contains("X-Amz-Signature=[REDACTED]"));
            assert!(redacted.contains("foo=bar"));
        }
    }
}
