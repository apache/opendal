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
    use std::fmt::{Debug, Display, Formatter};
    use std::pin::Pin;
    use std::task::{Context, Poll, ready};

    use http::header::{HeaderName, HeaderValue};
    use http::{HeaderMap, Request, Response, StatusCode};
    use js_sys::{Array, Function, Object, Promise, Reflect, Uint8Array};
    use opendal_core::raw::RedactedHttpUri;
    use opendal_core::{Buffer, Error, ErrorKind, HttpBody, HttpBodyStream, HttpTransport, Result};
    use wasm_bindgen::JsCast;
    use wasm_bindgen::JsValue;
    use wasm_bindgen_futures::JsFuture;
    use web_sys::{AbortController, Blob, DomException, Headers, ReadableStreamDefaultReader};

    use crate::shared::{parse_http_uri, redact_error_urls, resolve_content_length};

    /// An HTTP transport backed by an injected JavaScript `FetchHttpTransport` callback.
    ///
    /// The callback is invoked as `(url, init) => Promise<Response>`, where `init`
    /// provides `{ method, headers, signal }` and an optional `body` `Blob`.
    /// Redirect, CORS, and response encoding policy belong to the JavaScript callback,
    /// while each request owns an [`AbortController`] guard moved into [`HttpBody`].
    #[derive(Clone)]
    pub struct WebTransport {
        callback: Function,
    }

    impl Debug for WebTransport {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("WebTransport").finish()
        }
    }

    impl From<Function> for WebTransport {
        fn from(callback: Function) -> Self {
            Self::new(callback)
        }
    }

    impl WebTransport {
        /// Create a new Web transport from a JavaScript `FetchHttpTransport` callback.
        pub fn new(callback: Function) -> Self {
            Self { callback }
        }
    }

    impl HttpTransport for WebTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let uri = req.uri().clone();
            let is_head = req.method() == http::Method::HEAD;
            let (parts, body) = req.into_parts();

            let target = uri.to_string();
            parse_http_uri(&target, &uri)?;

            let headers = Headers::new().map_err(|err| {
                request_error("create request headers", "web::fetch", &uri, false, err)
            })?;
            for (name, value) in &parts.headers {
                let value_str = value.to_str().map_err(|err| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "request header value is not valid UTF-8",
                    )
                    .with_operation("web::fetch")
                    .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
                    .set_source(err)
                })?;
                headers.append(name.as_str(), value_str).map_err(|err| {
                    request_error("append request header", "web::fetch", &uri, false, err)
                })?;
            }

            let controller = AbortController::new().map_err(|err| {
                request_error("create abort controller", "web::fetch", &uri, false, err)
            })?;
            let signal = controller.signal();
            let mut abort_guard = AbortOnDrop::new(controller);

            let init = Object::new();
            set_js_prop(
                &init,
                "method",
                &JsValue::from_str(parts.method.as_str()),
                &uri,
            )?;
            set_js_prop(&init, "headers", headers.as_ref(), &uri)?;
            set_js_prop(&init, "signal", signal.as_ref(), &uri)?;

            if !body.is_empty() {
                // Wrap chunks in a `Blob` so safe redirects handled by the JS
                // transport can replay the body without detaching a single
                // `Uint8Array` buffer, and without copying multi-chunk `Buffer`s in Rust.
                let parts = Array::new();
                for chunk in body {
                    parts.push(&Uint8Array::from(chunk.as_ref()));
                }
                let blob = Blob::new_with_u8_array_sequence(&parts).map_err(|err| {
                    request_error("create request body blob", "web::fetch", &uri, false, err)
                })?;
                set_js_prop(&init, "body", blob.as_ref(), &uri)?;
            }

            let promise = self
                .callback
                .call2(&JsValue::NULL, &JsValue::from_str(&target), init.as_ref())
                .and_then(|value| value.dyn_into::<Promise>())
                .map_err(|err| {
                    let temporary = is_temporary_js_error(&err);
                    abort_guard.disarm();
                    request_error("invoke fetch transport", "web::fetch", &uri, temporary, err)
                })?;

            let resp_value = JsFuture::from(promise).await.map_err(|err| {
                let temporary = is_temporary_js_error(&err);
                abort_guard.disarm();
                request_error("send http request", "web::send", &uri, temporary, err)
            })?;

            let resp: web_sys::Response = resp_value.dyn_into().map_err(|err| {
                abort_guard.disarm();
                request_error(
                    "unexpected fetch transport return value",
                    "web::fetch",
                    &uri,
                    false,
                    err,
                )
            })?;

            let status = StatusCode::from_u16(resp.status()).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "invalid http status code")
                    .with_operation("web::fetch")
                    .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
                    .set_source(err)
            })?;

            let mut hr = Response::builder().status(status).extension(uri.clone());
            copy_response_headers(&resp.headers(), hr.headers_mut().unwrap(), &uri)?;

            let content_length =
                resolve_content_length(is_head, status, hr.headers_ref().unwrap())?;

            let Some(stream) = resp.body() else {
                abort_guard.disarm();
                let bs = HttpBody::new(EmptyStream, content_length);
                return Ok(hr.body(bs).expect("response must build succeed"));
            };

            let reader: ReadableStreamDefaultReader =
                stream.get_reader().dyn_into().map_err(|err| {
                    request_error(
                        "create response body reader",
                        "web::fetch",
                        &uri,
                        false,
                        err.into(),
                    )
                })?;

            let body_stream = WebBodyStream {
                state: Some(BodyState {
                    reader,
                    pending: None,
                    abort_guard,
                    uri,
                }),
            };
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

    struct EmptyStream;

    impl HttpBodyStream for EmptyStream {
        fn poll_next(&mut self, _: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
            Poll::Ready(None)
        }
    }

    struct WebBodyStream {
        state: Option<BodyState>,
    }

    impl HttpBodyStream for WebBodyStream {
        fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
            let Some(state) = &mut self.state else {
                return Poll::Ready(None);
            };
            let next = ready!(state.poll_chunk(cx));
            if !matches!(next, Ok(Some(_))) {
                // Drop the guard immediately on failure. EOF disarms it first.
                self.state = None;
            }
            Poll::Ready(next.transpose())
        }
    }

    struct BodyState {
        reader: ReadableStreamDefaultReader,
        pending: Option<JsFuture>,
        abort_guard: AbortOnDrop,
        uri: http::Uri,
    }

    impl BodyState {
        fn poll_chunk(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Buffer>>> {
            loop {
                let read = self
                    .pending
                    .get_or_insert_with(|| JsFuture::from(self.reader.read()));
                let result = ready!(Pin::new(read).poll(cx));
                self.pending = None;
                let result = result.map_err(|err| {
                    request_error(
                        "read data from http response",
                        "web::fetch",
                        &self.uri,
                        is_temporary_js_error(&err),
                        err,
                    )
                })?;

                let done = Reflect::get(&result, &JsValue::from_str("done")).map_err(|err| {
                    request_error(
                        "read response stream state",
                        "web::fetch",
                        &self.uri,
                        false,
                        err,
                    )
                })?;
                if done.as_bool().unwrap_or(false) {
                    self.abort_guard.disarm();
                    self.reader.release_lock();
                    return Poll::Ready(Ok(None));
                }

                let value = Reflect::get(&result, &JsValue::from_str("value")).map_err(|err| {
                    request_error(
                        "read response stream chunk",
                        "web::fetch",
                        &self.uri,
                        false,
                        err,
                    )
                })?;
                if value.is_undefined() || value.is_null() {
                    continue;
                }
                let chunk = value.dyn_into::<Uint8Array>().map_err(|err| {
                    request_error(
                        "response chunk is not Uint8Array",
                        "web::fetch",
                        &self.uri,
                        false,
                        err,
                    )
                })?;
                if chunk.byte_length() == 0 {
                    continue;
                }
                return Poll::Ready(Ok(Some(Buffer::from(chunk.to_vec()))));
            }
        }
    }

    #[derive(Debug)]
    struct JsErrorMessage(String);

    impl Display for JsErrorMessage {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }

    impl std::error::Error for JsErrorMessage {}

    fn set_js_prop(obj: &Object, key: &str, value: &JsValue, uri: &http::Uri) -> Result<()> {
        Reflect::set(obj.as_ref(), &JsValue::from_str(key), value)
            .map(|_| ())
            .map_err(|err| request_error("build fetch request init", "web::fetch", uri, false, err))
    }

    fn copy_response_headers(src: &Headers, dst: &mut HeaderMap, uri: &http::Uri) -> Result<()> {
        let iter = js_sys::try_iter(src)
            .map_err(|err| {
                request_error("iterate response headers", "web::fetch", uri, false, err)
            })?
            .ok_or_else(|| {
                Error::new(ErrorKind::Unexpected, "response headers are not iterable")
                    .with_operation("web::fetch")
                    .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
            })?;

        for entry in iter {
            let pair = entry
                .and_then(|value| value.dyn_into::<Array>())
                .map_err(|err| {
                    request_error("read response header entry", "web::fetch", uri, false, err)
                })?;
            let Some(name) = pair.get(0).as_string() else {
                continue;
            };
            let Some(value) = pair.get(1).as_string() else {
                continue;
            };

            let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "response header name is invalid")
                    .with_operation("web::fetch")
                    .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
                    .set_source(err)
            })?;
            let header_value = HeaderValue::from_bytes(value.as_bytes()).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "response header value is invalid")
                    .with_operation("web::fetch")
                    .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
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
            .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
            .with_temporary(temporary)
            .set_source(JsErrorMessage(format_js_error(&err)))
    }
}

#[cfg(target_arch = "wasm32")]
pub use wasm::WebTransport;

#[cfg(any(target_arch = "wasm32", test))]
mod shared {
    use http::{HeaderMap, StatusCode, Uri};
    use opendal_core::raw::{RedactedHttpUri, parse_content_encoding, parse_content_length};
    use opendal_core::{Error, ErrorKind, Result};

    pub(crate) fn parse_http_uri(target: &str, context_uri: &Uri) -> Result<Uri> {
        let parsed = target.parse::<Uri>().map_err(|err| {
            Error::new(ErrorKind::Unexpected, "request url is invalid")
                .with_operation("web::fetch")
                .with_context(
                    "url",
                    RedactedHttpUri::new(context_uri.to_string()).redacted_uri(),
                )
                .set_source(err)
        })?;
        let Some(scheme) = parsed.scheme_str() else {
            return Err(Error::new(ErrorKind::Unexpected, "request url is invalid")
                .with_operation("web::fetch")
                .with_context(
                    "url",
                    RedactedHttpUri::new(context_uri.to_string()).redacted_uri(),
                ));
        };
        let is_http = scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https");
        let has_host = parsed
            .authority()
            .is_some_and(|authority| !authority.host().is_empty());
        if !is_http || !has_host {
            return Err(Error::new(ErrorKind::Unexpected, "request url is invalid")
                .with_operation("web::fetch")
                .with_context(
                    "url",
                    RedactedHttpUri::new(context_uri.to_string()).redacted_uri(),
                ));
        }
        Ok(parsed)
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
        while let Some(pos) = [rest.find("http://"), rest.find("https://")]
            .into_iter()
            .flatten()
            .min()
        {
            let (prefix, after) = rest.split_at(pos);
            out.push_str(prefix);
            let end = after
                .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ']' | '>'))
                .unwrap_or(after.len());
            let (raw_url, tail) = after.split_at(end);
            out.push_str(RedactedHttpUri::new(raw_url).redacted_uri());
            rest = tail;
        }
        out.push_str(rest);
        out
    }

    #[cfg(test)]
    mod tests {
        use http::HeaderValue;
        use http::header::{CONTENT_ENCODING, CONTENT_LENGTH};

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
        }

        #[test]
        fn redact_error_urls_masks_signed_queries_across_mixed_schemes() {
            let msg = "fetch failed https://h/o?X-Amz-Signature=SECRET (http://other/path?access_token=TOKEN)";
            let redacted = redact_error_urls(msg);
            assert!(!redacted.contains("SECRET"));
            assert!(!redacted.contains("TOKEN"));
            assert!(redacted.contains("https://h/o?X-Amz-Signature=[REDACTED]"));
            assert!(redacted.contains("http://other/path?access_token=[REDACTED]"));
        }
    }
}
