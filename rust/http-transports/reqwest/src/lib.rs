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

use std::error::Error as _;
use std::fmt::{Debug, Formatter};
use std::mem;
use std::pin::Pin;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use futures_core::Stream;
use http::Request;
use http::Response;
use http::StatusCode;
use opendal_core::Buffer;
use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::HttpBody;
use opendal_core::HttpBodyStream;
use opendal_core::HttpRedirect;
use opendal_core::HttpTransport;
use opendal_core::HttpTransporter;
use opendal_core::Result;
use opendal_core::raw::RedactedHttpUri;
use opendal_core::raw::parse_content_encoding;
use opendal_core::raw::parse_content_length;

mod config;

pub use config::register_http_context;

static DEFAULT_CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
static DEFAULT_CLIENT_INIT: Mutex<()> = Mutex::new(());

/// An HTTP transport backed by [`reqwest::Client`].
///
/// The default transport shares a client initialized on the first request.
/// Install a process-wide Rustls crypto provider before the first request if
/// reqwest requires one. With panic unwinding enabled, the configured panic
/// hook runs before OpenDAL converts the missing-provider panic to
/// [`ErrorKind::ConfigInvalid`]. The same transport can initialize its client
/// after provider installation. A `panic = "abort"` build aborts if reqwest
/// panics because the provider is missing.
///
/// # Tokio runtimes
///
/// On native targets, all default transports in a process share two clients: one
/// for buffered and one for streaming request bodies. Each client pools its
/// connections, and a connection depends on the Tokio runtime that opened it. If
/// that runtime shuts down or nothing drives it, a request that reuses the
/// connection can fail or stall, even if the request runs on another runtime.
///
/// Run all requests that share the default clients on one long-lived runtime
/// that keeps making progress. A current-thread runtime only makes progress
/// while a thread is inside its `block_on`. Creating another operator or default
/// transport does not isolate the connection pools.
///
/// If you need several runtimes, build separate clients for each one:
///
/// - Pass a new [`reqwest::Client`] to [`ReqwestTransport::new`]. Clones of a
///   client share its pool. This transport does not support streaming request
///   bodies.
/// - Load a separate operator with at least one `context.http.*` option listed in
///   [`register_http_context`]. It builds its own clients for buffered and
///   streaming request bodies.
#[derive(Clone, Default)]
pub struct ReqwestTransport {
    client: Option<reqwest::Client>,
    #[cfg(not(target_arch = "wasm32"))]
    stream_client: Option<reqwest::Client>,
}

impl Debug for ReqwestTransport {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReqwestTransport").finish()
    }
}

impl From<reqwest::Client> for ReqwestTransport {
    fn from(client: reqwest::Client) -> Self {
        Self::new(client)
    }
}

impl ReqwestTransport {
    /// Create a new transport from a [`reqwest::Client`].
    ///
    /// A supplied client has an opaque redirect policy, so streaming request
    /// bodies return [`ErrorKind::Unsupported`]. Use the default transport or
    /// the HTTP context for single-hop streaming requests.
    pub fn new(client: reqwest::Client) -> Self {
        Self {
            client: Some(client),
            #[cfg(not(target_arch = "wasm32"))]
            stream_client: None,
        }
    }

    fn client(&self) -> Result<&reqwest::Client> {
        if let Some(client) = self.client.as_ref().or_else(|| DEFAULT_CLIENT.get()) {
            return Ok(client);
        }

        // Serialize fallible initialization without caching errors or taking
        // the lock on requests after initialization succeeds.
        let _initializing = DEFAULT_CLIENT_INIT
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(client) = DEFAULT_CLIENT.get() {
            return Ok(client);
        }
        let client = build_client(
            reqwest::Client::builder(),
            "failed to build default reqwest client",
        )?;
        Ok(DEFAULT_CLIENT.get_or_init(|| client))
    }
}

impl HttpTransport for ReqwestTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        // Uri stores all string alike data in `Bytes` which means
        // the clone here is cheap.
        let req = req.map(|body| (!body.is_empty()).then(|| reqwest::Body::from(body.to_bytes())));
        Self::execute(self.client()?, req).await
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        static STREAM_CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
        let client = if let Some(client) = &self.stream_client {
            client
        } else if self.client.is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "custom reqwest clients cannot guarantee single-hop uploads",
            ));
        } else if let Some(client) = STREAM_CLIENT.get() {
            client
        } else {
            let client = build_client(
                reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()),
                "failed to build streaming client",
            )?;
            STREAM_CLIENT.get_or_init(|| client)
        };
        Self::execute(
            client,
            req.map(|body| {
                Some(reqwest::Body::wrap_stream(UploadStream {
                    body: body.into_stream(),
                    current: Buffer::new(),
                }))
            }),
        )
        .await
    }
}

impl ReqwestTransport {
    async fn execute(
        client: &reqwest::Client,
        req: Request<Option<reqwest::Body>>,
    ) -> Result<Response<HttpBody>> {
        let uri = req.uri().clone();
        let is_head = req.method() == http::Method::HEAD;

        let (mut parts, body) = req.into_parts();
        let original = uri.to_string();
        let target = parts
            .extensions
            .get::<HttpRedirect>()
            .map(HttpRedirect::original_uri)
            .unwrap_or(&original);

        let url = reqwest::Url::parse(target).map_err(|err| {
            Error::new(ErrorKind::Unexpected, "request url is invalid")
                .with_operation("reqwest::fetch")
                .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
                .set_source(err)
        })?;

        if parts.extensions.get::<HttpRedirect>().is_some() {
            let original = reqwest::Url::parse(&uri.to_string()).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "original request url is invalid").set_source(err)
            })?;
            if original.origin() != url.origin() {
                // A reused redirect must not gain credentials from client
                // defaults or cookie storage that a normal redirect strips.
                for name in [
                    "authorization",
                    "proxy-authorization",
                    "cookie",
                    "cookie2",
                    "www-authenticate",
                ] {
                    parts.headers.insert(
                        http::header::HeaderName::from_static(name),
                        http::HeaderValue::from_static(""),
                    );
                }
            }
        }

        let mut req_builder = client.request(parts.method, url).headers(parts.headers);

        // Client under wasm doesn't support set version.
        #[cfg(not(target_arch = "wasm32"))]
        {
            req_builder = req_builder.version(parts.version);
        }

        // Don't set body if body is empty.
        if let Some(body) = body {
            req_builder = req_builder.body(body);
        }

        let mut resp = req_builder.send().await.map_err(|err| {
            Error::new(ErrorKind::Unexpected, "send http request")
                .with_operation("reqwest::send")
                .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
                .with_temporary(is_temporary_error(&err))
                .set_source(err.without_url())
        })?;

        // RFC 9110 §8.6: HEAD and 304 responses may carry the Content-Length
        // of the selected representation even though they have no body.
        let status = resp.status();
        let is_bodyless = is_head || status == StatusCode::NOT_MODIFIED;
        let content_length = if is_bodyless || parse_content_encoding(resp.headers())?.is_some() {
            None
        } else {
            parse_content_length(resp.headers())?
        };

        let mut hr = Response::builder()
            .status(status)
            // Insert uri into response extension so that we can fetch
            // it later.
            .extension(uri.clone());

        // Optional metadata must not turn a successful fetch into an error.
        if let Ok(target) = resp.url().as_str().parse::<http::Uri>()
            && target != uri
        {
            let redirect = parts
                .extensions
                .get::<HttpRedirect>()
                .filter(|redirect| redirect.original_uri() == resp.url().as_str())
                .cloned()
                .unwrap_or_else(|| HttpRedirect::new(target));
            hr = hr.extension(redirect);
        }

        // Response builder under wasm doesn't support set version.
        #[cfg(not(target_arch = "wasm32"))]
        {
            hr = hr.version(resp.version());
        }

        // Swap headers directly instead of copy the entire map.
        mem::swap(hr.headers_mut().unwrap(), resp.headers_mut());

        let bs = HttpBody::new(
            ResponseStream {
                stream: Box::pin(resp.bytes_stream()),
                uri,
            },
            content_length,
        );

        let resp = hr.body(bs).expect("response must build succeed");
        Ok(resp)
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct UploadStream {
    body: Box<dyn HttpBodyStream>,
    current: Buffer,
}

#[cfg(not(target_arch = "wasm32"))]
impl Stream for UploadStream {
    type Item = Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(chunk) = self.current.next() {
                return Poll::Ready(Some(Ok(chunk)));
            }
            match ready!(self.body.poll_next(cx)) {
                Some(Ok(buf)) => self.current = buf,
                Some(Err(err)) => return Poll::Ready(Some(Err(err))),
                None => return Poll::Ready(None),
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
type ByteStream = dyn Stream<Item = reqwest::Result<Bytes>> + Send + Sync;
#[cfg(target_arch = "wasm32")]
type ByteStream = dyn Stream<Item = reqwest::Result<Bytes>>;

struct ResponseStream {
    stream: Pin<Box<ByteStream>>,
    uri: http::Uri,
}

impl HttpBodyStream for ResponseStream {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        loop {
            match ready!(self.stream.as_mut().poll_next(cx)) {
                Some(Ok(chunk)) if chunk.is_empty() => continue,
                Some(Ok(chunk)) => return Poll::Ready(Some(Ok(Buffer::from(chunk)))),
                Some(Err(err)) => {
                    let err = Error::new(ErrorKind::Unexpected, "read data from http response")
                        .with_operation("reqwest::fetch")
                        .with_context(
                            "url",
                            RedactedHttpUri::new(self.uri.to_string()).redacted_uri(),
                        )
                        .with_temporary(is_temporary_error(&err))
                        .set_source(err.without_url());
                    return Poll::Ready(Some(Err(err)));
                }
                None => return Poll::Ready(None),
            }
        }
    }
}

/// Install the process-wide default reqwest transport.
///
/// The reqwest client is initialized when the transport handles its first
/// request.
#[doc(hidden)]
pub fn install_default() {
    HttpTransporter::install_default(ReqwestTransport::default());
}

fn build_client(
    builder: reqwest::ClientBuilder,
    error_message: &'static str,
) -> Result<reqwest::Client> {
    // Reqwest selects TLS from its unified Cargo features, which may include
    // features enabled by other crates. Let it select the backend and provider.
    // Reqwest 0.13 panics here if its Rustls backend needs an installed provider.
    #[cfg(all(not(target_arch = "wasm32"), panic = "unwind"))]
    let client = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| builder.build())) {
        Ok(result) => result,
        Err(payload) => {
            let message = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
            if message.is_some_and(|message| {
                message.starts_with(
                    "No rustls crypto provider is configured. \
                     When using the `rustls-no-provider` feature",
                )
            }) {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "reqwest requires a Rustls crypto provider. Install a process-wide provider \
                     or enable the rustls or native-tls transport feature",
                ));
            }
            std::panic::resume_unwind(payload);
        }
    };
    #[cfg(any(target_arch = "wasm32", panic = "abort"))]
    let client = builder.build();

    // Only match fixed diagnostics. The underlying error may include client configuration.
    client.map_err(|err| {
        let source = err.source().map(ToString::to_string);
        match source.as_deref() {
            Some("rustls-platform-verifier could not load extra certs") => Error::new(
                ErrorKind::Unsupported,
                "additional HTTP CA certificates are unavailable on this target",
            )
            .with_context("option", "ca_path"),
            // Rustls defers DER decoding until the verifier is built.
            Some(reason) if reason.starts_with("invalid peer certificate:") => Error::new(
                ErrorKind::ConfigInvalid,
                "invalid HTTP CA bundle",
            )
            .with_context("option", "ca_path"),
            Some("unexpected error: No CA certificates were loaded from the system") => Error::new(
                ErrorKind::Unexpected,
                format!(
                    "{error_message}. No system CA certificates were loaded. Install a system CA bundle \
                     (for example, ca-certificates) or check SSL_CERT_FILE and SSL_CERT_DIR if set"
                ),
            ),
            _ => Error::new(ErrorKind::Unexpected, error_message),
        }
    })
}

#[inline]
fn is_temporary_error(err: &reqwest::Error) -> bool {
    // error sending request
    err.is_request()||
    // request or response body error
    err.is_body() ||
    // error decoding response body, for example, connection reset.
    err.is_decode()
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn install_default_does_not_require_a_runtime() {
        install_default();
    }

    #[cfg(any(feature = "rustls", feature = "native-tls"))]
    #[test]
    fn default_transports_share_client() {
        let first = ReqwestTransport::default();
        let second = ReqwestTransport::default();
        assert!(std::ptr::eq(
            first.client().unwrap(),
            second.client().unwrap()
        ));
    }

    #[cfg(all(target_os = "linux", feature = "rustls"))]
    #[test]
    fn reports_missing_system_ca_certificates() {
        const CHILD: &str = "OPENDAL_TEST_MISSING_CA_CERTIFICATES";
        // Isolate CA overrides from the other tests that build clients.
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::reports_missing_system_ca_certificates"])
                .env(CHILD, "1")
                .env("SSL_CERT_FILE", "/dev/null")
                .env_remove("SSL_CERT_DIR")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let error = build_client(
            reqwest::Client::builder().tls_backend_rustls(),
            "failed to build default reqwest client",
        )
        .unwrap_err();
        assert!(
            error
                .message()
                .contains("No system CA certificates were loaded"),
            "{error}"
        );
        assert!(error.message().contains("ca-certificates"), "{error}");
        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(!error.is_temporary());
        assert!(std::error::Error::source(&error).is_none());
    }

    #[test]
    fn other_client_build_errors_keep_the_generic_diagnostic() {
        let message = "failed to build reqwest client for HTTP context";
        let error = build_client(
            reqwest::Client::builder().user_agent("private-test-value\n"),
            message,
        )
        .unwrap_err();
        assert_eq!(error.message(), message);
        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(!error.is_temporary());
        assert!(std::error::Error::source(&error).is_none());
    }

    #[test]
    fn debug_omits_default_header_values() {
        crate::common::install_test_provider();

        let mut headers = http::HeaderMap::new();
        headers.insert(
            "x-api-key",
            http::HeaderValue::from_static("private-test-value"),
        );
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .build()
            .unwrap();
        let transport = ReqwestTransport::from(client);
        assert!(!format!("{transport:?}").contains("private-test-value"));
    }
}
