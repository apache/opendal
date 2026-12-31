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
use std::fmt::Formatter;
use std::future::Future;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

use http::Request;
use http::Response;

use crate::raw::BoxedFuture;
use crate::raw::RedactedHttpUri;
use crate::raw::oio::ReadStream;
use crate::types::Buffer;
use crate::types::Error;
use crate::types::ErrorKind;
use crate::types::Result;

mod body;
pub use body::HttpBody;
pub use body::HttpBodyStream;

/// A reusable HTTP redirect handled by the transport.
///
/// A transport that supports this extension may return it with a response after
/// following redirects. Services can copy it into later request extensions to
/// reuse that destination while keeping the original request URI for diagnostics.
/// The transport must send to the destination and apply its redirect credential
/// policy, including credentials supplied by client defaults.
///
/// Only the transport should use the original as a request URI.
/// Services may inspect it to determine whether reuse is valid, but must use
/// the redacted representation for diagnostics. This extension alone does not
/// establish that the original path still selects the same object. Transports
/// that do not support reusable redirects must not return it.
#[derive(Clone)]
pub struct HttpRedirect(RedactedHttpUri);

impl HttpRedirect {
    /// Record a destination that this transport can reuse.
    pub fn new(uri: http::Uri) -> Self {
        Self(RedactedHttpUri::new(uri.to_string()))
    }

    /// Return the original destination, including any credentials it contains.
    pub fn original_uri(&self) -> &str {
        self.0.original_uri()
    }

    /// Return the destination with recognized credentials masked for diagnostics.
    pub fn redacted_uri(&self) -> &str {
        self.0.redacted_uri()
    }
}

impl Debug for HttpRedirect {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("HttpRedirect")
            .field(&self.redacted_uri())
            .finish()
    }
}

static DEFAULT_HTTP_TRANSPORTER: OnceLock<HttpTransporter> = OnceLock::new();

/// HTTP transport used by OpenDAL services.
///
/// Implement this trait to provide a custom HTTP backend or to wrap an existing
/// [`HttpTransporter`] and customize request headers for one operator.
/// A transport must support 3xx redirection.
/// It can support [`HttpRedirect`] to let services reuse redirect destinations.
///
/// See [Customize request headers] for examples of reqwest defaults and a
/// transport wrapper that adds a header to read requests.
///
/// [Customize request headers]: crate::docs::performance::http_optimization#customize-request-headers
pub trait HttpTransport: Send + Sync + Unpin + 'static {
    /// Send one exact-length request without following redirects. The service
    /// owns replay and signing. Unsupported transports must not poll the body.
    fn fetch_stream(
        &self,
        _req: Request<HttpBody>,
    ) -> impl Future<Output = Result<Response<HttpBody>>> + crate::raw::MaybeSend {
        async {
            Err(Error::new(
                ErrorKind::Unsupported,
                "transport does not support streaming request bodies",
            ))
        }
    }
    /// Fetch a request and return a streamable [`HttpBody`].
    #[cfg(not(target_arch = "wasm32"))]
    fn fetch(
        &self,
        req: Request<Buffer>,
    ) -> impl Future<Output = Result<Response<HttpBody>>> + Send;

    /// Fetch a request and return a streamable [`HttpBody`].
    #[cfg(target_arch = "wasm32")]
    fn fetch(&self, req: Request<Buffer>) -> impl Future<Output = Result<Response<HttpBody>>>;
}

/// Object-safe version of [`HttpTransport`].
pub(crate) trait HttpTransportDyn: Send + Sync + Unpin + 'static {
    /// Fetch a request through a boxed future.
    fn fetch_dyn(&self, req: Request<Buffer>) -> BoxedFuture<'_, Result<Response<HttpBody>>>;
    fn fetch_stream_dyn(
        &self,
        req: Request<HttpBody>,
    ) -> BoxedFuture<'_, Result<Response<HttpBody>>>;
}

impl<T: HttpTransport + ?Sized> HttpTransportDyn for T {
    fn fetch_dyn(&self, req: Request<Buffer>) -> BoxedFuture<'_, Result<Response<HttpBody>>> {
        Box::pin(self.fetch(req))
    }
    fn fetch_stream_dyn(
        &self,
        req: Request<HttpBody>,
    ) -> BoxedFuture<'_, Result<Response<HttpBody>>> {
        Box::pin(self.fetch_stream(req))
    }
}

/// Type-erased HTTP transport handle.
#[derive(Clone)]
pub struct HttpTransporter {
    inner: Arc<dyn HttpTransportDyn>,
}

impl Debug for HttpTransporter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpTransporter").finish()
    }
}

impl Default for HttpTransporter {
    fn default() -> Self {
        Self::new(DefaultHttpTransport)
    }
}

impl HttpTransporter {
    /// Create a new `HttpTransporter` from an [`HttpTransport`].
    pub fn new(transport: impl HttpTransport) -> Self {
        Self {
            inner: Arc::new(transport),
        }
    }

    pub(crate) fn identity_addr(&self) -> usize {
        Arc::as_ptr(&self.inner).cast::<()>().addr()
    }

    pub(crate) fn downgrade(&self) -> Weak<dyn HttpTransportDyn> {
        Arc::downgrade(&self.inner)
    }

    pub(crate) fn from_arc(inner: Arc<dyn HttpTransportDyn>) -> Self {
        Self { inner }
    }

    /// Install the process-wide default HTTP transport.
    ///
    /// The first installed transport wins. Later calls are ignored.
    ///
    /// The `opendal` facade calls this before `main` when
    /// `auto-register-services` and a default HTTP transport feature are enabled.
    /// Applications that need to install their own process-wide default should
    /// disable `auto-register-services`. This does not affect transports
    /// configured directly on an operator.
    pub fn install_default(transport: impl HttpTransport) {
        let _ = DEFAULT_HTTP_TRANSPORTER.set(Self::new(transport));
    }

    /// Send a request and consume the response body into a [`Buffer`].
    pub async fn send(&self, req: Request<Buffer>) -> Result<Response<Buffer>> {
        let (parts, mut body) = self.fetch(req).await?.into_parts();
        let buffer = body.read_all().await?;
        Ok(Response::from_parts(parts, buffer))
    }

    /// Fetch a request and return a streamable [`HttpBody`].
    ///
    /// Mark credential headers as sensitive for diagnostics without changing
    /// their values.
    pub async fn fetch(&self, mut req: Request<Buffer>) -> Result<Response<HttpBody>> {
        Self::mark_sensitive(&mut req);
        Self::prepare_response(self.inner.fetch_dyn(req).await?)
    }

    /// Send one streaming request and return its response stream.
    pub async fn fetch_stream(&self, mut req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        Self::mark_sensitive(&mut req);
        Self::prepare_response(self.inner.fetch_stream_dyn(req).await?)
    }

    /// Send one streaming request and collect only the response body.
    pub async fn send_stream(&self, req: Request<HttpBody>) -> Result<Response<Buffer>> {
        let (parts, mut body) = self.fetch_stream(req).await?.into_parts();
        Ok(Response::from_parts(parts, body.read_all().await?))
    }

    fn mark_sensitive<T>(req: &mut Request<T>) {
        // Mark credentials at the shared boundary before any transport wrapper
        // formats the request. Values on the wire remain unchanged.
        for (name, value) in req.headers_mut() {
            if matches!(
                name.as_str(),
                "authorization" | "proxy-authorization" | "cookie" | "cookie2"
            ) {
                value.set_sensitive(true);
            }
        }
    }
    fn prepare_response(mut resp: Response<HttpBody>) -> Result<Response<HttpBody>> {
        for (name, value) in resp.headers_mut() {
            if matches!(
                name.as_str(),
                "set-cookie" | "www-authenticate" | "proxy-authenticate"
            ) {
                value.set_sensitive(true);
            }
        }
        let (mut parts, body) = resp.into_parts();
        RedactedHttpUri::from_response_location(&mut parts);
        Ok(Response::from_parts(parts, body))
    }
}

impl HttpTransport for HttpTransporter {
    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        HttpTransporter::fetch_stream(self, req).await
    }
    #[cfg(not(target_arch = "wasm32"))]
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        HttpTransporter::fetch(self, req).await
    }

    #[cfg(target_arch = "wasm32")]
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        HttpTransporter::fetch(self, req).await
    }
}

#[derive(Debug)]
struct DefaultHttpTransport;

impl HttpTransport for DefaultHttpTransport {
    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        DEFAULT_HTTP_TRANSPORTER
            .get()
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "default HTTP transport is not installed",
                )
            })?
            .fetch_stream(req)
            .await
    }
    #[cfg(not(target_arch = "wasm32"))]
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        fetch_with_default_transport(req).await
    }

    #[cfg(target_arch = "wasm32")]
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        fetch_with_default_transport(req).await
    }
}

async fn fetch_with_default_transport(req: Request<Buffer>) -> Result<Response<HttpBody>> {
    match DEFAULT_HTTP_TRANSPORTER.get() {
        Some(transport) => transport.fetch(req).await,
        None => Err(Error::new(
            ErrorKind::ConfigInvalid,
            "default HTTP transport is not installed",
        )
        .with_operation("HttpTransporter::default")
        .with_context(
            "advice",
            "call HttpTransporter::install_default before using HTTP services",
        )),
    }
}
