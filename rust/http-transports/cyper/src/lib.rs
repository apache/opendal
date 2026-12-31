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

use std::cell::RefCell;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker, ready};

use asyncband::oneshot;
use bytes::Bytes;
use compio::runtime::Runtime;
use futures_core::Stream;
use http::Request;
use http::Response;
use http::StatusCode;
use opendal_core::Buffer;
use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::HttpBody;
use opendal_core::HttpBodyStream;
use opendal_core::HttpTransport;
use opendal_core::Result;
use opendal_core::raw::RedactedHttpUri;
use opendal_core::raw::parse_content_encoding;
use opendal_core::raw::parse_content_length;

thread_local! {
    static UPLOAD_CLIENT: RefCell<Option<(Waker, cyper::Client)>> = const { RefCell::new(None) };
    static CLIENT: RefCell<Option<(Waker, cyper::Client)>> = const { RefCell::new(None) };
}

/// A Cyper-backed HTTP transport for Compio runtimes.
///
/// Requests must start inside an active Compio runtime. The runtime that
/// starts a request owns its response stream and must keep running while the
/// response is consumed. The returned body can be read or dropped from any thread.
#[derive(Clone, Copy, Debug, Default)]
pub struct CyperTransport {
    _private: (),
}

impl CyperTransport {
    /// Create a Cyper transport.
    pub fn new() -> Self {
        Self::default()
    }
}

impl HttpTransport for CyperTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        send(
            req.map(|body| {
                if body.is_empty() {
                    None
                } else {
                    Some(cyper::Body::from(body.to_bytes()))
                }
            }),
            false,
        )
        .await
    }
    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        send(
            req.map(|body| {
                Some(cyper::Body::stream(UploadStream {
                    body: body.into_stream(),
                    current: Buffer::new(),
                }))
            }),
            true,
        )
        .await
    }
}

struct UploadStream {
    body: Box<dyn HttpBodyStream>,
    current: Buffer,
}

impl Stream for UploadStream {
    type Item = cyper::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some(chunk) = self.current.next() {
                return Poll::Ready(Some(Ok(chunk)));
            }
            match ready!(self.body.poll_next(cx)) {
                Some(Ok(buf)) => self.current = buf,
                Some(Err(err)) => {
                    let err = cyper::Error::System(std::io::Error::other(err));
                    return Poll::Ready(Some(Err(err)));
                }
                None => return Poll::Ready(None),
            }
        }
    }
}

type BodyReceiver = async_channel::Receiver<Option<Result<Buffer>>>;

struct ResponseStream {
    rx: Option<Pin<Box<BodyReceiver>>>,
}

impl HttpBodyStream for ResponseStream {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        let Some(rx) = &mut self.rx else {
            return Poll::Ready(None);
        };
        let end = match ready!(rx.as_mut().poll_next(cx)) {
            Some(Some(chunk)) => return Poll::Ready(Some(chunk)),
            Some(None) => None,
            None => Some(Err(Error::new(
                ErrorKind::Unexpected,
                "Compio stopped before the response ended",
            )
            .with_operation("cyper::fetch")
            .set_source(async_channel::RecvError))),
        };
        self.rx = None;
        Poll::Ready(end)
    }
}

async fn send(req: Request<Option<cyper::Body>>, streaming: bool) -> Result<Response<HttpBody>> {
    let (reply, response) = oneshot::channel();
    // Keep the receiver here until headers arrive, then move it into the body.
    // Dropping either the pending request or the body wakes the same closed() future.
    let (tx, rx) = async_channel::bounded(1);
    {
        let runtime = Runtime::try_current().ok_or_else(|| {
            Error::new(ErrorKind::ConfigInvalid, "Cyper requires a Compio runtime")
                .with_operation("cyper::fetch")
        })?;
        let client = client_for_runtime(&runtime, streaming)?;
        runtime
            .spawn(drive_request(client, req, reply, tx))
            .detach();
    }
    let response = response.await.map_err(|err| {
        Error::new(
            ErrorKind::Unexpected,
            "Compio stopped before response headers",
        )
        .with_operation("cyper::fetch")
        .set_source(err)
    })??;
    Ok(response.map(|size| {
        HttpBody::new(
            ResponseStream {
                rx: Some(Box::pin(rx)),
            },
            size,
        )
    }))
}

fn client_for_runtime(runtime: &Runtime, streaming: bool) -> Result<cyper::Client> {
    let cache = if streaming { &UPLOAD_CLIENT } else { &CLIENT };
    cache.with_borrow_mut(|cached| {
        // A different runtime on this thread cannot drive the cached pool's connections.
        let waker = runtime.waker();
        if let Some((owner, client)) = cached
            && owner.will_wake(&waker)
        {
            return Ok(client.clone());
        }

        let builder = cyper::Client::builder();
        let builder = if streaming {
            builder.redirect(cyper::redirect::Policy::none())
        } else {
            builder
        };
        #[cfg(feature = "rustls")]
        let builder = {
            use rustls_platform_verifier::BuilderVerifierExt;
            use std::sync::Arc;

            // Reqwest can enable another Rustls provider in the same executable.
            let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .and_then(BuilderVerifierExt::with_platform_verifier)
            .map_err(|err| {
                Error::new(ErrorKind::ConfigInvalid, "initialize Cyper Rustls client")
                    .with_operation("cyper::fetch")
                    .set_source(err)
            })?
            .with_no_client_auth();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            builder.use_rustls(Arc::new(config))
        };
        let client = builder.build().map_err(|err| {
            Error::new(ErrorKind::ConfigInvalid, "initialize Cyper client")
                .with_operation("cyper::fetch")
                .set_source(err)
        })?;
        *cached = Some((waker, client.clone()));
        Ok(client)
    })
}

async fn drive_request(
    client: cyper::Client,
    req: Request<Option<cyper::Body>>,
    reply: oneshot::Sender<Result<Response<Option<u64>>>>,
    tx: async_channel::Sender<Option<Result<Buffer>>>,
) {
    let mut closed = pin!(tx.closed());
    let mut forward = pin!(async {
        let uri = req.uri().clone();
        let (headers, stream) = match fetch(&client, req).await {
            Ok(response) => response,
            Err(err) => {
                let _ = reply.send(Err(err));
                return;
            }
        };
        if reply.send(Ok(headers)).is_err() {
            return;
        }

        // Only the runtime task owns the Cyper stream. The bounded channel applies backpressure.
        {
            let mut stream = pin!(stream);
            while let Some(item) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
                let item = match item {
                    Ok(chunk) if chunk.is_empty() => continue,
                    Ok(chunk) => Ok(Buffer::from(chunk)),
                    Err(err) => Err(with_request_error(
                        Error::new(ErrorKind::Unexpected, "read data from http response")
                            .with_operation("cyper::fetch")
                            .with_temporary(is_temporary_error(&err)),
                        &uri,
                        err,
                    )),
                };
                let failed = item.is_err();
                if tx.send(Some(item)).await.is_err() {
                    return;
                }
                if failed {
                    break;
                }
            }
        }
        // Send EOF after releasing the stream to distinguish completion from runtime shutdown.
        let _ = tx.send(None).await;
    });
    poll_fn(|cx| {
        if closed.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        forward.as_mut().poll(cx)
    })
    .await;
}

async fn fetch(
    client: &cyper::Client,
    req: Request<Option<cyper::Body>>,
) -> Result<(
    Response<Option<u64>>,
    impl Stream<Item = cyper::Result<Bytes>>,
)> {
    // Uri stores all string-like data in `Bytes`, so this clone is cheap.
    let uri = req.uri().clone();
    let is_head = req.method() == http::Method::HEAD;
    let (parts, body) = req.into_parts();

    let mut req_builder = client
        .request(parts.method, uri.to_string())
        .map_err(|err| {
            with_request_error(
                Error::new(ErrorKind::Unexpected, "request url is invalid")
                    .with_operation("cyper::fetch"),
                &uri,
                err,
            )
        })?
        .headers(parts.headers)
        .version(parts.version);

    if let Some(body) = body {
        req_builder = req_builder.body(body);
    }

    let mut resp = client.execute(req_builder.build()).await.map_err(|err| {
        with_request_error(
            Error::new(ErrorKind::Unexpected, "send http request")
                .with_operation("cyper::send")
                .with_temporary(is_temporary_error(&err)),
            &uri,
            err,
        )
    })?;

    // RFC 9110 §8.6: HEAD and 304 responses may carry the Content-Length
    // of the selected representation even though they have no body.
    // Encoded bodies also have a different length after decoding.
    let status = resp.status();
    let is_bodyless = is_head || status == StatusCode::NOT_MODIFIED;
    let content_length = if is_bodyless || parse_content_encoding(resp.headers())?.is_some() {
        None
    } else {
        parse_content_length(resp.headers())?
    };

    let mut builder = Response::builder()
        .status(status)
        .version(resp.version())
        .extension(uri);
    *builder.headers_mut().unwrap() = std::mem::take(resp.headers_mut());

    Ok((
        builder
            .body(content_length)
            .expect("response headers are valid"),
        resp.bytes_stream(),
    ))
}

fn with_request_error(error: Error, uri: &http::Uri, mut source: cyper::Error) -> Error {
    if let cyper::Error::InvalidUrl(url) = &mut source {
        url.set_query(None);
        url.set_fragment(None);
        // URLs that cannot carry user information may reject these setters.
        let _ = url.set_password(None);
        let _ = url.set_username("");
        if !url.username().is_empty() || url.password().is_some() {
            return error.set_source(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid URL",
            ));
        }
        return error.with_context("url", url.as_str()).set_source(source);
    }

    error
        .with_context("url", RedactedHttpUri::new(uri.to_string()).redacted_uri())
        .set_source(source)
}

#[inline]
fn is_temporary_error(err: &cyper::Error) -> bool {
    matches!(
        err,
        cyper::Error::Timeout
            | cyper::Error::System(_)
            | cyper::Error::Hyper(_)
            | cyper::Error::HyperClient(_)
    )
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use super::*;

    #[test]
    fn invalid_url_diagnostics_omit_userinfo_query_and_fragment() {
        let uri = "https://request-user-marker@client.invalid/object?view=request-query-marker"
            .parse()
            .unwrap();

        for (invalid_url, diagnostic_url) in [
            (
                "https://source-user-marker:source-pass-marker@storage.invalid/object?view=source-query-marker#source-fragment-marker",
                "https://storage.invalid/object",
            ),
            (
                "file:///object?view=source-query-marker#source-fragment-marker",
                "file:///object",
            ),
        ] {
            let source = cyper::Error::InvalidUrl(invalid_url.parse().unwrap());
            let error = with_request_error(
                Error::new(ErrorKind::Unexpected, "send http request")
                    .with_operation("cyper::send")
                    .with_temporary(is_temporary_error(&source)),
                &uri,
                source,
            );
            assert_eq!(error.kind(), ErrorKind::Unexpected);
            assert!(error.is_permanent());

            let display = error.to_string();
            assert!(display.contains("cyper::send"), "{display}");
            assert!(
                display.contains(&format!("url: {diagnostic_url}")),
                "{display}"
            );
            assert!(matches!(
                error.source().and_then(|source| source.downcast_ref()),
                Some(cyper::Error::InvalidUrl(url)) if url.as_str() == diagnostic_url
            ));

            for layer in
                std::iter::successors(Some(&error as &dyn StdError), |&error| error.source())
            {
                for rendered in [
                    layer.to_string(),
                    format!("{layer:?}"),
                    format!("{layer:#?}"),
                ] {
                    for marker in [
                        "request-user-marker",
                        "request-query-marker",
                        "source-user-marker",
                        "source-pass-marker",
                        "source-query-marker",
                        "source-fragment-marker",
                    ] {
                        assert!(!rendered.contains(marker), "{rendered}");
                    }
                }
            }
        }
    }

    #[test]
    fn timeout_keeps_temporary_status_and_request_context() {
        let uri = "https://storage.invalid/object?view=ordinary-value&sig=signature-marker"
            .parse()
            .unwrap();
        let source = cyper::Error::Timeout;
        let error = with_request_error(
            Error::new(ErrorKind::Unexpected, "send http request")
                .with_operation("cyper::send")
                .with_temporary(is_temporary_error(&source)),
            &uri,
            source,
        );

        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(error.is_temporary());
        assert!(matches!(
            error.source().and_then(|source| source.downcast_ref()),
            Some(cyper::Error::Timeout)
        ));
        let display = error.to_string();
        assert!(display.contains("view=ordinary-value"), "{display}");
        assert!(!display.contains("signature-marker"), "{display}");
    }
}
