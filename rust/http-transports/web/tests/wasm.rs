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

#![cfg(target_arch = "wasm32")]

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::header::AUTHORIZATION;
use http::{Method, Request, StatusCode};
use js_sys::{Function, Promise};
use opendal_core::raw::oio::ReadStream;
use opendal_core::{Buffer, ErrorKind, HttpRedirect, HttpTransporter};
use opendal_http_transport_web::WebTransport;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_test::wasm_bindgen_test;

#[wasm_bindgen(inline_js = r#"
function loadBuiltin(name) {
  if (typeof process !== 'undefined' && typeof process.getBuiltinModule === 'function') {
    return process.getBuiltinModule(name);
  }
  if (typeof globalThis.require === 'function') {
    return globalThis.require(name);
  }
  throw new Error(`Node builtin module '${name}' is unavailable in this wasm test runtime`);
}

export function make_fetch_callback(redirectPolicy) {
  return (url, init) => {
    if ('redirect' in init) {
      return Promise.reject(new Error('Rust WebTransport must not set init.redirect'));
    }
    const method = (init.method || 'GET').toUpperCase();
    let redirect = redirectPolicy;
    if (redirect === 'safe-only') {
      redirect = method === 'GET' || method === 'HEAD' ? 'follow' : 'error';
    }
    return fetch(url, { ...init, redirect });
  };
}

export async function start_test_server() {
  const http = loadBuiltin('http');
  const zlib = loadBuiltin('zlib');

  let abortResolve = null;
  let aborted = false;
  let lastRequest = null;

  const markAborted = () => {
    aborted = true;
    if (abortResolve) {
      const resolve = abortResolve;
      abortResolve = null;
      resolve(true);
    }
  };

  const server = http.createServer((req, res) => {
    const parsedUrl = new URL(req.url, 'http://127.0.0.1');
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('aborted', markAborted);
    res.on('close', () => {
      if (!res.writableEnded) {
        markAborted();
      }
    });

    req.on('end', () => {
      const body = Buffer.concat(chunks).toString('utf8');
      lastRequest = {
        method: req.method,
        path: parsedUrl.pathname,
        headers: req.headers,
        body,
      };

      if (parsedUrl.pathname === '/stream') {
        res.writeHead(200, { 'Content-Type': 'text/plain', 'Content-Length': '11' });
        res.write('hello ');
        setTimeout(() => {
          if (!res.destroyed) {
            res.end('world');
          }
        }, 20);
        return;
      }

      if (parsedUrl.pathname === '/echo') {
        const payload = JSON.stringify(lastRequest);
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'X-Test-Echo': 'ok',
        });
        res.end(payload);
        return;
      }

      if (parsedUrl.pathname === '/head-len') {
        res.writeHead(200, { 'Content-Length': '128' });
        res.end();
        return;
      }

      if (parsedUrl.pathname === '/not-modified') {
        res.writeHead(304, { 'Content-Length': '128' });
        res.end();
        return;
      }

      if (parsedUrl.pathname === '/gzip') {
        const compressed = zlib.gzipSync(Buffer.from('compressed payload'));
        res.writeHead(200, {
          'Content-Encoding': 'gzip',
          'Content-Length': String(compressed.length),
        });
        res.end(compressed);
        return;
      }

      if (parsedUrl.pathname === '/truncated') {
        res.writeHead(200, { 'Content-Length': '10' });
        res.write('ab', () => {
          setTimeout(() => res.socket && res.socket.destroy(), 10);
        });
        return;
      }

      if (parsedUrl.pathname === '/redirect-307') {
        const target = parsedUrl.searchParams.get('target');
        res.writeHead(307, { Location: target, 'Content-Length': '0' });
        res.end();
        return;
      }

      if (parsedUrl.pathname === '/stall-headers') {
        return;
      }

      if (parsedUrl.pathname === '/stall-body') {
        res.writeHead(200, { 'Content-Type': 'text/plain' });
        res.write('first');
        return;
      }

      res.writeHead(404);
      res.end('not found');
    });
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  const baseUrl = `http://127.0.0.1:${address.port}`;

  return {
    url: () => baseUrl,
    last_request_json: () => JSON.stringify(lastRequest),
    wait_for_abort: (timeoutMs) => {
      if (aborted) {
        return Promise.resolve(true);
      }
      return new Promise((resolve) => {
        const timer = setTimeout(() => {
          abortResolve = null;
          resolve(false);
        }, timeoutMs);
        abortResolve = (value) => {
          clearTimeout(timer);
          resolve(value);
        };
      });
    },
    stop: async () => {
      if (typeof server.closeAllConnections === 'function') {
        server.closeAllConnections();
      }
      await new Promise((resolve) => server.close(() => resolve()));
    },
  };
}

export async function closed_local_url() {
  const http = loadBuiltin('http');
  const server = http.createServer((_req, res) => res.end());
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  await new Promise((resolve) => server.close(() => resolve()));
  return `http://127.0.0.1:${port}`;
}

export function sleep_ms(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
"#)]
extern "C" {
    type TestServer;

    fn make_fetch_callback(redirect_policy: &str) -> Function;

    #[wasm_bindgen(catch)]
    async fn start_test_server() -> Result<JsValue, JsValue>;

    #[wasm_bindgen(method)]
    fn url(this: &TestServer) -> String;

    #[wasm_bindgen(method)]
    fn last_request_json(this: &TestServer) -> String;

    #[wasm_bindgen(method)]
    fn wait_for_abort(this: &TestServer, timeout_ms: u32) -> Promise;

    #[wasm_bindgen(method)]
    fn stop(this: &TestServer) -> Promise;

    #[wasm_bindgen(catch)]
    async fn closed_local_url() -> Result<JsValue, JsValue>;

    fn sleep_ms(ms: u32) -> Promise;
}

async fn join<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let mut a = pin!(a);
    let mut b = pin!(b);
    let mut left = None;
    let mut right = None;
    poll_fn(|cx| {
        if left.is_none()
            && let Poll::Ready(value) = a.as_mut().poll(cx)
        {
            left = Some(value);
        }
        if right.is_none()
            && let Poll::Ready(value) = b.as_mut().poll(cx)
        {
            right = Some(value);
        }
        if left.is_some() && right.is_some() {
            Poll::Ready((left.take().unwrap(), right.take().unwrap()))
        } else {
            Poll::Pending
        }
    })
    .await
}

struct ServerGuard(TestServer);

impl ServerGuard {
    async fn start() -> Self {
        let val = start_test_server().await.expect("start local HTTP server");
        Self(val.unchecked_into())
    }

    fn url(&self) -> String {
        self.0.url()
    }

    fn last_request_json(&self) -> String {
        self.0.last_request_json()
    }

    async fn wait_for_abort(&self, timeout_ms: u32) -> bool {
        JsFuture::from(self.0.wait_for_abort(timeout_ms))
            .await
            .expect("wait_for_abort")
            .as_bool()
            .unwrap_or(false)
    }

    async fn stop(self) {
        let _ = JsFuture::from(self.0.stop()).await;
    }
}

fn transport_with_policy(redirect_policy: &str) -> HttpTransporter {
    HttpTransporter::new(WebTransport::new(make_fetch_callback(redirect_policy)))
}

#[wasm_bindgen_test]
async fn streams_response_body_chunks() {
    let server = ServerGuard::start().await;
    let req = Request::get(format!("{}/stream", server.url()))
        .body(Buffer::new())
        .unwrap();

    let resp = transport_with_policy("safe-only").fetch(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let mut body = resp.into_body();
    let first = body.read().await.unwrap();
    assert_eq!(first.to_bytes().as_ref(), b"hello ");

    let rest = body.read_all().await.unwrap();
    assert_eq!(rest.to_bytes().as_ref(), b"world");

    server.stop().await;
}

#[wasm_bindgen_test]
async fn sends_method_headers_and_multichunk_body() {
    let server = ServerGuard::start().await;
    let body = Buffer::from(vec![
        Bytes::from_static(b"part1-"),
        Bytes::from_static(b"part2"),
    ]);
    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!("{}/echo", server.url()))
        .header("content-type", "application/octet-stream")
        .header("x-custom-test", "opendal-wasm")
        .body(body)
        .unwrap();

    let resp = transport_with_policy("safe-only").send(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("x-test-echo").unwrap(), "ok");

    let recorded = String::from_utf8(resp.into_body().to_vec()).unwrap();
    assert!(recorded.contains(r#""method":"PUT""#), "{recorded}");
    assert!(
        recorded.contains(r#""content-type":"application/octet-stream""#),
        "{recorded}"
    );
    assert!(
        recorded.contains(r#""x-custom-test":"opendal-wasm""#),
        "{recorded}"
    );
    assert!(recorded.contains(r#""body":"part1-part2""#), "{recorded}");

    server.stop().await;
}

#[wasm_bindgen_test]
async fn handles_head_304_gzip_and_truncated_content_length() {
    let server = ServerGuard::start().await;
    let client = transport_with_policy("safe-only");

    let head_req = Request::head(format!("{}/head-len", server.url()))
        .body(Buffer::new())
        .unwrap();
    let head_resp = client.send(head_req).await.unwrap();
    assert_eq!(head_resp.status(), StatusCode::OK);
    assert!(head_resp.into_body().is_empty());

    let not_mod_req = Request::get(format!("{}/not-modified", server.url()))
        .body(Buffer::new())
        .unwrap();
    let not_mod_resp = client.send(not_mod_req).await.unwrap();
    assert_eq!(not_mod_resp.status(), StatusCode::NOT_MODIFIED);
    assert!(not_mod_resp.into_body().is_empty());

    let gzip_req = Request::get(format!("{}/gzip", server.url()))
        .body(Buffer::new())
        .unwrap();
    let gzip_resp = client.send(gzip_req).await.unwrap();
    assert_eq!(gzip_resp.status(), StatusCode::OK);
    assert_eq!(
        gzip_resp.into_body().to_bytes().as_ref(),
        b"compressed payload"
    );

    let trunc_req = Request::get(format!("{}/truncated", server.url()))
        .body(Buffer::new())
        .unwrap();
    let trunc_resp = client.fetch(trunc_req).await.unwrap();
    let err = trunc_resp.into_body().read_all().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    assert!(err.is_temporary());

    server.stop().await;
}

#[wasm_bindgen_test]
async fn respects_injected_callback_write_redirect_policy() {
    let server_a = ServerGuard::start().await;
    let server_b = ServerGuard::start().await;
    let client = transport_with_policy("safe-only");

    let target_url = format!("{}/echo", server_b.url());
    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!(
            "{}/redirect-307?target={}",
            server_a.url(),
            target_url
        ))
        .body(Buffer::from("write body"))
        .unwrap();

    let Err(err) = client.fetch(req).await else {
        panic!("write redirect must be rejected by injected callback policy");
    };
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    assert!(err.is_temporary());
    assert_eq!(server_b.last_request_json(), "null");

    server_a.stop().await;
    server_b.stop().await;
}

#[wasm_bindgen_test]
async fn omits_http_redirect_when_callback_follows_redirect() {
    let server_a = ServerGuard::start().await;
    let server_b = ServerGuard::start().await;
    let client = transport_with_policy("safe-only");

    let target_url = format!("{}/echo", server_b.url());
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!(
            "{}/redirect-307?target={}",
            server_a.url(),
            target_url
        ))
        .header(AUTHORIZATION, "Bearer safe-read")
        .header("x-keep", "yes")
        .body(Buffer::new())
        .unwrap();

    let resp = client.fetch(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.extensions().get::<HttpRedirect>().is_none(),
        "WebTransport must not emit reusable HttpRedirect from Response.url"
    );
    let echoed = String::from_utf8(resp.into_body().read_all().await.unwrap().to_vec()).unwrap();
    assert!(echoed.contains(r#""x-keep":"yes""#), "{echoed}");
    assert!(!echoed.contains("safe-read"), "{echoed}");

    // Even if a caller passes HttpRedirect, Rust forwards the original URI so
    // the injected JS callback remains in charge of redirect reuse decisions.
    let stale_target: http::Uri = format!("{}/echo", server_b.url()).parse().unwrap();
    let probe_req = Request::builder()
        .method(Method::GET)
        .uri(format!("{}/echo", server_a.url()))
        .extension(HttpRedirect::new(stale_target))
        .body(Buffer::new())
        .unwrap();
    let probe_resp = client.send(probe_req).await.unwrap();
    assert_eq!(probe_resp.status(), StatusCode::OK);
    assert!(server_a.last_request_json().contains(r#""path":"/echo""#));

    server_a.stop().await;
    server_b.stop().await;
}

#[wasm_bindgen_test]
async fn aborts_request_when_fetch_future_is_dropped_and_keeps_sibling_running() {
    let stall_server = ServerGuard::start().await;
    let stream_server = ServerGuard::start().await;
    let client = transport_with_policy("safe-only");

    let req_abort = Request::get(format!("{}/stall-headers", stall_server.url()))
        .body(Buffer::new())
        .unwrap();
    let req_sibling = Request::get(format!("{}/stream", stream_server.url()))
        .body(Buffer::new())
        .unwrap();

    let mut sibling_fut = pin!(client.send(req_sibling));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(sibling_fut.as_mut().poll(&mut cx), Poll::Pending));
    {
        let abort_fut = client.fetch(req_abort);
        let mut abort_fut = pin!(abort_fut);
        assert!(matches!(abort_fut.as_mut().poll(&mut cx), Poll::Pending));
        let _ = JsFuture::from(sleep_ms(20)).await;
    }

    let (aborted, sibling_resp) = join(stall_server.wait_for_abort(2000), sibling_fut).await;
    assert!(
        aborted,
        "dropping fetch future must abort the in-flight HTTP request"
    );
    let sibling_resp = sibling_resp.unwrap();
    assert_eq!(sibling_resp.status(), StatusCode::OK);
    assert_eq!(sibling_resp.into_body().to_bytes().as_ref(), b"hello world");

    stall_server.stop().await;
    stream_server.stop().await;
}

#[wasm_bindgen_test]
async fn aborts_request_when_body_is_dropped_mid_stream_and_keeps_sibling_running() {
    let stall_server = ServerGuard::start().await;
    let stream_server = ServerGuard::start().await;
    let client = transport_with_policy("safe-only");

    let req_abort = Request::get(format!("{}/stall-body", stall_server.url()))
        .body(Buffer::new())
        .unwrap();
    let req_sibling = Request::get(format!("{}/stream", stream_server.url()))
        .body(Buffer::new())
        .unwrap();

    let (resp_abort, resp_sibling) = join(client.fetch(req_abort), client.fetch(req_sibling)).await;
    let mut body_abort = resp_abort.unwrap().into_body();
    let mut body_sibling = resp_sibling.unwrap().into_body();

    assert_eq!(
        body_abort.read().await.unwrap().to_bytes().as_ref(),
        b"first"
    );
    drop(body_abort);

    let (aborted, sibling_rest) =
        join(stall_server.wait_for_abort(2000), body_sibling.read_all()).await;
    assert!(
        aborted,
        "dropping HttpBody must abort the streaming HTTP response"
    );
    assert_eq!(sibling_rest.unwrap().to_bytes().as_ref(), b"hello world");

    stall_server.stop().await;
    stream_server.stop().await;
}

#[wasm_bindgen_test]
async fn marks_network_failure_temporary_and_redacts_signed_query() {
    let closed_url = closed_local_url()
        .await
        .expect("obtain closed local port")
        .as_string()
        .unwrap();
    let req = Request::get(format!(
        "{closed_url}/object?access_token=fixture-value&version=3"
    ))
    .body(Buffer::new())
    .unwrap();

    let Err(err) = transport_with_policy("safe-only").fetch(req).await else {
        panic!("expected network error");
    };
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    assert!(err.is_temporary());

    for diagnostic in [err.to_string(), format!("{err:?}"), format!("{err:#?}")] {
        assert!(
            diagnostic.contains("access_token=[REDACTED]"),
            "{diagnostic}"
        );
        assert!(!diagnostic.contains("fixture-value"), "{diagnostic}");
    }
}
