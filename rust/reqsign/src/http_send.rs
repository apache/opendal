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

use bytes::Bytes;
use http::Request;
use http::Response;
use opendal_core::Buffer;
use opendal_core::HttpTransporter;
use opendal_core::raw::WeakHttpTransporter;
use reqsign_core::HttpSend;

/// Send Reqsign credential requests through an OpenDAL HTTP transport.
#[derive(Clone, Debug)]
pub struct HttpSendAdapter(pub HttpTransporter);

impl HttpSend for HttpSendAdapter {
    async fn http_send(&self, req: Request<Bytes>) -> reqsign_core::Result<Response<Bytes>> {
        let mut req = req.map(Buffer::from);
        // reqsign parses credential responses (tokens, metadata) as plain
        // bytes and never looks at `Content-Encoding`. A user transport may
        // send `Accept-Encoding: gzip` by default without decoding the reply,
        // so ask for an uncompressed body unless reqsign chose an encoding.
        if !req.headers().contains_key(http::header::ACCEPT_ENCODING) {
            req.headers_mut().insert(
                http::header::ACCEPT_ENCODING,
                http::HeaderValue::from_static("identity"),
            );
        }
        let resp = self.0.send(req).await.map_err(|err| {
            let retryable = err.is_temporary();
            reqsign_core::Error::unexpected("send request via OpenDAL HttpTransporter")
                .with_source(err)
                .set_retryable(retryable)
        })?;

        let (parts, body) = resp.into_parts();
        Ok(Response::from_parts(parts, body.to_bytes()))
    }
}

/// Send credential requests without keeping a cached signer's transport alive.
#[derive(Clone, Debug)]
pub struct WeakHttpSendAdapter(pub WeakHttpTransporter);

impl HttpSend for WeakHttpSendAdapter {
    async fn http_send(&self, req: Request<Bytes>) -> reqsign_core::Result<Response<Bytes>> {
        let transport = self.0.upgrade().ok_or_else(|| {
            reqsign_core::Error::unexpected(
                "HTTP transport has been dropped before credential request completed",
            )
        })?;
        HttpSendAdapter(transport).http_send(req).await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use http::header::ACCEPT_ENCODING;
    use opendal_core::HttpBody;
    use opendal_core::HttpTransport;
    use opendal_core::Result;

    use super::*;

    /// Records the `Accept-Encoding` header of each request it receives.
    #[derive(Clone, Default)]
    struct RecordingTransport {
        accept_encoding: Arc<Mutex<Vec<Option<String>>>>,
    }

    impl HttpTransport for RecordingTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let value = req
                .headers()
                .get(ACCEPT_ENCODING)
                .map(|v| v.to_str().unwrap().to_string());
            self.accept_encoding.lock().unwrap().push(value);

            let body = Buffer::from("{}");
            let size = body.len() as u64;
            let stream = futures::stream::iter(vec![Ok(body)]);
            Ok(Response::new(HttpBody::new(stream, Some(size))))
        }
    }

    #[tokio::test]
    async fn test_http_send_requests_identity_encoding() {
        let transport = RecordingTransport::default();
        let transporter = HttpSendAdapter(HttpTransporter::new(transport.clone()));

        let req = Request::get("http://127.0.0.1/token")
            .body(Bytes::new())
            .unwrap();
        let resp = transporter.http_send(req).await.unwrap();
        assert_eq!(resp.body().as_ref(), b"{}");

        assert_eq!(
            *transport.accept_encoding.lock().unwrap(),
            vec![Some("identity".to_string())]
        );
    }

    #[tokio::test]
    async fn test_http_send_keeps_explicit_accept_encoding() {
        let transport = RecordingTransport::default();
        let transporter = HttpSendAdapter(HttpTransporter::new(transport.clone()));

        let req = Request::get("http://127.0.0.1/token")
            .header(ACCEPT_ENCODING, "br")
            .body(Bytes::new())
            .unwrap();
        transporter.http_send(req).await.unwrap();

        assert_eq!(
            *transport.accept_encoding.lock().unwrap(),
            vec![Some("br".to_string())]
        );
    }

    #[tokio::test]
    async fn http_send_preserves_transport_retryability() {
        struct FailingTransport {
            temporary: bool,
        }

        impl HttpTransport for FailingTransport {
            async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
                Err(
                    opendal_core::Error::new(opendal_core::ErrorKind::Unexpected, "send failed")
                        .with_temporary(self.temporary),
                )
            }
        }

        for temporary in [false, true] {
            let sender = HttpSendAdapter(HttpTransporter::new(FailingTransport { temporary }));
            let error = sender
                .http_send(Request::new(Bytes::new()))
                .await
                .unwrap_err();
            assert_eq!(error.kind(), reqsign_core::ErrorKind::Unexpected);
            assert_eq!(error.is_retryable(), temporary);
        }
    }

    #[tokio::test]
    async fn test_weak_transport_http_send_and_dropped_error() {
        let recording = RecordingTransport::default();
        let transport = HttpTransporter::new(recording.clone());
        let weak = WeakHttpSendAdapter(WeakHttpTransporter::downgrade(&transport));

        let req = Request::get("http://127.0.0.1/token")
            .body(Bytes::new())
            .unwrap();
        let resp = weak.http_send(req).await.unwrap();
        assert_eq!(resp.body().as_ref(), b"{}");
        assert_eq!(
            *recording.accept_encoding.lock().unwrap(),
            vec![Some("identity".to_string())]
        );

        drop(transport);
        assert!(weak.0.upgrade().is_none());

        let req = Request::get("http://127.0.0.1/token")
            .body(Bytes::new())
            .unwrap();
        let err = weak.http_send(req).await.unwrap_err();
        assert_eq!(err.kind(), reqsign_core::ErrorKind::Unexpected);
        assert!(!err.is_retryable());
    }
}
