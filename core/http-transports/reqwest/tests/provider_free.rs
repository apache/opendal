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

#![cfg(all(
    not(target_arch = "wasm32"),
    feature = "rustls-no-provider",
    not(any(feature = "rustls", feature = "native-tls")),
))]

use std::time::Duration;

use http::Request;
use opendal_core::{Buffer, ErrorKind, HttpTransporter, OperatorRegistry};
use opendal_http_transport_reqwest::{ReqwestTransport, install_default, register_http_context};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

#[tokio::test]
async fn default_transports_recover_after_installing_a_crypto_provider() {
    install_default();
    let default = HttpTransporter::default();
    let explicit = HttpTransporter::new(ReqwestTransport::default());
    let registry = OperatorRegistry::get();
    register_http_context(registry);
    let options = ("memory", [("context.http.user_agent", "opendal-test")]);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/object", listener.local_addr().unwrap());
    let request = || Request::get(&url).body(Buffer::new()).unwrap();

    for transport in [&default, &explicit] {
        let err = transport.send(request()).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(err.message().contains("Rustls crypto provider"));
        assert!(!err.is_temporary());
    }
    assert_eq!(
        registry.load(options).unwrap_err().kind(),
        ErrorKind::ConfigInvalid
    );

    assert!(
        rustls::crypto::ring::default_provider()
            .install_default()
            .is_ok()
    );
    let configured = registry.load(options).unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = BufReader::new(&mut stream).lines();
            assert_eq!(
                request.next_line().await.unwrap().unwrap(),
                "GET /object HTTP/1.1"
            );
            while !request.next_line().await.unwrap().unwrap().is_empty() {}
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nready",
                )
                .await
                .unwrap();
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        for transport in [&default, &explicit, configured.context().http_transport()] {
            let response = transport.send(request()).await.unwrap();
            assert_eq!(response.into_body().to_bytes(), "ready");
        }
        server.await.unwrap();
    })
    .await
    .expect("loopback requests must finish");
}
