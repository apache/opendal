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

use std::error::Error as _;
use std::io::{BufRead, BufReader, Write};
use std::sync::Arc;
use std::time::Duration;

use http::Request;
use opendal_core::{Buffer, HttpTransporter};
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, pem::PemObject};
use tokio::net::TcpListener;

pub const CA_PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/ca.pem");
pub const LOOPBACK: &[u8] = include_bytes!("loopback.pem");

// Test-only server key shared by both leaves. The CA signing key was discarded.
pub async fn assert_https(transport: &HttpTransporter, leaf: &[u8], trusted: bool) {
    const TIMEOUT: Duration = Duration::from_secs(10);
    let cert = CertificateDer::from_pem_slice(leaf).unwrap();
    let key = PrivatePkcs8KeyDer::from(include_bytes!("server-key.der").as_slice());
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert], key.into())
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("https://{}/object", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let socket = socket.into_std().unwrap();
        socket.set_nonblocking(false).unwrap();
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        let conn = rustls::ServerConnection::new(Arc::new(config)).unwrap();
        tokio::task::spawn_blocking(move || {
            let mut stream = rustls::StreamOwned::new(conn, socket);
            let mut lines = BufReader::new(&mut stream).lines();
            if !trusted {
                assert!(lines.next().is_none_or(|line| line.is_err()));
                return;
            }
            assert_eq!(lines.next().unwrap().unwrap(), "GET /object HTTP/1.1");
            while !lines.next().unwrap().unwrap().is_empty() {}
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .unwrap();
            stream.flush().unwrap();
        })
        .await
        .unwrap();
    });

    tokio::time::timeout(TIMEOUT, async {
        let result = transport
            .send(Request::get(url).body(Buffer::new()).unwrap())
            .await;
        if trusted {
            let response = result.unwrap();
            assert_eq!(response.status(), 200);
            assert_eq!(response.into_body().to_bytes(), "ok");
        } else {
            let err = result.unwrap_err();
            assert!(
                err.source()
                    .unwrap()
                    .downcast_ref::<reqwest::Error>()
                    .unwrap()
                    .is_connect(),
                "{err:?}"
            );
        }
        server.await.unwrap();
    })
    .await
    .expect("loopback HTTPS request must finish");
}
