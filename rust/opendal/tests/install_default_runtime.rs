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

#![cfg(all(not(feature = "auto-register-services"), not(target_arch = "wasm32")))]

use http::{Request, Response};
#[cfg(feature = "executors-tokio")]
use opendal::Executor;
use opendal::{
    Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Operator, OperatorRegistry, Result,
};

/// Returns a fixed body so the test can tell which default transport is
/// installed without depending on a network response.
struct ProbeTransport;

impl HttpTransport for ProbeTransport {
    async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
        let stream = futures::stream::iter([Ok(Buffer::from("probe default"))]);
        Ok(Response::new(HttpBody::new(stream, None)))
    }
}

#[cfg(any(
    feature = "http-transport-reqwest",
    feature = "http-transport-reqwest-native-tls",
    feature = "http-transport-reqwest-rustls",
    feature = "http-transport-reqwest-rustls-no-provider"
))]
async fn assert_runtime_transport_is_installed(op: &Operator) {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    listener
        .set_nonblocking(true)
        .expect("set nonblocking listener");
    let addr = listener.local_addr().expect("local addr");
    let server = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                    let mut req_buf = [0u8; 1024];
                    let _ = stream.read(&mut req_buf);
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\nreqwest ok",
                    );
                    let _ = stream.flush();
                    break;
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    if std::time::Instant::now() >= deadline {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    let request = Request::get(format!("http://{addr}/object"))
        .body(Buffer::new())
        .unwrap();
    let response = op
        .context()
        .http_transport()
        .send(request)
        .await
        .expect("installed reqwest transport must serve loopback request");
    let body = response.into_body().to_bytes();
    assert_eq!(body.as_ref(), b"reqwest ok");
    let _ = server.join();
}

fn assert_registry_is_uninitialized(registry: &OperatorRegistry) {
    assert!(registry.schemes().contains("memory"));
    #[cfg(feature = "services-s3")]
    assert!(!registry.schemes().contains("s3"));

    let err = Operator::from_uri("memory:///?context.http.proxy=http://127.0.0.1:9").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(
        err.to_string().contains("context is not registered"),
        "{err}"
    );

    let err = Operator::from_uri("memory:///?layers=capability_override").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("layer is not registered"), "{err}");
}

fn assert_registry_is_initialized() {
    #[cfg(feature = "services-s3")]
    assert!(OperatorRegistry::get().schemes().contains("s3"));
    let err = Operator::from_uri("memory:///?layers=capability_override").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(
        err.to_string()
            .contains("at least one assignment is required"),
        "{err}"
    );
}

#[tokio::test]
async fn install_default_runtime_installs_resources_without_registry() {
    let registry = OperatorRegistry::get();
    assert_registry_is_uninitialized(registry);

    // Concurrent and repeated calls must not deadlock and must leave defaults intact.
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    std::thread::scope(|s| {
        for _ in 0..4 {
            let b = barrier.clone();
            s.spawn(move || {
                b.wait();
                opendal::install_default_runtime();
            });
        }
    });
    opendal::install_default_runtime();

    // The runtime-only entry point must not register services, layers, or
    // context factories.
    assert_registry_is_uninitialized(registry);

    #[cfg(feature = "executors-tokio")]
    Executor::default()
        .inner()
        .try_execute(Box::pin(async {}))
        .expect("install_default_runtime must install the Tokio executor");

    // The first installed transport wins, so a transport installed after
    // install_default_runtime must be ignored when the facade provides one.
    HttpTransporter::install_default(ProbeTransport);

    #[cfg(any(
        feature = "http-transport-reqwest",
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls",
        feature = "http-transport-reqwest-rustls-no-provider"
    ))]
    {
        let op = Operator::new(opendal::services::Memory::default()).unwrap();
        assert_runtime_transport_is_installed(&op).await;
    }

    // install_default remains the full, backwards-compatible entry point,
    // including concurrent calls and reverse-order calls after install_default.
    let post_barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    std::thread::scope(|s| {
        for i in 0..4 {
            let b = post_barrier.clone();
            s.spawn(move || {
                b.wait();
                if i % 2 == 0 {
                    opendal::install_default();
                } else {
                    opendal::install_default_runtime();
                }
            });
        }
    });
    opendal::install_default_runtime();
    assert_registry_is_initialized();

    #[cfg(any(
        feature = "http-transport-reqwest",
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls",
        feature = "http-transport-reqwest-rustls-no-provider"
    ))]
    {
        let op = Operator::from_uri("memory:///?context.http.unknown_key=1").unwrap();
        assert_runtime_transport_is_installed(&op).await;
    }
}
