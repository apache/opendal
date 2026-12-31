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

use opendal::{ErrorKind, Operator, OperatorRegistry, Result};

#[tokio::test]
async fn install_default_runtime_skips_registry_and_installs_enabled_defaults() -> Result<()> {
    let registry = OperatorRegistry::get();
    // OperatorRegistry::get() always pre-registers only `memory`; facade-registered
    // services, layers (including `capability_override`), and `context.http` are absent.
    let initial_schemes = registry.schemes();
    assert!(initial_schemes.contains("memory"));
    assert_eq!(initial_schemes.len(), 1);

    // Repeated and concurrent calls must be idempotent and leave OperatorRegistry unchanged.
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(opendal::install_default_runtime);
        }
    });
    opendal::install_default_runtime();

    assert_eq!(registry.schemes(), initial_schemes);

    let layer_err = Operator::from_uri("memory:///?layers=capability_override").unwrap_err();
    assert_eq!(layer_err.kind(), ErrorKind::Unsupported);

    let context_err =
        Operator::from_uri("memory:///?context.http.proxy=http://127.0.0.1:9").unwrap_err();
    assert_eq!(context_err.kind(), ErrorKind::Unsupported);

    #[cfg(feature = "services-s3")]
    assert!(!registry.schemes().contains("s3"));

    #[cfg(feature = "executors-tokio")]
    {
        let op = Operator::new(opendal::services::Memory::default())?;
        op.write("file", "abcdefgh").await?;
        let content = op
            .read_with("file")
            .range(0..8)
            .chunk(2)
            .concurrent(2)
            .await?;
        assert_eq!(content.to_bytes(), "abcdefgh");
    }

    #[cfg(any(
        feature = "http-transport-reqwest",
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls",
        feature = "http-transport-reqwest-rustls-no-provider"
    ))]
    {
        use std::time::Duration;

        use http::Request;
        use opendal::{Buffer, HttpTransporter};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/ready", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = BufReader::new(&mut stream).lines();
            assert_eq!(
                request.next_line().await.unwrap().unwrap(),
                "GET /ready HTTP/1.1"
            );
            while !request.next_line().await.unwrap().unwrap().is_empty() {}
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nready",
                )
                .await
                .unwrap();
        });

        let response = tokio::time::timeout(
            Duration::from_secs(5),
            HttpTransporter::default().send(Request::get(&url).body(Buffer::new()).unwrap()),
        )
        .await
        .expect("loopback request must finish")?;
        assert_eq!(response.into_body().to_bytes(), "ready");
        server.await.unwrap();
    }

    // Calling install_default() afterwards initializes the registry and registers `http`.
    opendal::install_default();
    let _op = Operator::from_uri(
        "memory:///?layers=capability_override&layer.capability_override.overrides=read=true",
    )?;
    #[cfg(feature = "services-s3")]
    assert!(registry.schemes().contains("s3"));

    let unknown_uri = "memory:///?context.http.unknown_key=1";
    #[cfg(any(
        feature = "http-transport-reqwest",
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls",
        feature = "http-transport-reqwest-rustls-no-provider"
    ))]
    {
        let _configured = Operator::from_uri(unknown_uri)?;
    }
    #[cfg(not(any(
        feature = "http-transport-reqwest",
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls",
        feature = "http-transport-reqwest-rustls-no-provider"
    )))]
    {
        let err = Operator::from_uri(unknown_uri).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
    }

    // Subsequent runtime-only calls remain a no-op.
    opendal::install_default_runtime();
    let _op = Operator::from_uri(
        "memory:///?layers=capability_override&layer.capability_override.overrides=read=true",
    )?;

    Ok(())
}
