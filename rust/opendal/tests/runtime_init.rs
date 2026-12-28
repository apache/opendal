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

use opendal::{ErrorKind, Operator, Result};

#[tokio::test]
async fn install_default_runtime_skips_registry_and_installs_enabled_defaults() -> Result<()> {
    opendal::install_default_runtime();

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
        let url = format!("http://{}/object", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = BufReader::new(&mut stream).lines();
            assert_eq!(
                request.next_line().await.unwrap().unwrap(),
                "GET /object HTTP/1.1"
            );
            while !request.next_line().await.unwrap().unwrap().is_empty() {}
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            let request = Request::get(&url).body(Buffer::new()).unwrap();
            let response = HttpTransporter::default().send(request).await?;
            assert_eq!(response.into_body().to_bytes(), "ok");
            server.await.unwrap();
            Ok::<(), opendal::Error>(())
        })
        .await
        .expect("loopback request must finish")?;
    }

    // Facade registry initialization and the reqwest `http` context factory must stay skipped.
    let cap_uri = "memory:///?layers=capability_override&layer.capability_override.overrides=write_with_if_not_exists=false";
    let err = Operator::from_uri(cap_uri).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    let proxy_uri = "memory:///?context.http.proxy=http://127.0.0.1:9";
    let err = Operator::from_uri(proxy_uri).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("context is not registered"));

    // Repeated calls are idempotent and still do not initialize facade registry entries.
    opendal::install_default_runtime();
    assert_eq!(
        Operator::from_uri(cap_uri).unwrap_err().kind(),
        ErrorKind::Unsupported
    );

    // Initializing the service/layer registry registers `capability_override` but not `http` context.
    opendal::init_default_registry();
    let _op = Operator::from_uri(cap_uri)?;
    let err = Operator::from_uri(proxy_uri).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("context is not registered"));

    // Calling install_default afterward registers the `http` context factory when reqwest is enabled.
    opendal::install_default();
    #[cfg(any(
        feature = "http-transport-reqwest",
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls",
        feature = "http-transport-reqwest-rustls-no-provider"
    ))]
    {
        let _op = Operator::from_uri("memory:///?context.http.unknown_key=1")?;
    }

    Ok(())
}
