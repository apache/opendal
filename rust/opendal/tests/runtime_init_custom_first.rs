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

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use http::{Request, Response};
use opendal::raw::BoxedStaticFuture;
use opendal::{
    Buffer, Execute, Executor, HttpBody, HttpTransport, HttpTransporter, Operator,
    OperatorRegistry, Result,
};

struct CountingExecutor(Arc<AtomicUsize>);

impl Execute for CountingExecutor {
    fn execute(&self, f: BoxedStaticFuture<()>) {
        self.0.fetch_add(1, Ordering::SeqCst);
        let _handle = tokio::task::spawn(f);
    }

    fn try_execute(&self, f: BoxedStaticFuture<()>) -> Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        let _handle = tokio::task::spawn(f);
        Ok(())
    }
}

struct CustomDefault;

impl HttpTransport for CustomDefault {
    async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
        Ok(Response::new(HttpBody::from_buffer(Buffer::from(
            "custom default",
        ))))
    }
}

#[tokio::test]
async fn install_default_runtime_preserves_custom_defaults_and_defers_registry() -> Result<()> {
    let executed = Arc::new(AtomicUsize::new(0));
    Executor::install_default(CountingExecutor(executed.clone()));
    HttpTransporter::install_default(CustomDefault);

    let registry = OperatorRegistry::get();
    let initial_schemes = registry.schemes();
    assert!(initial_schemes.contains("memory"));
    assert_eq!(initial_schemes.len(), 1);

    opendal::install_default_runtime();
    assert_eq!(registry.schemes(), initial_schemes);
    assert_eq!(
        Operator::from_uri("memory:///?layers=capability_override")
            .unwrap_err()
            .kind(),
        opendal::ErrorKind::Unsupported
    );

    let response = HttpTransporter::default()
        .send(Request::get("/object").body(Buffer::new()).unwrap())
        .await?;
    assert_eq!(response.into_body().to_bytes(), "custom default");

    let op = Operator::new(opendal::services::Memory::default())?;
    op.write("file", "abcdefgh").await?;
    let content = op
        .read_with("file")
        .range(0..8)
        .chunk(2)
        .concurrent(2)
        .await?;
    assert_eq!(content.to_bytes(), "abcdefgh");
    assert!(executed.load(Ordering::SeqCst) > 0);

    // Calling install_default() later populates OperatorRegistry while keeping custom defaults.
    opendal::install_default();
    let from_uri = Operator::from_uri(
        "memory:///?layers=capability_override&layer.capability_override.overrides=read=true",
    )?;
    let response = from_uri
        .context()
        .http_transport()
        .send(Request::get("/object").body(Buffer::new()).unwrap())
        .await?;
    assert_eq!(response.into_body().to_bytes(), "custom default");

    Ok(())
}
