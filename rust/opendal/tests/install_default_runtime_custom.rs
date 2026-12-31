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
use opendal::{Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Operator, Result};
#[cfg(feature = "executors-tokio")]
use opendal::{Error, Execute, Executor};

struct CustomDefault;

impl HttpTransport for CustomDefault {
    async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
        let stream = futures::stream::iter([Ok(Buffer::from("custom default"))]);
        Ok(Response::new(HttpBody::new(stream, None)))
    }
}

#[cfg(feature = "executors-tokio")]
struct CustomExecutor;

#[cfg(feature = "executors-tokio")]
impl Execute for CustomExecutor {
    fn execute(&self, _: opendal::raw::BoxedStaticFuture<()>) {
        unreachable!("try_execute is used by the test");
    }

    fn try_execute(&self, _: opendal::raw::BoxedStaticFuture<()>) -> Result<()> {
        Err(Error::new(
            ErrorKind::Unexpected,
            "custom executor rejects tasks",
        ))
    }
}

async fn assert_custom_default(op: &Operator) -> Result<()> {
    let request = Request::get("/object").body(Buffer::new()).unwrap();
    let response = op.context().http_transport().send(request).await?;
    assert_eq!(response.into_body().to_bytes(), "custom default");
    Ok(())
}

#[tokio::test]
async fn install_default_runtime_preserves_custom_defaults() -> Result<()> {
    HttpTransporter::install_default(CustomDefault);
    #[cfg(feature = "executors-tokio")]
    Executor::install_default(CustomExecutor);

    opendal::install_default_runtime();

    // The runtime-only helper must still leave the registry untouched.
    let err = Operator::from_uri("memory:///?layers=capability_override").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(err.to_string().contains("layer is not registered"), "{err}");

    let op = Operator::new(opendal::services::Memory::default())?;
    assert_custom_default(&op).await?;

    #[cfg(feature = "executors-tokio")]
    {
        let err = Executor::default()
            .inner()
            .try_execute(Box::pin(async {}))
            .unwrap_err();
        assert!(
            err.to_string().contains("custom executor rejects tasks"),
            "{err}"
        );
    }

    // The full entry point still registers services, layers, and context
    // factories while keeping custom runtime defaults in place.
    opendal::install_default();
    let err = Operator::from_uri("memory:///?layers=capability_override").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(
        err.to_string()
            .contains("at least one assignment is required"),
        "{err}"
    );
    assert_custom_default(&op).await?;

    #[cfg(any(
        feature = "http-transport-reqwest",
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls",
        feature = "http-transport-reqwest-rustls-no-provider"
    ))]
    {
        let from_uri = Operator::from_uri("memory:///?context.http.unknown_key=1")?;
        assert_custom_default(&from_uri).await?;
    }
    Ok(())
}
