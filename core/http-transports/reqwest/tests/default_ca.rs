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
    any(feature = "rustls", feature = "native-tls"),
))]

use opendal_core::{ErrorKind, HttpTransporter, OperatorRegistry, Result};
use opendal_http_transport_reqwest::{ReqwestTransport, install_default, register_http_context};

mod fixtures;

// Keep this process-wide installation isolated from the other transport tests.
#[tokio::test]
async fn default_ca_applies_to_shared_and_configured_clients() -> Result<()> {
    install_default();
    let registry = OperatorRegistry::get();
    register_http_context(registry);
    let path = std::path::Path::new(fixtures::CA_PATH);
    ReqwestTransport::install_default_ca(path)?;
    assert_eq!(
        ReqwestTransport::install_default_ca(path)
            .unwrap_err()
            .kind(),
        ErrorKind::ConfigInvalid
    );

    fixtures::assert_https(&HttpTransporter::default(), fixtures::LOOPBACK, true).await;
    let op = registry.load(("memory", [("context.http.timeout", "5s")]))?;
    fixtures::assert_https(op.context().http_transport(), fixtures::LOOPBACK, true).await;
    Ok(())
}
