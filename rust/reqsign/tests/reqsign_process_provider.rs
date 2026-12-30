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

#![cfg(any(
    all(
        not(target_arch = "wasm32"),
        any(feature = "default-crypto", feature = "aws-lc", feature = "rustcrypto")
    ),
    all(
        target_arch = "wasm32",
        any(
            feature = "rustcrypto",
            all(feature = "default-crypto", feature = "service")
        )
    )
))]

use std::sync::Arc;

use opendal_reqsign::context;
use reqsign_core::Result;
use reqsign_core::crypto::{self, CryptoProvider};

#[derive(Debug)]
struct CustomProvider;

impl CryptoProvider for CustomProvider {
    fn sha1(&self, _input: &[u8]) -> Result<[u8; 20]> {
        Ok([0; 20])
    }

    fn sha256(&self, _input: &[u8]) -> Result<[u8; 32]> {
        Ok([0; 32])
    }

    fn hmac_sha1(&self, _key: &[u8], _input: &[u8]) -> Result<[u8; 20]> {
        Ok([0; 20])
    }

    fn hmac_sha256(&self, _key: &[u8], _input: &[u8]) -> Result<[u8; 32]> {
        Ok([0; 32])
    }
}

#[test]
fn process_wide_provider_takes_precedence() {
    crypto::install_default(CustomProvider).unwrap();
    let installed: &Arc<dyn CryptoProvider> = crypto::get_default().unwrap();

    let ctx = context();
    let used = ctx.crypto_provider().unwrap();

    assert!(std::ptr::addr_eq(
        used as *const dyn CryptoProvider,
        Arc::as_ptr(installed)
    ));
}
