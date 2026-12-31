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

#![doc = include_str!("../README.md")]
#![deny(missing_docs)]

pub use reqsign_core;
use reqsign_core::Context;

mod error;
pub use error::new_crypto_provider_missing_error;
pub use error::new_request_credential_error;
pub use error::new_request_sign_error;

mod http_send;
pub use http_send::HttpSendAdapter;
pub use http_send::WeakHttpSendAdapter;

/// Create a reqsign [`Context`] for a signing service.
///
/// A [`reqsign_core::crypto::CryptoProvider`] installed with
/// [`reqsign_core::crypto::install_default`] before the operator is built takes
/// precedence. When `default-crypto` is enabled and no process-wide provider is
/// installed, OpenDAL binds AWS-LC (`reqsign-crypto-aws-lc-rs`) on native
/// targets (`not(target_arch = "wasm32")`), matching `reqwest`'s default Rustls
/// crypto provider, and `reqsign-crypto-rustcrypto` on `wasm32`.
///
/// Without a provider, [`Context::crypto_provider`] returns
/// [`reqsign_core::ErrorKind::ConfigInvalid`]. If that error reaches
/// [`new_request_sign_error`] directly, OpenDAL returns
/// [`opendal_core::ErrorKind::ConfigInvalid`]. If a credential chain continues after
/// a provider fails and finds no usable credential, the signer can report a
/// credential-loading error. Forwarding a supplied Azure SAS requires no
/// local signing.
pub fn context() -> Context {
    let ctx = Context::new();
    #[cfg(feature = "default-crypto")]
    let ctx = if reqsign_core::crypto::get_default().is_none() {
        #[cfg(not(target_arch = "wasm32"))]
        let ctx = ctx.with_crypto(reqsign_crypto_aws_lc_rs::AwsLcCryptoProvider::new());
        #[cfg(target_arch = "wasm32")]
        let ctx = ctx.with_crypto(reqsign_crypto_rustcrypto::RustCryptoProvider::new());
        ctx
    } else {
        ctx
    };
    ctx
}

#[cfg(all(test, feature = "default-crypto"))]
mod tests {
    use super::*;

    #[test]
    fn binds_default_provider_without_a_process_wide_provider() {
        let ctx = context();
        let provider = ctx.crypto_provider().unwrap();

        assert_eq!(
            provider.sha256(b"abc").unwrap(),
            [
                0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
                0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
                0xf2, 0x00, 0x15, 0xad,
            ]
        );
    }

    #[test]
    fn md5_is_disabled_on_default_provider() {
        let ctx = context();
        let provider = ctx.crypto_provider().unwrap();

        let err = provider.md5(b"abc").unwrap_err();
        assert_eq!(err.kind(), reqsign_core::ErrorKind::ConfigInvalid);
    }
}
