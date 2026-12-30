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
/// precedence. Otherwise:
///
/// - On native targets (`not(target_arch = "wasm32")`), OpenDAL uses AWS-LC
///   (`reqsign-crypto-aws-lc-rs`) when `default-crypto` or `aws-lc` is enabled,
///   matching `reqwest`'s default Rustls crypto provider. Enabling `upyun` adds
///   MD5 support to this default provider for Upyun signing. When neither
///   `default-crypto` nor `aws-lc` is enabled, `rustcrypto` selects
///   `reqsign-crypto-rustcrypto` with RSA, P-256, and AES-GCM on supported
///   targets (plus MD5 when `upyun` is enabled).
/// - On `wasm32`, OpenDAL uses `reqsign-crypto-rustcrypto` when `default-crypto`
///   or `rustcrypto` is enabled.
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
    #[cfg(any(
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
    let ctx = if reqsign_core::crypto::get_default().is_none() {
        bind_default_crypto(ctx)
    } else {
        ctx
    };
    ctx
}

#[cfg(all(
    not(target_arch = "wasm32"),
    any(feature = "default-crypto", feature = "aws-lc"),
    feature = "upyun"
))]
fn bind_default_crypto(ctx: Context) -> Context {
    ctx.with_crypto(AwsLcWithMd5Provider(
        reqsign_crypto_aws_lc_rs::AwsLcCryptoProvider::new(),
    ))
}

#[cfg(all(
    not(target_arch = "wasm32"),
    any(feature = "default-crypto", feature = "aws-lc"),
    not(feature = "upyun")
))]
fn bind_default_crypto(ctx: Context) -> Context {
    ctx.with_crypto(reqsign_crypto_aws_lc_rs::AwsLcCryptoProvider::new())
}

#[cfg(all(
    not(target_arch = "wasm32"),
    not(any(feature = "default-crypto", feature = "aws-lc")),
    feature = "rustcrypto"
))]
fn bind_default_crypto(ctx: Context) -> Context {
    ctx.with_crypto(reqsign_crypto_rustcrypto::RustCryptoProvider::new())
}

#[cfg(all(target_arch = "wasm32", feature = "rustcrypto"))]
fn bind_default_crypto(ctx: Context) -> Context {
    ctx.with_crypto(reqsign_crypto_rustcrypto::RustCryptoProvider::new())
}

#[cfg(all(
    target_arch = "wasm32",
    not(feature = "rustcrypto"),
    feature = "default-crypto",
    feature = "service"
))]
fn bind_default_crypto(ctx: Context) -> Context {
    ctx.with_crypto(reqsign::RustCryptoProvider::new())
}

#[cfg(all(
    not(target_arch = "wasm32"),
    any(feature = "default-crypto", feature = "aws-lc"),
    feature = "upyun"
))]
#[derive(Debug)]
struct AwsLcWithMd5Provider(reqsign_crypto_aws_lc_rs::AwsLcCryptoProvider);

#[cfg(all(
    not(target_arch = "wasm32"),
    any(feature = "default-crypto", feature = "aws-lc"),
    feature = "upyun"
))]
#[deny(clippy::missing_trait_methods)]
impl reqsign_core::crypto::CryptoProvider for AwsLcWithMd5Provider {
    fn sha1(&self, input: &[u8]) -> reqsign_core::Result<[u8; 20]> {
        self.0.sha1(input)
    }

    fn sha256(&self, input: &[u8]) -> reqsign_core::Result<[u8; 32]> {
        self.0.sha256(input)
    }

    fn md5(&self, input: &[u8]) -> reqsign_core::Result<[u8; 16]> {
        Ok(opendal_core::raw::md5_digest(input))
    }

    fn hmac_sha1(&self, key: &[u8], input: &[u8]) -> reqsign_core::Result<[u8; 20]> {
        self.0.hmac_sha1(key, input)
    }

    fn hmac_sha256(&self, key: &[u8], input: &[u8]) -> reqsign_core::Result<[u8; 32]> {
        self.0.hmac_sha256(key, input)
    }

    fn hmac_sha512(&self, key: &[u8], input: &[u8]) -> reqsign_core::Result<[u8; 64]> {
        self.0.hmac_sha512(key, input)
    }

    fn rsa_pkcs1v15_sha256_sign(
        &self,
        private_key_pem: &[u8],
        message: &[u8],
    ) -> reqsign_core::Result<Vec<u8>> {
        self.0.rsa_pkcs1v15_sha256_sign(private_key_pem, message)
    }

    fn rsa_pss_sha256_sign(
        &self,
        private_key_pem: &[u8],
        message: &[u8],
    ) -> reqsign_core::Result<Vec<u8>> {
        self.0.rsa_pss_sha256_sign(private_key_pem, message)
    }

    fn ecdsa_p256_sha256_sign(
        &self,
        private_key_scalar: &[u8; 32],
        message: &[u8],
    ) -> reqsign_core::Result<Vec<u8>> {
        self.0.ecdsa_p256_sha256_sign(private_key_scalar, message)
    }

    fn aes_gcm_encrypt(
        &self,
        key: &[u8],
        nonce: &[u8; 12],
        aad: &[u8],
        plaintext: &[u8],
    ) -> reqsign_core::Result<Vec<u8>> {
        self.0.aes_gcm_encrypt(key, nonce, aad, plaintext)
    }

    fn fill_random(&self, dest: &mut [u8]) -> reqsign_core::Result<()> {
        self.0.fill_random(dest)
    }
}

#[cfg(all(
    test,
    any(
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
    )
))]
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

    #[cfg(feature = "upyun")]
    #[test]
    fn upyun_enables_md5_on_default_provider() {
        let ctx = context();
        let provider = ctx.crypto_provider().unwrap();

        assert_eq!(
            provider.md5(b"abc").unwrap(),
            [
                0x90, 0x01, 0x50, 0x98, 0x3c, 0xd2, 0x4f, 0xb0, 0xd6, 0x96, 0x3f, 0x7d, 0x28, 0xe1,
                0x7f, 0x72,
            ]
        );
    }

    #[cfg(not(feature = "upyun"))]
    #[test]
    fn md5_is_disabled_without_upyun() {
        let ctx = context();
        let provider = ctx.crypto_provider().unwrap();

        let err = provider.md5(b"abc").unwrap_err();
        assert_eq!(err.kind(), reqsign_core::ErrorKind::ConfigInvalid);
    }

    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "default-crypto", feature = "aws-lc"),
        feature = "rustcrypto",
        feature = "upyun"
    ))]
    #[test]
    fn aws_lc_with_md5_matches_rustcrypto_outputs() {
        use reqsign_core::crypto::CryptoProvider;

        let aws_lc = AwsLcWithMd5Provider(reqsign_crypto_aws_lc_rs::AwsLcCryptoProvider::new());
        let rustcrypto = reqsign_crypto_rustcrypto::RustCryptoProvider::new();

        let msg = b"opendal-reqsign-parity-check";
        let key = b"secret-signing-key";

        assert_eq!(aws_lc.sha1(msg).unwrap(), rustcrypto.sha1(msg).unwrap());
        assert_eq!(aws_lc.sha256(msg).unwrap(), rustcrypto.sha256(msg).unwrap());
        assert_eq!(aws_lc.md5(msg).unwrap(), rustcrypto.md5(msg).unwrap());
        assert_eq!(
            aws_lc.hmac_sha1(key, msg).unwrap(),
            rustcrypto.hmac_sha1(key, msg).unwrap()
        );
        assert_eq!(
            aws_lc.hmac_sha256(key, msg).unwrap(),
            rustcrypto.hmac_sha256(key, msg).unwrap()
        );
        assert_eq!(
            aws_lc.hmac_sha512(key, msg).unwrap(),
            rustcrypto.hmac_sha512(key, msg).unwrap()
        );

        let aes_key = [0x42u8; 16];
        let nonce = [0x24u8; 12];
        assert_eq!(
            aws_lc.aes_gcm_encrypt(&aes_key, &nonce, key, msg).unwrap(),
            rustcrypto
                .aes_gcm_encrypt(&aes_key, &nonce, key, msg)
                .unwrap()
        );
    }
}
