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

use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::raw::with_request_signing_failure;

/// Wrap a credential loading failure as a temporary error.
pub fn new_request_credential_error(err: anyhow::Error) -> Error {
    Error::new(
        ErrorKind::Unexpected,
        "loading credential to sign http request",
    )
    .set_temporary()
    .with_operation("reqsign::LoadCredential")
    .set_source(err)
}

/// Wrap a signing failure, mapping Reqsign's error kind and preserving its retryability.
///
/// A missing crypto provider returns [`ErrorKind::ConfigInvalid`] with setup guidance.
pub fn new_request_sign_error(err: anyhow::Error) -> Error {
    let message = "signing http request";
    let error = if let Some(source) = err.downcast_ref::<reqsign_core::Error>() {
        use reqsign_core::ErrorKind as ReqsignErrorKind;

        let kind = match source.kind() {
            ReqsignErrorKind::ConfigInvalid | ReqsignErrorKind::RequestInvalid => {
                ErrorKind::ConfigInvalid
            }
            ReqsignErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
            ReqsignErrorKind::RateLimited => ErrorKind::RateLimited,
            ReqsignErrorKind::CredentialInvalid | ReqsignErrorKind::Unexpected => {
                ErrorKind::Unexpected
            }
        };

        new_crypto_provider_missing_error(source)
            .unwrap_or_else(|| Error::new(kind, message))
            .with_temporary(source.is_retryable())
    } else {
        Error::new(ErrorKind::Unexpected, message)
    };

    with_request_signing_failure(error)
        .with_operation("reqsign::Sign")
        .set_source(err)
}

/// Return an [`ErrorKind::ConfigInvalid`] error when a reqsign failure is caused
/// by a missing `CryptoProvider`.
///
/// This function returns `Some` when no provider is available to a new OpenDAL
/// signing context and `err` matches the missing-provider error from
/// `Context::crypto_provider`. It returns `None` for other errors.
pub fn new_crypto_provider_missing_error(err: &reqsign_core::Error) -> Option<Error> {
    if err.kind() != reqsign_core::ErrorKind::ConfigInvalid {
        return None;
    }
    let missing = crate::context().crypto_provider().err()?;
    if err.to_string() != missing.to_string() {
        return None;
    }

    Some(Error::new(
        ErrorKind::ConfigInvalid,
        "no reqsign CryptoProvider is available to sign requests; enable `reqsign-default-crypto` \
         on `opendal` (or `default-crypto` on `opendal-reqsign`), or call \
         `opendal_reqsign::reqsign_core::crypto::install_default` before building the operator",
    ))
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn request_sign_error_maps_reqsign_kind_and_retryability() {
        use reqsign_core::ErrorKind as ReqsignErrorKind;

        for (kind, expected) in [
            (ReqsignErrorKind::ConfigInvalid, ErrorKind::ConfigInvalid),
            (ReqsignErrorKind::RequestInvalid, ErrorKind::ConfigInvalid),
            (
                ReqsignErrorKind::PermissionDenied,
                ErrorKind::PermissionDenied,
            ),
            (ReqsignErrorKind::RateLimited, ErrorKind::RateLimited),
            (ReqsignErrorKind::CredentialInvalid, ErrorKind::Unexpected),
            (ReqsignErrorKind::Unexpected, ErrorKind::Unexpected),
        ] {
            for retryable in [false, true] {
                let source =
                    reqsign_core::Error::new(kind, "signing failed").set_retryable(retryable);
                let error = new_request_sign_error(source.into());

                assert_eq!(
                    error.kind(),
                    expected,
                    "Reqsign kind {kind:?}, retryable={retryable}"
                );
                assert_eq!(error.is_temporary(), retryable, "{error}");
                assert_eq!(error.is_permanent(), !retryable, "{error}");
            }
        }
    }

    #[test]
    fn request_sign_error_preserves_outer_reqsign_error_and_source_chain() {
        let cause = reqsign_core::Error::permission_denied("access denied");
        let source = reqsign_core::Error::unexpected("credential lookup failed")
            .with_source(cause)
            .set_retryable(true);
        let error = new_request_sign_error(anyhow::Error::new(source).context("signing context"));

        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(error.is_temporary());
        assert!(error.to_string().contains("reqsign::Sign"));

        let context = error.source().unwrap();
        assert_eq!(context.to_string(), "signing context");
        let outer = context
            .source()
            .unwrap()
            .downcast_ref::<reqsign_core::Error>()
            .unwrap();
        assert_eq!(outer.kind(), reqsign_core::ErrorKind::Unexpected);
        assert_eq!(outer.to_string(), "credential lookup failed");
        let cause = outer
            .source()
            .unwrap()
            .downcast_ref::<reqsign_core::Error>()
            .unwrap();
        assert_eq!(cause.kind(), reqsign_core::ErrorKind::PermissionDenied);
        assert_eq!(cause.to_string(), "access denied");
    }

    #[test]
    fn request_sign_error_keeps_non_reqsign_errors_permanent() {
        let error = new_request_sign_error(anyhow::anyhow!("signing failed"));

        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(error.is_permanent());
        assert_eq!(error.source().unwrap().to_string(), "signing failed");
    }

    #[test]
    fn request_credential_error_stays_temporary() {
        let source = reqsign_core::Error::permission_denied("credential lookup failed");
        let error = new_request_credential_error(source.into());

        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(error.is_temporary());
        assert!(error.to_string().contains("reqsign::LoadCredential"));
        assert_eq!(
            error.source().unwrap().to_string(),
            "credential lookup failed"
        );
    }
}
