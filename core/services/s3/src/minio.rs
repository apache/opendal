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

use std::fmt::Debug;

use opendal_core::Builder;
use opendal_core::Result;
use opendal_core::raw::Service;

use crate::MINIO_SCHEME;
use crate::config::S3Config;
use crate::minio_config::MinioConfig;
use crate::preset;

/// Builds a MinIO service with provider-specific configuration.
#[doc = include_str!("minio.md")]
#[derive(Default)]
pub struct MinioBuilder {
    config: MinioConfig,
}

impl Debug for MinioBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MinioBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl MinioBuilder {
    pub(crate) fn from_config(config: MinioConfig) -> Self {
        Self { config }
    }

    /// Set the root within the bucket.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };
        self
    }

    /// Set the bucket name.
    pub fn bucket(mut self, bucket: &str) -> Self {
        self.config.bucket = bucket.to_string();
        self
    }

    /// Set the HTTP(S) base endpoint.
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        self.config.endpoint = endpoint.to_owned();
        self
    }

    /// Set the signing region.
    pub fn region(mut self, region: &str) -> Self {
        self.config.region = Some(region.to_string());
        self
    }

    /// Set whether to use virtual-hosted-style addressing.
    ///
    /// The default is `false` (path-style addressing). Set this to `true`
    /// when MinIO is configured with `MINIO_DOMAIN` and bucket hostnames
    /// resolve to the server.
    pub fn enable_virtual_host_style(mut self, value: bool) -> Self {
        self.config.enable_virtual_host_style = Some(value);
        self
    }

    /// Set the access key ID.
    pub fn access_key_id(mut self, access_key_id: &str) -> Self {
        self.config.access_key_id = Some(access_key_id.to_string());
        self
    }

    /// Set the secret access key.
    pub fn secret_access_key(mut self, secret_access_key: &str) -> Self {
        self.config.secret_access_key = Some(secret_access_key.to_string());
        self
    }

    /// Set the session token for temporary credentials.
    pub fn session_token(mut self, session_token: &str) -> Self {
        self.config.session_token = Some(session_token.to_string());
        self
    }

    /// Disable loading credentials from AWS environment variables and shared profile files.
    ///
    /// Set both [`Self::access_key_id`] and [`Self::secret_access_key`] to sign requests.
    pub fn disable_config_load(mut self) -> Self {
        self.config.disable_config_load = true;
        self
    }

    /// Send requests without signing them.
    pub fn skip_signature(mut self) -> Self {
        self.config.skip_signature = true;
        self
    }
}

impl Builder for MinioBuilder {
    type Config = MinioConfig;

    fn build(self) -> Result<impl Service> {
        let MinioConfig {
            root,
            bucket,
            endpoint,
            region,
            enable_virtual_host_style,
            access_key_id,
            secret_access_key,
            session_token,
            disable_config_load,
            skip_signature,
        } = self.config;

        preset::validate_required(&bucket, MINIO_SCHEME, "bucket must not be empty")?;
        preset::validate_required(&endpoint, MINIO_SCHEME, "endpoint is required for MinIO")?;
        preset::validate_optional(
            region.as_deref(),
            MINIO_SCHEME,
            "region must not be empty when set",
        )?;

        if skip_signature
            && (access_key_id.is_some() || secret_access_key.is_some() || session_token.is_some())
        {
            return Err(preset::config_error(
                MINIO_SCHEME,
                "skip_signature cannot be combined with direct credentials",
            ));
        }

        let config = S3Config {
            root,
            bucket,
            access_key_id,
            secret_access_key,
            session_token,
            disable_config_load,
            skip_signature,
            ..Default::default()
        };
        let connection = preset::Connection {
            endpoint,
            region: region.unwrap_or_else(|| "auto".to_owned()),
            virtual_host_style: enable_virtual_host_style.unwrap_or(false),
        };
        connection.build(config, MINIO_SCHEME)
    }
}

#[cfg(test)]
mod tests {
    use opendal_core::ErrorKind;
    use opendal_core::Operator;

    use super::*;

    #[test]
    fn requires_endpoint() {
        let err = Operator::new(MinioBuilder::default().bucket("bucket")).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(err.to_string().contains("endpoint is required for MinIO"));
    }

    #[test]
    fn rejects_incomplete_credentials() {
        let err = Operator::new(
            MinioBuilder::default()
                .bucket("bucket")
                .endpoint("http://127.0.0.1:9000")
                .session_token("token"),
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(err.to_string().contains("session_token requires both"));
    }

    #[test]
    fn rejects_credentials_in_anonymous_mode() {
        let err = Operator::new(
            MinioBuilder::default()
                .bucket("bucket")
                .endpoint("http://127.0.0.1:9000")
                .access_key_id("access")
                .secret_access_key("secret")
                .skip_signature(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(
            err.to_string()
                .contains("skip_signature cannot be combined with direct credentials")
        );
    }

    #[test]
    fn reports_minio_scheme() {
        let operator = Operator::new(
            MinioBuilder::default()
                .bucket("bucket")
                .endpoint("http://127.0.0.1:9000")
                .access_key_id("access")
                .secret_access_key("secret"),
        )
        .unwrap();
        assert_eq!(operator.info().scheme(), MINIO_SCHEME);
    }
}
