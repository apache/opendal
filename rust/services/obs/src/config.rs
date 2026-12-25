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

use serde::Deserialize;
use serde::Serialize;

use super::backend::ObsBuilder;

/// Config for Huawei-Cloud Object Storage Service (OBS) support.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct ObsConfig {
    /// Root for obs.
    pub root: Option<String>,
    /// Endpoint for obs.
    pub endpoint: Option<String>,
    /// Access key id for obs.
    pub access_key_id: Option<String>,
    /// Secret access key for obs.
    pub secret_access_key: Option<String>,
    /// Security token (a.k.a. session token) for obs.
    ///
    /// Temporary credentials sign with `access_key_id`, `secret_access_key` and
    /// this token, and the signer attaches the token as the
    /// `x-obs-security-token` header.
    ///
    /// If this field is not set, OpenDAL reads the token from the environment
    /// variable `HUAWEI_CLOUD_SECURITY_TOKEN` (unless `disable_config_load` is
    /// enabled).
    pub security_token: Option<String>,
    /// Bucket for obs.
    pub bucket: Option<String>,
    /// Enable virtual host style so that OpenDAL addresses the bucket as
    /// `{bucket}.{endpoint}` and signs with `/bucket/object` as
    /// CanonicalizedResource.
    ///
    /// By default, only Huawei public OBS hostnames (`obs.*.myhuaweicloud.com`
    /// / `obs.*.huawei.com`) use that mode. Every other endpoint is treated as a
    /// bucket-bound custom domain (CNAME), which signs with the endpoint host as
    /// the bucket name. Set this to `true` for an ordinary internal or
    /// third-party OBS service endpoint where the bucket is configured
    /// separately (see #8321).
    ///
    /// The endpoint host must resolve in DNS as `{bucket}.{endpoint host}`.
    /// Virtual host style therefore cannot address a literal IP endpoint, which
    /// Huawei's SDKs keep on path-style addressing, and the endpoint's port and
    /// path are not part of the signed host.
    ///
    /// <!-- @group Behavior -->
    #[serde(
        alias = "virtual_hosted_style_request",
        alias = "enable_virtual_hosted_style"
    )]
    pub enable_virtual_host_style: bool,
    /// Disable config load so that opendal will not load config from
    /// environment.
    ///
    /// For examples:
    ///
    /// - envs like `HUAWEI_CLOUD_ACCESS_KEY_ID`
    pub disable_config_load: bool,
    /// Skip signature will skip loading credentials and signing requests.
    pub skip_signature: bool,
    /// Deprecated: OBS versioning capability is not controlled by service config.
    #[deprecated(
        since = "0.57.0",
        note = "OBS versioning capability is not controlled by this option and this option is no longer needed."
    )]
    pub enable_versioning: bool,
}

pub(crate) fn redact_endpoint(endpoint: &str) -> String {
    let trimmed = endpoint.trim_start();
    let leading = &endpoint[..endpoint.len() - trimmed.len()];
    format!(
        "{leading}{}",
        opendal_core::HttpUri::new(trimmed).redacted_uri()
    )
}

impl Debug for ObsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let endpoint = self.endpoint.as_deref().map(redact_endpoint);
        f.debug_struct("ObsConfig")
            .field("root", &self.root)
            .field("endpoint", &endpoint)
            .field("bucket", &self.bucket)
            .field(
                "security_token",
                &self.security_token.as_ref().map(|_| "<redacted>"),
            )
            .field("disable_config_load", &self.disable_config_load)
            .field("skip_signature", &self.skip_signature)
            .field("enable_virtual_host_style", &self.enable_virtual_host_style)
            .finish_non_exhaustive()
    }
}

impl opendal_core::Configurator for ObsConfig {
    type Builder = ObsBuilder;

    fn from_uri(uri: &opendal_core::OperatorUri) -> opendal_core::Result<Self> {
        let mut map = uri.options().clone();

        if let Some(name) = uri.name() {
            map.insert("bucket".to_string(), name.to_string());
        }

        if let Some(root) = uri.root() {
            map.insert("root".to_string(), root.to_string());
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        ObsBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::Configurator;
    use opendal_core::OperatorUri;

    #[test]
    fn debug_redacts_security_token() {
        let cfg = ObsConfig {
            security_token: Some("super-secret-token".to_string()),
            ..Default::default()
        };

        let debug = format!("{cfg:?}");
        assert!(!debug.contains("super-secret-token"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
    }

    #[test]
    fn debug_redacts_endpoint_credentials() {
        for prefix in ["", " ", "\t"] {
            let endpoint =
                format!("{prefix}https://alice:endpoint-secret@example.com?token=query-secret");
            let builder = ObsBuilder::default().endpoint(&endpoint);
            for debug in [format!("{builder:?}"), format!("{:?}", builder.config)] {
                for secret in ["alice", "endpoint-secret", "query-secret"] {
                    assert!(!debug.contains(secret), "{debug}");
                }
                let expected = format!(
                    "endpoint: Some({:?})",
                    format!("{prefix}https://[REDACTED]@example.com?token=[REDACTED]")
                );
                assert!(debug.contains(&expected), "{debug}");
            }
        }
    }

    #[test]
    fn from_uri_extracts_bucket_and_root() {
        let uri = OperatorUri::new(
            "obs://example-bucket/path/to/root",
            Vec::<(String, String)>::new(),
        )
        .unwrap();
        let cfg = ObsConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.bucket.as_deref(), Some("example-bucket"));
        assert_eq!(cfg.root.as_deref(), Some("path/to/root"));
        assert!(!cfg.enable_virtual_host_style);
    }

    #[test]
    fn from_uri_accepts_virtual_host_style_aliases() {
        for key in [
            "enable_virtual_host_style",
            "virtual_hosted_style_request",
            "enable_virtual_hosted_style",
        ] {
            let uri = OperatorUri::new(
                "obs://example-bucket/root",
                vec![(key.to_string(), "true".to_string())],
            )
            .unwrap();
            let cfg = ObsConfig::from_uri(&uri).unwrap();
            assert!(
                cfg.enable_virtual_host_style,
                "alias {key} should enable virtual host style"
            );
        }
    }
}
