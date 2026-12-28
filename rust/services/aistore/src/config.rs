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

use opendal_core::raw::RedactedEndpoint;
use opendal_core::*;
use serde::Deserialize;
use serde::Serialize;

use super::AISTORE_SCHEME;
use super::backend::AistoreBuilder;

/// Configuration for NVIDIA AIStore service support.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct AistoreConfig {
    /// Root path within the bucket for all operations.
    ///
    /// <!-- @example /datasets/train -->
    /// <!-- @default / -->
    /// <!-- @group target -->
    pub root: Option<String>,

    /// Base URL of the AIStore proxy/gateway node.
    ///
    /// <!-- @example http://127.0.0.1:8080 -->
    /// <!-- @required true -->
    /// <!-- @group connection -->
    /// <!-- @minimal true -->
    pub endpoint: Option<String>,

    /// Bucket name in AIStore.
    ///
    /// <!-- @example my-bucket -->
    /// <!-- @required true -->
    /// <!-- @group target -->
    /// <!-- @minimal true -->
    pub bucket: Option<String>,

    /// Storage provider of the bucket (`ais`, `aws`, `gcp`, `azure`, `oci`).
    ///
    /// Defaults to `ais` when unset.
    ///
    /// <!-- @example ais -->
    /// <!-- @default ais -->
    /// <!-- @group target -->
    pub provider: Option<String>,

    /// Optional bucket namespace in AIStore format (for example `#ns` or `@uuid#ns`).
    ///
    /// <!-- @example #my-ns -->
    /// <!-- @group target -->
    pub namespace: Option<String>,

    /// Optional JWT bearer token for AIStore AuthN (`Authorization: Bearer <token>`).
    ///
    /// <!-- @group credentials -->
    pub token: Option<String>,
}

impl Debug for AistoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AistoreConfig")
            .field("root", &self.root)
            .field("endpoint", &self.endpoint.as_deref().map(RedactedEndpoint))
            .field("bucket", &self.bucket)
            .field("provider", &self.provider)
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

impl Configurator for AistoreConfig {
    type Builder = AistoreBuilder;

    /// Parse `aistore://<host>:<port>/<bucket>/<optional-root>?provider=ais`.
    fn from_uri(uri: &OperatorUri) -> Result<Self> {
        let mut map = uri.options().clone();
        if let Some(authority) = uri.authority() {
            map.entry("endpoint".to_string())
                .or_insert_with(|| format!("http://{authority}"));
        }

        if let Some(raw_path) = uri.root() {
            let trimmed = raw_path.trim_matches('/');
            if !trimmed.is_empty() {
                let (bucket, remainder) = match trimmed.split_once('/') {
                    Some((bucket_seg, rest)) => (bucket_seg, Some(rest)),
                    None => (trimmed, None),
                };
                if bucket.is_empty() {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "bucket is required in uri path",
                    )
                    .with_context("service", AISTORE_SCHEME));
                }
                map.insert("bucket".to_string(), bucket.to_string());
                if let Some(rest) = remainder
                    && !rest.is_empty()
                {
                    map.insert("root".to_string(), rest.to_string());
                }
            }
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        AistoreBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_uri_extracts_endpoint_bucket_root_and_options() {
        let uri = OperatorUri::new(
            "aistore://127.0.0.1:8080/datasets/train/v1?provider=aws&namespace=%23ml",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        let cfg = AistoreConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("http://127.0.0.1:8080"));
        assert_eq!(cfg.bucket.as_deref(), Some("datasets"));
        assert_eq!(cfg.root.as_deref(), Some("train/v1"));
        assert_eq!(cfg.provider.as_deref(), Some("aws"));
        assert_eq!(cfg.namespace.as_deref(), Some("#ml"));
    }

    #[test]
    fn debug_redacts_endpoint_and_omits_token() {
        let builder = AistoreBuilder::default()
            .endpoint("http://secret-user@127.0.0.1:8080")
            .bucket("datasets")
            .token("jwt-secret-token")
            .root("/train/");

        for rendered in [
            format!("{:?}", builder.config),
            format!("{builder:#?}"),
            format!(
                "{:#?}",
                builder.endpoint("http://127.0.0.1:8080").build().unwrap()
            ),
        ] {
            assert!(
                rendered.contains("datasets") || rendered.contains("/train/"),
                "{rendered}"
            );
            assert!(!rendered.contains("secret-user"), "{rendered}");
            assert!(!rendered.contains("jwt-secret-token"), "{rendered}");
        }
    }
}
