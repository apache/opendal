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
use std::time::Duration;

use opendal_core::raw::*;
use serde::Deserialize;
use serde::Serialize;

use super::CLOUDFLARE_KV_SCHEME;
use super::backend::CloudflareKvBuilder;

/// Cloudflare KV Service Support.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CloudflareKvConfig {
    /// The token used to authenticate with CloudFlare.
    pub api_token: Option<String>,
    /// The account ID used to authenticate with CloudFlare. Used as URI path parameter.
    pub account_id: Option<String>,
    /// The namespace ID. Used as URI path parameter.
    pub namespace_id: Option<String>,
    /// The default ttl for write operations.
    #[serde(default, with = "serde_option_duration")]
    pub default_ttl: Option<Duration>,

    /// Root within this backend.
    pub root: Option<String>,
}

impl Debug for CloudflareKvConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloudflareKvConfig")
            .field("account_id", &self.account_id)
            .field("namespace_id", &self.namespace_id)
            .field("default_ttl", &self.default_ttl)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl opendal_core::Configurator for CloudflareKvConfig {
    type Builder = CloudflareKvBuilder;

    fn from_uri(uri: &opendal_core::OperatorUri) -> opendal_core::Result<Self> {
        let mut map = uri.options().clone();
        if let Some(account_id) = uri.name() {
            map.insert("account_id".to_string(), account_id.to_string());
        }

        if let Some(raw_root) = uri.root() {
            let (namespace_id, root) = raw_root.split_once('/').unwrap_or((raw_root, ""));
            if namespace_id.is_empty() {
                return Err(opendal_core::Error::new(
                    opendal_core::ErrorKind::ConfigInvalid,
                    "namespace id is required in uri path",
                )
                .with_context("service", CLOUDFLARE_KV_SCHEME));
            }
            map.insert("namespace_id".to_string(), namespace_id.to_string());
            if !root.is_empty() {
                map.insert("root".to_string(), root.to_string());
            }
        }

        for key in ["account_id", "namespace_id"] {
            if !map.contains_key(key) {
                return Err(opendal_core::Error::new(
                    opendal_core::ErrorKind::ConfigInvalid,
                    format!("{key} is required"),
                )
                .with_context("service", CLOUDFLARE_KV_SCHEME));
            }
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        CloudflareKvBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::Configurator;
    use opendal_core::OperatorUri;

    #[test]
    fn from_uri_extracts_ids_and_root() {
        let uri = OperatorUri::new(
            "cloudflare-kv://acc123/ns456/prefix/dir",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        let cfg = CloudflareKvConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.account_id.as_deref(), Some("acc123"));
        assert_eq!(cfg.namespace_id.as_deref(), Some("ns456"));
        assert_eq!(cfg.root.as_deref(), Some("prefix/dir"));
    }

    #[test]
    fn from_uri_accepts_ids_from_options() {
        let options = [
            ("account_id", "acc123"),
            ("namespace_id", "id456"),
            ("root", "cache"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()));

        let uri = OperatorUri::new("cloudflare-kv", options.clone()).unwrap();
        let cfg = CloudflareKvConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.account_id.as_deref(), Some("acc123"));
        assert_eq!(cfg.namespace_id.as_deref(), Some("id456"));
        assert_eq!(cfg.root.as_deref(), Some("cache"));

        for missing in ["account_id", "namespace_id"] {
            let options = options.clone().into_iter().filter(|(k, _)| k != missing);
            let uri = OperatorUri::new("cloudflare-kv", options).unwrap();
            let err = CloudflareKvConfig::from_uri(&uri).unwrap_err();
            assert_eq!(err.kind(), opendal_core::ErrorKind::ConfigInvalid);
        }
    }

    #[test]
    fn from_uri_requires_namespace() {
        let uri =
            OperatorUri::new("cloudflare-kv://acc123", Vec::<(String, String)>::new()).unwrap();

        assert!(CloudflareKvConfig::from_uri(&uri).is_err());
    }

    #[test]
    fn from_iter_parses_default_ttl() {
        let cfg = CloudflareKvConfig::from_iter([("default_ttl".to_string(), "PT1M".to_string())])
            .unwrap();

        assert_eq!(cfg.default_ttl, Some(Duration::from_secs(60)));
        let unset =
            CloudflareKvConfig::from_iter([("default_ttl".to_string(), String::new())]).unwrap();
        assert_eq!(unset.default_ttl, None);
    }

    #[test]
    fn json_duration_keeps_optional_string_format() {
        use serde_json::json;

        for (input, duration, output) in [
            (r#"{}"#, None, None),
            (r#"{"default_ttl":null}"#, None, None),
            (
                r#"{"default_ttl":"0s"}"#,
                Some(Duration::ZERO),
                Some("PT0S"),
            ),
            (
                r#"{"default_ttl":"1500ms"}"#,
                Some(Duration::from_millis(1500)),
                Some("PT1.5S"),
            ),
            (
                r#"{"default_ttl":"PT1.500000001S"}"#,
                Some(Duration::new(1, 500_000_001)),
                Some("PT1.500000001S"),
            ),
            (
                r#"{"default_ttl":"PT18446744073709551615.999999999S"}"#,
                Some(Duration::MAX),
                Some("PT5124095576030431H15.999999999S"),
            ),
        ] {
            let config: CloudflareKvConfig = serde_json::from_str(input).unwrap();
            assert_eq!(config.default_ttl, duration, "{input}");
            let serialized = serde_json::to_value(&config).unwrap();
            assert_eq!(
                serialized.get("default_ttl"),
                Some(&json!(output)),
                "{input}"
            );
            let decoded: CloudflareKvConfig = serde_json::from_value(serialized).unwrap();
            assert_eq!(decoded.default_ttl, duration, "{input}");
        }
    }

    #[test]
    fn json_duration_rejects_negative_and_out_of_range_values() {
        use serde_json::json;

        for value in [
            "-1ns",
            "-0s",
            "-PT0S",
            "0s ago",
            "PT0.0000000001S",
            "PT18446744073709551616S",
        ] {
            assert!(
                serde_json::from_value::<CloudflareKvConfig>(json!({"default_ttl": value}))
                    .is_err(),
                "{value}"
            );
        }
    }
}
