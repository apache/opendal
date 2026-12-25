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

use super::backend::HttpBuilder;

/// Config for Http service support.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct HttpConfig {
    /// endpoint of this backend
    pub endpoint: Option<String>,
    /// username of this backend
    pub username: Option<String>,
    /// password of this backend
    pub password: Option<String>,
    /// token of this backend
    pub token: Option<String>,
    /// root of this backend
    pub root: Option<String>,
}

impl Debug for HttpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let endpoint = self.endpoint.as_deref().map(|endpoint| {
            let trimmed = endpoint.trim_start();
            let prefix = &endpoint[..endpoint.len() - trimmed.len()];
            let uri = opendal_core::HttpUri::new(trimmed);
            format!("{prefix}{}", uri.redacted_uri())
        });
        f.debug_struct("HttpConfig")
            .field("endpoint", &endpoint)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl opendal_core::Configurator for HttpConfig {
    type Builder = HttpBuilder;

    fn from_uri(uri: &opendal_core::OperatorUri) -> opendal_core::Result<Self> {
        let mut map = uri.options().clone();
        if let Some(authority) = uri.authority() {
            map.insert(
                "endpoint".to_string(),
                format!("{}://{}", uri.scheme(), authority),
            );
        }

        if let Some(username) = uri.username() {
            map.entry("username".to_string())
                .or_insert_with(|| username.to_string());
        }

        if let Some(password) = uri.password() {
            map.entry("password".to_string())
                .or_insert_with(|| password.to_string());
        }

        if let Some(root) = uri.root() {
            map.insert("root".to_string(), root.to_string());
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        HttpBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::Configurator;
    use opendal_core::Operator;
    use opendal_core::OperatorUri;

    fn register_http() {
        let once = std::sync::Once::new();
        once.call_once(|| {
            let registry = opendal_core::OperatorRegistry::get();
            crate::register_http_service(registry);
        });
    }

    #[test]
    fn from_uri_sets_endpoint_and_root() {
        let uri = OperatorUri::new(
            "http://example.com/static/assets",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        let cfg = HttpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("http://example.com"));
        assert_eq!(cfg.root.as_deref(), Some("static/assets"));
    }

    #[test]
    fn from_uri_allows_missing_authority() {
        let uri = OperatorUri::new("http", Vec::<(String, String)>::new()).unwrap();

        let cfg = HttpConfig::from_uri(&uri).unwrap();
        assert!(cfg.endpoint.is_none());
    }

    #[test]
    fn from_uri_preserves_query_options() {
        let uri = OperatorUri::new(
            "http://cdn.example.com/data?token=abc123",
            Vec::<(String, String)>::new(),
        )
        .unwrap();
        let cfg = HttpConfig::from_uri(&uri).unwrap();

        assert_eq!(cfg.endpoint.as_deref(), Some("http://cdn.example.com"));
        assert_eq!(cfg.token.as_deref(), Some("abc123"));
    }

    #[test]
    fn from_uri_ignores_endpoint_override() {
        let uri = OperatorUri::new(
            "http://example.com/data",
            vec![(
                "endpoint".to_string(),
                "https://cdn.example.com".to_string(),
            )],
        )
        .unwrap();
        let cfg = HttpConfig::from_uri(&uri).unwrap();

        assert_eq!(cfg.endpoint.as_deref(), Some("http://example.com"));
    }

    #[test]
    fn operator_from_uri_http() {
        register_http();
        let op = Operator::from_uri("http://example.com").unwrap();
        assert_eq!(op.info().scheme(), "http");
    }

    #[test]
    fn operator_from_uri_https() {
        register_http();
        let op = Operator::from_uri("https://example.com").unwrap();
        assert_eq!(op.info().scheme(), "http");
    }

    #[test]
    fn from_uri_with_https_scheme() {
        // "https" is an alias for "http" to support standard https:// URIs
        let uri = OperatorUri::new("https://example.com", Vec::<(String, String)>::new()).unwrap();
        let cfg = HttpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("https://example.com"));
    }

    #[test]
    fn from_uri_extracts_credentials() {
        let uri = OperatorUri::new(
            "https://alice:secret@example.com/static",
            Vec::<(String, String)>::new(),
        )
        .unwrap();
        let cfg = HttpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("https://example.com"));
        assert_eq!(cfg.root.as_deref(), Some("static"));
        assert_eq!(cfg.username.as_deref(), Some("alice"));
        assert_eq!(cfg.password.as_deref(), Some("secret"));

        let encoded = OperatorUri::new(
            "https://alice%40corp:p%40ss%3Aword@example.com/static",
            Vec::<(String, String)>::new(),
        )
        .unwrap();
        let cfg = HttpConfig::from_uri(&encoded).unwrap();
        assert_eq!(cfg.username.as_deref(), Some("alice@corp"));
        assert_eq!(cfg.password.as_deref(), Some("p@ss:word"));

        let user_only = OperatorUri::new(
            "https://alice@example.com/static",
            Vec::<(String, String)>::new(),
        )
        .unwrap();
        let cfg = HttpConfig::from_uri(&user_only).unwrap();
        assert_eq!(cfg.username.as_deref(), Some("alice"));
        assert!(cfg.password.is_none());
    }

    #[test]
    fn from_uri_respects_explicit_credential_overrides() {
        let uri = OperatorUri::new(
            "https://alice:uri-secret@example.com/static",
            vec![
                ("username".to_string(), "bob".to_string()),
                ("password".to_string(), "opt-secret".to_string()),
            ],
        )
        .unwrap();
        let cfg = HttpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.username.as_deref(), Some("bob"));
        assert_eq!(cfg.password.as_deref(), Some("opt-secret"));

        let query_uri = OperatorUri::new(
            "https://alice:uri-secret@example.com/static?username=carol&password=query-secret",
            Vec::<(String, String)>::new(),
        )
        .unwrap();
        let cfg = HttpConfig::from_uri(&query_uri).unwrap();
        assert_eq!(cfg.username.as_deref(), Some("carol"));
        assert_eq!(cfg.password.as_deref(), Some("query-secret"));
    }

    #[test]
    fn operator_from_uri_credentials_disable_presign() {
        register_http();

        let authed = Operator::from_uri("https://alice:secret@example.com/static").unwrap();
        let authed_cap = authed.info().capability();
        assert!(!authed_cap.presign());
        assert!(!authed_cap.presign_read());
        assert!(!authed_cap.presign_stat());

        let unauthed = Operator::from_uri("https://example.com/static").unwrap();
        let unauthed_cap = unauthed.info().capability();
        assert!(unauthed_cap.presign());
        assert!(unauthed_cap.presign_read());
        assert!(unauthed_cap.presign_stat());
    }

    #[test]
    fn debug_redacts_endpoint_and_omits_credentials() {
        for prefix in ["", " ", "\t"] {
            let endpoint =
                format!("{prefix}https://alice:uri-secret@example.com/static?token=q-secret");
            let builder = HttpBuilder::default()
                .endpoint(&endpoint)
                .username("bob")
                .password("field-password")
                .token("field-token")
                .root("/data");

            for debug in [format!("{builder:?}"), format!("{:?}", builder.config)] {
                for secret in [
                    "alice",
                    "uri-secret",
                    "q-secret",
                    "bob",
                    "field-password",
                    "field-token",
                ] {
                    assert!(!debug.contains(secret), "{debug}");
                }
                let expected = format!(
                    "endpoint: Some({:?})",
                    format!("{prefix}https://[REDACTED]@example.com/static?token=[REDACTED]")
                );
                assert!(debug.contains(&expected), "{debug}");
                assert!(debug.contains("/data"), "{debug}");
            }
        }

        let plain = HttpConfig {
            endpoint: Some("https://example.com".to_string()),
            ..Default::default()
        };
        let plain_debug = format!("{plain:?}");
        assert!(
            plain_debug.contains("endpoint: Some(\"https://example.com\")"),
            "{plain_debug}"
        );
    }
}
