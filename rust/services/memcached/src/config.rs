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

use opendal_core::Configurator;
use opendal_core::OperatorUri;
use opendal_core::Result;
use opendal_core::raw::*;
use serde::Deserialize;
use serde::Serialize;

use super::backend::MemcachedBuilder;

/// Config for MemCached services support
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct MemcachedConfig {
    /// network address of the memcached service.
    ///
    /// For example: "tcp://localhost:11211"
    pub endpoint: Option<String>,
    /// Enable TLS for TCP connections. Defaults to false.
    ///
    /// The server certificate must match the endpoint host and a native trust root.
    pub enable_tls: bool,
    /// the working directory of the service. Can be "/path/to/dir"
    ///
    /// default is "/"
    pub root: Option<String>,
    /// Memcached username, optional.
    pub username: Option<String>,
    /// Memcached password, optional.
    pub password: Option<String>,
    /// The default ttl for put operations.
    #[serde(default, with = "serde_option_duration")]
    pub default_ttl: Option<Duration>,
    /// The maximum number of connections allowed.
    ///
    /// default is 10
    pub connection_pool_max_size: Option<usize>,
}

impl Debug for MemcachedConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemcachedConfig")
            .field("endpoint", &self.endpoint.as_deref().map(RedactedEndpoint))
            .field("enable_tls", &self.enable_tls)
            .field("root", &self.root)
            .field("username", &self.username)
            .field("default_ttl", &self.default_ttl)
            .finish_non_exhaustive()
    }
}

impl Configurator for MemcachedConfig {
    type Builder = MemcachedBuilder;

    fn from_uri(uri: &OperatorUri) -> Result<Self> {
        let mut map = uri.options().clone();
        if let Some(authority) = uri.authority() {
            map.insert("endpoint".to_string(), format!("tcp://{authority}"));
        }

        if let Some(username) = uri.username() {
            map.entry("username".to_string())
                .or_insert_with(|| username.to_string());
        }

        if let Some(password) = uri.password() {
            map.entry("password".to_string())
                .or_insert_with(|| password.to_string());
        }

        if let Some(root) = uri.root()
            && !root.is_empty()
        {
            map.insert("root".to_string(), root.to_string());
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        MemcachedBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_uri_sets_endpoint_and_root() -> Result<()> {
        let uri = OperatorUri::new(
            "memcached://cache.local:11211/app/session",
            Vec::<(String, String)>::new(),
        )?;

        let cfg = MemcachedConfig::from_uri(&uri)?;
        assert_eq!(cfg.endpoint.as_deref(), Some("tcp://cache.local:11211"));
        assert_eq!(cfg.root.as_deref(), Some("app/session"));
        assert!(!cfg.enable_tls);
        Ok(())
    }

    #[test]
    fn from_uri_enables_tls() -> Result<()> {
        let uri = OperatorUri::new(
            "memcached://cache.local:11212/",
            vec![("enable_tls".to_string(), "true".to_string())],
        )?;
        assert!(MemcachedConfig::from_uri(&uri)?.enable_tls);
        Ok(())
    }

    #[test]
    fn from_iter_parses_default_ttl() -> Result<()> {
        let cfg = MemcachedConfig::from_iter([("default_ttl".to_string(), "1500ms".to_string())])?;

        assert_eq!(cfg.default_ttl, Some(Duration::from_millis(1500)));
        Ok(())
    }

    #[test]
    fn from_uri_extracts_userinfo_and_respects_explicit_options() -> Result<()> {
        let uri = OperatorUri::new(
            "memcached://alice:s%40cret@cache.local:11211/app/session",
            Vec::<(String, String)>::new(),
        )?;

        let cfg = MemcachedConfig::from_uri(&uri)?;
        assert_eq!(cfg.endpoint.as_deref(), Some("tcp://cache.local:11211"));
        assert_eq!(cfg.root.as_deref(), Some("app/session"));
        assert_eq!(cfg.username.as_deref(), Some("alice"));
        assert_eq!(cfg.password.as_deref(), Some("s@cret"));
        assert!(!format!("{cfg:?}").contains("s@cret"));

        let uri_with_overrides = OperatorUri::new(
            "memcached://alice:uri_pass@cache.local:11211/",
            vec![
                ("username".to_string(), "bob".to_string()),
                ("password".to_string(), "opt_pass".to_string()),
            ],
        )?;
        let cfg_override = MemcachedConfig::from_uri(&uri_with_overrides)?;
        assert_eq!(cfg_override.username.as_deref(), Some("bob"));
        assert_eq!(cfg_override.password.as_deref(), Some("opt_pass"));
        Ok(())
    }
}
