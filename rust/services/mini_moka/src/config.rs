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

use std::time::Duration;

use opendal_core::Configurator;
use opendal_core::OperatorUri;
use opendal_core::Result;
use opendal_core::raw::serde_option_duration;
use serde::Deserialize;
use serde::Serialize;

use super::backend::MiniMokaBuilder;

/// Config for mini-moka support.
#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct MiniMokaConfig {
    /// Sets the max capacity of the cache.
    ///
    /// Refer to [`mini-moka::sync::CacheBuilder::max_capacity`](https://docs.rs/mini-moka/latest/mini_moka/sync/struct.CacheBuilder.html#method.max_capacity)
    pub max_capacity: Option<u64>,
    /// Sets the time to live of the cache.
    ///
    /// Refer to [`mini-moka::sync::CacheBuilder::time_to_live`](https://docs.rs/mini-moka/latest/mini_moka/sync/struct.CacheBuilder.html#method.time_to_live)
    #[serde(default, with = "serde_option_duration")]
    pub time_to_live: Option<Duration>,
    /// Sets the time to idle of the cache.
    ///
    /// Refer to [`mini-moka::sync::CacheBuilder::time_to_idle`](https://docs.rs/mini-moka/latest/mini_moka/sync/struct.CacheBuilder.html#method.time_to_idle)
    #[serde(default, with = "serde_option_duration")]
    pub time_to_idle: Option<Duration>,

    /// root path of this backend
    pub root: Option<String>,
}

impl Configurator for MiniMokaConfig {
    type Builder = MiniMokaBuilder;

    fn from_uri(uri: &OperatorUri) -> Result<Self> {
        let mut map = uri.options().clone();

        if let Some(root) = uri.root()
            && !root.is_empty()
        {
            map.insert("root".to_string(), root.to_string());
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        MiniMokaBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_uri_sets_root_and_preserves_ttl() -> Result<()> {
        let uri = OperatorUri::new(
            "mini-moka:///session",
            vec![("time_to_live".to_string(), "300s".to_string())],
        )?;

        let cfg = MiniMokaConfig::from_uri(&uri)?;
        assert_eq!(cfg.root.as_deref(), Some("session"));
        assert_eq!(cfg.time_to_live, Some(Duration::from_secs(300)));
        Ok(())
    }

    #[test]
    fn from_iter_parses_cache_durations() -> Result<()> {
        let cfg = MiniMokaConfig::from_iter([
            ("time_to_live".to_string(), "1500ms".to_string()),
            ("time_to_idle".to_string(), "2s".to_string()),
        ])?;

        assert_eq!(cfg.time_to_live, Some(Duration::from_millis(1500)));
        assert_eq!(cfg.time_to_idle, Some(Duration::from_secs(2)));

        let cfg = MiniMokaConfig::from_iter([
            ("time_to_live".to_string(), "PT1.500000001S".to_string()),
            ("time_to_idle".to_string(), "PT2S".to_string()),
        ])?;
        assert_eq!(cfg.time_to_live, Some(Duration::new(1, 500_000_001)));
        assert_eq!(cfg.time_to_idle, Some(Duration::from_secs(2)));
        Ok(())
    }
}
