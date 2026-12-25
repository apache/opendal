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
use serde::Deserialize;
use serde::Serialize;

use super::backend::RemoteStorageBuilder;

/// Config for the remoteStorage service.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct RemoteStorageConfig {
    /// Storage root URL of the user's account, as published in the
    /// `href` of the user's WebFinger `remotestorage` link.
    ///
    /// For example: `https://storage.example.com/alice`
    ///
    /// This field is required.
    ///
    /// <!-- @example https://storage.example.com/alice -->
    /// <!-- @required true -->
    pub endpoint: Option<String>,
    /// OAuth bearer token granted by the user's storage server.
    pub token: Option<String>,
    /// Root path inside the storage, for example `/documents/`.
    pub root: Option<String>,
    /// Origin of the application the token was granted to, sent as the
    /// `Origin` header on every request.
    ///
    /// Set this when the server binds tokens to the origin of the
    /// application's `redirect_uri`, as armadietto does. For example:
    /// `https://app.example.com`
    pub origin: Option<String>,
}

impl Debug for RemoteStorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteStorageConfig")
            .field("endpoint", &self.endpoint.as_deref().map(RedactedEndpoint))
            .field("root", &self.root)
            .field("origin", &self.origin.as_deref().map(RedactedEndpoint))
            .finish_non_exhaustive()
    }
}

impl opendal_core::Configurator for RemoteStorageConfig {
    type Builder = RemoteStorageBuilder;

    /// Parse `remotestorage://<host>/<storage path>?token=...`.
    ///
    /// The authority and path form an `https` storage root, because the
    /// storage root path differs between servers and cannot be told apart
    /// from an OpenDAL root. Set `root` as a query option.
    fn from_uri(uri: &opendal_core::OperatorUri) -> opendal_core::Result<Self> {
        let mut map = uri.options().clone();
        if let Some(authority) = uri.authority() {
            let endpoint = match uri.root() {
                Some(path) if !path.is_empty() => format!("https://{authority}/{path}"),
                _ => format!("https://{authority}"),
            };
            map.insert("endpoint".to_string(), endpoint);
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        RemoteStorageBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::Builder;
    use opendal_core::Configurator;
    use opendal_core::OperatorUri;

    #[test]
    fn from_uri_builds_https_storage_root() {
        let uri = OperatorUri::new(
            "remotestorage://storage.example.com/alice?token=abc&root=/documents/",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        let cfg = RemoteStorageConfig::from_uri(&uri).unwrap();
        assert_eq!(
            cfg.endpoint.as_deref(),
            Some("https://storage.example.com/alice")
        );
        assert_eq!(cfg.token.as_deref(), Some("abc"));
        assert_eq!(cfg.root.as_deref(), Some("/documents/"));
    }

    #[test]
    fn debug_redacts_endpoint_and_omits_token() {
        let builder = RemoteStorageBuilder::default()
            .endpoint("https://storage-user-marker@storage.invalid/account")
            .token("secret-token")
            .root("/diagnostics/");
        for rendered in [
            format!("{:?}", builder.config),
            format!("{builder:#?}"),
            format!(
                "{:#?}",
                builder
                    .endpoint("https://storage.invalid/account")
                    .build()
                    .unwrap()
            ),
        ] {
            assert!(rendered.contains("/diagnostics/"), "{rendered}");
            assert!(!rendered.contains("storage-user-marker"), "{rendered}");
            assert!(!rendered.contains("secret-token"), "{rendered}");
        }
    }
}
