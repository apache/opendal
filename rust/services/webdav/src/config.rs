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

use super::backend::WebdavBuilder;

/// Config for [WebDAV](https://datatracker.ietf.org/doc/html/rfc4918) backend support.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct WebdavConfig {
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
    /// Disable automatic parent directory creation before writing files.
    ///
    /// By default, OpenDAL checks for parent directories using `PROPFIND` and creates
    /// missing directories using `MKCOL` before writing files. Enable this option to
    /// skip those checks and `MKCOL` calls for servers such as `bazel-remote`.
    ///
    /// Explicit `create_dir` calls are unaffected.
    ///
    /// Default: `false`
    pub disable_create_dir: bool,
    /// Disable native recursive listing with WebDAV's `Depth: infinity`.
    ///
    /// Set this to `true` for servers that reject or ignore infinity depth.
    /// With capability simulation enabled, OpenDAL walks the directory tree
    /// using `Depth: 1` requests instead.
    ///
    /// The default is `false`.
    pub disable_depth_infinity: bool,
    /// The XML namespace prefix for user metadata properties.
    ///
    /// This prefix is used in PROPPATCH/PROPFIND XML requests.
    /// Different servers may require different prefixes.
    ///
    /// Default: "opendal"
    pub user_metadata_prefix: Option<String>,
    /// The XML namespace URI for user metadata properties.
    ///
    /// This URI uniquely identifies the namespace for custom properties.
    /// Different servers may require different namespace URIs.
    /// For example, Nextcloud might work better with its own namespace.
    ///
    /// Default: `https://opendal.apache.org/ns`
    pub user_metadata_uri: Option<String>,
}

impl Debug for WebdavConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebdavConfig")
            .field("endpoint", &self.endpoint.as_deref().map(RedactedEndpoint))
            .field("username", &self.username)
            .field("root", &self.root)
            .field("disable_create_dir", &self.disable_create_dir)
            .field("disable_depth_infinity", &self.disable_depth_infinity)
            .field("user_metadata_prefix", &self.user_metadata_prefix)
            .field("user_metadata_uri", &self.user_metadata_uri)
            .finish_non_exhaustive()
    }
}

impl opendal_core::Configurator for WebdavConfig {
    type Builder = WebdavBuilder;

    fn from_uri(uri: &opendal_core::OperatorUri) -> opendal_core::Result<Self> {
        let mut map = uri.options().clone();
        if let Some(authority) = uri.authority() {
            map.insert("endpoint".to_string(), format!("https://{authority}"));
        }

        if let Some(root) = uri.root() {
            map.insert("root".to_string(), root.to_string());
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        WebdavBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::Builder;
    use opendal_core::Configurator;
    use opendal_core::OperatorUri;

    #[test]
    fn debug_redacts_endpoint_credentials() {
        let builder = WebdavBuilder::default()
            .endpoint("https://dav-user-marker@dav.invalid/storage?view=dav-query-marker")
            .root("/diagnostics/");
        for rendered in [
            format!("{:?}", builder.config),
            format!("{builder:#?}"),
            format!(
                "{:#?}",
                builder
                    .endpoint("https://dav.invalid/storage%3Fview=dav-query-marker")
                    .build()
                    .unwrap()
            ),
        ] {
            assert!(rendered.contains("/diagnostics/"), "{rendered}");
            assert!(!rendered.contains("dav-user-marker"), "{rendered}");
            assert!(!rendered.contains("dav-query-marker"), "{rendered}");
        }
    }

    #[test]
    fn from_uri_sets_endpoint_and_root() {
        let uri = OperatorUri::new(
            "webdav://webdav.example.com/remote.php/webdav",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        let cfg = WebdavConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("https://webdav.example.com"));
        assert_eq!(cfg.root.as_deref(), Some("remote.php/webdav"));
    }

    #[test]
    fn from_uri_ignores_endpoint_override() {
        let uri = OperatorUri::new(
            "webdav://dav.internal/data",
            vec![(
                "endpoint".to_string(),
                "http://dav.internal:8080".to_string(),
            )],
        )
        .unwrap();

        let cfg = WebdavConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("https://dav.internal"));
    }

    #[test]
    fn removed_deprecated_options_are_ignored() {
        let uri = OperatorUri::new(
            "webdav://dav.example.com/remote",
            vec![
                ("disable_copy".to_string(), "not-a-bool".to_string()),
                ("enable_user_metadata".to_string(), "false".to_string()),
                ("enable_conditional_read".to_string(), "false".to_string()),
            ],
        )
        .unwrap();

        let cfg = WebdavConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("https://dav.example.com"));
        assert_eq!(cfg.root.as_deref(), Some("remote"));

        let op = opendal_core::Operator::from_iter::<WebdavBuilder>(vec![
            (
                "endpoint".to_string(),
                "https://dav.example.com".to_string(),
            ),
            ("DISABLE_COPY".to_string(), "not-a-bool".to_string()),
            ("enable_user_metadata".to_string(), "false".to_string()),
            ("enable_conditional_read".to_string(), "false".to_string()),
        ])
        .unwrap();
        let cap = op.info().capability();
        assert!(cap.copy());
        assert!(cap.write_with_user_metadata());
        assert!(cap.read_with_if_match());
        assert!(cap.read_with_if_none_match());
        assert!(cap.read_with_if_modified_since());
        assert!(cap.read_with_if_unmodified_since());
    }

    #[test]
    fn from_uri_propagates_disable_create_dir() {
        let uri = OperatorUri::new(
            "webdav://dav.example.com",
            vec![("disable_create_dir".to_string(), "true".to_string())],
        )
        .unwrap();

        let cfg = WebdavConfig::from_uri(&uri).unwrap();
        assert!(cfg.disable_create_dir);
    }
}
