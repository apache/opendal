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

use std::collections::HashMap;
use std::fmt::Debug;
use std::time::Duration;

use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::raw::ConfigDeserializer;
use opendal_core::raw::RedactedEndpoint;
use opendal_core::raw::serde_option_duration;
use serde::Deserialize;
use serde::Serialize;

use super::backend::SftpBuilder;

/// Config for Sftp Service support.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct SftpConfig {
    /// endpoint of this backend
    pub endpoint: Option<String>,
    /// root of this backend
    pub root: Option<String>,
    /// user of this backend
    pub user: Option<String>,
    /// key of this backend
    pub key: Option<String>,
    /// Password for SSH password authentication, including an empty string. Mutually exclusive with `key`.
    pub password: Option<String>,
    /// known_hosts_strategy of this backend
    pub known_hosts_strategy: Option<String>,
    /// Time limit for waiting for an SFTP connection pool slot. Defaults to 10 seconds. Zero disables the limit.
    #[serde(default, with = "serde_option_duration")]
    pub acquire_timeout: Option<Duration>,
    /// Time limit for each SFTP connection setup stage and each pooled connection health check. Defaults to 10 seconds. Zero disables the limit.
    #[serde(default, with = "serde_option_duration")]
    pub connect_timeout: Option<Duration>,
    /// Deprecated: the SSH client no longer uses a control socket.
    #[deprecated(
        since = "0.60.0",
        note = "The SSH client no longer uses a control socket, so this option has no effect."
    )]
    pub control_directory: Option<String>,
    /// Deprecated: SFTP copy capability is enabled by default.
    #[deprecated(
        since = "0.57.0",
        note = "SFTP copy capability is enabled by default and this option is no longer needed."
    )]
    pub enable_copy: bool,
}

impl Debug for SftpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SftpConfig")
            .field("endpoint", &self.endpoint.as_deref().map(RedactedEndpoint))
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl opendal_core::Configurator for SftpConfig {
    type Builder = SftpBuilder;

    fn from_uri(uri: &opendal_core::OperatorUri) -> opendal_core::Result<Self> {
        let mut map = uri.options().clone();
        if let Some(authority) = uri.authority() {
            map.insert("endpoint".to_string(), format!("ssh://{authority}"));
        }

        if let Some(username) = uri.username() {
            map.entry("user".to_string())
                .or_insert_with(|| username.to_string());
        }

        if let Some(root) = uri.root() {
            map.insert("root".to_string(), root.to_string());
        }

        Self::from_iter(map)
    }

    fn from_iter(iter: impl IntoIterator<Item = (String, String)>) -> opendal_core::Result<Self> {
        let options: HashMap<_, _> = iter
            .into_iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect();
        // The shared deserializer treats empty optional strings as unset.
        let has_empty_password = options.get("password").is_some_and(String::is_empty);
        let mut config = Self::deserialize(ConfigDeserializer::new(options)).map_err(|err| {
            Error::new(ErrorKind::ConfigInvalid, "failed to deserialize config").set_source(err)
        })?;
        if has_empty_password {
            config.password = Some(String::new());
        }
        Ok(config)
    }

    fn into_builder(self) -> Self::Builder {
        SftpBuilder { config: self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::Configurator;
    use opendal_core::OperatorUri;

    #[test]
    fn from_uri_sets_endpoint_and_root() {
        let uri = OperatorUri::new(
            "sftp://sftp.example.com/home/alice",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        let cfg = SftpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("ssh://sftp.example.com"));
        assert_eq!(cfg.root.as_deref(), Some("home/alice"));
    }

    #[test]
    fn from_uri_preserves_port_and_username() {
        let uri = OperatorUri::new(
            "sftp://foo@127.0.0.1:2222/upload/data",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        let cfg = SftpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("ssh://127.0.0.1:2222"));
        assert_eq!(cfg.user.as_deref(), Some("foo"));
        assert_eq!(cfg.root.as_deref(), Some("upload/data"));
    }

    #[test]
    fn from_uri_explicit_user_option_overrides_uri_username() {
        let uri = OperatorUri::new(
            "sftp://bob@127.0.0.1:2222/upload",
            [("user".to_string(), "alice".to_string())],
        )
        .unwrap();

        let cfg = SftpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("ssh://127.0.0.1:2222"));
        assert_eq!(cfg.user.as_deref(), Some("alice"));
    }

    #[test]
    fn from_uri_applies_timeout_overrides() {
        let uri = OperatorUri::new(
            "sftp://host",
            [
                ("acquire_timeout".to_string(), "0s".to_string()),
                ("connect_timeout".to_string(), "500ms".to_string()),
            ],
        )
        .unwrap();

        let cfg = SftpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.acquire_timeout, Some(Duration::ZERO));
        assert_eq!(cfg.connect_timeout, Some(Duration::from_millis(500)));
    }

    #[test]
    fn config_rejects_malformed_timeouts() {
        use opendal_core::ErrorKind;

        for field in ["acquire_timeout", "connect_timeout"] {
            let error = SftpConfig::from_iter([(field.to_string(), "invalid".to_string())])
                .expect_err("malformed duration");
            assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
        }
    }

    #[test]
    fn config_rejects_negative_timeouts() {
        use std::error::Error as _;

        for field in ["acquire_timeout", "connect_timeout"] {
            let error = SftpConfig::from_iter([(field.to_string(), "-1s".to_string())])
                .expect_err("negative timeout");
            assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
            assert!(
                error
                    .source()
                    .unwrap()
                    .to_string()
                    .contains("negative duration")
            );
        }
    }

    #[test]
    fn from_uri_applies_connection_overrides() {
        let uri = OperatorUri::new(
            "sftp://host",
            vec![
                ("user".to_string(), "alice".to_string()),
                ("key".to_string(), "/home/alice/.ssh/id_rsa".to_string()),
                ("known_hosts_strategy".to_string(), "accept".to_string()),
            ],
        )
        .unwrap();

        let cfg = SftpConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("ssh://host"));
        assert_eq!(cfg.user.as_deref(), Some("alice"));
        assert_eq!(cfg.key.as_deref(), Some("/home/alice/.ssh/id_rsa"));
        assert_eq!(cfg.known_hosts_strategy.as_deref(), Some("accept"));
    }

    #[test]
    #[allow(deprecated)]
    fn deprecated_control_directory_is_accepted_and_ignored() {
        use opendal_core::Builder;

        let cfg = SftpConfig::from_iter([
            ("endpoint".to_string(), "host".to_string()),
            (
                "control_directory".to_string(),
                "/tmp/sftp-control".to_string(),
            ),
        ])
        .unwrap();
        assert_eq!(cfg.control_directory.as_deref(), Some("/tmp/sftp-control"));
        assert!(cfg.into_builder().build().is_ok());

        let builder = SftpBuilder::default()
            .endpoint("host")
            .control_directory("/tmp/sftp-control");
        assert!(builder.build().is_ok());
    }

    #[test]
    fn endpoint_credentials_are_omitted_from_debug() {
        use opendal_core::Builder;

        let marker = "endpoint-test-marker";
        let endpoint = format!("ssh://user:{marker}@127.0.0.1:2222");
        let builder = SftpBuilder::default().endpoint(&endpoint).root("/data");
        let config_debug = format!("{:?}", builder.config);
        let builder_debug = format!("{builder:?}");
        // The build rejects a password in the endpoint.
        let error = builder.build().err().unwrap();
        assert!(!error.to_string().contains(marker), "{error}");
        assert!(!format!("{error:?}").contains(marker), "{error:?}");
        let service = SftpBuilder::default()
            .endpoint(&format!("ssh://{marker}@127.0.0.1:2222"))
            .root("/data")
            .build()
            .unwrap();
        let service_debug = format!("{service:?}");

        for debug in [config_debug, builder_debug, service_debug] {
            assert!(!debug.contains(marker), "{debug}");
            assert!(debug.contains("/data"), "{debug}");
        }
    }

    #[test]
    fn from_iter_preserves_password_presence_and_contents() {
        for password in [None, Some(""), Some(" \t "), Some(" padded password ")] {
            let options = [("root".to_owned(), String::new())]
                .into_iter()
                .chain(password.map(|value| ("PASSWORD".to_owned(), value.to_owned())));
            let config = SftpConfig::from_iter(options).unwrap();
            assert_eq!(config.password.as_deref(), password);
            assert_eq!(config.root, None);
        }

        let overridden = SftpConfig::from_iter([
            ("PASSWORD".to_owned(), String::new()),
            ("password".to_owned(), "non-empty-test-marker".to_owned()),
        ])
        .unwrap();
        assert_eq!(
            overridden.password.as_deref(),
            Some("non-empty-test-marker")
        );

        let cleared = SftpConfig::from_iter([
            ("PASSWORD".to_owned(), "non-empty-test-marker".to_owned()),
            ("password".to_owned(), String::new()),
        ])
        .unwrap();
        assert_eq!(cleared.password.as_deref(), Some(""));
    }

    #[test]
    fn string_options_reject_combining_key_and_empty_password() {
        use opendal_core::{ErrorKind, Operator, OperatorRegistry};

        crate::register_sftp_service(OperatorRegistry::get());
        let endpoint = ("endpoint", "fixture@fixture.invalid");
        let key = ("key", "sftp-test-key-path-marker");
        let uri = "sftp://fixture@fixture.invalid";
        assert!(
            Operator::via_iter("sftp", [endpoint, key].map(|(k, v)| (k.into(), v.into()))).is_ok()
        );
        assert!(Operator::from_uri((uri, [key])).is_ok());

        let empty_password = ("password", "");
        let iter_options = [endpoint, key, empty_password].map(|(k, v)| (k.into(), v.into()));
        let query_uri = format!("{uri}?password=");
        let query_password = "query-value";
        let overridden_uri = format!("{uri}?password={query_password}");
        for result in [
            Operator::via_iter("sftp", iter_options),
            Operator::from_uri((query_uri, [key])),
            Operator::from_uri((overridden_uri, [key, empty_password])),
        ] {
            let error = result.expect_err("key and explicit empty password must conflict");
            assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
            assert!(error.to_string().contains("key and password"));
        }
    }

    #[test]
    fn password_is_omitted_from_debug() {
        use opendal_core::Builder;

        let password = "sftp-test-password-marker";
        let options = [("endpoint", "alice@host"), ("password", password)];
        let config =
            SftpConfig::from_iter(options.map(|(key, value)| (key.into(), value.into()))).unwrap();
        assert_eq!(config.password.as_deref(), Some(password));
        let config_debug = format!("{config:?}");
        let builder = config.into_builder();
        let builder_debug = format!("{builder:?}");
        let service = builder.build().unwrap();
        let service_debug = format!("{service:?}");

        for debug in [config_debug, builder_debug, service_debug] {
            assert!(!debug.contains(password));
        }
    }

    #[test]
    fn build_rejects_combining_key_and_password() {
        use opendal_core::{Builder, ErrorKind};

        let key = "sftp-test-key-path-marker";
        let password = "sftp-test-password-marker";
        let builder = SftpBuilder::default()
            .endpoint("alice@host")
            .key(key)
            .password(password);
        let options = [
            ("endpoint", "alice@host"),
            ("key", key),
            ("password", password),
        ];
        let config =
            SftpConfig::from_iter(options.map(|(key, value)| (key.into(), value.into()))).unwrap();

        for builder in [builder, config.into_builder()] {
            let error = builder.build().expect_err("conflicting credentials");
            assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
            let diagnostics = format!("{error}\n{error:?}");
            assert!(diagnostics.contains("key and password"));
            assert!(!diagnostics.contains(key));
            assert!(!diagnostics.contains(password));
        }
    }

    #[test]
    fn from_uri_ignores_password_in_userinfo() {
        let uri = OperatorUri::new("sftp://alice:ignored-test-password@host", []).unwrap();

        let config = SftpConfig::from_uri(&uri).unwrap();
        assert_eq!(config.user.as_deref(), Some("alice"));
        assert_eq!(config.password, None);
    }
}
