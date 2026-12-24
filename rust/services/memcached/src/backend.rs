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

use std::borrow::Cow;
use std::sync::Arc;
use url::Url;

use opendal_core::raw::*;
use opendal_core::*;

use super::MEMCACHED_SCHEME;
use super::config::MemcachedConfig;
use super::core::*;
use super::deleter::MemcachedDeleter;
use super::reader::*;
use super::writer::MemcachedWriter;

/// [Memcached](https://memcached.org/) service support.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct MemcachedBuilder {
    pub(super) config: MemcachedConfig,
}

impl MemcachedBuilder {
    /// set the network address of memcached service.
    ///
    /// For example: "tcp://localhost:11211"
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        if !endpoint.is_empty() {
            self.config.endpoint = Some(endpoint.to_owned());
        }
        self
    }

    /// Enable TLS for TCP connections.
    ///
    /// Defaults to false. The service loads native trust roots when it is built
    /// and verifies the server certificate against the endpoint host or IP address.
    /// Enabling TLS for a Unix socket returns ConfigInvalid when building the service.
    pub fn enable_tls(mut self, enable: bool) -> Self {
        self.config.enable_tls = enable;
        self
    }

    /// set the working directory, all operations will be performed under it.
    ///
    /// default: "/"
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }

    /// set the username.
    pub fn username(mut self, username: &str) -> Self {
        self.config.username = Some(username.to_string());
        self
    }

    /// set the password.
    pub fn password(mut self, password: &str) -> Self {
        self.config.password = Some(password.to_string());
        self
    }

    /// Set the default TTL for writes without a per-write expiration.
    ///
    /// Positive durations are rounded up to whole seconds and must not exceed
    /// 30 days. A zero duration disables expiration.
    pub fn default_ttl(mut self, ttl: Duration) -> Self {
        self.config.default_ttl = Some(ttl);
        self
    }

    /// Sets the maximum number of connections managed by the pool.
    ///
    /// Defaults to 10.
    ///
    /// # Panics
    ///
    /// Will panic if `max_size` is 0.
    #[must_use]
    pub fn connection_pool_max_size(mut self, max_size: usize) -> Self {
        assert!(max_size > 0, "max_size must be greater than zero!");
        self.config.connection_pool_max_size = Some(max_size);
        self
    }
}

impl Builder for MemcachedBuilder {
    type Config = MemcachedConfig;

    fn build(self) -> Result<impl Service> {
        if self.config.connection_pool_max_size == Some(0) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "connection_pool_max_size must be greater than zero",
            )
            .with_context("service", MEMCACHED_SCHEME));
        }

        let default_ttl = self.config.default_ttl;
        if let Some(ttl) = default_ttl
            && ttl > Duration::from_secs(MAX_RELATIVE_EXPIRATION_SECS)
        {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "default_ttl is larger than 30 days, which memcached reads as an absolute \
                 unix timestamp rather than an offset, storing the entry already expired",
            )
            .with_context("service", MEMCACHED_SCHEME)
            .with_context("default_ttl", ttl.as_secs().to_string()));
        }

        let endpoint_raw = self.config.endpoint.clone().ok_or_else(|| {
            Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")
                .with_context("service", MEMCACHED_SCHEME)
        })?;

        // `Url::parse` ignores surrounding whitespace and all tabs and newlines, so
        // drop them before looking for the scheme and the credentials.
        let endpoint_raw = endpoint_raw
            .trim_matches(|c: char| c <= ' ')
            .replace(['\t', '\n', '\r'], "");

        let has_scheme = endpoint_raw.split_once("://").is_some_and(|(scheme, _)| {
            !scheme.is_empty()
                && scheme.as_bytes()[0].is_ascii_alphabetic()
                && scheme
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        });
        let url_str = if !has_scheme {
            Cow::Owned(format!("tcp://{}", endpoint_raw))
        } else {
            Cow::Borrowed(endpoint_raw.as_str())
        };

        let parsed = Url::parse(&url_str).map_err(|err| {
            Error::new(ErrorKind::ConfigInvalid, "endpoint is invalid")
                .with_context("service", MEMCACHED_SCHEME)
                .with_context("endpoint", redact_endpoint(&endpoint_raw))
                .set_source(err)
        })?;

        let endpoint = match parsed.scheme() {
            "tcp" => {
                let host = parsed.host_str().ok_or_else(|| {
                    Error::new(ErrorKind::ConfigInvalid, "tcp endpoint doesn't have host")
                        .with_context("service", MEMCACHED_SCHEME)
                        .with_context("endpoint", redact_endpoint(&endpoint_raw))
                })?;
                let port = parsed.port().ok_or_else(|| {
                    Error::new(ErrorKind::ConfigInvalid, "tcp endpoint doesn't have port")
                        .with_context("service", MEMCACHED_SCHEME)
                        .with_context("endpoint", redact_endpoint(&endpoint_raw))
                })?;
                let address = format!("{host}:{port}");
                if self.config.enable_tls {
                    Endpoint::tls(address, host)?
                } else {
                    Endpoint::Tcp(address)
                }
            }

            #[cfg(unix)]
            "unix" => {
                if self.config.enable_tls {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "TLS is only supported for TCP endpoints",
                    )
                    .with_context("service", MEMCACHED_SCHEME));
                }
                let path = parsed.path();
                if path.is_empty() {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "unix endpoint doesn't have path",
                    )
                    .with_context("service", MEMCACHED_SCHEME)
                    .with_context("endpoint", redact_endpoint(&endpoint_raw)));
                }
                Endpoint::Unix(path.to_string())
            }

            #[cfg(not(unix))]
            "unix" => {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "unix socket is not supported on this platform",
                )
                .with_context("service", MEMCACHED_SCHEME)
                .with_context("endpoint", redact_endpoint(&endpoint_raw)));
            }

            scheme => {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "endpoint is using invalid scheme, only tcp and unix are supported",
                )
                .with_context("service", MEMCACHED_SCHEME)
                .with_context("endpoint", redact_endpoint(&endpoint_raw))
                .with_context("scheme", scheme));
            }
        };

        let root = normalize_root(self.config.root.unwrap_or_else(|| "/".to_string()).as_str());

        Ok(MemcachedBackend::new(MemcachedCore::new(
            endpoint,
            self.config.username,
            self.config.password,
            default_ttl,
            self.config.connection_pool_max_size,
        ))
        .with_normalized_root(root))
    }
}

fn redact_endpoint(endpoint: &str) -> String {
    let mut redacted = endpoint.to_string();
    let is_unix_path_only = endpoint
        .strip_prefix("unix:")
        .is_some_and(|rest| !rest.starts_with("//") || rest.starts_with("///"));
    if !is_unix_path_only {
        let authority_start = redacted
            .split_once("://")
            // Without a scheme, "://" can only come from a nested value.
            .filter(|(scheme, _)| {
                !scheme.is_empty()
                    && scheme.as_bytes()[0].is_ascii_alphabetic()
                    && scheme
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
            })
            .map(|(scheme, _)| scheme.len() + 3)
            .or_else(|| redacted.starts_with("//").then_some(2))
            .unwrap_or(0);
        let end = redacted[authority_start..]
            .find(['/', '?', '#'])
            .map_or(redacted.len(), |offset| authority_start + offset);
        if let Some(offset) = redacted[authority_start..end].rfind('@') {
            redacted.replace_range(authority_start..authority_start + offset, "[REDACTED]");
        }
    }
    HttpUri::new(redacted).redacted_uri().to_string()
}

/// Backend for memcached services.
#[derive(Clone, Debug)]
pub struct MemcachedBackend {
    pub(crate) core: Arc<MemcachedCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl MemcachedBackend {
    pub fn new(core: MemcachedCore) -> Self {
        let info = ServiceInfo::new(MEMCACHED_SCHEME, "/", "memcached");
        let capability = Capability::new()
            .with_read(true)
            .with_stat(true)
            .with_write(true)
            .with_write_can_empty(true)
            .with_write_with_expires(true)
            .with_delete(true);

        Self {
            core: Arc::new(core),
            root: "/".to_string(),
            info,
            capability,
        }
    }

    fn with_normalized_root(mut self, root: String) -> Self {
        self.info = self.info.with_root(&root);
        self.root = root;
        self
    }
}

impl Service for MemcachedBackend {
    type Reader = oio::StreamReader<MemcachedReader>;
    type Writer = MemcachedWriter;
    type Lister = ();
    type Deleter = oio::OneShotDeleter<MemcachedDeleter>;
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.info.clone()
    }

    fn capability(&self) -> Capability {
        self.capability
    }

    fn hints(&self) -> Hints {
        Hints::new()
            .with_shared(true)
            .with_file_and_dir_coexist(true)
    }

    async fn create_dir(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn stat(&self, _ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let p = build_absolute_path(&self.root, path);

        if p == build_absolute_path(&self.root, "") {
            Ok(RpStat::new(MetadataBuilder::dir().build()))
        } else {
            let bs = self.core.get(&p).await?;
            match bs {
                Some(bs) => Ok(RpStat::new({
                    let metadata = MetadataBuilder::file(bs.len() as u64);
                    metadata.build()
                })),
                None => Err(Error::new(ErrorKind::NotFound, "kv not found in memcached")),
            }
        }
    }
    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(MemcachedReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let path = build_absolute_path(&self.root, path);
        Ok(MemcachedWriter::new(
            self.core.clone(),
            path,
            args.expires(),
        ))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(MemcachedDeleter::new(
            self.core.clone(),
            self.root.clone(),
        )))
    }

    fn list(&self, _ctx: &OperationContext, _path: &str, _args: OpList) -> Result<Self::Lister> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn copy(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpCopy,
    ) -> Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpRename,
    ) -> Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn presign(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpPresign,
    ) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[cfg(unix)]
    #[test]
    fn build_rejects_tls_for_unix_socket() {
        let err = MemcachedBuilder::default()
            .endpoint("unix:///tmp/opendal-memcached.sock")
            .enable_tls(true)
            .build()
            .expect_err("TLS must reject Unix endpoints");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    /// memcached reads an expiration over 30 days as an absolute unix timestamp,
    /// so a longer offset would store the entry already expired. Refuse it at
    /// build time rather than writing data that silently disappears.
    #[test]
    fn build_rejects_a_ttl_over_thirty_days() {
        let thirty_days = Duration::from_secs(MAX_RELATIVE_EXPIRATION_SECS);

        let ok = MemcachedBuilder::default()
            .endpoint("tcp://127.0.0.1:11211")
            .default_ttl(thirty_days)
            .build();
        assert!(ok.is_ok(), "thirty days exactly must still be accepted");

        for ttl in [
            thirty_days + Duration::from_nanos(1),
            thirty_days + Duration::from_secs(1),
        ] {
            let err = MemcachedBuilder::default()
                .endpoint("tcp://127.0.0.1:11211")
                .default_ttl(ttl)
                .build()
                .expect_err("a ttl over thirty days must be rejected");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
    }

    #[test]
    fn zero_setter_overrides_an_out_of_range_default_ttl() -> Result<()> {
        let config = MemcachedConfig {
            endpoint: Some("tcp://127.0.0.1:11211".to_string()),
            default_ttl: Some(Duration::from_secs(MAX_RELATIVE_EXPIRATION_SECS + 1)),
            ..Default::default()
        };
        let error = config
            .clone()
            .into_builder()
            .build()
            .expect_err("TTL over 30 days");
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
        assert!(
            error
                .to_string()
                .contains("default_ttl is larger than 30 days")
        );
        let _ = config.into_builder().default_ttl(Duration::ZERO).build()?;
        Ok(())
    }

    #[test]
    fn build_rejects_zero_connection_pool_max_size() {
        let cfg = MemcachedConfig {
            endpoint: Some("tcp://127.0.0.1:11211".to_string()),
            connection_pool_max_size: Some(0),
            ..Default::default()
        };

        let err = cfg
            .into_builder()
            .build()
            .expect_err("connection_pool_max_size = 0 must be rejected");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let uri = OperatorUri::new(
            "memcached://127.0.0.1:11211/?connection_pool_max_size=0",
            Vec::<(String, String)>::new(),
        )
        .unwrap();
        let err = MemcachedConfig::from_uri(&uri)
            .unwrap()
            .into_builder()
            .build()
            .expect_err("URI connection_pool_max_size = 0 must be rejected");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn endpoint_ignores_whitespace_like_url_parse() {
        for endpoint in [
            " tcp://127.0.0.1:11211",
            "tcp://127.0.0.1:11211\n",
            "t\tcp://127.0.0.1:11211",
        ] {
            MemcachedBuilder::default()
                .endpoint(endpoint)
                .build()
                .unwrap_or_else(|err| panic!("{endpoint:?} must build: {err}"));
        }
    }

    #[test]
    fn invalid_endpoint_errors_redact_credentials() {
        let cases = [
            (
                "tcp://test-user:test-secret@[malformed-ipv6",
                "tcp://[REDACTED]@[malformed-ipv6",
            ),
            (
                "tcp://test-user:test-secret@:11211",
                "tcp://[REDACTED]@:11211",
            ),
            (
                "tcp://test-user:p@ssword@127.0.0.1?password=query-secret",
                "tcp://[REDACTED]@127.0.0.1?password=[REDACTED]",
            ),
            (
                "http://test-user:test-secret@127.0.0.1:11211?password=query-secret",
                "http://[REDACTED]@127.0.0.1:11211?password=[REDACTED]",
            ),
            ("unix://test-user:test-secret@", "unix://[REDACTED]@"),
            (
                "test-user:test-secret@[malformed-ipv6",
                "[REDACTED]@[malformed-ipv6",
            ),
            (
                "test-user:test-secret@[malformed-ipv6?url=https://example.invalid",
                "[REDACTED]@[malformed-ipv6?url=https://example.invalid",
            ),
            (
                " tcp://test-user:test-secret@127.0.0.1",
                "tcp://[REDACTED]@127.0.0.1",
            ),
            (
                "\u{1}t\tcp:/\n/test-user:test-\rsecret@127.0.0.1 ",
                "tcp://[REDACTED]@127.0.0.1",
            ),
        ];

        for (endpoint, expected) in cases {
            let err = MemcachedBuilder::default()
                .endpoint(endpoint)
                .build()
                .expect_err(&format!("invalid endpoint {endpoint:?} must fail"));
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

            for rendered in [err.to_string(), format!("{err:?}")] {
                assert!(rendered.contains(expected), "{rendered}");
                for secret in ["test-user", "test-secret", "p@ssword", "query-secret"] {
                    assert!(!rendered.contains(secret), "{rendered}");
                }
            }
        }

        assert_eq!(
            redact_endpoint("unix:///tmp/memcached@dir/memcached.sock"),
            "unix:///tmp/memcached@dir/memcached.sock"
        );
        assert_eq!(
            redact_endpoint("tcp://127.0.0.1:11211"),
            "tcp://127.0.0.1:11211"
        );
    }
}
