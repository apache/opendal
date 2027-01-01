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

use std::path::PathBuf;
use std::sync::Arc;

use http::Uri;
use opendal_core::raw::*;
use opendal_core::*;
use redis::Client;
use redis::ConnectionAddr;
use redis::ConnectionInfo;
use redis::IntoConnectionInfo;
use redis::ProtocolVersion;
use redis::RedisConnectionInfo;
use redis::cluster::ClusterClientBuilder;
use redis::cluster_read_routing::RandomReplicaStrategy;

use super::REDIS_SCHEME;
use super::config::RedisConfig;
use super::core::*;
use super::deleter::RedisDeleter;
use super::lister::RedisLister;
use super::reader::*;
use super::writer::RedisWriter;

const DEFAULT_REDIS_ENDPOINT: &str = "tcp://127.0.0.1:6379";
const DEFAULT_REDIS_PORT: u16 = 6379;

/// [Redis](https://redis.io/) services support.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct RedisBuilder {
    pub(super) config: RedisConfig,
}

impl RedisBuilder {
    /// set the network address of redis service.
    ///
    /// currently supported schemes:
    /// - no scheme: will be seen as "tcp"
    /// - "tcp" or "redis": unsecured redis connections
    /// - "rediss": secured redis connections
    /// - "unix" or "redis+unix": unix socket connection
    ///
    /// Set credentials separately. Endpoints cannot include userinfo, queries, or fragments.
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        if !endpoint.is_empty() {
            self.config.endpoint = Some(endpoint.to_owned());
        }
        self
    }

    /// set the network address of redis cluster service.
    /// This parameter is mutually exclusive with the endpoint parameter.
    ///
    /// currently supported schemes:
    /// - no scheme: will be seen as "tcp"
    /// - "tcp" or "redis": unsecured redis connections
    /// - "rediss": secured redis connections
    /// - "unix" or "redis+unix": unix socket connection
    ///
    /// Set credentials separately. Endpoints cannot include userinfo, queries, or fragments.
    pub fn cluster_endpoints(mut self, cluster_endpoints: &str) -> Self {
        if !cluster_endpoints.is_empty() {
            self.config.cluster_endpoints = Some(cluster_endpoints.to_owned());
        }
        self
    }

    /// Route read-only commands for `read` and `stat` to Redis Cluster replicas when available.
    ///
    /// Defaults to `false`. Enabling this option requires [`Self::cluster_endpoints`].
    /// Replication lag can cause stale results. For example, `read` or `stat` can
    /// briefly return `ErrorKind::NotFound` for a just-written key. OpenDAL returns
    /// a replica miss without retrying on the primary.
    pub fn read_from_replicas(mut self, enabled: bool) -> Self {
        self.config.read_from_replicas = enabled;
        self
    }

    /// set the username for redis
    ///
    /// default: no username
    pub fn username(mut self, username: &str) -> Self {
        if !username.is_empty() {
            self.config.username = Some(username.to_owned());
        }
        self
    }

    /// set the password for redis
    ///
    /// default: no password
    pub fn password(mut self, password: &str) -> Self {
        if !password.is_empty() {
            self.config.password = Some(password.to_owned());
        }
        self
    }

    /// set the db used in redis
    ///
    /// default: 0
    pub fn db(mut self, db: i64) -> Self {
        self.config.db = db;
        self
    }

    /// Set the default TTL for writes without a per-write expiration.
    ///
    /// Positive durations are rounded up to whole milliseconds and sent via
    /// `SET ... PX`. An explicit duration must be positive.
    pub fn default_ttl(mut self, ttl: Duration) -> Self {
        self.config.default_ttl = Some(ttl);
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

impl Builder for RedisBuilder {
    type Config = RedisConfig;

    fn build(self) -> Result<impl Service> {
        if self.config.read_from_replicas
            && self
                .config
                .cluster_endpoints
                .as_deref()
                .is_none_or(str::is_empty)
        {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "read_from_replicas requires cluster_endpoints",
            )
            .with_context("service", REDIS_SCHEME));
        }

        if self.config.connection_pool_max_size == Some(0) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "connection_pool_max_size must be greater than zero",
            )
            .with_context("service", REDIS_SCHEME));
        }

        let default_ttl = self.config.default_ttl;
        let root = normalize_root(
            self.config
                .root
                .clone()
                .unwrap_or_else(|| "/".to_string())
                .as_str(),
        );

        let core = if let Some(endpoints) = self.config.cluster_endpoints.clone() {
            let mut cluster_endpoints: Vec<ConnectionInfo> = Vec::default();
            if let Some(endpoint) = self.config.endpoint.as_deref() {
                self.get_connection_info(endpoint)?;
            }
            for (i, endpoint) in endpoints.split(',').enumerate() {
                cluster_endpoints.push(
                    self.get_connection_info(endpoint)
                        .map_err(|err| err.with_context("endpoint_index", i.to_string()))?,
                );
            }
            let mut client_builder = ClusterClientBuilder::new(cluster_endpoints);
            if self.config.read_from_replicas {
                client_builder = client_builder.read_routing_strategy(RandomReplicaStrategy);
            }
            if let Some(username) = &self.config.username {
                client_builder = client_builder.username(username.clone());
            }
            if let Some(password) = &self.config.password {
                client_builder = client_builder.password(password.clone());
            }
            let client = client_builder.build().map_err(format_redis_error)?;

            RedisCore::new(
                endpoints,
                None,
                Some(client),
                default_ttl,
                self.config.connection_pool_max_size,
            )
        } else {
            let endpoint = self
                .config
                .endpoint
                .clone()
                .unwrap_or_else(|| DEFAULT_REDIS_ENDPOINT.to_string());

            let client = Client::open(self.get_connection_info(&endpoint)?).map_err(|e| {
                Error::new(ErrorKind::ConfigInvalid, "invalid or unsupported scheme")
                    .with_context("service", REDIS_SCHEME)
                    .with_context("db", self.config.db.to_string())
                    .set_source(e)
            })?;

            RedisCore::new(
                endpoint,
                Some(client),
                None,
                default_ttl,
                self.config.connection_pool_max_size,
            )
        };

        let capability = Capability::new()
            .with_read(true)
            .with_write(true)
            .with_delete(true)
            .with_stat(true)
            // A cluster SCAN cursor only covers the node that issued it.
            .with_list(self.config.cluster_endpoints.is_none())
            .with_list_with_recursive(self.config.cluster_endpoints.is_none())
            .with_create_dir(self.config.cluster_endpoints.is_none())
            // Redis Cluster requires both keys to be in the same hash slot.
            .with_rename(self.config.cluster_endpoints.is_none())
            .with_rename_with_if_not_exists(self.config.cluster_endpoints.is_none())
            .with_write_can_empty(true)
            .with_write_with_expires(true)
            // The cluster driver can replay SET NX after losing a successful reply.
            .with_write_with_if_not_exists(self.config.cluster_endpoints.is_none());

        Ok(RedisBackend {
            info: ServiceInfo::new(REDIS_SCHEME, &root, core.addr()),
            core: Arc::new(core),
            root,
            capability,
        })
    }
}

impl RedisBuilder {
    fn get_connection_info(&self, endpoint: &str) -> Result<ConnectionInfo> {
        let unix = endpoint
            .strip_prefix("unix:")
            .or_else(|| endpoint.strip_prefix("redis+unix:"));
        // Before the first path separator, unix:pass@host is ambiguous with userinfo.
        let socket_path = unix.is_some_and(|path| {
            let rest = path.strip_prefix("//").unwrap_or(path);
            rest.split_once('/')
                .is_some_and(|(first, _)| !first.contains('@'))
        });
        if (endpoint.contains('@') && !socket_path) || endpoint.contains(['?', '#']) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "Redis endpoint must not contain userinfo, a query, or a fragment",
            )
            .with_context("service", REDIS_SCHEME));
        }
        let parse_uri = || {
            endpoint.parse::<Uri>().map_err(|e| {
                Error::new(ErrorKind::ConfigInvalid, "endpoint is invalid")
                    .with_context("service", REDIS_SCHEME)
                    .set_source(e)
            })
        };
        let con_addr = if let Some(path) = unix {
            let path = match path.strip_prefix("//") {
                Some(rest) if rest.starts_with('/') => PathBuf::from(rest),
                Some(_) => PathBuf::from(parse_uri()?.path()),
                None => PathBuf::from(path),
            };
            if path.as_os_str().is_empty() {
                return Err(
                    Error::new(ErrorKind::ConfigInvalid, "unix socket path is missing")
                        .with_context("service", REDIS_SCHEME),
                );
            }
            ConnectionAddr::Unix(path)
        } else {
            let ep_url = parse_uri()?;

            let extract_host = || -> Result<String> {
                let host = ep_url
                    .host()
                    .map(|h| {
                        h.strip_prefix('[')
                            .and_then(|s| s.strip_suffix(']'))
                            .unwrap_or(h)
                    })
                    .filter(|h| !h.is_empty())
                    .ok_or_else(|| {
                        Error::new(ErrorKind::ConfigInvalid, "endpoint host is missing")
                            .with_context("service", REDIS_SCHEME)
                    })?;
                Ok(host.to_string())
            };

            match ep_url.scheme_str() {
                Some("tcp") | Some("redis") | None => {
                    let host = extract_host()?;
                    let port = ep_url.port_u16().unwrap_or(DEFAULT_REDIS_PORT);
                    ConnectionAddr::Tcp(host, port)
                }
                Some("rediss") => {
                    let host = extract_host()?;
                    let port = ep_url.port_u16().unwrap_or(DEFAULT_REDIS_PORT);
                    ConnectionAddr::TcpTls {
                        host,
                        port,
                        insecure: false,
                        tls_params: None,
                    }
                }
                Some(_) => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "invalid or unsupported scheme",
                    )
                    .with_context("service", REDIS_SCHEME));
                }
            }
        };

        let mut redis_info = RedisConnectionInfo::default()
            .set_db(self.config.db)
            .set_protocol(ProtocolVersion::RESP2);
        if let Some(username) = &self.config.username {
            redis_info = redis_info.set_username(username);
        }
        if let Some(password) = &self.config.password {
            redis_info = redis_info.set_password(password);
        }
        let connection_info = con_addr
            .into_connection_info()
            .map_err(|_| {
                Error::new(ErrorKind::ConfigInvalid, "invalid connection address")
                    .with_context("service", REDIS_SCHEME)
            })?
            .set_redis_settings(redis_info);

        Ok(connection_info)
    }
}

/// RedisBackend implements [`Service`] for Redis-compatible key-value stores.
#[derive(Debug, Clone)]
pub struct RedisBackend {
    pub(crate) core: Arc<RedisCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl Service for RedisBackend {
    type Reader = oio::StreamReader<RedisReader>;
    type Writer = RedisWriter;
    type Lister = RedisLister;
    type Deleter = oio::OneShotDeleter<RedisDeleter>;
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
        ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        if !self.capability.create_dir() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "directory creation is unavailable with Redis Cluster endpoints",
            ));
        }
        write_empty_dir_marker(self, ctx, path).await
    }

    async fn stat(&self, _ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let p = build_absolute_path(&self.root, path);

        if p == build_absolute_path(&self.root, "") {
            Ok(RpStat::new(MetadataBuilder::dir().build()))
        } else {
            match self.core.len(&p).await? {
                Some(len) => {
                    let metadata = if p.ends_with('/') {
                        MetadataBuilder::dir()
                    } else {
                        MetadataBuilder::file(len as u64)
                    };
                    Ok(RpStat::new(metadata.build()))
                }
                None => Err(Error::new(ErrorKind::NotFound, "key not found in redis")),
            }
        }
    }

    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(RedisReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let path = build_absolute_path(&self.root, path);
        Ok(RedisWriter::new(self.core.clone(), path, args))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(RedisDeleter::new(
            self.core.clone(),
            self.root.clone(),
        )))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        if !self.capability.list() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "listing is unavailable with Redis Cluster endpoints",
            ));
        }
        Ok(RedisLister::new(self.core.clone(), &self.root, path, args))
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
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        if !self.capability.rename() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "rename is unavailable with Redis Cluster endpoints",
            ));
        }
        let from = build_absolute_path(&self.root, from);
        let to = build_absolute_path(&self.root, to);
        self.core.rename(&from, &to, args.if_not_exists()).await?;
        Ok(RpRename::default())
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
    use super::*;

    #[tokio::test]
    async fn zero_setter_overrides_the_configured_default_ttl() -> Result<()> {
        let config = RedisConfig::from_iter(
            [("endpoint", "redis://127.0.0.1:0"), ("default_ttl", "5s")]
                .map(|(key, value)| (key.to_string(), value.to_string())),
        )?;
        let op = Operator::new(config.into_builder().default_ttl(Duration::ZERO))?;

        let error = op
            .write("file", "data")
            .await
            .expect_err("Redis requires a positive TTL");
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
        assert!(error.to_string().contains("expires must be positive"));
        Ok(())
    }

    #[tokio::test]
    async fn write_if_not_exists_requires_standalone() -> Result<()> {
        let standalone = RedisBuilder::default().build()?;
        assert!(standalone.capability().write_with_if_not_exists());

        let cluster = RedisBuilder::default().cluster_endpoints("redis://127.0.0.1:0");
        let op = Operator::new(cluster)?;
        assert!(op.info().capability().write());
        assert!(!op.info().capability().write_with_if_not_exists());

        let err = op
            .write_with("key", "owner")
            .if_not_exists(true)
            .await
            .expect_err("cluster conditional write is unsupported");
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        let err = op
            .writer_with("key")
            .if_not_exists(true)
            .await
            .expect_err("cluster conditional writer is unsupported");
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        Ok(())
    }

    #[tokio::test]
    async fn rename_capabilities_depend_on_connection_mode() -> Result<()> {
        let standalone = RedisBuilder::default().build()?;
        assert!(standalone.capability().rename());
        assert!(standalone.capability().rename_with_if_not_exists());

        let cluster = RedisBuilder::default().cluster_endpoints("redis://localhost:6379");
        let op = Operator::new(cluster)?;
        assert!(!op.info().capability().rename());
        assert!(!op.info().capability().rename_with_if_not_exists());
        for conditional in [false, true] {
            let err = op
                .rename_with("from", "to")
                .if_not_exists(conditional)
                .await
                .expect_err("cluster rename is unsupported");
            assert_eq!(err.kind(), ErrorKind::Unsupported);
        }
        Ok(())
    }

    #[tokio::test]
    async fn list_capabilities_depend_on_connection_mode() -> Result<()> {
        let standalone = RedisBuilder::default().build()?;
        let capability = standalone.capability();
        assert!(capability.list() && capability.list_with_recursive());
        assert!(!capability.list_with_glob());

        let cluster = RedisBuilder::default().cluster_endpoints("redis://localhost:6379");
        let op = Operator::new(cluster)?;
        let capability = op.info().capability();
        assert!(!capability.list());
        assert!(!capability.list_with_recursive());
        assert!(!capability.list_with_glob());
        let err = op
            .list("/")
            .await
            .expect_err("cluster listing is unsupported");
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        Ok(())
    }

    #[test]
    fn replica_reads_require_cluster_endpoints() {
        let standalone = RedisBuilder::default()
            .endpoint("redis://localhost:6379")
            .read_from_replicas(true);
        let empty_cluster = RedisConfig {
            cluster_endpoints: Some(String::new()),
            read_from_replicas: true,
            ..Default::default()
        };

        for builder in [standalone, empty_cluster.into_builder()] {
            let err = builder
                .build()
                .expect_err("replica reads require a cluster");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert_eq!(
                err.message(),
                "read_from_replicas requires cluster_endpoints"
            );
        }
    }

    #[test]
    fn builder_applies_connection_settings_and_root() -> Result<()> {
        let endpoint = "redis://localhost:6380";
        let builder = RedisBuilder::default()
            .endpoint(endpoint)
            .username("testuser")
            .password("testpass")
            .db(1)
            .root("/test");

        let info = builder.get_connection_info(endpoint)?;
        assert_eq!(info.redis_settings().username(), Some("testuser"));
        assert_eq!(info.redis_settings().password(), Some("testpass"));
        assert_eq!(info.redis_settings().db(), 1);

        let op = Operator::new(builder)?;
        assert_eq!(op.info().name(), endpoint);
        assert_eq!(op.info().root(), "/test/");
        Ok(())
    }

    #[test]
    fn connection_info_handles_ipv6_and_schemeless_endpoints() -> Result<()> {
        let builder = RedisBuilder::default();

        let tcp_cases = [
            ("[::1]", "::1", 6379),
            ("[::1]:6380", "::1", 6380),
            ("redis://[::1]:6380", "::1", 6380),
            ("tcp://[::1]:6380", "::1", 6380),
            ("redis://[::1]", "::1", 6379),
            ("redis.internal", "redis.internal", 6379),
            ("redis.internal:6380", "redis.internal", 6380),
            ("127.0.0.1", "127.0.0.1", 6379),
        ];

        for (endpoint, expected_host, expected_port) in tcp_cases {
            let info = builder.get_connection_info(endpoint)?;
            assert_eq!(
                info.addr(),
                &ConnectionAddr::Tcp(expected_host.to_string(), expected_port),
                "unexpected address for endpoint {endpoint}"
            );
        }

        // Verify the unbracketed IPv6 host actually resolves via ToSocketAddrs.
        let ipv6_info = builder.get_connection_info("redis://[::1]:6380")?;
        let ConnectionAddr::Tcp(host, port) = ipv6_info.addr() else {
            panic!("expected TCP address for IPv6 endpoint");
        };
        let addrs: Vec<_> = std::net::ToSocketAddrs::to_socket_addrs(&(host.as_str(), *port))
            .expect("unbracketed IPv6 host must resolve")
            .collect();
        assert!(
            addrs
                .iter()
                .any(|addr| addr.ip().is_ipv6() && addr.port() == 6380)
        );

        let tls_cases = [
            ("rediss://[::1]", "::1", 6379),
            ("rediss://[::1]:6380", "::1", 6380),
            ("rediss://redis.internal:6380", "redis.internal", 6380),
        ];

        for (endpoint, expected_host, expected_port) in tls_cases {
            let info = builder.get_connection_info(endpoint)?;
            assert_eq!(
                info.addr(),
                &ConnectionAddr::TcpTls {
                    host: expected_host.to_string(),
                    port: expected_port,
                    insecure: false,
                    tls_params: None,
                },
                "unexpected TLS address for endpoint {endpoint}"
            );
        }

        for (endpoint, path) in [
            ("unix:///tmp/redis.sock", "/tmp/redis.sock"),
            ("redis+unix:///tmp/redis.sock", "/tmp/redis.sock"),
            ("unix:/tmp/redis.sock", "/tmp/redis.sock"),
            ("redis+unix:/tmp/redis.sock", "/tmp/redis.sock"),
            (
                "redis+unix:///tmp/redis@dir/redis.sock",
                "/tmp/redis@dir/redis.sock",
            ),
            (
                "unix:/tmp/redis@dir/redis.sock",
                "/tmp/redis@dir/redis.sock",
            ),
            (
                "unix://localhost/tmp/redis@dir/redis.sock",
                "/tmp/redis@dir/redis.sock",
            ),
            (
                "redis+unix://localhost/tmp/redis@dir/redis.sock",
                "/tmp/redis@dir/redis.sock",
            ),
            ("unix:redis.sock", "redis.sock"),
            ("redis+unix:run/redis.sock", "run/redis.sock"),
            ("redis+unix:run/a@b.sock", "run/a@b.sock"),
            ("unix:run/a@b.sock", "run/a@b.sock"),
        ] {
            assert_eq!(
                builder.get_connection_info(endpoint)?.addr(),
                &ConnectionAddr::Unix(PathBuf::from(path))
            );
        }

        for invalid in [
            "",
            "redis://",
            "tcp://",
            "rediss://",
            "unix://",
            "http://127.0.0.1:6379",
        ] {
            let err = builder
                .get_connection_info(invalid)
                .expect_err(&format!("invalid endpoint {invalid:?} must be rejected"));
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }

        Ok(())
    }

    #[test]
    fn build_validates_connection_pool_max_size() {
        let zero_pool = RedisConfig {
            endpoint: Some("redis://127.0.0.1:6379".to_string()),
            connection_pool_max_size: Some(0),
            ..Default::default()
        };
        let err = zero_pool
            .into_builder()
            .build()
            .expect_err("zero pool size must return ConfigInvalid");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let uri = OperatorUri::new(
            "redis://127.0.0.1:6379?connection_pool_max_size=0",
            Vec::<(String, String)>::new(),
        )
        .unwrap();
        let err = RedisConfig::from_uri(&uri)
            .unwrap()
            .into_builder()
            .build()
            .expect_err("zero pool size from URI must return ConfigInvalid");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn build_rejects_sensitive_endpoints() {
        for endpoint in [
            "redis://user:test-secret@host",
            "test-secret@host:6379",
            "unix:test-secret@127.0.0.1:6379",
            "unix:test-secret@host/run/redis.sock",
            "redis+unix:test-secret@127.0.0.1:6379",
            "redis+unix://test-secret@host/tmp/redis.sock",
            "unix://test-secret@localhost/tmp/redis@dir/redis.sock",
            "unix://localhost/tmp/redis@dir/redis.sock?test-secret",
            "rediss://host?token=test-secret",
            "unix:/tmp/redis.sock#test-secret",
        ] {
            let builder = RedisBuilder::default().endpoint(endpoint);
            assert!(!format!("{builder:?}").contains("test-secret"));
            let err = builder.build().expect_err(endpoint);
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            for rendered in [err.to_string(), format!("{err:?}")] {
                assert!(!rendered.contains("test-secret"), "{rendered}");
            }
        }
    }

    #[test]
    fn cluster_mode_still_validates_the_single_endpoint() {
        let err = RedisBuilder::default()
            .endpoint("redis://user:secret-marker@host")
            .cluster_endpoints("redis://host")
            .build()
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn invalid_cluster_endpoint_errors_identify_only_the_index() {
        for (endpoints, index) in [
            ("redis://host,redis://user:test-secret@host", 1),
            ("redis://host,redis://host?token=test-secret", 1),
            ("redis://host,redis://host#test-secret", 1),
            // A comma in a password can split the credentials across entries.
            ("redis://user:test-secret ,redis://other:pass@host", 0),
        ] {
            let builder = RedisBuilder::default().cluster_endpoints(endpoints);
            assert!(!format!("{builder:?}").contains("test-secret"));
            let err = builder.build().expect_err(endpoints);
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            for rendered in [err.to_string(), format!("{err:?}")] {
                assert!(
                    rendered.contains(&format!("endpoint_index: {index}")),
                    "{rendered}"
                );
                assert!(!rendered.contains("test-secret"), "{rendered}");
            }
        }
    }
}
