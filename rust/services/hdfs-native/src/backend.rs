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
use std::path::Path;
use std::sync::Arc;

use hdfs_native::HdfsError;
use log::debug;

use super::HDFS_NATIVE_SCHEME;
use super::config::HDFS_DEFAULT_AUTHORITY;
use super::config::HDFS_SCHEME_PREFIX;
use super::config::HdfsNativeConfig;
use super::config::init_hdfs_config;
use super::core::HdfsNativeCore;
use super::core::parse_hdfs_error;
use super::deleter::HdfsNativeDeleter;
use super::reader::*;
use opendal_core::raw::*;
use opendal_core::*;

/// [Hadoop Distributed File System (HDFS™)](https://hadoop.apache.org/) support.
/// Using [Native Rust HDFS client](https://github.com/Kimahriman/hdfs-native).
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct HdfsNativeBuilder {
    pub(super) config: HdfsNativeConfig,
}

impl HdfsNativeBuilder {
    /// Set root of this backend.
    ///
    /// All operations will happen under this root.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }

    /// Set name_node of this backend.
    ///
    /// Valid format including:
    ///
    /// - `default`: use `fs.defaultFS` from Hadoop configuration or client options.
    /// - `hdfs://mycluster`: use a logical nameservice configured in Hadoop.
    ///   For a delegation token issued to `ha-hdfs:mycluster`, use this URI
    ///   or `default` if `fs.defaultFS` points to `hdfs://mycluster`.
    /// - `hdfs://127.0.0.1:9000`: connect to a single NameNode.
    /// - `hdfs://namenode1:9000,namenode2:9000`: connect to an HDFS HA cluster by its addresses.
    /// - `viewfs://mycluster`: use the ViewFS mount table `fs.viewfs.mounttable.mycluster.*` from the Hadoop configuration.
    pub fn name_node(mut self, name_node: &str) -> Self {
        if !name_node.is_empty() {
            // Trim trailing `/` so that we can accept `hdfs://127.0.0.1:9000/`
            self.config.name_node = Some(name_node.trim_end_matches('/').to_string())
        }

        self
    }

    /// Deprecated: HDFS Native append capability is enabled by default.
    #[deprecated(
        since = "0.57.0",
        note = "HDFS Native append capability is enabled by default and this option is no longer needed."
    )]
    pub fn enable_append(self, _enable_append: bool) -> Self {
        self
    }

    /// Set Hadoop configuration properties for the client.
    ///
    /// These properties override the values from the Hadoop configuration
    /// files. See [`Self::config_dir`] for the files the client reads, and the
    /// [hdfs-native documentation](https://github.com/Kimahriman/hdfs-native)
    /// for the supported properties.
    pub fn options(mut self, options: HashMap<String, String>) -> Self {
        self.config.options = Some(options);
        self
    }

    /// Set the directory that contains the Hadoop configuration files.
    ///
    /// The client reads `core-site.xml`, `hdfs-site.xml`, `yarn-site.xml`, and
    /// `mapred-site.xml` from this directory instead of `HADOOP_CONF_DIR` or
    /// `$HADOOP_HOME/etc/hadoop`. Properties set through [`Self::options`]
    /// override the values from these files. Building the service fails with
    /// [`ErrorKind::ConfigInvalid`] when the path is not a directory.
    ///
    /// An empty value leaves the setting unchanged.
    pub fn config_dir(mut self, config_dir: &str) -> Self {
        if !config_dir.is_empty() {
            self.config.config_dir = Some(config_dir.to_string());
        }
        self
    }

    /// Set the HDFS user that the client acts as.
    ///
    /// Without Kerberos, the NameNode accepts this name as the caller. When
    /// unset, the client uses `HADOOP_USER_NAME`, then the operating system
    /// user. With Kerberos, the authenticated principal impersonates this user,
    /// which the cluster must allow through its `hadoop.proxyuser.*` settings.
    /// When unset, the client uses `HADOOP_PROXY_USER`, if set.
    ///
    /// Without `kerberos_*` settings, a token for the NameNode in
    /// `HADOOP_TOKEN_FILE_LOCATION` takes precedence when the NameNode accepts
    /// tokens. The NameNode then treats the token's owner as the caller, and
    /// `user` does not change it.
    ///
    /// An empty value leaves the setting unchanged.
    pub fn user(mut self, user: &str) -> Self {
        if !user.is_empty() {
            self.config.user = Some(user.to_string());
        }
        self
    }

    /// Set the Kerberos principal that the client authenticates as.
    ///
    /// Set `hadoop.security.authentication` to `kerberos` in
    /// [`Self::options`] or in the Hadoop configuration files. With any
    /// `kerberos_*` setting, building the service, for example through
    /// `Operator::new`, fails with [`ErrorKind::ConfigInvalid`] when the
    /// effective value is unset or exactly `simple`. Other values pass this
    /// check, and building does not connect to the cluster, so other
    /// authentication problems surface on the first operation. Without a
    /// keytab or credential cache, the client looks up this principal's
    /// tickets in the default credential cache.
    ///
    /// An empty value leaves the setting unchanged.
    pub fn kerberos_principal(mut self, principal: &str) -> Self {
        if !principal.is_empty() {
            self.config.kerberos_principal = Some(principal.to_string());
        }
        self
    }

    /// Set the keytab that the client obtains Kerberos tickets from.
    ///
    /// Requires [`Self::kerberos_principal`]. The client keeps the tickets in
    /// an in-memory credential cache that belongs to this service, unless
    /// [`Self::kerberos_cache`] is set.
    ///
    /// An empty value leaves the setting unchanged.
    pub fn kerberos_keytab(mut self, keytab: &str) -> Self {
        if !keytab.is_empty() {
            self.config.kerberos_keytab = Some(keytab.to_string());
        }
        self
    }

    /// Set the Kerberos credential cache that the client reads tickets from,
    /// such as `FILE:/tmp/krb5cc_alice`.
    ///
    /// Requires [`Self::kerberos_principal`]. With [`Self::kerberos_keytab`],
    /// the client also stores the tickets it obtains from the keytab in this
    /// cache.
    ///
    /// An empty value leaves the setting unchanged.
    pub fn kerberos_cache(mut self, cache: &str) -> Self {
        if !cache.is_empty() {
            self.config.kerberos_cache = Some(cache.to_string());
        }
        self
    }
}

impl Builder for HdfsNativeBuilder {
    type Config = HdfsNativeConfig;

    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {:?}", self);

        let name_node = match &self.config.name_node {
            Some(v) => v,
            None => {
                return Err(Error::new(ErrorKind::ConfigInvalid, "name_node is empty")
                    .with_context("service", HDFS_NATIVE_SCHEME));
            }
        };

        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        let config_dir = self.config.config_dir;
        let kerberos_principal = self.config.kerberos_principal;
        let kerberos_keytab = self.config.kerberos_keytab;
        let kerberos_cache = self.config.kerberos_cache;

        if kerberos_principal.is_none() && (kerberos_keytab.is_some() || kerberos_cache.is_some()) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "kerberos_keytab and kerberos_cache require kerberos_principal",
            )
            .with_context("service", HDFS_NATIVE_SCHEME));
        }
        // hdfs-native skips every file of a missing directory without an error.
        if let Some(dir) = &config_dir
            && !Path::new(dir).is_dir()
        {
            return Err(
                Error::new(ErrorKind::ConfigInvalid, "config_dir is not a directory")
                    .with_context("service", HDFS_NATIVE_SCHEME)
                    .with_context("config_dir", dir),
            );
        }

        let mut hdfs_config = self.config.options.unwrap_or_default();
        let mut client_builder = hdfs_native::ClientBuilder::new();
        // `name_node()` trims trailing `/`, so `viewfs://` arrives here as `viewfs:`.
        if name_node.starts_with("viewfs://") || name_node == "viewfs:" {
            client_builder = client_builder.with_url(name_node);
        } else if name_node != "default" {
            let authority = name_node
                .strip_prefix(HDFS_SCHEME_PREFIX)
                .unwrap_or(name_node)
                .trim_end_matches('/');
            let url = if !authority.is_empty() && !authority.contains([':', ',', '/']) {
                format!("{HDFS_SCHEME_PREFIX}{authority}")
            } else {
                // Preserve the synthetic nameservice for explicit addresses, including its
                // delegation token service name and the precedence of client options.
                let mut ha_config = init_hdfs_config(name_node);
                ha_config.extend(hdfs_config);
                hdfs_config = ha_config;
                format!("{HDFS_SCHEME_PREFIX}{HDFS_DEFAULT_AUTHORITY}")
            };
            client_builder = client_builder.with_url(url);
        }

        if kerberos_principal.is_some() {
            // hdfs-native ignores Kerberos credentials and connects with simple
            // authentication unless the effective Hadoop configuration enables
            // Kerberos. Loading the files a second time costs one XML parse per
            // build, and only when Kerberos settings are present.
            let effective = hadoop_native::config::Configuration::new(
                config_dir.clone(),
                Some(hdfs_config.clone()),
            )
            .map_err(|err| parse_hdfs_error(err.into()))?;
            if !effective.security_enabled() {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "kerberos_principal, kerberos_keytab and kerberos_cache require hadoop.security.authentication=kerberos in options or the Hadoop configuration files",
                )
                .with_context("service", HDFS_NATIVE_SCHEME));
            }
        }

        if let Some(v) = config_dir {
            client_builder = client_builder.with_config_dir(v);
        }
        if let Some(v) = self.config.user {
            client_builder = client_builder.with_user(v);
        }
        if let Some(v) = kerberos_principal {
            client_builder = client_builder.with_kerberos_principal(v);
        }
        if let Some(v) = kerberos_keytab {
            client_builder = client_builder.with_kerberos_keytab(v);
        }
        if let Some(v) = kerberos_cache {
            client_builder = client_builder.with_kerberos_cache(v);
        }

        let client = client_builder
            .with_config(hdfs_config)
            .build()
            .map_err(|err| match &err {
                HdfsError::InvalidArgument(msg) => Error::new(ErrorKind::ConfigInvalid, msg)
                    .with_context("service", HDFS_NATIVE_SCHEME)
                    .set_source(err),
                _ => parse_hdfs_error(err),
            })?;

        // need to check if root dir exists, create if not
        Ok(HdfsNativeBackend {
            core: Arc::new(HdfsNativeCore {
                info: ServiceInfo::new(HDFS_NATIVE_SCHEME, &root, ""),
                capability: Capability::new()
                    .with_stat(true)
                    .with_read(true)
                    .with_write(true)
                    .with_write_can_multi(true)
                    .with_write_can_empty(true)
                    .with_write_can_append(true)
                    .with_write_with_if_not_exists(true)
                    .with_create_dir(true)
                    .with_delete(true)
                    .with_delete_with_recursive(true)
                    .with_list(true)
                    .with_rename(true)
                    .with_rename_with_if_not_exists(true),
                root,
                client: Arc::new(client),
            }),
        })
    }
}

// #[inline]
// fn tmp_file_of(path: &str) -> String {
//     let name = get_basename(path);
//     let uuid = Uuid::new_v4().to_string();

//     format!("{name}.{uuid}")
// }

/// Backend for hdfs-native services.
#[derive(Debug, Clone)]
pub struct HdfsNativeBackend {
    pub(crate) core: Arc<HdfsNativeCore>,
}

impl Service for HdfsNativeBackend {
    type Reader = HdfsNativeReader;
    type Writer = HdfsNativeLazyWriter;
    type Lister = HdfsNativeLazyLister;
    type Deleter = oio::OneShotDeleter<HdfsNativeDeleter>;
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    fn hints(&self) -> Hints {
        Hints::new().with_shared(true).with_dir_stat(true)
    }

    async fn create_dir(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.core.hdfs_create_dir(path).await?;
        Ok(RpCreateDir::default())
    }

    async fn stat(&self, _ctx: &OperationContext, path: &str, _args: OpStat) -> Result<RpStat> {
        let m = self.core.hdfs_stat(path).await?;
        Ok(RpStat::new(m))
    }
    fn read(&self, _ctx: &OperationContext, path: &str, _: OpRead) -> Result<Self::Reader> {
        Ok(HdfsNativeReader::new(self.core.clone(), path))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        Ok(HdfsNativeLazyWriter::new(self.core.clone(), path, args))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(HdfsNativeDeleter::new(
            Arc::clone(&self.core),
        )))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, _args: OpList) -> Result<Self::Lister> {
        Ok(HdfsNativeLazyLister::new(self.core.clone(), path))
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
        self.core.hdfs_rename(from, to, &args).await?;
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
    use std::path::PathBuf;

    use super::*;

    /// Writes `core-site.xml` with `properties` into a new temporary directory.
    fn hadoop_conf_dir(name: &str, properties: &[(&str, &str)]) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("opendal-hdfs-native-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let properties: String = properties
            .iter()
            .map(|(k, v)| format!("<property><name>{k}</name><value>{v}</value></property>"))
            .collect();
        std::fs::write(
            dir.join("core-site.xml"),
            format!("<?xml version=\"1.0\"?><configuration>{properties}</configuration>"),
        )
        .unwrap();
        dir
    }

    fn build_error(builder: HdfsNativeBuilder) -> Error {
        builder.build().expect_err("build must fail")
    }

    fn build_ok(builder: HdfsNativeBuilder) {
        builder.build().expect("build must succeed");
    }

    #[test]
    fn setters_ignore_empty_values() {
        let builder = HdfsNativeBuilder::default()
            .config_dir("/etc/hadoop/conf")
            .user("alice")
            .kerberos_principal("alice@EXAMPLE.COM")
            .kerberos_keytab("/etc/security/keytabs/alice.keytab")
            .kerberos_cache("FILE:/tmp/krb5cc_alice")
            .config_dir("")
            .user("")
            .kerberos_principal("")
            .kerberos_keytab("")
            .kerberos_cache("");

        assert_eq!(
            builder.config.config_dir.as_deref(),
            Some("/etc/hadoop/conf")
        );
        assert_eq!(builder.config.user.as_deref(), Some("alice"));
        assert_eq!(
            builder.config.kerberos_principal.as_deref(),
            Some("alice@EXAMPLE.COM")
        );
        assert_eq!(
            builder.config.kerberos_keytab.as_deref(),
            Some("/etc/security/keytabs/alice.keytab")
        );
        assert_eq!(
            builder.config.kerberos_cache.as_deref(),
            Some("FILE:/tmp/krb5cc_alice")
        );
    }

    #[test]
    fn build_rejects_unparsable_umask() {
        let err = build_error(
            HdfsNativeBuilder::default()
                .name_node("hdfs://127.0.0.1:9000")
                .options(HashMap::from([(
                    "fs.permissions.umask-mode".to_string(),
                    "abc".to_string(),
                )])),
        );

        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(err.message().contains("fs.permissions.umask-mode"), "{err}");
    }

    #[test]
    fn build_reads_default_name_node_from_config_dir() {
        let dir = hadoop_conf_dir("default-fs", &[("fs.defaultFS", "hdfs://127.0.0.1:9000")]);

        build_ok(
            HdfsNativeBuilder::default()
                .name_node("default")
                .config_dir(dir.to_str().unwrap()),
        );
    }

    #[test]
    fn build_reads_mount_table_for_viewfs_name_node() {
        let dir = hadoop_conf_dir("viewfs", &[("fs.defaultFS", "viewfs://mycluster")]);

        for name_node in ["viewfs://mycluster", "viewfs://"] {
            let err = build_error(
                HdfsNativeBuilder::default()
                    .name_node(name_node)
                    .config_dir(dir.to_str().unwrap()),
            );

            assert!(
                err.to_string().ends_with("No viewfs fallback mount found"),
                "{name_node}: {err}"
            );
        }
    }

    #[test]
    fn build_keeps_namenode_addresses_with_viewfs_host() {
        let dir = hadoop_conf_dir("viewfs-host", &[]);

        for name_node in ["viewfs:8020", "viewfs:8020,nn2:8020"] {
            HdfsNativeBuilder::default()
                .name_node(name_node)
                .config_dir(dir.to_str().unwrap())
                .build()
                .unwrap_or_else(|err| panic!("{name_node}: {err}"));
        }
    }

    #[test]
    fn build_rejects_keytab_without_principal() {
        let err = build_error(
            HdfsNativeBuilder::default()
                .name_node("hdfs://127.0.0.1:9000")
                .kerberos_keytab("/etc/security/keytabs/alice.keytab"),
        );

        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert_eq!(
            err.message(),
            "kerberos_keytab and kerberos_cache require kerberos_principal"
        );
    }

    #[test]
    fn build_rejects_cache_without_principal() {
        let err = build_error(
            HdfsNativeBuilder::default()
                .name_node("hdfs://127.0.0.1:9000")
                .kerberos_cache("FILE:/tmp/krb5cc_alice"),
        );

        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert_eq!(
            err.message(),
            "kerberos_keytab and kerberos_cache require kerberos_principal"
        );
    }

    #[test]
    fn build_rejects_missing_config_dir() {
        let dir = std::env::temp_dir().join(format!(
            "opendal-hdfs-native-missing-{}",
            std::process::id()
        ));

        let err = build_error(
            HdfsNativeBuilder::default()
                .name_node("hdfs://127.0.0.1:9000")
                .config_dir(dir.to_str().unwrap()),
        );

        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert_eq!(err.message(), "config_dir is not a directory");
    }

    #[test]
    fn build_rejects_kerberos_principal_without_kerberos_authentication() {
        let err = build_error(
            HdfsNativeBuilder::default()
                .name_node("hdfs://127.0.0.1:9000")
                .options(HashMap::from([(
                    "hadoop.security.authentication".to_string(),
                    "simple".to_string(),
                )]))
                .kerberos_principal("alice@EXAMPLE.COM")
                .kerberos_keytab("/etc/security/keytabs/alice.keytab"),
        );

        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert_eq!(
            err.message(),
            "kerberos_principal, kerberos_keytab and kerberos_cache require hadoop.security.authentication=kerberos in options or the Hadoop configuration files"
        );
    }

    #[test]
    fn build_accepts_kerberos_authentication_from_config_dir() {
        let dir = hadoop_conf_dir(
            "kerberos",
            &[("hadoop.security.authentication", "kerberos")],
        );

        build_ok(
            HdfsNativeBuilder::default()
                .name_node("hdfs://127.0.0.1:9000")
                .config_dir(dir.to_str().unwrap())
                .kerberos_principal("alice@EXAMPLE.COM")
                .kerberos_keytab("/etc/security/keytabs/alice.keytab"),
        );
    }

    #[test]
    fn build_lets_options_override_config_dir_authentication() {
        let dir = hadoop_conf_dir(
            "kerberos-overridden",
            &[("hadoop.security.authentication", "kerberos")],
        );

        let err = build_error(
            HdfsNativeBuilder::default()
                .name_node("hdfs://127.0.0.1:9000")
                .config_dir(dir.to_str().unwrap())
                .options(HashMap::from([(
                    "hadoop.security.authentication".to_string(),
                    "simple".to_string(),
                )]))
                .kerberos_principal("alice@EXAMPLE.COM"),
        );

        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(
            err.message()
                .starts_with("kerberos_principal, kerberos_keytab and kerberos_cache require"),
            "{err}"
        );
    }
}
