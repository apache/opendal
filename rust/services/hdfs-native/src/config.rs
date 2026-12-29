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

use serde::Deserialize;
use serde::Serialize;

use super::backend::HdfsNativeBuilder;

pub const HDFS_SCHEME_PREFIX: &str = "hdfs://";
pub const HDFS_DEFAULT_AUTHORITY: &str = "nameservice";
pub const HA_NAMENODES_PREFIX: &str = "dfs.ha.namenodes";
pub const HA_NAMENODE_RPC_ADDRESS_PREFIX: &str = "dfs.namenode.rpc-address";

/// Config for HdfsNative services support.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct HdfsNativeConfig {
    /// work dir of this backend
    ///
    /// <!-- @group General -->
    pub root: Option<String>,
    /// NameNode or cluster that the client connects to.
    ///
    /// - `default`: use `fs.defaultFS` from the Hadoop configuration or `options`.
    /// - `hdfs://mycluster`: use a logical nameservice configured in Hadoop.
    ///   For a delegation token issued to `ha-hdfs:mycluster`, use this URI
    ///   or `default` if `fs.defaultFS` points to `hdfs://mycluster`.
    /// - `hdfs://127.0.0.1:9000`: connect to a single NameNode.
    /// - `hdfs://namenode1:9000,namenode2:9000`: connect to an HDFS HA cluster by its addresses.
    /// - `viewfs://mycluster`: use the ViewFS mount table `fs.viewfs.mounttable.mycluster.*` from the Hadoop configuration.
    ///
    /// <!-- @group General -->
    pub name_node: Option<String>,
    /// Hadoop configuration properties for the client, such as
    /// `dfs.client.socket-timeout`.
    ///
    /// These properties override the values from the Hadoop configuration
    /// files. See `config_dir` for the files the client reads.
    ///
    /// <!-- @group General -->
    pub options: Option<HashMap<String, String>>,
    /// Directory that contains the Hadoop configuration files.
    ///
    /// The client reads `core-site.xml`, `hdfs-site.xml`, `yarn-site.xml`, and
    /// `mapred-site.xml` from one directory: `config_dir` when it is set,
    /// otherwise `HADOOP_CONF_DIR`, otherwise `$HADOOP_HOME/etc/hadoop`. Setting
    /// `config_dir` stops the client from reading the files in
    /// `HADOOP_CONF_DIR` and `HADOOP_HOME`. Properties in `options` override
    /// the values from these files.
    ///
    /// Building the service fails with `ConfigInvalid` when `config_dir` is
    /// not a directory.
    ///
    /// <!-- @group General -->
    /// <!-- @example /etc/hadoop/conf -->
    pub config_dir: Option<String>,
    /// HDFS user that the client acts as.
    ///
    /// Without Kerberos, the NameNode accepts this name as the caller. When
    /// `user` is unset, the client uses `HADOOP_USER_NAME`, then the operating
    /// system user.
    ///
    /// With Kerberos, the authenticated principal impersonates this user. The
    /// cluster must allow the impersonation through its `hadoop.proxyuser.*`
    /// settings. When `user` is unset, the client uses `HADOOP_PROXY_USER`;
    /// when that is also unset, it acts as the principal.
    ///
    /// Without `kerberos_*` options, a token for the NameNode in
    /// `HADOOP_TOKEN_FILE_LOCATION` takes precedence when the NameNode accepts
    /// tokens. The NameNode then treats the token's owner as the caller, and
    /// `user` does not change it.
    ///
    /// <!-- @group Credentials -->
    /// <!-- @example alice -->
    pub user: Option<String>,
    /// Kerberos principal that the client authenticates as.
    ///
    /// Set `hadoop.security.authentication` to `kerberos` in `options` or in
    /// the Hadoop configuration files. With any `kerberos_*` option, building
    /// the service, for example through `Operator::new`, fails with
    /// `ConfigInvalid` when the effective value is unset or exactly `simple`,
    /// because the client would ignore the Kerberos settings and connect with
    /// simple authentication. Other values pass this check, and building does
    /// not connect to the cluster, so other authentication problems surface on
    /// the first operation.
    ///
    /// Without `kerberos_keytab` or `kerberos_cache`, the client looks up this
    /// principal's tickets in the default credential cache. When no
    /// `kerberos_*` option is set, a client with Kerberos authentication uses
    /// the default principal of the default credential cache, unless a token
    /// for the NameNode in `HADOOP_TOKEN_FILE_LOCATION` takes precedence.
    ///
    /// <!-- @group Credentials -->
    /// <!-- @example alice@EXAMPLE.COM -->
    pub kerberos_principal: Option<String>,
    /// Path to the keytab that the client obtains Kerberos tickets from.
    ///
    /// Requires `kerberos_principal`. The client keeps the tickets in an
    /// in-memory credential cache that belongs to this service, unless
    /// `kerberos_cache` is set.
    ///
    /// <!-- @group Credentials -->
    /// <!-- @example /etc/security/keytabs/alice.keytab -->
    pub kerberos_keytab: Option<String>,
    /// Kerberos credential cache that the client reads tickets from.
    ///
    /// Requires `kerberos_principal`. With `kerberos_keytab`, the client also
    /// stores the tickets it obtains from the keytab in this cache.
    ///
    /// <!-- @group Credentials -->
    /// <!-- @example FILE:/tmp/krb5cc_alice -->
    pub kerberos_cache: Option<String>,
}

impl Debug for HdfsNativeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HdfsNativeConfig")
            .field("root", &self.root)
            .field("name_node", &self.name_node)
            .field("config_dir", &self.config_dir)
            .field("user", &self.user)
            .field("kerberos_principal", &self.kerberos_principal)
            .finish_non_exhaustive()
    }
}

impl opendal_core::Configurator for HdfsNativeConfig {
    type Builder = HdfsNativeBuilder;

    fn from_uri(uri: &opendal_core::OperatorUri) -> opendal_core::Result<Self> {
        let mut map = uri.options().clone();
        if let Some(authority) = uri.authority() {
            map.insert("name_node".to_string(), format!("hdfs://{authority}"));
        }

        if let Some(root) = uri.root()
            && !root.is_empty()
        {
            map.insert("root".to_string(), root.to_string());
        }

        Self::from_iter(map)
    }

    fn into_builder(self) -> Self::Builder {
        HdfsNativeBuilder { config: self }
    }
}

pub fn init_hdfs_config(name_node_uri: &str) -> HashMap<String, String> {
    let namenodes = name_node_uri
        .split(",")
        .filter_map(|s| {
            if !s.is_empty() {
                Some(s.trim_start_matches("hdfs://").trim_end_matches("/"))
            } else {
                None
            }
        })
        .collect::<Vec<&str>>();
    let mut hdfs_config = HashMap::new();
    let mut ha_config_namenodes_vec = Vec::new();
    for (index, namenode) in namenodes.iter().enumerate() {
        hdfs_config.insert(
            format!(
                "{}.{}.nn{}",
                HA_NAMENODE_RPC_ADDRESS_PREFIX, HDFS_DEFAULT_AUTHORITY, index
            ),
            namenode.to_string(),
        );
        ha_config_namenodes_vec.push(format!("nn{}", index));
    }
    hdfs_config.insert(
        format!("{}.{}", HA_NAMENODES_PREFIX, HDFS_DEFAULT_AUTHORITY),
        ha_config_namenodes_vec.join(","),
    );
    hdfs_config
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::Configurator;
    use opendal_core::OperatorUri;

    #[test]
    fn from_uri_sets_name_node_and_root() {
        let uri = OperatorUri::new(
            "hdfs-native://namenode:9000/user/project",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        let cfg = HdfsNativeConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.name_node.as_deref(), Some("hdfs://namenode:9000"));
        assert_eq!(cfg.root.as_deref(), Some("user/project"));
    }

    #[test]
    fn from_iter_reads_client_options() {
        let cfg = HdfsNativeConfig::from_iter([
            ("config_dir".to_string(), "/etc/hadoop/conf".to_string()),
            ("user".to_string(), "alice".to_string()),
            (
                "kerberos_principal".to_string(),
                "alice@EXAMPLE.COM".to_string(),
            ),
            (
                "kerberos_keytab".to_string(),
                "/etc/security/keytabs/alice.keytab".to_string(),
            ),
            (
                "kerberos_cache".to_string(),
                "FILE:/tmp/krb5cc_alice".to_string(),
            ),
        ])
        .unwrap();

        assert_eq!(cfg.config_dir.as_deref(), Some("/etc/hadoop/conf"));
        assert_eq!(cfg.user.as_deref(), Some("alice"));
        assert_eq!(cfg.kerberos_principal.as_deref(), Some("alice@EXAMPLE.COM"));
        assert_eq!(
            cfg.kerberos_keytab.as_deref(),
            Some("/etc/security/keytabs/alice.keytab")
        );
        assert_eq!(
            cfg.kerberos_cache.as_deref(),
            Some("FILE:/tmp/krb5cc_alice")
        );
    }

    #[test]
    fn debug_omits_client_options_and_kerberos_files() {
        let cfg = HdfsNativeConfig {
            options: Some(HashMap::from([(
                "option-key-marker".to_string(),
                "option-value-marker".to_string(),
            )])),
            user: Some("alice".to_string()),
            kerberos_principal: Some("alice@EXAMPLE.COM".to_string()),
            kerberos_keytab: Some("/etc/security/keytabs/alice.keytab".to_string()),
            kerberos_cache: Some("FILE:/tmp/krb5cc_alice".to_string()),
            ..Default::default()
        };

        for rendered in [format!("{cfg:?}"), format!("{:#?}", cfg.into_builder())] {
            assert!(rendered.contains("alice@EXAMPLE.COM"), "{rendered}");
            assert!(!rendered.contains("alice.keytab"), "{rendered}");
            assert!(!rendered.contains("krb5cc_alice"), "{rendered}");
            assert!(!rendered.contains("option-key-marker"), "{rendered}");
            assert!(!rendered.contains("option-value-marker"), "{rendered}");
        }
    }

    #[test]
    fn from_uri_allows_missing_authority() {
        let uri = OperatorUri::new("hdfs-native", Vec::<(String, String)>::new()).unwrap();

        let cfg = HdfsNativeConfig::from_uri(&uri).unwrap();
        assert!(cfg.name_node.is_none());
    }

    #[test]
    fn init_hdfs_config_from_single_namenode() {
        let hdfs_config = init_hdfs_config("hdfs://namenode1:9000/");
        println!("{:?}", hdfs_config);
        assert!(!hdfs_config.is_empty() && hdfs_config.len() == 2);
        assert_eq!(
            hdfs_config.get("dfs.ha.namenodes.nameservice"),
            Some(&"nn0".to_string())
        );
        assert_eq!(
            hdfs_config.get("dfs.namenode.rpc-address.nameservice.nn0"),
            Some(&"namenode1:9000".to_string())
        );
    }

    #[test]
    fn init_hdfs_config_from_multi_namenodes() {
        let hdfs_config = init_hdfs_config("hdfs://namenode1:9000,namenode2:9000/");
        println!("{:?}", hdfs_config);
        assert!(!hdfs_config.is_empty() && hdfs_config.len() == 3);
        assert_eq!(
            hdfs_config.get("dfs.ha.namenodes.nameservice"),
            Some(&"nn0,nn1".to_string())
        );
        assert_eq!(
            hdfs_config.get("dfs.namenode.rpc-address.nameservice.nn0"),
            Some(&"namenode1:9000".to_string())
        );
        assert_eq!(
            hdfs_config.get("dfs.namenode.rpc-address.nameservice.nn1"),
            Some(&"namenode2:9000".to_string())
        );
    }

    #[test]
    fn removed_deprecated_options_are_ignored() {
        let uri = OperatorUri::new(
            "hdfs-native://namenode:9000/user/project",
            vec![("enable_append".to_string(), "not-a-bool".to_string())],
        )
        .unwrap();
        let cfg = HdfsNativeConfig::from_uri(&uri).unwrap();
        assert_eq!(cfg.name_node.as_deref(), Some("hdfs://namenode:9000"));
        assert_eq!(cfg.root.as_deref(), Some("user/project"));

        let op = opendal_core::Operator::from_iter::<HdfsNativeBuilder>([
            ("name_node".to_string(), "hdfs://127.0.0.1:9000".to_string()),
            ("ENABLE_APPEND".to_string(), "false".to_string()),
        ])
        .unwrap();
        assert!(op.info().capability().write_can_append());
    }
}
