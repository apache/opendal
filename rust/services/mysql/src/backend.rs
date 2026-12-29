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
use std::sync::Arc;

use sqlx::mysql::MySqlConnectOptions;

use super::MYSQL_SCHEME;
use super::config::MysqlConfig;
use super::core::*;
use super::deleter::MysqlDeleter;
use super::lister::MysqlLazyLister;
use super::reader::*;
use super::writer::MysqlWriter;
use opendal_core::raw::oio;
use opendal_core::raw::*;
use opendal_core::*;

#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct MysqlBuilder {
    pub(super) config: MysqlConfig,
}

impl MysqlBuilder {
    /// Set the connection_string of the mysql service.
    ///
    /// This connection string is used to connect to the mysql service. There are url based formats:
    ///
    /// ## Url
    ///
    /// This format resembles the url format of the mysql client. The format is: `[scheme://][user[:[password]]@]host[:port][/schema][?attribute1=value1&attribute2=value2...`
    ///
    /// - `mysql://user@localhost`
    /// - `mysql://user:password@localhost`
    /// - `mysql://user:password@localhost:3306`
    /// - `mysql://user:password@localhost:3306/db`
    ///
    /// For more information, please refer to <https://docs.rs/sqlx/latest/sqlx/mysql/struct.MySqlConnectOptions.html>.
    pub fn connection_string(mut self, v: &str) -> Self {
        if !v.is_empty() {
            self.config.connection_string = Some(v.to_string());
        }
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

    /// Set the table name of the mysql service to read/write.
    pub fn table(mut self, table: &str) -> Self {
        if !table.is_empty() {
            self.config.table = Some(table.to_string());
        }
        self
    }

    /// Set the key field name of the mysql service to read/write.
    ///
    /// Default to `key` if not specified.
    pub fn key_field(mut self, key_field: &str) -> Self {
        if !key_field.is_empty() {
            self.config.key_field = Some(key_field.to_string());
        }
        self
    }

    /// Set the value field name of the mysql service to read/write.
    ///
    /// Default to `value` if not specified.
    pub fn value_field(mut self, value_field: &str) -> Self {
        if !value_field.is_empty() {
            self.config.value_field = Some(value_field.to_string());
        }
        self
    }
}

fn validate_identifier(name: &str, value: &str) -> Result<()> {
    if value.contains('\0') {
        return Err(Error::new(
            ErrorKind::ConfigInvalid,
            format!("{name} must not contain NUL bytes"),
        )
        .with_context("service", MYSQL_SCHEME));
    }
    Ok(())
}

impl Builder for MysqlBuilder {
    type Config = MysqlConfig;

    fn build(self) -> Result<impl Service> {
        let conn = match self.config.connection_string {
            Some(v) => v,
            None => {
                return Err(
                    Error::new(ErrorKind::ConfigInvalid, "connection_string is empty")
                        .with_context("service", MYSQL_SCHEME),
                );
            }
        };

        let config = conn.parse::<MySqlConnectOptions>().map_err(|err| {
            Error::new(ErrorKind::ConfigInvalid, "connection_string is invalid")
                .with_context("service", MYSQL_SCHEME)
                .set_source(err)
        })?;

        let table = match self.config.table {
            Some(v) => v,
            None => {
                return Err(Error::new(ErrorKind::ConfigInvalid, "table is empty")
                    .with_context("service", MYSQL_SCHEME));
            }
        };
        validate_identifier("table", &table)?;

        let key_field = self.config.key_field.unwrap_or_else(|| "key".to_string());
        validate_identifier("key_field", &key_field)?;

        let value_field = self
            .config
            .value_field
            .unwrap_or_else(|| "value".to_string());
        validate_identifier("value_field", &value_field)?;

        let root = normalize_root(self.config.root.unwrap_or_else(|| "/".to_string()).as_str());

        let core = MysqlCore::new(config, &table, &key_field, &value_field);
        Ok(MysqlBackend::new(core, &table).with_normalized_root(root))
    }
}

/// Backend for mysql service
#[derive(Clone, Debug)]
pub struct MysqlBackend {
    pub(crate) core: Arc<MysqlCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl MysqlBackend {
    pub fn new(core: MysqlCore, table: &str) -> Self {
        let info = ServiceInfo::new(MYSQL_SCHEME, "/", table);
        let capability = Capability::new()
            .with_read(true)
            .with_list(true)
            .with_list_with_recursive(true)
            .with_stat(true)
            .with_write(true)
            .with_create_dir(true)
            .with_write_can_empty(true)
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

impl Service for MysqlBackend {
    type Reader = oio::StreamReader<MysqlReader>;
    type Writer = MysqlWriter;
    type Lister = oio::HierarchyLister<MysqlLazyLister>;
    type Deleter = oio::OneShotDeleter<MysqlDeleter>;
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
        write_empty_dir_marker(self, ctx, path).await
    }

    async fn stat(&self, _ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let p = build_absolute_path(&self.root, path);

        if p == build_absolute_path(&self.root, "") {
            Ok(RpStat::new(MetadataBuilder::dir().build()))
        } else {
            match self.core.get_length(&p).await? {
                Some(length) => {
                    let metadata = if p.ends_with('/') {
                        MetadataBuilder::dir()
                    } else {
                        MetadataBuilder::file(length as u64)
                    };
                    Ok(RpStat::new(metadata.build()))
                }
                None => Err(Error::new(ErrorKind::NotFound, "kv not found in mysql")),
            }
        }
    }
    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(MysqlReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, _: OpWrite) -> Result<Self::Writer> {
        let p = build_absolute_path(&self.root, path);
        Ok(MysqlWriter::new(self.core.clone(), p))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(MysqlDeleter::new(
            self.core.clone(),
            self.root.clone(),
        )))
    }

    fn list(&self, _ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let lister = MysqlLazyLister::new(self.core.clone(), self.root.clone(), path.to_string());
        let lister = oio::HierarchyLister::new(lister, path, args.recursive());
        Ok(lister)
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
    use super::*;

    fn valid_config() -> MysqlConfig {
        MysqlConfig {
            connection_string: Some("mysql://root:password@127.0.0.1:3306/testdb".to_string()),
            table: Some("data".to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn build_rejects_nul_in_identifiers() {
        for config in [
            MysqlConfig {
                table: Some("data\0bad".to_string()),
                ..valid_config()
            },
            MysqlConfig {
                key_field: Some("key\0bad".to_string()),
                ..valid_config()
            },
            MysqlConfig {
                value_field: Some("val\0bad".to_string()),
                ..valid_config()
            },
        ] {
            let err = config.into_builder().build().unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
    }

    #[test]
    fn debug_omits_password() {
        let config = MysqlConfig {
            connection_string: Some(
                "mysql://root:fixture-secret@127.0.0.1:3306/testdb".to_string(),
            ),
            key_field: Some("fixture_key".to_string()),
            ..valid_config()
        };
        let op = opendal_core::Operator::new(config.into_builder()).unwrap();
        for rendered in [format!("{op:?}"), format!("{op:#?}")] {
            assert!(!rendered.contains("fixture-secret"), "{rendered}");
            assert!(rendered.contains("fixture_key"), "{rendered}");
        }
    }

    #[test]
    fn build_preserves_unquoted_table_name_in_service_info() {
        let config = MysqlConfig {
            table: Some("my`table".to_string()),
            ..valid_config()
        };
        let service = config.into_builder().build().unwrap();
        assert_eq!(service.info().name().as_ref(), "my`table");
    }
}
