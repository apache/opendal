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
            .with_delete(true)
            .with_copy(true)
            .with_copy_with_if_not_exists(true)
            .with_rename(true)
            .with_rename_with_if_not_exists(true);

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
    type Copier = oio::OneShotCopier;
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
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let core = self.core.clone();
        let from = build_absolute_path(&self.root, from);
        let to = build_absolute_path(&self.root, to);
        let if_not_exists = args.if_not_exists();
        Ok(oio::OneShotCopier::new_with(move || {
            let core = core.clone();
            let from = from.clone();
            let to = to.clone();
            async move { core.copy(&from, &to, if_not_exists).await }
        }))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        let from = build_absolute_path(&self.root, from);
        let to = build_absolute_path(&self.root, to);
        self.core.rename(&from, &to, args.if_not_exists()).await?;
        Ok(RpRename::new())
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
    use std::task::Poll;

    use super::*;

    fn valid_config() -> MysqlConfig {
        MysqlConfig {
            connection_string: Some("mysql://root:password@127.0.0.1:3306/testdb".to_string()),
            table: Some("data".to_string()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn conditional_copier_can_abort_before_connecting() -> Result<()> {
        let op = Operator::new(valid_config().into_builder())?;
        let cap = op.info().capability();
        assert!(cap.copy());
        assert!(cap.copy_with_if_not_exists());
        let mut copier = op
            .copier_with("source", "target")
            .if_not_exists(true)
            .await?;
        copier.abort().await?;
        assert!(copier.next().await?.is_none());
        assert!(copier.close().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn copy_rejects_identical_normalized_paths_before_connecting() -> Result<()> {
        let op = Operator::new(valid_config().into_builder())?;
        for if_not_exists in [false, true] {
            let err = op
                .copy_with("source", "/source")
                .if_not_exists(if_not_exists)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::IsSameFile);
        }
        Ok(())
    }

    async fn with_test_table<F>(test: impl FnOnce(Operator, sqlx::MySqlPool) -> F) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let url = std::env::var("OPENDAL_MYSQL_CONNECTION_STRING").unwrap();
        let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
        let id: u64 = sqlx::query_scalar("SELECT CAST(UUID_SHORT() AS UNSIGNED)")
            .fetch_one(&pool)
            .await
            .unwrap();
        let table = format!("opendal_test_{id}");
        let op = Operator::new(
            MysqlBuilder::default()
                .connection_string(&url)
                .table(&table),
        )?;
        // Temporary tables are invisible to the operator's other connections.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE {table} (
                `key` VARCHAR(255) PRIMARY KEY, `value` LONGBLOB
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
        )))
        .execute(&pool)
        .await
        .unwrap();

        // Drop the table even if an assertion panics.
        let result = tokio::spawn(test(op, pool.clone())).await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&pool)
            .await
            .unwrap();
        result.unwrap()
    }

    #[tokio::test]
    #[ignore = "requires mysql"]
    async fn rename_respects_case_insensitive_key_collation() -> Result<()> {
        with_test_table(|op, _| async move {
            op.write("a", "content").await?;
            let err = op
                .rename_with("a", "A")
                .if_not_exists(true)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
            assert_eq!(op.list("/").await?[0].path(), "a");
            assert_eq!(op.read("a").await?.to_vec(), b"content");

            op.rename("a", "A").await?;
            assert_eq!(op.list("/").await?[0].path(), "A");
            assert_eq!(op.read("A").await?.to_vec(), b"content");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires mysql"]
    async fn rename_preserves_rows_on_unrelated_unique_conflict() -> Result<()> {
        with_test_table(|op, pool| async move {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE UNIQUE INDEX prefix_value ON {} (`key`(6), `value`(16))",
                op.info().name()
            )))
            .execute(&pool)
            .await
            .unwrap();
            op.write("source", "source value").await?;
            op.write("target-neighbor", "source value").await?;

            let err = op
                .rename_with("source", "target")
                .if_not_exists(true)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Conflict);
            assert!(!op.exists("target").await?);
            assert_eq!(op.read("source").await?.to_vec(), b"source value");

            op.write("target", "target value").await?;
            let err = op.rename("source", "target").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Conflict);
            assert_eq!(op.read("source").await?.to_vec(), b"source value");
            assert_eq!(op.read("target").await?.to_vec(), b"target value");
            assert_eq!(op.read("target-neighbor").await?.to_vec(), b"source value");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires mysql"]
    async fn conditional_rename_has_one_winner_without_retries() -> Result<()> {
        with_test_table(|op, _| async move {
            for _ in 0..8 {
                for source in ["a", "b", "c"] {
                    op.write(source, source).await?;
                }
                let rename =
                    async |source: &str| op.rename_with(source, "target").if_not_exists(true).await;
                let (a, b, c) = tokio::join!(rename("a"), rename("b"), rename("c"));
                let mut winners = 0;
                for (source, result) in [("a", a), ("b", b), ("c", c)] {
                    match result {
                        Ok(()) => {
                            winners += 1;
                            assert!(!op.exists(source).await?);
                            assert_eq!(op.read("target").await?.to_vec(), source.as_bytes());
                        }
                        Err(err) => {
                            assert_eq!(err.kind(), ErrorKind::ConditionNotMatch, "{err:?}");
                            assert_eq!(op.read(source).await?.to_vec(), source.as_bytes());
                        }
                    }
                }
                assert_eq!(winners, 1);
                op.delete("target").await?;
            }
            Ok(())
        })
        .await
    }

    // Force later writes to reuse the connection unless cancellation closes it.
    // Without a ping on acquire, the first wait is for START TRANSACTION.
    async fn single_connection_core(
        op: &Operator,
        pool: &sqlx::MySqlPool,
    ) -> (MysqlCore, sqlx::MySqlPool) {
        let options = pool.connect_options();
        let core = MysqlCore::new(options.as_ref().clone(), &op.info().name(), "key", "value");
        let single = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(std::time::Duration::from_secs(5))
            .test_before_acquire(false)
            .connect_with(options.as_ref().clone())
            .await
            .unwrap();
        core.set_pool(single.clone()).await;
        (core, single)
    }

    async fn cancel_on_wait<T>(
        operation: impl Future<Output = Result<T>>,
        cancel_at: usize,
    ) -> Result<bool> {
        let mut operation = std::pin::pin!(operation);
        let mut waits = 0;
        std::future::poll_fn(|cx| match operation.as_mut().poll(cx) {
            Poll::Ready(result) => Poll::Ready(result.map(|_| false)),
            Poll::Pending if waits == cancel_at => Poll::Ready(Ok(true)),
            Poll::Pending => {
                waits += 1;
                Poll::Pending
            }
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires mysql"]
    async fn cancelled_copy_does_not_affect_later_writes() -> Result<()> {
        with_test_table(|op, pool| async move {
            op.write("source", "content").await?;
            let mut latest_cancel = 0;
            // Sweep past transaction startup into statement preparation and execution.
            for attempt in 0..80 {
                let cancel_at = attempt % 10;
                let (core, single) = single_connection_core(&op, &pool).await;
                let target = format!("copy-{attempt}");
                let later = format!("later-{attempt}");
                let cancelled =
                    cancel_on_wait(core.copy("source", &target, true), cancel_at).await?;

                core.set(&later, Buffer::from("later")).await?;
                single.close().await;
                assert_eq!(
                    op.read(&later).await?.to_vec(),
                    b"later",
                    "cancel_at={cancel_at}"
                );
                assert_eq!(op.read("source").await?.to_vec(), b"content");

                if cancelled {
                    latest_cancel = latest_cancel.max(cancel_at);
                }
                // Cancellation while awaiting COMMIT can leave a completed copy.
                if !cancelled || op.exists(&target).await? {
                    assert_eq!(op.read(&target).await?.to_vec(), b"content");
                }
            }
            assert!(latest_cancel >= 2, "copy only cancelled during startup");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires mysql"]
    async fn cancelled_rename_does_not_affect_later_writes() -> Result<()> {
        with_test_table(|op, pool| async move {
            let mut cancellations = 0;
            // Cancel at successive points where the rename waits for MySQL. Sweep
            // repeatedly because a fast reply can let the rename skip a wait.
            for attempt in 0..80 {
                let cancel_at = attempt % 10;
                let (core, single) = single_connection_core(&op, &pool).await;

                let source = format!("rename-{attempt}-source");
                let target = format!("rename-{attempt}-target");
                let later = format!("later-{attempt}");
                op.write(&source, "content").await?;

                let cancelled =
                    cancel_on_wait(core.rename(&source, &target, true), cancel_at).await?;

                // `op` reads through its own pool, so it only sees committed rows.
                core.set(&later, Buffer::from("later")).await?;
                single.close().await;
                assert!(
                    op.exists(&later).await?,
                    "write was lost after cancelling at {cancel_at}"
                );
                let renamed = op.list_with(&format!("rename-{attempt}-")).await?;
                assert_eq!(renamed.len(), 1, "{renamed:?}");

                if cancelled {
                    cancellations += 1;
                } else {
                    assert_eq!(renamed[0].path(), target);
                }
            }
            assert!(cancellations > 0, "rename was never cancelled");
            Ok(())
        })
        .await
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
