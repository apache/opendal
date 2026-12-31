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

use std::sync::Arc;

use sqlx::postgres::PgConnectOptions;

use super::POSTGRESQL_SCHEME;
use super::config::PostgresqlConfig;
use super::core::*;
use super::deleter::PostgresqlDeleter;
use super::reader::*;
use super::writer::PostgresqlWriter;
use opendal_core::raw::*;
use opendal_core::*;

/// [PostgreSQL](https://www.postgresql.org/) services support.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct PostgresqlBuilder {
    pub(super) config: PostgresqlConfig,
}

impl PostgresqlBuilder {
    /// Set the connection url string of the postgresql service.
    ///
    /// The URL should be with a scheme of either `postgres://` or `postgresql://`.
    ///
    /// - `postgresql://user@localhost`
    /// - `postgresql://user:password@%2Fvar%2Flib%2Fpostgresql/mydb?connect_timeout=10`
    /// - `postgresql://user@host1:1234,host2,host3:5678?target_session_attrs=read-write`
    /// - `postgresql:///mydb?user=user&host=/var/lib/postgresql`
    ///
    /// For more information, please visit <https://docs.rs/sqlx/latest/sqlx/postgres/struct.PgConnectOptions.html>.
    pub fn connection_string(mut self, v: &str) -> Self {
        if !v.is_empty() {
            self.config.connection_string = Some(v.to_string());
        }
        self
    }

    /// Set the working directory, all operations will be performed under it.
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

    /// Set the table name of the postgresql service to read/write.
    pub fn table(mut self, table: &str) -> Self {
        if !table.is_empty() {
            self.config.table = Some(table.to_string());
        }
        self
    }

    /// Set the key field name of the postgresql service to read/write.
    ///
    /// Default to `key` if not specified.
    pub fn key_field(mut self, key_field: &str) -> Self {
        if !key_field.is_empty() {
            self.config.key_field = Some(key_field.to_string());
        }
        self
    }

    /// Set the value field name of the postgresql service to read/write.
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
    if value.is_empty() {
        return Err(
            Error::new(ErrorKind::ConfigInvalid, format!("{name} is empty"))
                .with_context("service", POSTGRESQL_SCHEME),
        );
    }
    if value.contains('\0') {
        return Err(Error::new(
            ErrorKind::ConfigInvalid,
            format!("{name} must not contain NUL bytes"),
        )
        .with_context("service", POSTGRESQL_SCHEME));
    }
    Ok(())
}

impl Builder for PostgresqlBuilder {
    type Config = PostgresqlConfig;

    fn build(self) -> Result<impl Service> {
        let conn = match self.config.connection_string {
            Some(v) => v,
            None => {
                return Err(
                    Error::new(ErrorKind::ConfigInvalid, "connection_string is empty")
                        .with_context("service", POSTGRESQL_SCHEME),
                );
            }
        };

        let config = conn.parse::<PgConnectOptions>().map_err(|err| {
            Error::new(ErrorKind::ConfigInvalid, "connection_string is invalid")
                .with_context("service", POSTGRESQL_SCHEME)
                .set_source(err)
        })?;

        let table = match self.config.table {
            Some(v) => v,
            None => {
                return Err(Error::new(ErrorKind::ConfigInvalid, "table is empty")
                    .with_context("service", POSTGRESQL_SCHEME));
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

        let core = PostgresqlCore::new(config, &table, &key_field, &value_field);
        Ok(PostgresqlBackend::new(core, &table).with_normalized_root(root))
    }
}

/// Backend for Postgresql service
#[derive(Clone, Debug)]
pub struct PostgresqlBackend {
    pub(crate) core: Arc<PostgresqlCore>,
    pub(crate) root: String,
    pub(crate) info: ServiceInfo,
    pub(crate) capability: Capability,
}

impl PostgresqlBackend {
    pub fn new(core: PostgresqlCore, table: &str) -> Self {
        let info = ServiceInfo::new(POSTGRESQL_SCHEME, "/", table);
        let capability = Capability::new()
            .with_read(true)
            .with_stat(true)
            .with_write(true)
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

impl Service for PostgresqlBackend {
    type Reader = oio::StreamReader<PostgresqlReader>;
    type Writer = PostgresqlWriter;
    type Lister = ();
    type Deleter = oio::OneShotDeleter<PostgresqlDeleter>;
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
            match self.core.get_length(&p).await? {
                Some(_) if path.ends_with('/') => Ok(RpStat::new(MetadataBuilder::dir().build())),
                Some(length) => Ok(RpStat::new(MetadataBuilder::file(length as u64).build())),
                None => Err(Error::new(
                    ErrorKind::NotFound,
                    "kv not found in postgresql",
                )),
            }
        }
    }
    fn read(&self, _ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(PostgresqlReader::new(
            self.clone(),
            path,
            args,
        )))
    }

    fn write(&self, _ctx: &OperationContext, path: &str, _: OpWrite) -> Result<Self::Writer> {
        let p = build_absolute_path(&self.root, path);
        Ok(PostgresqlWriter::new(self.core.clone(), p))
    }

    fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(PostgresqlDeleter::new(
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
    use super::*;

    #[tokio::test]
    #[ignore = "requires the PostgreSQL data table at OPENDAL_POSTGRESQL_CONNECTION_STRING"]
    async fn stat_existing_directory_key() -> Result<()> {
        let url = std::env::var("OPENDAL_POSTGRESQL_CONNECTION_STRING").unwrap();
        let op = opendal_core::Operator::new(
            crate::Postgresql::default()
                .connection_string(&url)
                .table("data"),
        )?;
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        let key: String = sqlx::query_scalar(
            "INSERT INTO data (key, value) VALUES (gen_random_uuid()::text || '/', 'marker') RETURNING key",
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        let metadata = op.stat(&key).await;
        op.delete(&key).await?;
        assert!(metadata?.is_dir());
        assert_eq!(op.stat(&key).await.unwrap_err().kind(), ErrorKind::NotFound);
        Ok(())
    }

    async fn with_copy_table<F>(
        columns: &'static str,
        test: impl FnOnce(Operator, sqlx::PgPool) -> F,
    ) -> Result<()>
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let url = std::env::var("OPENDAL_POSTGRESQL_CONNECTION_STRING").unwrap();
        let separator = if url.contains('?') { '&' } else { '?' };
        let url =
            format!("{url}{separator}options[default_transaction_isolation]=repeatable%20read");
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        let table: String =
            sqlx::query_scalar("SELECT 'copy_' || replace(gen_random_uuid()::text, '-', '')")
                .fetch_one(&pool)
                .await
                .unwrap();
        let op = Operator::new(
            crate::Postgresql::default()
                .connection_string(&url)
                .table(&table),
        )?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE TABLE {table} ({columns})"
        )))
        .execute(&pool)
        .await
        .unwrap();

        // Drop the table even if an assertion in the test panics.
        let result = tokio::spawn(test(op, pool.clone())).await;
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE {table}")))
            .execute(&pool)
            .await
            .unwrap();
        result.unwrap()
    }

    #[tokio::test]
    #[ignore = "requires CREATE TABLE privileges at OPENDAL_POSTGRESQL_CONNECTION_STRING"]
    async fn copy_with_if_not_exists_race() -> Result<()> {
        with_copy_table(
            "key TEXT PRIMARY KEY, value BYTEA NOT NULL",
            |op, pool| async move {
                let isolation: String = sqlx::query_scalar("SHOW default_transaction_isolation")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
                assert_eq!(isolation, "repeatable read");

                let sources = [("a", "one"), ("b", "second"), ("c", "third")];
                for (path, value) in sources {
                    op.write(path, value).await?;
                }

                for round in 0..10 {
                    let to = format!("destination-{round}");
                    let [a, b, c] =
                        sources.map(|(path, _)| op.copy_with(path, &to).if_not_exists(true));
                    let (a, b, c) = tokio::join!(a, b, c);
                    let mut winner = None;
                    for ((path, value), result) in sources.into_iter().zip([a, b, c]) {
                        match result {
                            Ok(metadata) => {
                                assert!(
                                    winner.replace(value).is_none(),
                                    "multiple copies succeeded"
                                );
                                assert_eq!(metadata.content_length(), value.len() as u64);
                            }
                            Err(err) => assert_eq!(err.kind(), ErrorKind::ConditionNotMatch),
                        }
                        assert_eq!(op.read(path).await?.to_bytes(), value.as_bytes());
                    }
                    let winner = winner.expect("one copy must succeed");
                    assert_eq!(op.read(&to).await?.to_bytes(), winner.as_bytes());
                }
                Ok(())
            },
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires CREATE TABLE privileges at OPENDAL_POSTGRESQL_CONNECTION_STRING"]
    async fn copy_with_if_not_exists_secondary_unique_conflict() -> Result<()> {
        with_copy_table(
            "key TEXT PRIMARY KEY, value BYTEA NOT NULL UNIQUE",
            |op, _| async move {
                op.write("source", "original").await?;
                op.write("other", "untouched").await?;

                let err = op
                    .copy_with("source", "destination")
                    .if_not_exists(true)
                    .await
                    .unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Conflict);
                assert!(!op.exists("destination").await?);
                assert_eq!(op.read("source").await?.to_bytes(), "original");
                assert_eq!(op.read("other").await?.to_bytes(), "untouched");
                Ok(())
            },
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires CREATE TABLE privileges at OPENDAL_POSTGRESQL_CONNECTION_STRING"]
    async fn copy_rejects_null_source_value() -> Result<()> {
        with_copy_table("key TEXT PRIMARY KEY, value BYTEA", |op, pool| async move {
            let table = op.info().name();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {table} (key, value) VALUES ('source', NULL)"
            )))
            .execute(&pool)
            .await
            .unwrap();

            let err = op.copy("source", "destination").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(!op.exists("destination").await?);

            let err = op
                .copy_with("source", "destination")
                .if_not_exists(true)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(!op.exists("destination").await?);
            Ok(())
        })
        .await
    }

    #[tokio::test]
    #[ignore = "requires CREATE TABLE and TEMP privileges at OPENDAL_POSTGRESQL_CONNECTION_STRING"]
    async fn copy_with_if_not_exists_trigger_skips_insert() -> Result<()> {
        with_copy_table("key TEXT PRIMARY KEY, value BYTEA", |op, pool| async move {
            op.write("source", "original").await?;
            let table = op.info().name();
            // Keep the session owning the temporary trigger function alive during the copy.
            let mut conn = pool.acquire().await.unwrap();
            sqlx::query(
                "CREATE FUNCTION pg_temp.skip_copy() RETURNS trigger LANGUAGE plpgsql
                     AS $$ BEGIN RETURN NULL; END $$",
            )
            .execute(&mut *conn)
            .await
            .unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TRIGGER skip_copy BEFORE INSERT ON {table}
                     FOR EACH ROW EXECUTE FUNCTION pg_temp.skip_copy()"
            )))
            .execute(&mut *conn)
            .await
            .unwrap();

            let err = op
                .copy_with("source", "destination")
                .if_not_exists(true)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(!op.exists("destination").await?);
            assert_eq!(op.read("source").await?.to_bytes(), "original");
            Ok(())
        })
        .await
    }

    fn valid_config() -> PostgresqlConfig {
        PostgresqlConfig {
            connection_string: Some("postgresql://user:pass@127.0.0.1:5432/testdb".to_string()),
            table: Some("data".to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn build_rejects_empty_and_nul_identifiers() {
        for config in [
            PostgresqlConfig {
                table: None,
                ..valid_config()
            },
            PostgresqlConfig {
                table: Some(String::new()),
                ..valid_config()
            },
            PostgresqlConfig {
                key_field: Some(String::new()),
                ..valid_config()
            },
            PostgresqlConfig {
                value_field: Some(String::new()),
                ..valid_config()
            },
            PostgresqlConfig {
                table: Some("data\0bad".to_string()),
                ..valid_config()
            },
            PostgresqlConfig {
                key_field: Some("key\0bad".to_string()),
                ..valid_config()
            },
            PostgresqlConfig {
                value_field: Some("val\0bad".to_string()),
                ..valid_config()
            },
        ] {
            let err = config.into_builder().build().unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }

        for builder in [
            PostgresqlBuilder::default()
                .connection_string("postgresql://user:pass@127.0.0.1:5432/testdb")
                .table(""),
            PostgresqlBuilder::default()
                .connection_string("postgresql://user:pass@127.0.0.1:5432/testdb")
                .table("data\0bad"),
            PostgresqlBuilder::default()
                .connection_string("postgresql://user:pass@127.0.0.1:5432/testdb")
                .table("data")
                .key_field("key\0bad"),
            PostgresqlBuilder::default()
                .connection_string("postgresql://user:pass@127.0.0.1:5432/testdb")
                .table("data")
                .value_field("val\0bad"),
        ] {
            let err = builder.build().unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
    }

    #[test]
    fn debug_omits_password() {
        let config = PostgresqlConfig {
            connection_string: Some(
                "postgresql://user:fixture-secret@127.0.0.1:5432/testdb".to_string(),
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
        let config = PostgresqlConfig {
            table: Some("my\"table".to_string()),
            ..valid_config()
        };
        let service = config.into_builder().build().unwrap();
        assert_eq!(service.info().name().as_ref(), "my\"table");
    }
}
