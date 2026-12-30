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

use asyncband::once::OnceCell;
use sqlx::PgPool;
use sqlx::postgres::PgConnectOptions;

use opendal_core::*;

#[derive(Clone)]
pub struct PostgresqlCore {
    pool: OnceCell<PgPool>,
    config: PgConnectOptions,
    table: String,
    key_field: String,
    value_field: String,
}

// sqlx prints the password in the `Debug` output of its connect options.
impl Debug for PostgresqlCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresqlCore")
            .field("table", &self.table)
            .field("key_field", &self.key_field)
            .field("value_field", &self.value_field)
            .finish_non_exhaustive()
    }
}

impl PostgresqlCore {
    pub fn new(config: PgConnectOptions, table: &str, key_field: &str, value_field: &str) -> Self {
        Self {
            pool: OnceCell::new(),
            config,
            table: quote_identifier(table),
            key_field: quote_identifier(key_field),
            value_field: quote_identifier(value_field),
        }
    }

    async fn get_client(&self) -> Result<&PgPool> {
        self.pool
            .get_or_try_init(|| async {
                PgPool::connect_with(self.config.clone())
                    .await
                    .map_err(parse_postgres_error)
            })
            .await
    }

    pub async fn get(&self, path: &str) -> Result<Option<Buffer>> {
        let pool = self.get_client().await?;

        let table = &self.table;
        let key_field = &self.key_field;
        let value_field = &self.value_field;
        let value: Option<Vec<u8>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {value_field} FROM {table} WHERE {key_field} = $1 LIMIT 1",
        )))
        .bind(path)
        .fetch_optional(pool)
        .await
        .map_err(parse_postgres_error)?;

        Ok(value.map(Buffer::from))
    }

    pub async fn get_length(&self, path: &str) -> Result<Option<usize>> {
        let pool = self.get_client().await?;

        let table = &self.table;
        let key_field = &self.key_field;
        let value_field = &self.value_field;
        let value: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT OCTET_LENGTH({value_field})::BIGINT FROM {table} WHERE {key_field} = $1 LIMIT 1",
        )))
        .bind(path)
        .fetch_optional(pool)
        .await
        .map_err(parse_postgres_error)?;

        value
            .map(|v| {
                v.try_into().map_err(|err| {
                    Error::new(ErrorKind::Unexpected, "postgresql value length is invalid")
                        .set_source(err)
                })
            })
            .transpose()
    }

    pub async fn set(&self, path: &str, value: Buffer) -> Result<()> {
        let pool = self.get_client().await?;

        let table = &self.table;
        let key_field = &self.key_field;
        let value_field = &self.value_field;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {table} AS destination ({key_field}, {value_field})
                VALUES ($1, $2)
                ON CONFLICT ({key_field})
                    DO UPDATE SET {value_field} = EXCLUDED.{value_field}",
        )))
        .bind(path)
        .bind(value.to_vec())
        .execute(pool)
        .await
        .map_err(parse_postgres_error)?;

        Ok(())
    }

    pub async fn delete(&self, path: &str) -> Result<()> {
        let pool = self.get_client().await?;

        let table = &self.table;
        let key_field = &self.key_field;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE {key_field} = $1",
        )))
        .bind(path)
        .execute(pool)
        .await
        .map_err(parse_postgres_error)?;

        Ok(())
    }

    pub async fn copy(&self, from: &str, to: &str, if_not_exists: bool) -> Result<Metadata> {
        let pool = self.get_client().await?;
        let mut tx = if if_not_exists {
            // A fresh snapshot must see a competing destination that committed
            // after the copy statement started.
            Some(
                pool.begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
                    .await
                    .map_err(parse_postgres_error)?,
            )
        } else {
            None
        };

        let table = &self.table;
        let key_field = &self.key_field;
        let value_field = &self.value_field;
        let query = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "WITH source AS (
                SELECT {value_field} FROM {table} WHERE {key_field} = $1
            ), written AS (
                INSERT INTO {table} AS destination ({key_field}, {value_field})
                    SELECT $2, {value_field} FROM source WHERE {value_field} IS NOT NULL
                    ON CONFLICT ({key_field})
                        DO UPDATE SET {value_field} = EXCLUDED.{value_field}
                        WHERE NOT $3
                    RETURNING OCTET_LENGTH({value_field}) AS length
            )
            SELECT EXISTS (SELECT 1 FROM source),
                   EXISTS (SELECT 1 FROM written),
                   (SELECT length FROM written)",
        )))
        .bind(from)
        .bind(to)
        .bind(if_not_exists);

        let parse_copy_error = |err: sqlx::Error| {
            // ON CONFLICT handles the destination key. Other unique constraints
            // can fail during the statement or at commit if deferred.
            if err
                .as_database_error()
                .is_some_and(|e| e.is_unique_violation())
            {
                Error::new(
                    ErrorKind::Conflict,
                    "postgresql copy violated a unique constraint",
                )
                .set_source(err)
            } else {
                parse_postgres_error(err)
            }
        };
        let (source_exists, written_exists, written_length): (bool, bool, Option<i32>) =
            match tx.as_deref_mut() {
                Some(conn) => query.fetch_one(conn).await,
                None => query.fetch_one(pool).await,
            }
            .map_err(parse_copy_error)?;

        if !source_exists {
            return Err(Error::new(
                ErrorKind::NotFound,
                "kv not found in postgresql",
            ));
        }
        if !written_exists {
            if let Some(conn) = tx.as_deref_mut() {
                // ON CONFLICT locks an existing destination even when it skips
                // the update. A NULL source or a trigger can also skip the insert.
                let destination_exists: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT EXISTS (SELECT 1 FROM {table} WHERE {key_field} = $1)",
                )))
                .bind(to)
                .fetch_one(conn)
                .await
                .map_err(parse_postgres_error)?;
                if destination_exists {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "postgresql destination already exists",
                    ));
                }
            }
            return Err(Error::new(
                ErrorKind::Unexpected,
                "postgresql copy did not write the destination",
            ));
        }
        let Some(length) = written_length else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "postgresql copy returned a null destination length",
            ));
        };
        if let Some(tx) = tx {
            tx.commit().await.map_err(parse_copy_error)?;
        }
        Ok(MetadataBuilder::file(length as u64).build())
    }

    pub async fn rename(&self, from: &str, to: &str, if_not_exists: bool) -> Result<()> {
        let pool = self.get_client().await?;
        let mut tx = if if_not_exists {
            // A competing destination may commit after the rename statement starts.
            // Read Committed lets the conflict check see that row in a fresh snapshot.
            pool.begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
                .await
        } else {
            pool.begin().await
        }
        .map_err(parse_postgres_error)?;

        let table = &self.table;
        let key_field = &self.key_field;
        let value_field = &self.value_field;
        let (source_deleted, destination_written): (bool, bool) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "WITH moved AS (
                    DELETE FROM {table} WHERE {key_field} = $1 RETURNING {value_field}
                ), written AS (
                    INSERT INTO {table} AS destination ({key_field}, {value_field})
                        SELECT $2, {value_field} FROM moved
                        ON CONFLICT ({key_field})
                            DO UPDATE SET {value_field} = EXCLUDED.{value_field}
                            WHERE NOT $3
                        RETURNING 1
                )
                SELECT EXISTS (SELECT 1 FROM moved), EXISTS (SELECT 1 FROM written)",
            )))
            .bind(from)
            .bind(to)
            .bind(if_not_exists)
            .fetch_one(&mut *tx)
            .await
            .map_err(parse_postgres_error)?;

        if !source_deleted {
            return Err(Error::new(
                ErrorKind::NotFound,
                "kv not found in postgresql",
            ));
        }
        if !destination_written {
            let error = if if_not_exists {
                // ON CONFLICT locks the destination even when its WHERE clause
                // rejects the update. If the destination is absent, a trigger
                // may have skipped the write.
                let destination_exists: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT EXISTS (SELECT 1 FROM {table} WHERE {key_field} = $1)",
                )))
                .bind(to)
                .fetch_one(&mut *tx)
                .await
                .map_err(parse_postgres_error)?;
                if destination_exists {
                    ErrorKind::ConditionNotMatch
                } else {
                    ErrorKind::Unexpected
                }
            } else {
                ErrorKind::Unexpected
            };
            tx.rollback().await.map_err(parse_postgres_error)?;
            return Err(Error::new(
                error,
                "postgresql rename did not write the destination",
            ));
        }
        tx.commit().await.map_err(parse_postgres_error)
    }
}

// PostgreSQL escapes double quotes in identifiers by doubling them. Queries
// interpolate only these quoted identifiers and bind paths and values.
fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn parse_postgres_error(err: sqlx::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "unhandled error from postgresql").set_source(err)
}
