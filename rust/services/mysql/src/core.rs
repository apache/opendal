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
use sqlx::Connection;
use sqlx::MySql;
use sqlx::MySqlPool;
use sqlx::Transaction;
use sqlx::mysql::MySqlConnectOptions;
use sqlx::mysql::MySqlDatabaseError;
use sqlx::pool::PoolConnection;

use opendal_core::*;

#[derive(Clone)]
pub struct MysqlCore {
    pool: OnceCell<MySqlPool>,
    config: MySqlConnectOptions,

    table: String,
    key_field: String,
    value_field: String,
}

// sqlx prints the password in the `Debug` output of its connect options.
impl Debug for MysqlCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MysqlCore")
            .field("table", &self.table)
            .field("key_field", &self.key_field)
            .field("value_field", &self.value_field)
            .finish_non_exhaustive()
    }
}

/// Closes the connection if a transaction is cancelled instead of returning it to the pool.
///
/// sqlx doesn't roll back a MySQL transaction cancelled while it starts, so the
/// next user of the connection would write into it without ever committing. See
/// <https://github.com/transact-rs/sqlx/issues/4467>. Cancelling while preparing
/// a statement can also block the connection's return to the pool forever.
/// Closing the connection avoids both and makes MySQL roll back.
struct CloseOnCancel {
    conn: PoolConnection<MySql>,
    finished: bool,
}

impl CloseOnCancel {
    async fn acquire(pool: &MySqlPool) -> Result<Self> {
        Ok(Self {
            conn: pool.acquire().await.map_err(parse_mysql_error)?,
            finished: false,
        })
    }

    async fn begin(&mut self) -> Result<Transaction<'_, MySql>> {
        // Avoid gap locks when competing copies or renames target a missing key.
        self.conn
            .begin_with("SET TRANSACTION ISOLATION LEVEL READ COMMITTED; START TRANSACTION")
            .await
            .map_err(parse_mysql_error)
    }
}

impl Drop for CloseOnCancel {
    fn drop(&mut self) {
        if !self.finished {
            self.conn.close_on_drop();
        }
    }
}

impl MysqlCore {
    pub fn new(
        config: MySqlConnectOptions,
        table: &str,
        key_field: &str,
        value_field: &str,
    ) -> Self {
        Self {
            pool: OnceCell::new(),
            config,
            table: quote_identifier(table),
            key_field: quote_identifier(key_field),
            value_field: quote_identifier(value_field),
        }
    }

    #[cfg(test)]
    pub(super) async fn set_pool(&self, pool: MySqlPool) {
        self.pool.set(pool).await.unwrap();
    }

    async fn get_client(&self) -> Result<&MySqlPool> {
        self.pool
            .get_or_try_init(|| async {
                MySqlPool::connect_with(self.config.clone())
                    .await
                    .map_err(parse_mysql_error)
            })
            .await
    }

    pub async fn get(&self, path: &str) -> Result<Option<Buffer>> {
        let pool = self.get_client().await?;

        let table = &self.table;
        let key_field = &self.key_field;
        let value_field = &self.value_field;
        let value: Option<Vec<u8>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {value_field} FROM {table} WHERE {key_field} = ? LIMIT 1",
        )))
        .bind(path)
        .fetch_optional(pool)
        .await
        .map_err(parse_mysql_error)?;

        Ok(value.map(Buffer::from))
    }

    pub async fn get_length(&self, path: &str) -> Result<Option<usize>> {
        let pool = self.get_client().await?;

        let table = &self.table;
        let key_field = &self.key_field;
        let value_field = &self.value_field;
        let value: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT OCTET_LENGTH({value_field}) FROM {table} WHERE {key_field} = ? LIMIT 1",
        )))
        .bind(path)
        .fetch_optional(pool)
        .await
        .map_err(parse_mysql_error)?;

        value
            .map(|v| {
                v.try_into().map_err(|err| {
                    Error::new(ErrorKind::Unexpected, "mysql value length is invalid")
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
            "INSERT INTO {table} ({key_field}, {value_field}) VALUES (?, ?)
            ON DUPLICATE KEY UPDATE {value_field} = VALUES({value_field})",
        )))
        .bind(path)
        .bind(value.to_vec())
        .execute(pool)
        .await
        .map_err(parse_mysql_error)?;

        Ok(())
    }

    pub async fn copy(&self, from: &str, to: &str, if_not_exists: bool) -> Result<Metadata> {
        let mut guard = CloseOnCancel::acquire(self.get_client().await?).await?;
        let tx = guard.begin().await?;
        let result = self.copy_in_transaction(tx, from, to, if_not_exists).await;
        guard.finished = true;
        result
    }

    async fn copy_in_transaction(
        &self,
        mut tx: Transaction<'_, MySql>,
        from: &str,
        to: &str,
        if_not_exists: bool,
    ) -> Result<Metadata> {
        let table = &self.table;
        let key = &self.key_field;
        let value = &self.value_field;

        // Lock in key order and compare both paths using the column's collation.
        let rows: Vec<(bool, bool, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {key} = ?, {key} = ?, {value} IS NULL
             FROM {table} WHERE {key} IN (?, ?) ORDER BY {key} FOR UPDATE",
        )))
        .bind(from)
        .bind(to)
        .bind(from)
        .bind(to)
        .fetch_all(&mut *tx)
        .await
        .map_err(parse_mysql_error)?;

        let Some(&(_, same_row, source_is_null)) = rows.iter().find(|(source, _, _)| *source)
        else {
            return Err(Error::new(ErrorKind::NotFound, "kv not found in mysql"));
        };
        let destination_exists = rows.iter().any(|(_, destination, _)| *destination);
        if destination_exists && if_not_exists {
            return Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "destination key already exists in mysql",
            ));
        }
        if same_row {
            return Err(Error::new(
                ErrorKind::IsSameFile,
                "mysql copy paths refer to the same row",
            ));
        }
        if source_is_null {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "mysql copy source value is NULL",
            ));
        }

        // ON DUPLICATE KEY UPDATE could overwrite a row matching another unique index.
        let result = if destination_exists {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {table} AS dst JOIN {table} AS src ON src.{key} = ?
                 SET dst.{value} = src.{value} WHERE dst.{key} = ?",
            )))
            .bind(from)
            .bind(to)
            .execute(&mut *tx)
            .await
        } else {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO {table} ({key}, {value})
                 SELECT ?, {value} FROM {table} WHERE {key} = ?",
            )))
            .bind(to)
            .bind(from)
            .execute(&mut *tx)
            .await
        };
        let written = match result {
            Ok(result) => result,
            Err(err) if mysql_error_number(&err) == Some(1062) => {
                if !destination_exists {
                    // InnoDB holds a shared lock on the duplicate. Upgrading it
                    // here could deadlock concurrent copies.
                    let created: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT EXISTS (SELECT 1 FROM {table} WHERE {key} = ?)",
                    )))
                    .bind(to)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(parse_mysql_error)?;
                    if created && if_not_exists {
                        return Err(Error::new(
                            ErrorKind::ConditionNotMatch,
                            "destination key already exists in mysql",
                        ));
                    }
                    if created {
                        return Err(Error::new(
                            ErrorKind::Conflict,
                            "mysql copy destination was created concurrently",
                        )
                        .set_temporary()
                        .set_source(err));
                    }
                }
                return Err(Error::new(
                    ErrorKind::Conflict,
                    "mysql copy violates a unique constraint",
                )
                .set_source(err));
            }
            Err(err) => return Err(parse_mysql_error(err)),
        };
        // SQLx enables CLIENT_FOUND_ROWS, so identical values still match one row.
        if written.rows_affected() != 1 {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "mysql copy did not write exactly one destination row",
            ));
        }

        let length: Option<Option<u64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT CAST(OCTET_LENGTH({value}) AS UNSIGNED) FROM {table} WHERE {key} = ?",
        )))
        .bind(to)
        .fetch_optional(&mut *tx)
        .await
        .map_err(parse_mysql_error)?;
        let Some(Some(length)) = length else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "mysql copy destination is missing or its value is NULL",
            ));
        };
        tx.commit().await.map_err(parse_mysql_error)?;
        Ok(MetadataBuilder::file(length).build())
    }

    pub async fn rename(&self, from: &str, to: &str, if_not_exists: bool) -> Result<()> {
        let mut guard = CloseOnCancel::acquire(self.get_client().await?).await?;
        let tx = guard.begin().await?;
        let result = self
            .rename_in_transaction(tx, from, to, if_not_exists)
            .await;
        guard.finished = true;
        result
    }

    async fn rename_in_transaction(
        &self,
        mut tx: Transaction<'_, MySql>,
        from: &str,
        to: &str,
        if_not_exists: bool,
    ) -> Result<()> {
        let table = &self.table;
        let key = &self.key_field;

        // Lock in key order for opposite renames. Let the column collation decide
        // whether both paths refer to the same row, which must never be deleted.
        let rows: Vec<(bool, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {key} = ?, {key} = ? FROM {table}
             WHERE {key} IN (?, ?) ORDER BY {key} FOR UPDATE",
        )))
        .bind(from)
        .bind(to)
        .bind(from)
        .bind(to)
        .fetch_all(&mut *tx)
        .await
        .map_err(parse_mysql_error)?;

        let Some(&(_, same_row)) = rows.iter().find(|(source, _)| *source) else {
            return Err(Error::new(ErrorKind::NotFound, "kv not found in mysql"));
        };
        let mut destination_exists = rows.iter().any(|(_, destination)| *destination);
        loop {
            if destination_exists && if_not_exists {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "destination key already exists in mysql",
                ));
            }
            if destination_exists && !same_row {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DELETE FROM {table} WHERE {key} = ?",
                )))
                .bind(to)
                .execute(&mut *tx)
                .await
                .map_err(parse_mysql_error)?;
            }

            let result = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {table} SET {key} = ? WHERE {key} = ?",
            )))
            .bind(to)
            .bind(from)
            .execute(&mut *tx)
            .await;
            match result {
                Ok(result) if result.rows_affected() == 0 && !same_row => {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "mysql rename did not update the source key",
                    ));
                }
                Ok(_) => break,
                Err(err) if mysql_error_number(&err) == Some(1062) => {
                    if !destination_exists {
                        // READ COMMITTED sees a concurrent winner. InnoDB already
                        // holds a shared lock on the duplicate, so upgrading it
                        // here could deadlock competing conditional renames.
                        destination_exists = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                            "SELECT EXISTS (SELECT 1 FROM {table} WHERE {key} = ?)",
                        )))
                        .bind(to)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(parse_mysql_error)?;
                        if destination_exists {
                            continue;
                        }
                    }
                    return Err(Error::new(
                        ErrorKind::Conflict,
                        "mysql rename violates a unique constraint",
                    )
                    .set_source(err));
                }
                Err(err) => return Err(parse_mysql_error(err)),
            }
        }
        tx.commit().await.map_err(parse_mysql_error)
    }

    pub async fn delete(&self, path: &str) -> Result<()> {
        let pool = self.get_client().await?;

        let table = &self.table;
        let key_field = &self.key_field;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE {key_field} = ?",
        )))
        .bind(path)
        .execute(pool)
        .await
        .map_err(parse_mysql_error)?;

        Ok(())
    }

    pub async fn list(&self, path: &str) -> Result<Vec<String>> {
        let pool = self.get_client().await?;

        let table = &self.table;
        let key_field = &self.key_field;
        // Keep the raw LIKE predicate so MySQL can use a B-tree range scan on
        // `key_field`, then enforce exact UTF-8 codepoint prefix matching via
        // `utf8mb4_bin` regardless of the column's collation. Use a non-backslash
        // escape character so escaping works identically under `NO_BACKSLASH_ESCAPES`.
        let pattern = format!("{}%", escape_like(path));
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT {key_field} FROM {table} \
             WHERE {key_field} LIKE ? ESCAPE '!' \
               AND CONVERT({key_field} USING utf8mb4) COLLATE utf8mb4_bin \
                   LIKE CONVERT(? USING utf8mb4) COLLATE utf8mb4_bin ESCAPE '!' \
             ORDER BY {key_field}",
        )))
        .bind(&pattern)
        .bind(&pattern)
        .fetch_all(pool)
        .await
        .map_err(parse_mysql_error)
    }
}

// MySQL escapes backticks in identifiers by doubling them. Queries
// interpolate only these quoted identifiers and bind paths and values.
fn quote_identifier(identifier: &str) -> String {
    format!("`{}`", identifier.replace('`', "``"))
}

fn escape_like(s: &str) -> String {
    const ESCAPE_CHAR: char = '!';
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '!' | '%' | '_' => {
                out.push(ESCAPE_CHAR);
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

fn mysql_error_number(err: &sqlx::Error) -> Option<u16> {
    err.as_database_error()?
        .try_downcast_ref::<MySqlDatabaseError>()
        .map(MySqlDatabaseError::number)
}

fn parse_mysql_error(err: sqlx::Error) -> Error {
    // ER_LOCK_WAIT_TIMEOUT and ER_LOCK_DEADLOCK.
    let temporary = matches!(mysql_error_number(&err), Some(1205 | 1213));
    Error::new(ErrorKind::Unexpected, "unhandled error from mysql")
        .with_temporary(temporary)
        .set_source(err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_quote_identifier() {
        assert_eq!(quote_identifier("data"), "`data`");
        assert_eq!(quote_identifier("my`table"), "`my``table`");
        assert_eq!(quote_identifier("k` OR 1=1 -- "), "`k`` OR 1=1 -- `");
        assert_eq!(quote_identifier("a``b"), "`a````b`");
    }

    #[test]
    fn test_escape_like_basic() {
        assert_eq!(escape_like("abc"), "abc");
        assert_eq!(escape_like("foo"), "foo");
    }

    #[test]
    fn test_escape_like_wildcards() {
        assert_eq!(escape_like("%"), "!%");
        assert_eq!(escape_like("_"), "!_");
        assert_eq!(escape_like("a%b_c"), "a!%b!_c");
    }

    #[test]
    fn test_escape_like_escape_char() {
        assert_eq!(escape_like("!"), "!!");
        assert_eq!(escape_like("!%"), "!!!%");
        assert_eq!(escape_like(r"\"), r"\");
    }

    #[test]
    fn test_escape_like_mixed() {
        let input = r"foo\%bar_baz!%";
        let expected = r"foo\!%bar!_baz!!!%";

        assert_eq!(escape_like(input), expected);
    }
}
