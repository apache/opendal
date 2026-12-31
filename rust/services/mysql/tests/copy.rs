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

use opendal_core::ErrorKind;
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_mysql::Mysql;

async fn with_copy_table<F>(test: impl FnOnce(Operator, sqlx::MySqlPool) -> F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let url = std::env::var("OPENDAL_MYSQL_CONNECTION_STRING").unwrap();
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    let id: u64 = sqlx::query_scalar("SELECT CAST(UUID_SHORT() AS UNSIGNED)")
        .fetch_one(&pool)
        .await
        .unwrap();
    let table = format!("opendal_copy_{id}");
    let op = Operator::new(Mysql::default().connection_string(&url).table(&table))?;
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
async fn copy_checks_destination_and_returns_byte_length() -> Result<()> {
    with_copy_table(|op, _| async move {
        let original = "é\0水";
        op.write("source", original).await?;
        let metadata = op.copy_with("source", "target").if_not_exists(true).await?;
        assert!(metadata.is_file());
        assert_eq!(metadata.content_length(), original.len() as u64);
        assert_eq!(op.read("source").await?.to_vec(), original.as_bytes());
        assert_eq!(op.read("target").await?.to_vec(), original.as_bytes());

        op.write("source", "replacement").await?;
        let err = op
            .copy_with("source", "target")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert_eq!(op.read("target").await?.to_vec(), original.as_bytes());

        let err = op
            .copy_with("missing", "new")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert!(!op.exists("new").await?);

        // Both changed and byte-identical overwrites must succeed.
        for _ in 0..2 {
            let metadata = op.copy("source", "target").await?;
            assert_eq!(metadata.content_length(), "replacement".len() as u64);
            assert_eq!(op.read("target").await?.to_vec(), b"replacement");
            assert_eq!(op.read("source").await?.to_vec(), b"replacement");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires mysql"]
async fn copy_empty_blob_creates_and_overwrites_files() -> Result<()> {
    with_copy_table(|op, _| async move {
        op.write("empty", b"".as_slice()).await?;
        op.write("existing", "nonempty").await?;
        for (target, if_not_exists) in [("new", true), ("existing", false)] {
            let metadata = op
                .copy_with("empty", target)
                .if_not_exists(if_not_exists)
                .await?;
            assert!(metadata.is_file());
            assert_eq!(metadata.content_length(), 0);
            assert!(op.read(target).await?.is_empty());
            assert!(op.read("empty").await?.is_empty());
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires mysql with TRIGGER privileges"]
async fn copy_reports_the_written_destination_length() -> Result<()> {
    with_copy_table(|op, pool| async move {
        op.write("source", "original").await?;
        let table = op.info().name();
        // Force different lengths to distinguish the stored value from the source.
        for (event, value) in [("INSERT", "new"), ("UPDATE", "longer")] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "CREATE TRIGGER {table}_{event} BEFORE {event} ON {table}
                 FOR EACH ROW SET NEW.`value` = '{value}'"
            )))
            .execute(&pool)
            .await
            .unwrap();

            let metadata = op.copy("source", "target").await?;
            assert!(metadata.is_file());
            assert_eq!(metadata.content_length(), value.len() as u64);
            assert_eq!(op.read("target").await?.to_vec(), value.as_bytes());
        }
        assert_eq!(op.read("source").await?.to_vec(), b"original");
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires mysql with TRIGGER privileges"]
async fn copy_rolls_back_a_missing_or_null_destination() -> Result<()> {
    with_copy_table(|op, pool| async move {
        op.write("source", "original").await?;
        op.write("existing", "untouched").await?;
        let table = op.info().name();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER {table}_redirect BEFORE INSERT ON {table}
             FOR EACH ROW SET NEW.`key` = 'redirected'"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let err = op
            .copy_with("source", "new")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!op.exists("new").await?);
        assert!(!op.exists("redirected").await?);

        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE TRIGGER {table}_clear BEFORE UPDATE ON {table}
             FOR EACH ROW SET NEW.`value` = NULL"
        )))
        .execute(&pool)
        .await
        .unwrap();
        let err = op.copy("source", "existing").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(op.read("existing").await?.to_vec(), b"untouched");
        assert_eq!(op.read("source").await?.to_vec(), b"original");
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires mysql"]
async fn copy_respects_case_insensitive_key_collation() -> Result<()> {
    with_copy_table(|op, _| async move {
        op.write("a", "content").await?;
        let err = op
            .copy_with("a", "A")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        let err = op.copy("a", "A").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsSameFile);
        assert_eq!(op.list("/").await?[0].path(), "a");
        assert_eq!(op.read("a").await?.to_vec(), b"content");
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires mysql"]
async fn conditional_copy_has_one_winner_without_retries() -> Result<()> {
    with_copy_table(|op, _| async move {
        let sources = ["a", "bb", "ccc"];
        for source in sources {
            op.write(source, source).await?;
        }
        for round in 0..8 {
            let target = format!("target-{round}");
            let [a, b, c] = sources.map(|source| op.copy_with(source, &target).if_not_exists(true));
            let (a, b, c) = tokio::join!(a, b, c);
            let mut winner = None;
            for (source, result) in sources.into_iter().zip([a, b, c]) {
                match result {
                    Ok(metadata) => {
                        assert!(
                            winner.replace(source).is_none(),
                            "multiple copies succeeded"
                        );
                        assert_eq!(metadata.content_length(), source.len() as u64);
                    }
                    Err(err) => {
                        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch, "{err:?}");
                        assert!(err.is_permanent());
                    }
                }
                assert_eq!(op.read(source).await?.to_vec(), source.as_bytes());
            }
            let winner = winner.expect("one copy must succeed");
            assert_eq!(op.read(&target).await?.to_vec(), winner.as_bytes());
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires mysql"]
async fn unconditional_copy_can_replay_after_concurrent_creation() -> Result<()> {
    with_copy_table(|op, _| async move {
        op.write("a", "first").await?;
        op.write("b", "second").await?;
        for round in 0..8 {
            let target = format!("target-{round}");
            let (a, b) = tokio::join!(op.copy("a", &target), op.copy("b", &target));
            let stored = op.read(&target).await?.to_vec();
            assert!(a.is_ok() || b.is_ok());
            for (source, value, result) in [("a", "first", a), ("b", "second", b)] {
                let metadata = match result {
                    Ok(metadata) => metadata,
                    Err(err) => {
                        assert_eq!(err.kind(), ErrorKind::Conflict, "{err:?}");
                        assert!(err.is_temporary(), "{err:?}");
                        assert_ne!(stored, value.as_bytes());
                        let metadata = op.copy(source, &target).await?;
                        assert_eq!(op.read(&target).await?.to_vec(), value.as_bytes());
                        metadata
                    }
                };
                assert_eq!(metadata.content_length(), value.len() as u64);
            }
            assert!(stored == b"first" || stored == b"second");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires mysql"]
async fn copy_rejects_null_source_value() -> Result<()> {
    with_copy_table(|op, pool| async move {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {} (`key`, `value`) VALUES ('source', NULL)",
            op.info().name()
        )))
        .execute(&pool)
        .await
        .unwrap();

        for if_not_exists in [false, true] {
            let err = op
                .copy_with("source", "target")
                .if_not_exists(if_not_exists)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(!op.exists("target").await?);
        }
        op.write("target", "untouched").await?;
        let err = op
            .copy_with("source", "target")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert_eq!(op.read("target").await?.to_vec(), b"untouched");
        let err = op.copy("source", "SOURCE").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsSameFile);
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires mysql"]
async fn copy_preserves_rows_on_unrelated_unique_conflict() -> Result<()> {
    with_copy_table(|op, pool| async move {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE UNIQUE INDEX unique_value ON {} (`value`(16))",
            op.info().name()
        )))
        .execute(&pool)
        .await
        .unwrap();
        op.write("source", "original").await?;
        for if_not_exists in [false, true] {
            let err = op
                .copy_with("source", "target")
                .if_not_exists(if_not_exists)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Conflict);
            assert!(err.is_permanent());
            assert!(!op.exists("target").await?);
        }

        op.write("target", "untouched").await?;
        let err = op.copy("source", "target").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Conflict);
        assert!(err.is_permanent());
        assert_eq!(op.read("source").await?.to_vec(), b"original");
        assert_eq!(op.read("target").await?.to_vec(), b"untouched");
        Ok(())
    })
    .await
}
