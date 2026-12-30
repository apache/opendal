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

use foundationdb::Database;
use foundationdb::FdbError;
use foundationdb::api::NetworkAutoStop;
use foundationdb::options::TransactionOption;

use super::FOUNDATIONDB_SCHEME;
use opendal_core::*;

#[derive(Clone)]
pub struct FoundationdbCore {
    pub db: Arc<Database>,
    pub _network: Arc<NetworkAutoStop>,
}

impl Debug for FoundationdbCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FoundationdbCore").finish_non_exhaustive()
    }
}

impl FoundationdbCore {
    pub async fn get(&self, path: &str) -> Result<Buffer> {
        let transaction = self.db.create_trx().expect("Unable to create transaction");

        match transaction.get(path.as_bytes(), false).await {
            Ok(Some(data)) => Ok(Buffer::from(data.to_vec())),
            Ok(None) => Err(Error::new(
                ErrorKind::NotFound,
                "foundationdb: key not found",
            )),
            Err(e) => Err(parse_read_error(e)),
        }
    }

    pub async fn set(&self, path: &str, value: Buffer) -> Result<()> {
        let transaction = self.db.create_trx().expect("Unable to create transaction");

        transaction.set(path.as_bytes(), &value.to_vec());

        match transaction.commit().await {
            Ok(_) => Ok(()),
            Err(e) => Err(parse_transaction_commit_error(e)),
        }
    }

    pub async fn rename(&self, from: &str, to: &str, if_not_exists: bool) -> Result<()> {
        let transaction = self.db.create_trx().map_err(parse_read_error)?;
        let from = from.as_bytes();
        let to = to.as_bytes();
        let value = transaction
            .get(from, false)
            .await
            .map_err(parse_read_error)?
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "foundationdb: key not found"))?;

        if if_not_exists {
            transaction
                .set_option(TransactionOption::ReportConflictingKeys)
                .map_err(parse_read_error)?;
            if transaction
                .get(to, false)
                .await
                .map_err(parse_read_error)?
                .is_some()
            {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "destination already exists",
                ));
            }
        }

        transaction.set(to, &value);
        transaction.clear(from);
        match transaction.commit().await {
            Ok(_) => Ok(()),
            // A not_committed conflict can also be caused by a concurrent source update.
            Err(e) if e.code() == 1020 => {
                if if_not_exists
                    && let Ok(ranges) = e.conflicting_keys().await
                    && ranges.iter().any(|r| r.begin() <= to && to < r.end())
                {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "destination changed",
                    ));
                }
                Err(parse_transaction_commit_error(e).set_temporary())
            }
            Err(e) => Err(parse_transaction_commit_error(e)),
        }
    }

    pub async fn delete(&self, path: &str) -> Result<()> {
        let transaction = self.db.create_trx().expect("Unable to create transaction");
        transaction.clear(path.as_bytes());

        match transaction.commit().await {
            Ok(_) => Ok(()),
            Err(e) => Err(parse_transaction_commit_error(e)),
        }
    }
}

fn parse_read_error(e: FdbError) -> Error {
    let err = Error::new(ErrorKind::Unexpected, "failed to read from foundationdb").set_source(e);

    if e.is_retryable() {
        err.set_temporary()
    } else {
        err
    }
}

fn parse_transaction_commit_error(e: foundationdb::TransactionCommitError) -> Error {
    Error::new(ErrorKind::Unexpected, e.to_string().as_str())
        .with_context("service", FOUNDATIONDB_SCHEME)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::process;

    use foundationdb::options::DatabaseOption;
    use opendal_core::raw::OpRename;
    use opendal_core::raw::OpStat;
    use opendal_core::raw::Service;

    use super::super::backend::FoundationdbBackend;
    use super::*;

    #[test]
    fn test_parse_read_error() {
        // database_locked goes away once the database is unlocked.
        let err = parse_read_error(FdbError::from_code(1038));
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());

        // operation_cancelled is not retryable.
        let err = parse_read_error(FdbError::from_code(1101));
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
    }

    #[tokio::test]
    async fn test_failed_reads_are_not_reported_as_not_found() {
        // Nothing listens on this port, so every read ends with
        // transaction_timed_out.
        let cluster_file =
            std::env::temp_dir().join(format!("opendal-fdb-unreachable-{}.cluster", process::id()));
        fs::write(&cluster_file, "test:test@127.0.0.1:1").unwrap();

        // The client network can only be started once per process.
        let network = Arc::new(unsafe { foundationdb::boot() });
        let db = Database::from_path(cluster_file.to_str().unwrap()).unwrap();
        db.set_option(DatabaseOption::TransactionTimeout(200))
            .unwrap();
        let backend = FoundationdbBackend::new(FoundationdbCore {
            db: Arc::new(db),
            _network: network,
        });

        let read = backend.core.get("file").await;
        let stat = backend
            .stat(&OperationContext::new(), "file", OpStat::default())
            .await;
        let rename = backend
            .rename(
                &OperationContext::new(),
                "file",
                "target",
                OpRename::default(),
            )
            .await;
        fs::remove_file(&cluster_file).unwrap();

        assert_eq!(read.unwrap_err().kind(), ErrorKind::Unexpected);
        assert_eq!(stat.err().unwrap().kind(), ErrorKind::Unexpected);
        assert_eq!(rename.err().unwrap().kind(), ErrorKind::Unexpected);
    }
}
