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

use opendal_core::ErrorKind;
use opendal_core::Operator;
use opendal_service_redb::Redb;
use redb::ReadableDatabase;
use redb::ReadableTable;

const TABLE: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("opendal");

#[tokio::test]
async fn shared_database_supports_write_read_and_list() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(redb::Database::create(dir.path().join("opendal.redb")).unwrap());

    let op = Operator::new(
        Redb::default()
            .database(db.clone())
            .table("opendal")
            .root("/"),
    )
    .unwrap();

    op.write("dir/a", "a").await.unwrap();
    op.write("dir/b", "bb").await.unwrap();
    op.write("other/c", "ccc").await.unwrap();

    assert_eq!(op.read("dir/b").await.unwrap().to_vec(), b"bb".to_vec());
    assert_eq!(list_paths(&op, "dir/").await, vec!["dir/a", "dir/b"]);

    let another = Operator::new(Redb::default().database(db).table("another").root("/")).unwrap();
    another.write("dir/a", "another table").await.unwrap();

    assert_eq!(
        another.read("dir/a").await.unwrap().to_vec(),
        b"another table".to_vec()
    );
    assert_eq!(list_paths(&op, "dir/").await, vec!["dir/a", "dir/b"]);
}

#[tokio::test]
async fn range_read_does_not_retain_the_entire_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(redb::Database::create(dir.path().join("opendal.redb")).unwrap());
    let op = Operator::new(Redb::default().database(db).table("opendal")).unwrap();
    let data: Vec<u8> = (0..65536).map(|i| (i % 251) as u8).collect();
    op.write("large", data.clone()).await.unwrap();

    let bytes = op
        .read_with("large")
        .range(512..768)
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(&bytes[..], &data[512..768]);
    // A uniquely owned Bytes exposes the remaining backing capacity without copying.
    let block = bytes.try_into_mut().unwrap();
    assert!(
        block.capacity() < data.len() / 2,
        "capacity: {}",
        block.capacity()
    );
}

#[tokio::test]
async fn rows_written_through_redb_are_listed_and_readable() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(redb::Database::create(dir.path().join("opendal.redb")).unwrap());

    let write_txn = db.begin_write().unwrap();
    {
        let mut table = write_txn.open_table(TABLE).unwrap();
        table
            .insert("dir/external", b"external".as_slice())
            .unwrap();
    }
    write_txn.commit().unwrap();

    let op = Operator::new(Redb::default().database(db).table("opendal").root("/")).unwrap();

    assert_eq!(
        op.read("dir/external").await.unwrap().to_vec(),
        b"external".to_vec()
    );
    assert_eq!(list_paths(&op, "dir/").await, vec!["dir/external"]);
}

#[tokio::test]
async fn rename_preserves_existing_snapshots_and_uses_the_configured_root() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(redb::Database::create(dir.path().join("opendal.redb")).unwrap());
    let op = Operator::new(
        Redb::default()
            .database(db.clone())
            .table("opendal")
            .root("run/"),
    )
    .unwrap();
    op.write("staged", "new").await.unwrap();
    op.write("published", "old").await.unwrap();

    let err = op
        .rename_with("staged", "published")
        .if_not_exists(true)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

    let before = db.begin_read().unwrap();
    op.rename("staged", "published").await.unwrap();
    let after = db.begin_read().unwrap();
    let old = before.open_table(TABLE).unwrap();
    assert_eq!(old.get("run/staged").unwrap().unwrap().value(), b"new");
    assert_eq!(old.get("run/published").unwrap().unwrap().value(), b"old");
    let current = after.open_table(TABLE).unwrap();
    assert!(current.get("run/staged").unwrap().is_none());
    assert_eq!(
        current.get("run/published").unwrap().unwrap().value(),
        b"new"
    );
}

async fn list_paths(op: &Operator, path: &str) -> Vec<String> {
    let mut paths = op
        .list(path)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.path().to_string())
        .collect::<Vec<_>>();
    paths.sort();
    paths
}
