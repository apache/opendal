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

use std::collections::hash_map::DefaultHasher;
use std::fmt::Debug;
use std::hash::Hash;
use std::hash::Hasher;
use std::path::PathBuf;
use std::sync::Arc;

use surrealkv::LSMIterator;
use surrealkv::Mode;
use surrealkv::ReadOptions;
use surrealkv::Tree;
use surrealkv::TreeBuilder;
use tokio::runtime::Runtime;
use tokio::sync::Mutex;

use opendal_core::*;

/// Owns a SurrealKV tree together with the runtime that drives its background
/// tasks (memtable flush and compaction).
///
/// `TreeBuilder::build` spawns those tasks on the current tokio runtime, but
/// OpenDAL builders may run outside of one, and the caller's runtime may be
/// single-threaded or shut down before the operator is dropped.
pub struct SurrealkvHandle {
    tree: Option<Tree>,
    runtime: Option<Runtime>,
}

impl SurrealkvHandle {
    pub fn open(builder: TreeBuilder) -> std::result::Result<Self, surrealkv::Error> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("opendal-surrealkv")
            .enable_all()
            .build()
            .map_err(|e| surrealkv::Error::Io(Arc::new(e)))?;
        let tree = {
            let _guard = runtime.enter();
            builder.build()?
        };
        Ok(Self {
            tree: Some(tree),
            runtime: Some(runtime),
        })
    }

    pub fn tree(&self) -> &Tree {
        self.tree.as_ref().expect("tree is only taken on drop")
    }
}

impl Drop for SurrealkvHandle {
    fn drop(&mut self) {
        let (Some(tree), Some(runtime)) = (self.tree.take(), self.runtime.take()) else {
            return;
        };
        // Close on a plain thread: blocking on a runtime, or dropping one, panics
        // when done from inside an async context.
        let closer = std::thread::spawn(move || {
            let _ = runtime.block_on(tree.close());
            drop(tree);
            runtime.shutdown_background();
        });
        let _ = closer.join();
    }
}

/// Number of stripes in the per-key write lock table.
const WRITE_LOCK_STRIPES: usize = 1024;

#[derive(Clone)]
pub struct SurrealkvCore {
    pub handle: Arc<SurrealkvHandle>,
    pub datadir: PathBuf,
    write_locks: Arc<[Mutex<()>]>,
}

impl Debug for SurrealkvCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SurrealkvCore")
            .field("path", &self.datadir)
            .finish()
    }
}

/// SurrealKV rejects empty keys, but the root directory marker maps to an empty
/// path, so every stored key carries this prefix.
const KEY_PREFIX: u8 = b'/';

fn encode_key(path: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(path.len() + 1);
    key.push(KEY_PREFIX);
    key.extend_from_slice(path.as_bytes());
    key
}

impl SurrealkvCore {
    pub fn new(handle: SurrealkvHandle, datadir: PathBuf) -> Self {
        Self {
            handle: Arc::new(handle),
            datadir,
            write_locks: (0..WRITE_LOCK_STRIPES).map(|_| Mutex::new(())).collect(),
        }
    }

    pub fn get(&self, path: &str) -> Result<Option<Buffer>> {
        let tx = self
            .handle
            .tree()
            .begin_with_mode(Mode::ReadOnly)
            .map_err(parse_surrealkv_error)?;
        let result = tx.get(encode_key(path)).map_err(parse_surrealkv_error)?;
        Ok(result.map(Buffer::from))
    }

    pub async fn set(&self, path: &str, value: Buffer) -> Result<()> {
        let key = encode_key(path);
        self.write_blind(&key, |tx| tx.set(&key, value.to_vec()))
            .await
    }

    pub async fn delete(&self, path: &str) -> Result<()> {
        let key = encode_key(path);
        self.write_blind(&key, |tx| tx.delete(&key)).await
    }

    /// Commits a write that does not depend on anything it read.
    ///
    /// SurrealKV validates write-write conflicts even for write-only
    /// transactions, and it counts a commit that is still in flight as a
    /// conflict. Two concurrent writes to the same key can therefore both fail,
    /// and retrying at once can fail again for as long as they overlap. OpenDAL
    /// expects last-writer-wins for plain writes and deletes, so writes to the
    /// same key are serialized here: a commit that has returned is visible to the
    /// snapshot of the next transaction. The retry only covers writers outside
    /// this operator, such as a second operator on the same tree.
    async fn write_blind<F>(&self, key: &[u8], apply: F) -> Result<()>
    where
        F: Fn(&mut surrealkv::Transaction) -> surrealkv::Result<()>,
    {
        const MAX_ATTEMPTS: usize = 8;

        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        let stripe = hasher.finish() as usize % self.write_locks.len();
        let _guard = self.write_locks[stripe].lock().await;

        let mut attempt = 0;
        loop {
            let mut tx = self
                .handle
                .tree()
                .begin_with_mode(Mode::WriteOnly)
                .map_err(parse_surrealkv_error)?;
            apply(&mut tx).map_err(parse_surrealkv_error)?;
            match tx.commit().await {
                Ok(()) => return Ok(()),
                Err(surrealkv::Error::TransactionWriteConflict) if attempt + 1 < MAX_ATTEMPTS => {
                    attempt += 1;
                    tokio::task::yield_now().await;
                }
                Err(e) => return Err(parse_surrealkv_error(e)),
            }
        }
    }

    pub fn list(&self, path: &str) -> Result<Vec<(String, u64)>> {
        let tx = self
            .handle
            .tree()
            .begin_with_mode(Mode::ReadOnly)
            .map_err(parse_surrealkv_error)?;

        let prefix = encode_key(path);
        let mut opts = ReadOptions::default();
        opts.set_iterate_lower_bound(Some(prefix.clone()));
        let mut it = tx
            .range_with_options(&opts)
            .map_err(parse_surrealkv_error)?;
        it.seek_first().map_err(parse_surrealkv_error)?;

        let mut res = Vec::default();
        while it.valid() {
            let raw = it.key().user_key();
            if !raw.starts_with(&prefix) {
                break;
            }
            let key = String::from_utf8_lossy(&raw[1..]).to_string();
            let value = it.value().map_err(parse_surrealkv_error)?;
            res.push((key, value.len() as u64));
            it.next().map_err(parse_surrealkv_error)?;
        }

        Ok(res)
    }
}

pub(super) fn parse_surrealkv_error(e: surrealkv::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "got surrealkv error").set_source(e)
}
