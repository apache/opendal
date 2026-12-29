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
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::Mutex;

use opendal_core::Timestamp;
use opendal_core::{Metadata, Operator};

use crate::flight::Flights;
use crate::key::{Subject, meta_key};
use crate::reader::{
    DiscoveryKey, DiscoveryResult, FillKey, FillResult, RevalidationKey, RevalidationResult,
};
use crate::record::{MAX_RECORD_LEN, Pointer};

const SHARDS: usize = 256;

struct Shard {
    epoch: AtomicU64,
    meta_io: Mutex<()>,
    writes: std::sync::Mutex<HashMap<Subject, usize>>,
}

impl Shard {
    fn new() -> Self {
        Self {
            epoch: AtomicU64::new(0),
            meta_io: Mutex::new(()),
            writes: Default::default(),
        }
    }
}

pub(crate) struct State {
    pub(crate) cache: Operator,
    pub(crate) discoveries: Flights<DiscoveryKey, DiscoveryResult>,
    pub(crate) revalidations: Flights<RevalidationKey, RevalidationResult>,
    pub(crate) fills: Flights<FillKey, FillResult>,
    shards: Box<[Shard; SHARDS]>,
}

pub(crate) struct WriteGuard<'a> {
    shard: &'a Shard,
    subject: Subject,
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        let mut writes = self.shard.writes.lock().unwrap();
        self.shard.epoch.fetch_add(1, Ordering::AcqRel);
        let count = writes.get_mut(&self.subject).unwrap();
        *count -= 1;
        if *count == 0 {
            writes.remove(&self.subject);
        }
    }
}

impl State {
    // Drop cannot delete persistent metadata asynchronously. Remove it before
    // dispatch and prevent local fills from restoring it until the write ends.
    // The final invalidation also clears fills from other cache instances.
    pub(crate) async fn begin_write(&self, subject: Subject) -> WriteGuard<'_> {
        let shard = self.shard(&subject);
        *shard.writes.lock().unwrap().entry(subject).or_default() += 1;
        let guard = WriteGuard { shard, subject };
        self.invalidate(&[subject]).await;
        guard
    }

    pub(crate) fn new(cache: Operator) -> Self {
        Self {
            cache,
            discoveries: Flights::default(),
            revalidations: Flights::default(),
            fills: Flights::default(),
            shards: Box::new(std::array::from_fn(|_| Shard::new())),
        }
    }

    fn shard(&self, subject: &Subject) -> &Shard {
        &self.shards[usize::from(subject[0]) % SHARDS]
    }

    pub(crate) fn epoch(&self, subject: &Subject) -> u64 {
        self.shard(subject).epoch.load(Ordering::Acquire)
    }

    pub(crate) fn begin_mutation(&self, subjects: &[Subject]) {
        for subject in subjects {
            self.shard(subject).epoch.fetch_add(1, Ordering::AcqRel);
        }
    }

    pub(crate) async fn invalidate(&self, subjects: &[Subject]) {
        for subject in subjects {
            let shard = self.shard(subject);
            let _io = shard.meta_io.lock().await;
            shard.epoch.fetch_add(1, Ordering::AcqRel);
            let _ = self.cache.delete(&meta_key(subject)).await;
        }
    }

    pub(crate) async fn pointer(&self, subject: &Subject) -> Option<Pointer> {
        let data = self
            .cache
            .read_with(&meta_key(subject))
            .limit((MAX_RECORD_LEN + 1) as u64)
            .await
            .ok()?;
        Pointer::decode(data)
    }

    pub(crate) async fn publish(
        &self,
        epoch: u64,
        subject: &Subject,
        pointer: &mut Pointer,
    ) -> bool {
        let shard = self.shard(subject);
        if shard.epoch.load(Ordering::Acquire) != epoch {
            return false;
        }
        let _io = shard.meta_io.lock().await;
        if shard.writes.lock().unwrap().contains_key(subject)
            || shard.epoch.load(Ordering::Acquire) != epoch
        {
            return false;
        }
        if let Some(cached) = self.pointer(subject).await {
            pointer.inherit_checksum(&cached);
            // A slow read may finish after a newer source observation was cached.
            if cached.observed_at > pointer.observed_at {
                return false;
            }
        }
        self.cache
            .write(&meta_key(subject), pointer.encode())
            .await
            .is_ok()
    }

    pub(crate) async fn observe_stat(
        &self,
        subject: &Subject,
        snapshot_epoch: u64,
        observed_at: Timestamp,
        metadata: Option<&Metadata>,
    ) {
        let shard = self.shard(subject);
        if shard.epoch.load(Ordering::Acquire) != snapshot_epoch {
            return;
        }
        let Some(pointer) = self.pointer(subject).await else {
            return;
        };
        if pointer.observed_at > observed_at
            || metadata.is_some_and(|metadata| pointer.matches_metadata(metadata))
        {
            return;
        }
        let _io = shard.meta_io.lock().await;
        if shard.epoch.load(Ordering::Acquire) != snapshot_epoch {
            return;
        }
        if self.pointer(subject).await.is_some_and(|current| {
            current.observed_at > observed_at
                || metadata.is_some_and(|metadata| current.matches_metadata(metadata))
        }) {
            return;
        }
        let _ = self.cache.delete(&meta_key(subject)).await;
        shard.epoch.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) async fn discard(&self, epoch: u64, subject: &Subject, pointer: &Pointer) {
        let shard = self.shard(subject);
        if shard.epoch.load(Ordering::Acquire) != epoch {
            return;
        }
        let _io = shard.meta_io.lock().await;
        if shard.epoch.load(Ordering::Acquire) == epoch
            && self.pointer(subject).await.is_some_and(|cached| {
                cached.identity == pointer.identity && cached.observed_at <= pointer.observed_at
            })
        {
            let _ = self.cache.delete(&meta_key(subject)).await;
            shard.epoch.fetch_add(1, Ordering::AcqRel);
        }
    }
}
