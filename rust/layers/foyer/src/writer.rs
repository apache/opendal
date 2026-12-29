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

use opendal_core::Buffer;
use opendal_core::Metadata;
use opendal_core::Result;
use opendal_core::raw::oio;

use crate::FoyerKey;
use crate::FoyerValue;
use crate::Inner;

pub(crate) struct Writer<W> {
    pub(crate) w: W,
    pub(crate) buf: oio::QueueBuf,
    pub(crate) path: String,
    pub(crate) inner: Arc<Inner>,
    pub(crate) size_limit: std::ops::Range<usize>,
    /// Appends and pull writes never have a complete cacheable buffer.
    evict_only: bool,
    /// Once the buffered bytes can no longer match the object's final size,
    /// the writer stops buffering and stays uncacheable until close.
    pub(crate) skip_cache: bool,
}

impl<W> Writer<W> {
    pub(crate) fn new(
        w: W,
        path: String,
        inner: Arc<Inner>,
        size_limit: std::ops::Range<usize>,
        append: bool,
    ) -> Self {
        Self {
            w,
            buf: oio::QueueBuf::new(),
            path,
            inner,
            size_limit,
            evict_only: append,
            skip_cache: false,
        }
    }

    fn unversioned_key(&self) -> FoyerKey {
        FoyerKey {
            path: self.path.clone(),
            version: None,
        }
    }
}

impl<W: oio::Write> oio::Write for Writer<W> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        if self.evict_only {
            // Append may commit before the caller cancels the write.
            let keys = [self.unversioned_key()];
            let _guard = self
                .inner
                .deleted_keys
                .begin_mutation(&self.inner.cache, &[], &keys);
            return self.w.write(bs).await;
        }

        self.w.write(bs.clone()).await?;
        // Once the buffer can no longer hold the full object (cumulative size
        // reaches the limit's end), `skip_cache` stays set so a later small
        // chunk cannot leave a truncated suffix behind in the cache.
        if !self.skip_cache {
            if self.buf.len().saturating_add(bs.len()) < self.size_limit.end {
                self.buf.push(bs);
            } else {
                self.buf.clear();
                self.skip_cache = true;
            }
        }
        Ok(())
    }

    fn resume_token(&self) -> Result<Option<String>> {
        self.w.resume_token()
    }

    async fn resume(&mut self) -> Result<u64> {
        self.evict_only = true;
        self.w.resume().await
    }

    async fn write_source(
        &mut self,
        reader: opendal_core::Reader,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        self.evict_only = true;
        let keys = [self.unversioned_key()];
        let _guard = self
            .inner
            .deleted_keys
            .begin_mutation(&self.inner.cache, &[], &keys);
        self.w.write_source(reader, range).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        // A PUT may commit while close is still waiting for metadata. Block
        // stale fills and evict on cancellation as well as success or failure.
        let unversioned = self.unversioned_key();
        let metadata = {
            let _guard = self.inner.deleted_keys.begin_mutation(
                &self.inner.cache,
                &[],
                std::slice::from_ref(&unversioned),
            );
            self.w.close().await?
        };
        if self.evict_only {
            return Ok(metadata);
        }
        // Keep the buffer intact until close succeeds so a failed or
        // cancelled attempt can be retried without caching an empty object.
        let buffer = self.buf.take().collect();
        let key = FoyerKey {
            path: self.path.clone(),
            version: metadata.version().map(|v| v.to_string()),
        };
        let cacheable = !self.skip_cache && self.size_limit.contains(&buffer.len());
        if cacheable {
            // On a versioned backend the write produced a new version, so the
            // unversioned entry still points at the superseded object. Evict it
            // without marking deleted so a later read can refill it with the
            // new content.
            let evict_key = (key != unversioned).then_some(&unversioned);
            self.inner
                .deleted_keys
                .store(&self.inner.cache, key, FoyerValue(buffer), evict_key);
        } else {
            // The stored object is outside the size limit, so any cached entry
            // is superseded and refill attempts cannot succeed: invalidate it.
            self.inner.invalidate_unversioned(self.path.clone());
        }
        Ok(metadata)
    }

    async fn abort(&mut self) -> Result<()> {
        // A non-append aborted write does not change the stored object, so the
        // cached entry stays valid. Append writes already evicted the cache
        // entry when `write()` ran.
        self.buf.clear();
        self.w.abort().await
    }
}
