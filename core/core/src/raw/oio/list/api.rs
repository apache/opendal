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

use std::future::Future;
use std::ops::{Deref, DerefMut};

use crate::raw::oio::Entry;
use crate::raw::*;
use crate::*;

/// Lister is the type-erased [`List`].
pub type Lister = Box<dyn ListDyn>;

// Only core can request a buffered entry through these traits.
pub struct BufferedEntries;

/// List is returned by [`Service`] to stream entries for a `list` operation.
pub trait List: Unpin + Send + Sync {
    /// Fetch the next [`Entry`].
    ///
    /// `Ok(Some(entry))` means one entry is available.
    /// `Ok(None)` means the list operation has completed. Further calls must
    /// keep returning `Ok(None)`.
    fn next(&mut self) -> impl Future<Output = Result<Option<Entry>>> + MaybeSend;

    /// Take the next entry if it is buffered. This must never start I/O.
    #[doc(hidden)]
    fn next_buffered(&mut self, _: BufferedEntries) -> Option<Entry> {
        None
    }

    /// Whether `next` returns `None` without I/O. This must never start I/O.
    #[doc(hidden)]
    fn is_done(&self, _: BufferedEntries) -> bool {
        false
    }

    /// Send one page request and buffer its entries if no entry is buffered.
    /// A lister that does not track its pages sends nothing.
    #[doc(hidden)]
    fn fetch_page(&mut self, _: BufferedEntries) -> impl Future<Output = Result<()>> + MaybeSend {
        std::future::ready(Ok(()))
    }
}

impl List for () {
    async fn next(&mut self) -> Result<Option<Entry>> {
        Ok(None)
    }
}

impl<P: List> List for Option<P> {
    async fn next(&mut self) -> Result<Option<Entry>> {
        match self {
            Some(p) => p.next().await,
            None => Ok(None),
        }
    }
}

/// ListDyn is the dyn version of [`List`].
pub trait ListDyn: Unpin + Send + Sync {
    /// The dyn version of [`List::next`].
    fn next_dyn(&mut self) -> BoxedFuture<'_, Result<Option<Entry>>>;

    #[doc(hidden)]
    fn next_buffered_dyn(&mut self, _: BufferedEntries) -> Option<Entry> {
        None
    }

    #[doc(hidden)]
    fn is_done_dyn(&self, _: BufferedEntries) -> bool {
        false
    }

    #[doc(hidden)]
    fn fetch_page_dyn(&mut self, _: BufferedEntries) -> BoxedFuture<'_, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

impl<T: List + ?Sized> ListDyn for T {
    fn next_dyn(&mut self) -> BoxedFuture<'_, Result<Option<Entry>>> {
        Box::pin(self.next())
    }

    fn next_buffered_dyn(&mut self, buffered: BufferedEntries) -> Option<Entry> {
        self.next_buffered(buffered)
    }

    fn is_done_dyn(&self, buffered: BufferedEntries) -> bool {
        self.is_done(buffered)
    }

    fn fetch_page_dyn(&mut self, buffered: BufferedEntries) -> BoxedFuture<'_, Result<()>> {
        Box::pin(self.fetch_page(buffered))
    }
}

impl<T: ListDyn + ?Sized> List for Box<T> {
    async fn next(&mut self) -> Result<Option<Entry>> {
        self.deref_mut().next_dyn().await
    }

    fn next_buffered(&mut self, buffered: BufferedEntries) -> Option<Entry> {
        self.deref_mut().next_buffered_dyn(buffered)
    }

    fn is_done(&self, buffered: BufferedEntries) -> bool {
        self.deref().is_done_dyn(buffered)
    }

    async fn fetch_page(&mut self, buffered: BufferedEntries) -> Result<()> {
        self.deref_mut().fetch_page_dyn(buffered).await
    }
}
