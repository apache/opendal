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

use std::collections::VecDeque;
use std::future::Future;

use crate::raw::*;
use crate::*;

/// PageList is used to implement [`oio::List`] based on API supporting pagination. By implementing
/// PageList, services don't need to care about the details of page list.
///
/// # Architecture
///
/// The architecture after adopting [`PageList`]:
///
/// - Services impl `PageList`
/// - `PageLister` impl `List`
/// - Expose `PageLister` as `Service::Lister`
pub trait PageList: Send + Sync + Unpin + 'static {
    /// next_page is used to fetch next page of entries from underlying storage.
    fn next_page(&self, ctx: &mut PageContext) -> impl Future<Output = Result<()>> + MaybeSend;
}

/// PageContext is the context passing between `PageList`.
///
/// [`PageLister`] will init the PageContext, and implementer of [`PageList`] should fill the `PageContext`
/// based on their needs.
///
/// - Set `done` to `true` if all page have been fetched.
/// - Update `token` if there is more page to fetch. `token` is not exposed to users, it's internal used only.
/// - Push back into the entries for each entry fetched from underlying storage.
///
/// NOTE: `entries` is a `VecDeque` to avoid unnecessary memory allocation. Only `push_back` is allowed.
pub struct PageContext {
    /// done is used to indicate whether the list operation is done.
    pub done: bool,
    /// token is used by underlying storage services to fetch next page.
    pub token: String,
    /// entries are used to store entries fetched from underlying storage.
    ///
    /// Please always reuse the same `VecDeque` to avoid unnecessary memory allocation.
    /// PageLister makes sure that entries is reset before calling `next_page`. Implementer
    /// can call `push_back` on `entries` directly.
    pub entries: VecDeque<oio::Entry>,
}

/// PageLister implements [`oio::List`] based on [`PageList`].
pub struct PageLister<L: PageList> {
    inner: L,
    ctx: PageContext,
    checkpoint: Option<Checkpoint>,
}

#[derive(Default)]
struct Checkpoint {
    page_start: String,
    consumed: usize,
    remaining_to_skip: usize,
    exhausted: bool,
}

impl<L> PageLister<L>
where
    L: PageList,
{
    /// Create a new PageLister.
    pub fn new(l: L) -> Self {
        Self {
            inner: l,
            checkpoint: None,
            ctx: PageContext {
                done: false,
                token: "".to_string(),
                entries: VecDeque::new(),
            },
        }
    }

    /// Start at the service's initial cursor or restore a checkpoint from the
    /// request. Enable resume only when the entire pagination state fits in
    /// [`PageContext::token`] and the service advertises support for this mode.
    pub fn from_options(
        inner: L,
        initial_cursor: String,
        capability: &Capability,
        args: &OpList,
    ) -> Result<Self> {
        let mut lister = Self::new(inner);
        lister.ctx.token = initial_cursor;
        if !capability.list_with_resume_token() {
            if args.resume_token().is_some() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "listing does not support resume_token",
                ));
            }
            return Ok(lister);
        }
        let mut checkpoint = Checkpoint::default();
        if let Some(token) = args.resume_token() {
            let invalid = || Error::new(ErrorKind::ConfigInvalid, "invalid list resume_token");
            let (skip, cursor) = token.split_once(':').ok_or_else(invalid)?;
            checkpoint.remaining_to_skip = skip.parse().map_err(|_| invalid())?;
            lister.ctx.token = cursor.to_owned();
        }
        lister.checkpoint = Some(checkpoint);
        Ok(lister)
    }
}

impl<L> oio::List for PageLister<L>
where
    L: PageList,
{
    fn resume_token(&self) -> Result<Option<String>> {
        let Some(position) = &self.checkpoint else {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "listing does not support resume_token",
            ));
        };
        if position.exhausted {
            return Ok(None);
        }
        if self.ctx.entries.is_empty() && !self.ctx.done {
            return Ok(Some(format!(
                "{}:{}",
                position.remaining_to_skip, self.ctx.token
            )));
        }
        // The last page has no successor cursor. Until the caller observes EOF,
        // replay it just like a partially consumed page.
        Ok(Some(format!(
            "{}:{}",
            position.consumed, position.page_start
        )))
    }

    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        loop {
            if let Some(entry) = self.ctx.entries.pop_front() {
                if let Some(position) = &mut self.checkpoint {
                    position.consumed += 1;
                    if position.remaining_to_skip != 0 {
                        position.remaining_to_skip -= 1;
                        continue;
                    }
                }
                return Ok(Some(entry));
            }
            if self.ctx.done {
                if let Some(position) = &mut self.checkpoint {
                    position.exhausted = true;
                }
                return Ok(None);
            }
            if let Some(position) = &mut self.checkpoint {
                position.page_start.clone_from(&self.ctx.token);
                position.consumed = 0;
            }

            self.inner.next_page(&mut self.ctx).await?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raw::oio::List;

    struct Pages;

    impl PageList for Pages {
        async fn next_page(&self, ctx: &mut PageContext) -> Result<()> {
            let (next, names): (_, &[&str]) = match ctx.token.as_str() {
                "" => ("empty", &["a"]),
                "empty" => ("next:page", &[]),
                "next:page" => ("", &["b", "c"]),
                _ => panic!("unexpected cursor"),
            };
            ctx.done = next.is_empty();
            ctx.token = next.to_owned();
            for name in names {
                ctx.entries
                    .push_back(oio::Entry::new(name, MetadataBuilder::file(1).build()));
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn checkpoints_follow_empty_pages_and_skip_across_shorter_pages() -> Result<()> {
        let cap = Capability::new().with_list_with_resume_token(true);
        let mut l = oio::PageLister::from_options(Pages, String::new(), &cap, &OpList::new())?;
        assert_eq!(l.next().await?.unwrap().path(), "a");
        assert_eq!(l.resume_token()?.as_deref(), Some("0:empty"));
        assert_eq!(l.next().await?.unwrap().path(), "b");
        assert_eq!(l.resume_token()?.as_deref(), Some("1:next:page"));
        let args = OpList::from_options(
            &cap,
            options::ListOptions {
                resume_token: Some("2:".to_owned()),
                ..Default::default()
            },
        )?;
        let mut resumed = oio::PageLister::from_options(Pages, String::new(), &cap, &args)?;
        assert_eq!(resumed.next().await?.unwrap().path(), "c");
        assert!(resumed.resume_token()?.is_some());
        assert!(resumed.next().await?.is_none());
        assert_eq!(resumed.resume_token()?, None);
        Ok(())
    }
}
