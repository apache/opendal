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

use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use futures::Stream;

use crate::raw::*;
use crate::*;

/// `Lister` lists entries at a given path asynchronously.
///
/// - `Lister` implements `Stream<Item = Result<Entry>>`.
/// - `Lister` returns `None` after it yields all entries or encounters an error.
///
/// To resolve each non-deleted [`EntryMode::Unknown`] entry, listing calls
/// `stat` with the listed version, if present. This can add I/O for every
/// entry, even with a glob filter. Glob simulation does not use `stat` to
/// decide which paths match.
///
/// If `stat` identifies a file, the entry takes its length from `stat`. For
/// a directory, completion adds a missing trailing `/`. An unknown mode or
/// [`ErrorKind::NotFound`] leaves the entry unchanged. The stream yields any
/// other completion error and then ends.
pub struct Lister {
    state: State,
}

enum State {
    Idle(oio::Lister),
    Next(BoxedStaticFuture<(oio::Lister, Result<Option<oio::Entry>>)>),
    Done,
}

/// # Safety
///
/// All access to `Lister`'s internal state requires `&mut self`.
unsafe impl Sync for Lister {}

impl Lister {
    /// Create a new lister.
    pub(crate) fn create(
        ctx: OperationContext,
        srv: Servicer,
        path: &str,
        args: OpList,
    ) -> Result<Self> {
        let lister = srv.list(&ctx, path, args)?;

        Ok(Self {
            state: State::Idle(lister),
        })
    }
}

impl Stream for Lister {
    type Item = Result<Entry>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.state = match std::mem::replace(&mut self.state, State::Done) {
            State::Idle(mut lister) => State::Next(Box::pin(async move {
                let entry = lister.next_dyn().await;
                (lister, entry)
            })),
            state => state,
        };

        let State::Next(fut) = &mut self.state else {
            return Poll::Ready(None);
        };
        let (lister, entry) = ready!(fut.as_mut().poll(cx));
        self.state = State::Done;

        match entry {
            Ok(Some(entry)) => {
                self.state = State::Idle(lister);
                Poll::Ready(Some(Ok(entry.into_entry())))
            }
            Ok(None) => Poll::Ready(None),
            Err(err) => Poll::Ready(Some(Err(err))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::io;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures::{StreamExt, channel::oneshot};

    use super::*;

    #[tokio::test]
    async fn terminal_error_releases_the_inner_lister() {
        struct FailingLister {
            error: Option<oneshot::Receiver<Error>>,
            dropped: Arc<AtomicBool>,
        }

        impl oio::List for FailingLister {
            async fn next(&mut self) -> Result<Option<oio::Entry>> {
                let error = self
                    .error
                    .take()
                    .expect("the pending list call must not restart")
                    .await
                    .expect("the test must send the list error");
                Err(error)
            }
        }

        impl Drop for FailingLister {
            fn drop(&mut self) {
                self.dropped.store(true, Ordering::Relaxed);
            }
        }

        let (send_error, receive_error) = oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let mut lister = Lister {
            state: State::Idle(Box::new(FailingLister {
                error: Some(receive_error),
                dropped: dropped.clone(),
            })),
        };

        {
            let mut next = pin!(lister.next());
            assert!(futures::poll!(&mut next).is_pending());
        }
        assert!(!dropped.load(Ordering::Relaxed));

        let failure = Error::new(ErrorKind::PermissionDenied, "directory read failed")
            .with_operation("list")
            .with_context("path", "dir/")
            .set_source(io::Error::from(io::ErrorKind::PermissionDenied));
        let expected = failure.to_string();
        send_error.send(failure).unwrap();

        let error = lister.next().await.unwrap().unwrap_err();
        assert_eq!(error.to_string(), expected);
        let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
        assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
        assert!(
            dropped.load(Ordering::Relaxed),
            "terminal error must release the inner lister while the stream is alive"
        );
        assert!(lister.next().await.is_none());
        assert!(lister.next().await.is_none());
    }
}
