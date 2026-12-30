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
    resumable: bool,
}

enum State {
    Idle(oio::Lister),
    Next(BoxedStaticFuture<(oio::Lister, Result<Option<oio::Entry>>)>),
    Exhausted,
    Failed,
}

/// # Safety
///
/// Shared access reads only the discriminant, the capability and the Sync idle
/// body. Only exclusive access touches the potentially !Sync pending future.
unsafe impl Sync for Lister {}

impl Lister {
    /// Return an opaque checkpoint for the next entry without performing I/O.
    ///
    /// Before the first poll this returns a start checkpoint or the supplied
    /// checkpoint. Only an observed end of stream returns `Ok(None)`. Pass a
    /// saved value to [`options::ListOptions::resume_token`] with the same path
    /// and options. Protect it like a credential. The service controls expiry.
    ///
    /// A page boundary uses the next cursor directly. Within a page, resuming
    /// fetches that page again and skips entries already returned. Listings have
    /// no snapshot guarantee. Concurrent changes can cause omissions or repeats.
    ///
    /// Returns [`ErrorKind::Unsupported`] when the stack or mode cannot resume,
    /// including after EOF. A pending poll (even if its caller was cancelled)
    /// or a terminal stream error returns [`ErrorKind::Unexpected`].
    pub fn resume_token(&self) -> Result<Option<String>> {
        match &self.state {
            State::Next(_) | State::Failed => Err(Error::new(
                ErrorKind::Unexpected,
                "listing is pending or failed",
            )),
            _ if !self.resumable => Err(Error::new(
                ErrorKind::Unsupported,
                "listing does not support resume_token",
            )),
            State::Idle(lister) => lister.resume_token_dyn(),
            State::Exhausted => Ok(None),
        }
    }

    pub(crate) fn new(lister: oio::Lister, resumable: bool) -> Self {
        Self {
            state: State::Idle(lister),
            resumable,
        }
    }

    /// Return the next entry, or `None` once listing completes or fails.
    pub async fn next(&mut self) -> Option<Result<Entry>> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next_entry(cx)).await
    }

    fn poll_next_entry(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Entry>>> {
        self.state = match std::mem::replace(&mut self.state, State::Failed) {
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
        self.state = State::Failed;

        match entry {
            Ok(Some(entry)) => {
                self.state = State::Idle(lister);
                Poll::Ready(Some(Ok(entry.into_entry())))
            }
            Ok(None) => {
                // A simulated listing may not support checkpoints even if the
                // service supports them for native requests. Release the body.
                self.resumable = self.resumable && lister.resume_token_dyn().is_ok();
                self.state = State::Exhausted;
                Poll::Ready(None)
            }
            Err(err) => Poll::Ready(Some(Err(err))),
        }
    }
}

impl neostream::Stream for Lister {
    type Item = Result<Entry>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_next_entry(cx)
    }
}

#[cfg(feature = "futures-compat")]
impl futures_core::Stream for Lister {
    type Item = Result<Entry>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.poll_next_entry(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::io;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::sync::oneshot;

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
            resumable: false,
            state: State::Idle(Box::new(FailingLister {
                error: Some(receive_error),
                dropped: dropped.clone(),
            })),
        };

        {
            let mut next = pin!(lister.next());
            assert!(
                next.as_mut()
                    .poll(&mut Context::from_waker(std::task::Waker::noop()))
                    .is_pending()
            );
        }
        assert!(!dropped.load(Ordering::Relaxed));
        assert_eq!(
            lister.resume_token().unwrap_err().kind(),
            ErrorKind::Unexpected
        );

        let failure = Error::new(ErrorKind::PermissionDenied, "directory read failed")
            .with_operation("list")
            .with_context("path", "dir/")
            .set_source(io::Error::from(io::ErrorKind::PermissionDenied));
        let expected = failure.to_string();
        send_error.send(failure).unwrap();

        let error = lister.next().await.unwrap().unwrap_err();
        assert_eq!(error.to_string(), expected);
        assert_eq!(
            lister.resume_token().unwrap_err().kind(),
            ErrorKind::Unexpected
        );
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
