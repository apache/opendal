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
use std::future::poll_fn;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::pin::Pin;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use crate::Error;
use crate::ErrorKind;
use crate::Result;
use crate::raw::BoxedStaticFuture;
use crate::raw::MaybeSend;

/// Executes background tasks and optionally provides timers.
pub trait Execute: Send + Sync + 'static {
    /// Execute an async task in the background.
    ///
    /// The executor must keep polling accepted tasks until they complete.
    fn execute(&self, f: BoxedStaticFuture<()>);

    /// Submit an async task, returning an error if the executor rejects it.
    /// An executor that returns an error must leave the task unpolled.
    ///
    /// The default implementation forwards to [`Self::execute`]. Executors
    /// with fallible submission should override this method.
    fn try_execute(&self, f: BoxedStaticFuture<()>) -> Result<()> {
        self.execute(f);
        Ok(())
    }

    /// Return the configured timeout for an individual I/O task, if any.
    fn timeout(&self) -> Option<BoxedStaticFuture<()>> {
        None
    }

    /// Return a future that completes after `duration`, if timers are supported.
    ///
    /// The timer must make progress independently of the executor's task queue.
    fn sleep(&self, _duration: Duration) -> Option<BoxedStaticFuture<()>> {
        None
    }
}

impl Execute for () {
    fn execute(&self, _: BoxedStaticFuture<()>) {
        panic!("concurrent tasks executed with no executor has been enabled")
    }

    fn try_execute(&self, _: BoxedStaticFuture<()>) -> Result<()> {
        Err(Error::new(
            ErrorKind::Unexpected,
            "no executor is configured",
        ))
    }
}

/// The result of a background task. Dropping the handle cancels the task.
pub(crate) struct Task<T> {
    state: Arc<Mutex<TaskState<T>>>,
}

// Waker callbacks and output destructors can re-enter this mutex. Clone wakers
// before locking and move replaced values out to drop after unlocking.
struct TaskState<T> {
    result: Option<std::thread::Result<T>>,
    receiver_waker: Option<Waker>,
    sender_waker: Option<Waker>,
    canceled: bool,
    dropped: bool,
}

struct DropGuard<T>(Arc<Mutex<TaskState<T>>>);

impl<T> Drop for DropGuard<T> {
    fn drop(&mut self) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.dropped = true;
        if state.result.is_none() {
            let waker = state.receiver_waker.take();
            drop(state);
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

struct CatchUnwind<F>(F);

impl<F: Future> Future for CatchUnwind<F> {
    type Output = std::thread::Result<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: The inner future stays pinned with the wrapper. We never move
        // it out of the wrapper, including during unwinding or drop.
        let fut = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        match catch_unwind(AssertUnwindSafe(|| fut.poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => Poll::Ready(Err(panic)),
        }
    }
}

impl<T: MaybeSend + 'static> Task<T> {
    pub(crate) fn submit<F>(executor: &dyn Execute, f: F) -> Result<Self>
    where
        F: Future<Output = T> + MaybeSend + 'static,
    {
        let state = Arc::new(Mutex::new(TaskState {
            result: None,
            receiver_waker: None,
            sender_waker: None,
            canceled: false,
            dropped: false,
        }));
        // The executor can discard the task before its first poll.
        let guard = DropGuard(state.clone());
        executor.try_execute(Box::pin(async move {
            let shared = &guard.0;
            let mut work = pin!(CatchUnwind(f));
            let outcome = poll_fn(|cx| {
                let waker = cx.waker().clone();
                let old_waker = {
                    let mut state = shared.lock().unwrap_or_else(|e| e.into_inner());
                    if state.canceled {
                        return Poll::Ready(None);
                    }
                    state.sender_waker.replace(waker)
                };
                drop(old_waker);
                if let Poll::Ready(outcome) = work.as_mut().poll(cx) {
                    return Poll::Ready(Some(outcome));
                }
                let state = shared.lock().unwrap_or_else(|e| e.into_inner());
                if state.canceled {
                    Poll::Ready(None)
                } else {
                    Poll::Pending
                }
            })
            .await;

            let Some(outcome) = outcome else {
                return;
            };
            let mut state = shared.lock().unwrap_or_else(|e| e.into_inner());
            if state.canceled {
                drop(state);
                return;
            }
            state.result = Some(outcome);
            let old_sender_waker = state.sender_waker.take();
            let receiver_waker = state.receiver_waker.take();
            drop(state);
            drop(old_sender_waker);
            if let Some(waker) = receiver_waker {
                waker.wake();
            }
        }))?;
        Ok(Self { state })
    }
}

impl<T> Future for Task<T> {
    type Output = Result<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let waker = cx.waker().clone();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(result) = state.result.take() {
            drop(state);
            return match result {
                Ok(output) => Poll::Ready(Ok(output)),
                Err(panic) => resume_unwind(panic),
            };
        }
        if state.dropped {
            return Poll::Ready(Err(Error::new(
                ErrorKind::Unexpected,
                "executor dropped a background task before it completed",
            )));
        }
        let old_waker = state.receiver_waker.replace(waker);
        drop(state);
        drop(old_waker);
        Poll::Pending
    }
}

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.canceled = true;
        let receiver_waker = state.receiver_waker.take();
        let unread = state.result.take();
        let sender_waker = state.sender_waker.take();
        drop(state);
        drop(receiver_waker);
        drop(unread);
        if let Some(waker) = sender_waker {
            waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::oneshot;

    use super::*;

    struct AbandoningExecutor;

    impl Execute for AbandoningExecutor {
        fn execute(&self, _f: BoxedStaticFuture<()>) {}
    }

    #[tokio::test]
    async fn accepted_task_discarded_by_executor_returns_an_error() {
        let executor = AbandoningExecutor;
        assert!(executor.timeout().is_none());
        let task = Task::submit(&executor, async { 42 }).unwrap();
        let err = task.await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("dropped a background task"));
    }

    #[tokio::test]
    async fn dropping_task_cancels_pending_work() {
        let (started, ready) = oneshot::channel();
        let (mut tx, rx) = oneshot::channel::<()>();
        let task = crate::test_executor()
            .execute(async move {
                started.send(()).unwrap();
                rx.await.unwrap();
            })
            .unwrap();

        ready.await.unwrap();
        drop(task);
        tokio::time::timeout(Duration::from_secs(5), tx.closed())
            .await
            .expect("the pending receiver should be dropped on cancellation");
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn dropping_receiver_waker_can_drop_background_task() {
        struct ExecutorWaker(Mutex<Option<BoxedStaticFuture<()>>>);

        impl Execute for ExecutorWaker {
            fn execute(&self, f: BoxedStaticFuture<()>) {
                *self.0.lock().unwrap() = Some(f);
            }
        }

        #[allow(clippy::manual_noop_waker)]
        impl std::task::Wake for ExecutorWaker {
            fn wake(self: Arc<Self>) {}
        }

        let executor = Arc::new(ExecutorWaker(Mutex::new(None)));
        let mut task = Task::submit(executor.as_ref(), std::future::pending::<()>()).unwrap();
        let state = task.state.clone();
        let waker = Waker::from(executor);
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut task).poll(&mut cx).is_pending());
        // Leave the stored waker as the sole owner of the queued future and its DropGuard.
        drop(waker);

        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(task);
            tx.send(()).unwrap();
        });
        rx.recv_timeout(Duration::from_secs(5))
            .expect("dropping the task deadlocked");
        assert!(state.lock().unwrap().dropped);
    }

    #[tokio::test]
    #[should_panic(expected = "background task panicked")]
    async fn awaiting_task_resumes_background_panic() {
        let task = crate::test_executor()
            .execute(async { panic!("background task panicked") })
            .unwrap();
        task.await.unwrap();
    }
}
