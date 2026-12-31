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

use std::future::{Future, IntoFuture, poll_fn};
use std::panic::AssertUnwindSafe;
use std::panic::resume_unwind;
use std::pin::Pin;
use std::pin::pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use asyncband::oneshot;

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

struct CatchUnwind<F>(F);

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = std::thread::Result<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match std::panic::catch_unwind(AssertUnwindSafe(|| Pin::new(&mut self.0).poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(panic) => Poll::Ready(Err(panic)),
        }
    }
}

/// Dropping the handle cancels the work, including before its first poll.
pub(crate) struct TaskHandle(Arc<ManualResetEvent>);

impl Drop for TaskHandle {
    fn drop(&mut self) {
        self.0.set();
    }
}

impl TaskHandle {
    pub(crate) fn submit<F>(
        executor: &dyn Execute,
        f: F,
        complete: impl FnOnce(std::thread::Result<F::Output>) + MaybeSend + 'static,
    ) -> Result<Self>
    where
        F: Future + MaybeSend + 'static,
    {
        let cancel = Arc::new(ManualResetEvent::new());
        let canceled = cancel.clone();
        executor.try_execute(Box::pin(async move {
            let mut canceled = pin!(canceled.wait());
            let mut work = CatchUnwind(pin!(f));
            let outcome = poll_fn(|cx| {
                if canceled.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                Pin::new(&mut work).poll(cx).map(Some)
            })
            .await;
            if let Some(outcome) = outcome {
                complete(outcome);
            }
        }))?;
        Ok(Self(cancel))
    }

    pub(crate) fn dropped_error() -> Error {
        Error::new(
            ErrorKind::Unexpected,
            "executor dropped a background task before it completed",
        )
    }
}

/// The result of a background task. Dropping the handle cancels the task.
pub(crate) struct Task<T> {
    _handle: TaskHandle,
    // Recv is Send-only. Polling has exclusive access and never locks.
    result: std::sync::Mutex<oneshot::Recv<std::thread::Result<T>>>,
}

impl<T: MaybeSend + 'static> Task<T> {
    pub(crate) fn submit<F>(executor: &dyn Execute, f: F) -> Result<Self>
    where
        F: Future<Output = T> + MaybeSend + 'static,
    {
        let (sender, result) = oneshot::channel();
        let handle = TaskHandle::submit(executor, f, move |outcome| {
            let _ = sender.send(outcome);
        })?;
        Ok(Self {
            _handle: handle,
            result: std::sync::Mutex::new(result.into_future()),
        })
    }
}

impl<T> Future for Task<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(
            match ready!(Pin::new(self.result.get_mut().unwrap()).poll(cx)) {
                Ok(Ok(output)) => Ok(output),
                Ok(Err(panic)) => resume_unwind(panic),
                Err(_) => Err(TaskHandle::dropped_error()),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropping_task_cancels_pending_work() {
        let (started, wait) = tokio::sync::oneshot::channel();
        let (mut sender, receiver) = tokio::sync::oneshot::channel::<()>();
        let task = Task::submit(crate::test_executor().inner(), async move {
            started.send(()).unwrap();
            receiver.await.unwrap();
        })
        .unwrap();
        wait.await.unwrap();
        drop(task);
        sender.closed().await;
    }

    #[tokio::test]
    #[should_panic(expected = "background panic")]
    async fn awaiting_task_resumes_background_panic() {
        Task::submit(crate::test_executor().inner(), async {
            panic!("background panic")
        })
        .unwrap()
        .await
        .unwrap();
    }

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
}
