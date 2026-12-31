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

use std::collections::{HashMap, HashSet, VecDeque};
use std::panic::resume_unwind;
use std::sync::Arc;

use asyncband::mpsc::{self, UnboundedReceiver, UnboundedSender};
use asyncband::mutex::Mutex;

use crate::raw::oio::Delete;
use crate::raw::{OpDelete, Service, Servicer, oio};
use crate::types::TaskHandle;
use crate::{Error, OperationContext, Result};

pub(super) struct ConcurrentDeleter {
    ctx: OperationContext,
    service: Servicer,
    initial_deleter: Option<oio::Deleter>,
    concurrent: usize,
    batch_size: usize,
    pending: HashSet<DeleteEntry>,
    running: HashMap<usize, (SharedDeleteTask, TaskHandle)>,
    next_id: usize,
    completed: UnboundedReceiver<Completion>,
    sender: UnboundedSender<Completion>,
    failed: VecDeque<SharedDeleteTask>,
    closing: Option<CloseProgress>,
}

struct CloseProgress {
    // Retry only failures known when this close began, including after a canceled wait.
    retry: VecDeque<SharedDeleteTask>,
    error: Option<Error>,
}

impl ConcurrentDeleter {
    pub(super) fn new(
        ctx: OperationContext,
        service: Servicer,
        initial_deleter: oio::Deleter,
        concurrent: usize,
        batch_size: usize,
    ) -> Self {
        let (sender, completed) = mpsc::unbounded();
        Self {
            ctx,
            service,
            initial_deleter: Some(initial_deleter),
            concurrent,
            batch_size,
            pending: HashSet::new(),
            running: HashMap::new(),
            next_id: 0,
            completed,
            sender,
            failed: VecDeque::new(),
            closing: None,
        }
    }

    fn submit_entry(
        &mut self,
        mut entries: VecDeque<DeleteEntry>,
        entry: DeleteEntry,
    ) -> Result<()> {
        entries.push_back(entry);
        self.dispatch_entries(entries).map_err(|(state, error)| {
            // The executor rejected the task before it could run. Restore the
            // previously accepted entries and discard the entry from this call.
            let mut state = state.try_lock().expect("rejected task did not start");
            state.entries.pop_back();
            self.pending.extend(state.entries.drain(..));
            self.initial_deleter = state.deleter.take();
            error
        })
    }

    fn dispatch_entries(
        &mut self,
        entries: VecDeque<DeleteEntry>,
    ) -> Result<(), (SharedDeleteTask, Error)> {
        let state = DeleteTask {
            deleter: self.initial_deleter.take(),
            entries,
        };
        self.dispatch(Arc::new(Mutex::new(state)))
    }

    fn dispatch(&mut self, state: SharedDeleteTask) -> Result<(), (SharedDeleteTask, Error)> {
        let work = state.clone();
        let ctx = self.ctx.clone();
        let service = self.service.clone();
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        let guard = CompletionGuard {
            sender: self.sender.clone(),
            id,
            outcome: None,
        };
        match TaskHandle::submit(
            self.ctx.executor().inner(),
            async move { work.lock().await.run(&ctx, &service).await },
            move |outcome| guard.finish(outcome),
        ) {
            Ok(handle) => {
                self.running.insert(id, (state, handle));
                Ok(())
            }
            Err(error) => Err((state, error)),
        }
    }

    fn complete(&mut self, (id, outcome): Completion) -> Result<()> {
        // A rejected submission also drops its guard, but its state was
        // already restored synchronously by the caller.
        let Some((state, _handle)) = self.running.remove(&id) else {
            return Ok(());
        };
        let result = match outcome {
            Some(Ok(result)) => result,
            Some(Err(panic)) => resume_unwind(panic),
            None => Err(TaskHandle::dropped_error()),
        };
        result.inspect_err(|_| self.failed.push_back(state))
    }
}

impl oio::Delete for ConcurrentDeleter {
    async fn delete(&mut self, path: &str, mut args: OpDelete) -> Result<()> {
        if self.closing.is_some() {
            self.close().await?;
        }
        while self.running.len() == self.concurrent {
            let completed = self.completed.recv().await.expect("deleter holds sender");
            self.complete(completed)?;
        }
        while let Ok(completed) = self.completed.try_recv() {
            self.complete(completed)?;
        }

        // Recursive deletion may expand into many entries inside a service layer.
        if self.batch_size == 1 || args.recursive() {
            return self.submit_entry(VecDeque::new(), (path.to_owned(), args));
        }
        args.defer_batch_flush();
        let entry = (path.to_owned(), args);
        if self.pending.len() == self.batch_size - 1 && !self.pending.contains(&entry) {
            let entries = self.pending.drain().collect();
            self.submit_entry(entries, entry)?;
        } else {
            self.pending.insert(entry);
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        if self.closing.is_none() {
            self.closing = Some(CloseProgress {
                retry: std::mem::take(&mut self.failed),
                error: None,
            });
        }
        loop {
            while self.running.len() < self.concurrent {
                let progress = self.closing.as_mut().expect("close has started");
                let result = if !self.pending.is_empty() {
                    // Flush the accepted tail before assigning spare capacity to replay.
                    let entries = self.pending.drain().collect();
                    self.dispatch_entries(entries)
                } else if let Some(state) = progress.retry.pop_front() {
                    self.dispatch(state)
                } else {
                    break;
                };
                if let Err((state, error)) = result {
                    self.failed.push_back(state);
                    let progress = self.closing.as_mut().expect("close has started");
                    progress.error.get_or_insert(error);
                }
            }
            // Drain notifications from rejected submissions even when no
            // task started, so repeated failed closes cannot grow the queue.
            let completed = match self.completed.try_recv() {
                Ok(completed) => completed,
                Err(_) if self.running.is_empty() => break,
                Err(_) => self.completed.recv().await.expect("deleter holds sender"),
            };
            if let Err(error) = self.complete(completed) {
                let progress = self.closing.as_mut().expect("close has started");
                progress.error.get_or_insert(error);
            }
        }
        match self.closing.take().expect("close has started").error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

type DeleteEntry = (String, OpDelete);
type SharedDeleteTask = Arc<Mutex<DeleteTask>>;

struct DeleteTask {
    // Retain the composed deleter so retrying close uses its failed batch entries.
    deleter: Option<oio::Deleter>,
    entries: VecDeque<DeleteEntry>,
}

impl DeleteTask {
    async fn run(&mut self, ctx: &OperationContext, service: &Servicer) -> Result<()> {
        if self.deleter.is_none() {
            self.deleter = Some(service.delete(ctx)?);
        }
        let deleter = self.deleter.as_mut().expect("task deleter is initialized");
        while let Some((path, args)) = self.entries.front() {
            deleter.delete(path, args.clone()).await?;
            self.entries.pop_front();
        }
        deleter.close().await
    }
}

type Completion = (usize, Option<std::thread::Result<Result<()>>>);

// Capture the guard before submission so even an unpolled task reports its loss.
struct CompletionGuard {
    sender: UnboundedSender<Completion>,
    id: usize,
    outcome: Option<std::thread::Result<Result<()>>>,
}

impl CompletionGuard {
    fn finish(mut self, outcome: std::thread::Result<Result<()>>) {
        self.outcome = Some(outcome);
    }
}

impl Drop for CompletionGuard {
    fn drop(&mut self) {
        let _ = self.sender.send((self.id, self.outcome.take()));
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::{Context, Waker};
    use tokio::sync::mpsc;

    use super::*;
    use crate::raw::BoxedStaticFuture;
    use crate::{ErrorKind, Execute, Executor, Operator, services};

    struct Queued(mpsc::UnboundedSender<BoxedStaticFuture<()>>);

    impl Execute for Queued {
        fn execute(&self, task: BoxedStaticFuture<()>) {
            self.0.send(task).unwrap();
        }
    }

    #[tokio::test]
    #[should_panic(expected = "delete panicked")]
    async fn close_resumes_delete_panic() {
        struct Panicking;
        impl oio::Delete for Panicking {
            async fn delete(&mut self, _: &str, _: OpDelete) -> Result<()> {
                panic!("delete panicked")
            }

            async fn close(&mut self) -> Result<()> {
                Ok(())
            }
        }

        let op = Operator::new(services::Memory::default()).unwrap();
        let mut deleter = ConcurrentDeleter::new(
            op.context().with_executor(crate::test_executor()),
            op.service().clone(),
            Box::new(Panicking),
            2,
            1,
        );
        deleter.delete("file", OpDelete::new()).await.unwrap();
        deleter.close().await.unwrap();
    }

    #[tokio::test]
    async fn interrupted_waits_preserve_only_accepted_deletions() -> Result<()> {
        let (tx, mut tasks) = mpsc::unbounded_channel();
        let op = Operator::new(services::Memory::default())?
            .with_context(OperationContext::default().with_executor(Executor::with(Queued(tx))));
        for path in ["a", "b", "c"] {
            op.write(path, "keep").await?;
        }
        let mut deleter = op.deleter_with().concurrent(2).await?;
        deleter.delete("a").await?;
        deleter.delete("b").await?;
        let mut cx = Context::from_waker(Waker::noop());
        assert!(pin!(deleter.delete("c")).poll(&mut cx).is_pending());
        assert!(pin!(deleter.close()).poll(&mut cx).is_pending());

        // Discard the first task without polling and finish the second.
        drop(tasks.try_recv().unwrap());
        tasks.try_recv().unwrap().await;
        let err = deleter.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(op.exists("a").await?);
        assert!(!op.exists("b").await?);

        // Retry the discarded work once, even across another canceled close.
        assert!(pin!(deleter.close()).poll(&mut cx).is_pending());
        tasks.try_recv().unwrap().await;
        deleter.close().await?;
        assert!(!op.exists("a").await?);
        assert!(op.exists("c").await?);

        deleter.delete("c").await?;
        drop(deleter);
        tasks.try_recv().unwrap().await;
        assert!(op.exists("c").await?);
        Ok(())
    }
}
