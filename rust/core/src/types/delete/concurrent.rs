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

use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker, ready};

use asyncband::mutex::Mutex;
use neostream::{FutureSet, Stream, StreamExt};

use crate::raw::oio::Delete;
use crate::raw::{OpDelete, Service, Servicer, oio};
use crate::types::Task;
use crate::{Error, OperationContext, Result};

pub(super) struct ConcurrentDeleter {
    ctx: OperationContext,
    service: Servicer,
    initial_deleter: Option<oio::Deleter>,
    concurrent: usize,
    batch_size: usize,
    pending: HashSet<DeleteEntry>,
    running: FutureSet<RunningDelete>,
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
        Self {
            ctx,
            service,
            initial_deleter: Some(initial_deleter),
            concurrent,
            batch_size,
            pending: HashSet::new(),
            running: FutureSet::new(),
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
        match self
            .ctx
            .executor()
            .execute(async move { work.lock().await.run(&ctx, &service).await })
        {
            Ok(task) => {
                self.running.push(RunningDelete { state, task });
                Ok(())
            }
            Err(error) => Err((state, error)),
        }
    }

    fn complete(&mut self, (state, result): (SharedDeleteTask, Result<()>)) -> Result<()> {
        result.inspect_err(|_| self.failed.push_back(state))
    }
}

impl oio::Delete for ConcurrentDeleter {
    async fn delete(&mut self, path: &str, mut args: OpDelete) -> Result<()> {
        if self.closing.is_some() {
            self.close().await?;
        }
        if self.running.len() == self.concurrent {
            let completed = StreamExt::next(&mut self.running)
                .await
                .expect("all task slots are occupied");
            self.complete(completed)?;
        }
        let mut cx = Context::from_waker(Waker::noop());
        while let Poll::Ready(Some(completed)) = Pin::new(&mut self.running).poll_next(&mut cx) {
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
            let Some(completed) = StreamExt::next(&mut self.running).await else {
                break;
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

struct RunningDelete {
    // The task may be discarded by the executor. Its state stays available for retry.
    state: SharedDeleteTask,
    task: Task<Result<()>>,
}

impl Future for RunningDelete {
    type Output = (SharedDeleteTask, Result<()>);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = ready!(Pin::new(&mut self.task).poll(cx)).and_then(|result| result);
        Poll::Ready((self.state.clone(), result))
    }
}
