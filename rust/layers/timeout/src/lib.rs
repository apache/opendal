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

#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
#![deny(missing_docs)]
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use opendal_core::raw::*;
use opendal_core::*;

/// Register the `timeout` layer with an operator registry.
///
/// Supports `timeout` and `io_timeout` as positive durations such as `500ms`
/// or `PT1S`. Omitted options keep the defaults from [`TimeoutLayer::new`].
pub fn register_timeout_layer(registry: &OperatorRegistry) {
    registry.register_layer("timeout", |options| {
        let mut layer = TimeoutLayer::new();
        if let Some(value) = options.get("timeout") {
            layer = layer.with_timeout(parse_timeout("timeout", value)?);
        }
        if let Some(value) = options.get("io_timeout") {
            layer = layer.with_io_timeout(parse_timeout("io_timeout", value)?);
        }
        Ok(layer)
    });
}

fn parse_timeout(option: &'static str, value: &str) -> Result<Duration> {
    match signed_to_duration(value) {
        Ok(duration) if !duration.is_zero() => Ok(duration),
        _ => Err(
            Error::new(ErrorKind::ConfigInvalid, "expected a positive duration")
                .with_context("option", option),
        ),
    }
}

/// An operation whose deadline can be overridden with [`TimeoutLayer::with_operation_timeout`].
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum TimeoutOperation {
    /// Create a directory.
    CreateDir,
    /// Read data.
    Read,
    /// Write data.
    Write,
    /// Copy an object.
    Copy,
    /// Compose objects.
    Compose,
    /// Rename an object.
    Rename,
    /// Restore an object.
    Restore,
    /// Read an object's metadata.
    Stat,
    /// Delete objects.
    Delete,
    /// List entries.
    List,
    /// Presign an operation.
    Presign,
}

/// `TimeoutLayer` adds deadlines to operations so slow or stalled work cannot
/// hang indefinitely.
///
/// For example, a dead connection could stall a database query. `TimeoutLayer`
/// interrupts the operation and returns an error that users can retry or report.
///
/// # Notes
///
/// `TimeoutLayer` has two default timeouts.
///
/// - `timeout` bounds asynchronous service calls such as `stat`, `create_dir`,
///   `rename`, `restore`, and `presign`.
/// - `io_timeout` bounds each I/O body method and each concurrent I/O task that
///   uses the executor's timeout. This includes opening a read range, reading
///   from its stream, fetching a list entry, and uploading a multipart part.
///
/// [`with_operation_timeout`](Self::with_operation_timeout) replaces the
/// applicable default for the specified operation.
///
/// # Default
///
/// - timeout: 60 seconds
/// - io_timeout: 10 seconds
///
/// # Cancellation Safety
///
/// `TimeoutLayer` enforces deadlines by dropping the in-flight future when a
/// timeout is reached. Lower layers and operation handles must therefore tolerate
/// dropped futures, and callers still follow each handle's recovery contract
/// after a timeout:
///
/// - `Writer`: dropping an in-flight `Writer::write` or `Writer::close` future
///   keeps the handle usable for cleanup, but a streaming or append body may have
///   already persisted part of that call. Call `Writer::abort` and start a new
///   writer instead of continuing to write or close, which can duplicate or
///   corrupt data.
/// - `Deleter`, `Copier`, and `Lister`: these handles can continue their normal
///   recovery (for example, retrying `Deleter::close` to flush buffered deletes,
///   calling `Copier::abort`, or continuing to poll a `Lister`).
/// - Readers: reopen a read stream after a timed-out or exhausted recovery when
///   using a retry budget.
///
/// When composing `TimeoutLayer` with `RetryLayer`, layer order selects what
/// the timeout bounds:
///
/// - Adding `TimeoutLayer` before `RetryLayer` applies the timeout to each
///   individual attempt. When a deadline cancels a writer's `write`, `copy_from`,
///   or `close`, the error is non-temporary because the call may have made
///   progress. `RetryLayer` can still retry timed-out `abort` calls and temporary
///   errors returned by the writer, including recoverable part timeouts.
/// - Adding `TimeoutLayer` after `RetryLayer` bounds total time across all
///   retries of one call without losing `RetryLayer` handle state.
///
/// ```no_run
/// # use std::time::Duration;
/// #
/// # use opendal_core::services;
/// # use opendal_core::Operator;
/// # use opendal_core::Result;
/// # use opendal_layer_retry::RetryLayer;
/// # use opendal_layer_timeout::TimeoutLayer;
/// #
/// # fn main() -> Result<()> {
/// let op = Operator::new(services::Memory::default())?
///     // Apply a deadline to each attempt.
///     .layer(TimeoutLayer::default().with_io_timeout(Duration::from_secs(10)))
///     .layer(RetryLayer::default())
///     // Optional outer deadline across all retries of one call.
///     .layer(TimeoutLayer::default().with_io_timeout(Duration::from_secs(30)));
/// # Ok(())
/// # }
/// ```
///
/// # Examples
///
/// The following example sets defaults of 10 seconds for control operations
/// and 3 seconds for I/O. Each lister call may take up to 15 seconds.
///
/// ```no_run
/// # use std::time::Duration;
/// #
/// # use opendal_core::services;
/// # use opendal_core::Operator;
/// # use opendal_core::Result;
/// use opendal_layer_timeout::{TimeoutLayer, TimeoutOperation};
/// #
/// # fn main() -> Result<()> {
/// let _ = Operator::new(services::Memory::default())?
///     .layer(
///         TimeoutLayer::default()
///             .with_timeout(Duration::from_secs(10))
///             .with_io_timeout(Duration::from_secs(3))
///             .with_operation_timeout(TimeoutOperation::List, Duration::from_secs(15)),
///     );
/// # Ok(())
/// # }
/// ```
///
/// # Implementation Notes
///
/// `TimeoutLayer` uses the configured executor's timer to bound service calls,
/// I/O body methods, and individual concurrent I/O tasks. On targets other than
/// `wasm32-unknown-unknown`, the layer falls back to Tokio when [`Execute::sleep`]
/// returns `None`. This fallback requires a Tokio runtime with time enabled.
///
/// On `wasm32-unknown-unknown`, a missing executor timer causes timed operations
/// and I/O body methods to return a permanent [`ErrorKind::ConfigInvalid`] before
/// polling the protected future. Synchronous factories may already have run.
/// The layer preserves any inner task deadline but cannot add its own.
///
/// This introduces a small amount of overhead for IO operations, but it is needed
/// to implement timeouts correctly. OpenDAL used to implement this as a
/// zero-cost deadline check that only stored an [`Instant`](std::time::Instant)
/// and compared it with the current time. However, that approach does not work
/// for all cases.
///
/// For example, a user's TCP connection could enter the
/// [Busy ESTAB](https://blog.cloudflare.com/when-tcp-sockets-refuse-to-die)
/// state. In this state, the connection emits no IO events, so the runtime never
/// polls the future again. The future hangs until Linux closes the connection
/// after it reaches the
/// [net.ipv4.tcp_retries2](https://man7.org/linux/man-pages/man7/tcp.7.html)
/// limit.
#[derive(Clone, Debug)]
pub struct TimeoutLayer {
    id: u64,
    timeout: Duration,
    io_timeout: Duration,
    operation_timeouts: HashMap<Operation, Duration>,
}

static NEXT_LAYER_ID: AtomicU64 = AtomicU64::new(1);

fn next_layer_id() -> u64 {
    NEXT_LAYER_ID.fetch_add(1, Ordering::Relaxed)
}

impl Default for TimeoutLayer {
    fn default() -> Self {
        Self {
            id: next_layer_id(),
            timeout: Duration::from_secs(60),
            io_timeout: Duration::from_secs(10),
            operation_timeouts: HashMap::new(),
        }
    }
}

impl TimeoutLayer {
    /// Create a new [`TimeoutLayer`] with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the default timeout for control operations such as `stat` and `rename`.
    ///
    /// <!-- @default 60s -->
    /// <!-- @example 10s -->
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.id = next_layer_id();
        self.timeout = timeout;
        self
    }

    /// Set the default timeout for I/O body methods and concurrent I/O tasks.
    ///
    /// <!-- @default 10s -->
    /// <!-- @example 30s -->
    pub fn with_io_timeout(mut self, timeout: Duration) -> Self {
        self.id = next_layer_id();
        self.io_timeout = timeout;
        self
    }

    /// Set the timeout for the specified operation.
    ///
    /// Control operations use this value in place of [`with_timeout`](Self::with_timeout).
    /// Operations with I/O bodies such as read, write, list, delete, copy, and compose
    /// use it in place of [`with_io_timeout`](Self::with_io_timeout) for each async
    /// body method and each concurrent I/O task that uses the executor's timeout.
    /// For example, a write override applies to each write, close, or abort call
    /// and each multipart upload task separately. Synchronous calls such as
    /// retrieving operator info and constructing I/O bodies have no deadline.
    ///
    /// Each call replaces any previous override for the same operation.
    pub fn with_operation_timeout(
        mut self,
        operation: TimeoutOperation,
        timeout: Duration,
    ) -> Self {
        let operation = match operation {
            TimeoutOperation::CreateDir => Operation::CreateDir,
            TimeoutOperation::Read => Operation::Read,
            TimeoutOperation::Write => Operation::Write,
            TimeoutOperation::Copy => Operation::Copy,
            TimeoutOperation::Compose => Operation::Compose,
            TimeoutOperation::Rename => Operation::Rename,
            TimeoutOperation::Restore => Operation::Restore,
            TimeoutOperation::Stat => Operation::Stat,
            TimeoutOperation::Delete => Operation::Delete,
            TimeoutOperation::List => Operation::List,
            TimeoutOperation::Presign => Operation::Presign,
        };
        self.id = next_layer_id();
        self.operation_timeouts.insert(operation, timeout);
        self
    }
}

impl Layer for TimeoutLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(TimeoutService {
            inner,
            config: self.clone(),
        })
    }

    fn apply_context(&self, _srv: Servicer, inner: OperationContext) -> OperationContext {
        TimeoutExecutor::wrap_context(&inner, self.io_timeout, self.id, false)
    }
}

#[derive(Debug)]
struct TimeoutService {
    inner: Servicer,
    config: TimeoutLayer,
}

impl TimeoutService {
    async fn timeout<F: Future<Output = Result<T>>, T>(
        &self,
        ctx: &OperationContext,
        op: Operation,
        fut: F,
    ) -> Result<T> {
        let timeout = self
            .config
            .operation_timeouts
            .get(&op)
            .copied()
            .unwrap_or(self.config.timeout);
        execute_with_timeout(ctx.executor(), timeout, TimeoutKind::Service(op), fut).await
    }

    fn io_context(&self, ctx: &OperationContext, op: Operation) -> (Duration, OperationContext) {
        let timeout = self
            .config
            .operation_timeouts
            .get(&op)
            .copied()
            .unwrap_or(self.config.io_timeout);

        // Bodies such as MultipartWriter retain the executor for their individual tasks.
        (
            timeout,
            TimeoutExecutor::wrap_context(ctx, timeout, self.config.id, true),
        )
    }
}

impl Service for TimeoutService {
    type Reader = TimeoutWrapper<oio::Reader>;
    type Writer = TimeoutWrapper<oio::Writer>;
    type Lister = TimeoutWrapper<oio::Lister>;
    type Deleter = TimeoutWrapper<oio::Deleter>;
    type Copier = TimeoutWrapper<oio::Copier>;
    type Composer = TimeoutWrapper<oio::Composer>;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.timeout(
            ctx,
            Operation::CreateDir,
            self.inner.create_dir(ctx, path, args),
        )
        .await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let (timeout, io_ctx) = self.io_context(ctx, Operation::Read);
        self.inner
            .read(&io_ctx, path, args)
            .map(|r| TimeoutWrapper::new(r, timeout, ctx.executor().clone()))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let (timeout, io_ctx) = self.io_context(ctx, Operation::Write);
        self.inner
            .write(&io_ctx, path, args)
            .map(|r| TimeoutWrapper::new(r, timeout, ctx.executor().clone()))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let (timeout, io_ctx) = self.io_context(ctx, Operation::Copy);
        self.inner
            .copy(&io_ctx, from, to, args)
            .map(|c| TimeoutWrapper::new(c, timeout, ctx.executor().clone()))
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        let (timeout, io_ctx) = self.io_context(ctx, Operation::Compose);
        self.inner
            .compose(&io_ctx, to, args)
            .map(|c| TimeoutWrapper::new(c, timeout, ctx.executor().clone()))
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.timeout(
            ctx,
            Operation::Rename,
            self.inner.rename(ctx, from, to, args),
        )
        .await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.timeout(ctx, Operation::Restore, self.inner.restore(ctx, path, args))
            .await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.timeout(ctx, Operation::Stat, self.inner.stat(ctx, path, args))
            .await
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        let (timeout, io_ctx) = self.io_context(ctx, Operation::Delete);
        self.inner
            .delete(&io_ctx)
            .map(|r| TimeoutWrapper::new(r, timeout, ctx.executor().clone()))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let (timeout, io_ctx) = self.io_context(ctx, Operation::List);
        self.inner
            .list(&io_ctx, path, args)
            .map(|r| TimeoutWrapper::new(r, timeout, ctx.executor().clone()))
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.timeout(ctx, Operation::Presign, self.inner.presign(ctx, path, args))
            .await
    }
}

thread_local! {
    // Tracks which TimeoutLayer instances have already installed an operation
    // deadline during `Execute::timeout()` so each layer's `apply_context`
    // default yields to its own operation-level deadline without clobbering
    // tighter deadlines from other stacked TimeoutLayers.
    //
    // Invariant: `Execute::timeout()` must remain a synchronous stack walk
    // without `.await` points, and any wrapping executor in the stack must
    // forward `timeout()` synchronously to its inner executor.
    static OVERRIDDEN_LAYER_IDS: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

struct OverrideGuard;

impl OverrideGuard {
    fn enter(layer_id: u64) -> Self {
        OVERRIDDEN_LAYER_IDS.with(|ids| ids.borrow_mut().push(layer_id));
        Self
    }
}

impl Drop for OverrideGuard {
    fn drop(&mut self) {
        OVERRIDDEN_LAYER_IDS.with(|ids| {
            let _ = ids.borrow_mut().pop();
        });
    }
}

fn is_layer_overridden(layer_id: u64) -> bool {
    OVERRIDDEN_LAYER_IDS.with(|ids| ids.borrow().contains(&layer_id))
}

fn race_timeouts(
    mut a: BoxedStaticFuture<()>,
    mut b: BoxedStaticFuture<()>,
) -> BoxedStaticFuture<()> {
    Box::pin(async move {
        poll_fn(|cx| {
            if a.as_mut().poll(cx).is_ready() {
                Poll::Ready(())
            } else {
                b.as_mut().poll(cx)
            }
        })
        .await
    })
}

struct TimeoutExecutor {
    exec: Arc<dyn Execute>,
    timeout: Duration,
    layer_id: u64,
    is_operation_override: bool,
}

impl TimeoutExecutor {
    fn wrap_context(
        ctx: &OperationContext,
        timeout: Duration,
        layer_id: u64,
        is_operation_override: bool,
    ) -> OperationContext {
        ctx.with_executor(Executor::with(Self {
            exec: ctx.executor().clone().into_inner(),
            timeout,
            layer_id,
            is_operation_override,
        }))
    }
}

impl Execute for TimeoutExecutor {
    fn execute(&self, f: BoxedStaticFuture<()>) {
        self.exec.execute(f)
    }

    fn try_execute(&self, f: BoxedStaticFuture<()>) -> Result<()> {
        self.exec.try_execute(f)
    }

    fn timeout(&self) -> Option<BoxedStaticFuture<()>> {
        if !self.is_operation_override && is_layer_overridden(self.layer_id) {
            return self.exec.timeout();
        }

        let inner = {
            let _guard = self
                .is_operation_override
                .then(|| OverrideGuard::enter(self.layer_id));
            self.exec.timeout()
        };
        let Some(mine) = timer(self.exec.as_ref(), self.timeout) else {
            return inner;
        };

        Some(match inner {
            Some(inner) => race_timeouts(mine, inner),
            None => mine,
        })
    }

    fn sleep(&self, duration: Duration) -> Option<BoxedStaticFuture<()>> {
        self.exec.sleep(duration)
    }
}

struct TimeoutWrapper<R> {
    inner: R,
    timeout: Duration,
    executor: Executor,
}

impl<R> TimeoutWrapper<R> {
    fn new(inner: R, timeout: Duration, executor: Executor) -> Self {
        Self {
            inner,
            timeout,
            executor,
        }
    }

    async fn io_timeout<F: Future<Output = Result<T>>, T>(
        executor: &Executor,
        timeout: Duration,
        op: Operation,
        fut: F,
    ) -> Result<T> {
        execute_with_timeout(executor, timeout, TimeoutKind::Io(op), fut).await
    }
}

enum TimeoutKind {
    Service(Operation),
    Io(Operation),
    WriterMutation,
}

fn timer(executor: &dyn Execute, duration: Duration) -> Option<BoxedStaticFuture<()>> {
    let timer = executor.sleep(duration);
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    let timer = timer.or_else(|| Some(Box::pin(tokio::time::sleep(duration))));
    timer
}

async fn execute_with_timeout<F: Future<Output = Result<T>>, T>(
    executor: &Executor,
    duration: Duration,
    kind: TimeoutKind,
    fut: F,
) -> Result<T> {
    let (operation, message) = match kind {
        TimeoutKind::Service(op) => (op, "operation timeout reached"),
        TimeoutKind::Io(op) => (op, "io operation timeout reached"),
        TimeoutKind::WriterMutation => (Operation::Write, "io operation timeout reached"),
    };
    let mut deadline = timer(executor.inner(), duration).ok_or_else(|| {
        Error::new(
            ErrorKind::ConfigInvalid,
            "TimeoutLayer requires Execute::sleep to return a timer on wasm32-unknown-unknown",
        )
        .with_operation(operation)
    })?;
    let mut fut = pin!(fut);
    poll_fn(|cx| {
        if let Poll::Ready(result) = fut.as_mut().poll(cx) {
            return Poll::Ready(result);
        }
        deadline.as_mut().poll(cx).map(|()| {
            // Dropping the writer future leaves its progress unknown.
            Err(Error::new(ErrorKind::Unexpected, message)
                .with_operation(operation)
                .with_context("timeout", duration.as_secs_f64().to_string())
                .with_temporary(!matches!(kind, TimeoutKind::WriterMutation)))
        })
    })
    .await
}

impl<R: oio::ReadStream> oio::ReadStream for TimeoutWrapper<R> {
    async fn read(&mut self) -> Result<Buffer> {
        let fut = self.inner.read();
        Self::io_timeout(&self.executor, self.timeout, Operation::Read, fut).await
    }
}

impl<R: oio::Read> oio::Read for TimeoutWrapper<R> {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (rp, stream) = Self::io_timeout(
            &self.executor,
            self.timeout,
            Operation::Read,
            self.inner.open(range),
        )
        .await?;
        Ok((
            rp,
            Box::new(TimeoutWrapper::new(
                stream,
                self.timeout,
                self.executor.clone(),
            )) as Box<dyn oio::ReadStreamDyn>,
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        Self::io_timeout(
            &self.executor,
            self.timeout,
            Operation::Read,
            self.inner.read(range),
        )
        .await
    }
}

impl<R: oio::Write> oio::Write for TimeoutWrapper<R> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let fut = self.inner.write(bs);
        execute_with_timeout(
            &self.executor,
            self.timeout,
            TimeoutKind::WriterMutation,
            fut,
        )
        .await
    }

    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        self.inner.resume_token()
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        let fut = self.inner.write_source(reader, range);
        execute_with_timeout(
            &self.executor,
            self.timeout,
            TimeoutKind::WriterMutation,
            fut,
        )
        .await
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        let fut = self.inner.copy_from(path, args, range);
        execute_with_timeout(
            &self.executor,
            self.timeout,
            TimeoutKind::WriterMutation,
            fut,
        )
        .await
    }

    async fn close(&mut self) -> Result<Metadata> {
        let fut = self.inner.close();
        execute_with_timeout(
            &self.executor,
            self.timeout,
            TimeoutKind::WriterMutation,
            fut,
        )
        .await
    }

    async fn abort(&mut self) -> Result<()> {
        let fut = self.inner.abort();
        Self::io_timeout(&self.executor, self.timeout, Operation::Write, fut).await
    }
}

impl<R: oio::List> oio::List for TimeoutWrapper<R> {
    fn resume_token(&self) -> Result<Option<String>> {
        self.inner.resume_token()
    }

    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        let fut = self.inner.next();
        Self::io_timeout(&self.executor, self.timeout, Operation::List, fut).await
    }
}

impl<R: oio::Delete> oio::Delete for TimeoutWrapper<R> {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        let fut = self.inner.delete(path, args);
        Self::io_timeout(&self.executor, self.timeout, Operation::Delete, fut).await
    }

    async fn close(&mut self) -> Result<()> {
        let fut = self.inner.close();
        Self::io_timeout(&self.executor, self.timeout, Operation::Delete, fut).await
    }
}

impl<C: oio::Copy> oio::Copy for TimeoutWrapper<C> {
    async fn next(&mut self) -> Result<Option<usize>> {
        let fut = self.inner.next();
        Self::io_timeout(&self.executor, self.timeout, Operation::Copy, fut).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        let fut = self.inner.close();
        Self::io_timeout(&self.executor, self.timeout, Operation::Copy, fut).await
    }

    async fn abort(&mut self) -> Result<()> {
        let fut = self.inner.abort();
        Self::io_timeout(&self.executor, self.timeout, Operation::Copy, fut).await
    }
}

impl<C: oio::Compose> oio::Compose for TimeoutWrapper<C> {
    async fn compose(&mut self, path: &str, args: OpRead) -> Result<()> {
        let fut = self.inner.compose(path, args);
        Self::io_timeout(&self.executor, self.timeout, Operation::Compose, fut).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        let fut = self.inner.close();
        Self::io_timeout(&self.executor, self.timeout, Operation::Compose, fut).await
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::atomic::AtomicUsize;

    use opendal_layer_retry::{RetryEvent, RetryLayer};
    use tokio::time::{Instant, sleep, timeout};

    use super::*;

    #[derive(Debug, Default)]
    struct MockService {
        stat_delay: Duration,
        write_part_delay: Duration,
        slow_part_attempts: Option<usize>,
        write_part_calls: Arc<AtomicUsize>,
    }

    impl Service for MockService {
        type Reader = MockReader;
        type Writer = oio::MultipartWriter<MockMultipartUpload>;
        type Lister = MockLister;
        type Deleter = MockDeleter;
        type Copier = MockCopier;
        type Composer = MockComposer;

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("mock")
        }

        fn capability(&self) -> Capability {
            Capability::new()
                .with_stat(true)
                .with_read(true)
                .with_write(true)
                .with_write_can_multi(true)
                .with_delete(true)
                .with_list(true)
                .with_copy(true)
                .with_compose(true)
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> Result<RpCreateDir> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }

        async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
            sleep(self.stat_delay).await;
            Ok(RpStat::new(MetadataBuilder::file(4).build()))
        }

        /// Return a reader whose reads never complete.
        fn read(&self, _ctx: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
            Ok(MockReader)
        }

        fn write(&self, ctx: &OperationContext, _: &str, args: OpWrite) -> Result<Self::Writer> {
            Ok(oio::MultipartWriter::new(
                ctx.executor().clone(),
                MockMultipartUpload {
                    delay: self.write_part_delay,
                    slow_part_attempts: self.slow_part_attempts,
                    calls: self.write_part_calls.clone(),
                },
                args.concurrent(),
            ))
        }

        /// Return a deleter whose operations never complete.
        fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
            Ok(MockDeleter)
        }

        fn list(&self, _ctx: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
            Ok(MockLister)
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
            Ok(MockCopier)
        }

        fn compose(&self, _: &OperationContext, _: &str, _: OpCompose) -> Result<Self::Composer> {
            Ok(MockComposer)
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> Result<RpRename> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }
    }

    #[derive(Debug, Clone, Default)]
    struct MockReader;

    impl oio::Read for MockReader {
        async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            Ok((RpRead::default(), Box::new(MockReader)))
        }

        async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
            pending().await
        }
    }

    impl oio::ReadStream for MockReader {
        async fn read(&mut self) -> Result<Buffer> {
            pending().await
        }
    }

    struct MockMultipartUpload {
        delay: Duration,
        slow_part_attempts: Option<usize>,
        calls: Arc<AtomicUsize>,
    }

    impl oio::MultipartWrite for MockMultipartUpload {
        async fn write_once(&self, _: u64, _: Buffer) -> Result<Metadata> {
            unreachable!("the test must upload multiple parts")
        }

        async fn initiate_part(&self) -> Result<String> {
            Ok("upload".into())
        }

        async fn write_part(
            &self,
            _: &str,
            part_number: usize,
            size: u64,
            _: Buffer,
        ) -> Result<oio::MultipartPart> {
            let attempt = self.calls.fetch_add(1, Ordering::SeqCst);
            let should_delay = self.slow_part_attempts.is_none_or(|limit| attempt < limit);
            if should_delay {
                sleep(self.delay).await;
            }
            Ok(oio::MultipartPart {
                part_number,
                etag: part_number.to_string(),
                checksum: None,
                size: Some(size),
            })
        }

        async fn complete_part(&self, _: &str, parts: &[oio::MultipartPart]) -> Result<Metadata> {
            let size = parts.iter().map(|part| part.size.unwrap()).sum();
            Ok(MetadataBuilder::file(size).build())
        }

        async fn abort_part(&self, _: &str) -> Result<()> {
            Ok(())
        }
    }

    struct TestExecutor;

    impl Execute for TestExecutor {
        fn execute(&self, future: BoxedStaticFuture<()>) {
            tokio::spawn(future);
        }

        fn sleep(&self, duration: Duration) -> Option<BoxedStaticFuture<()>> {
            Some(Box::pin(sleep(duration)))
        }
    }

    #[derive(Debug, Clone, Default)]
    struct MockLister;

    impl oio::List for MockLister {
        async fn next(&mut self) -> Result<Option<oio::Entry>> {
            pending().await
        }
    }

    #[derive(Debug, Clone, Default)]
    struct MockDeleter;

    impl oio::Delete for MockDeleter {
        async fn delete(&mut self, _: &str, _: OpDelete) -> Result<()> {
            pending().await
        }

        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Debug, Clone, Default)]
    struct MockCopier;

    impl oio::Copy for MockCopier {
        async fn next(&mut self) -> Result<Option<usize>> {
            pending().await
        }

        async fn close(&mut self) -> Result<Metadata> {
            pending().await
        }

        async fn abort(&mut self) -> Result<()> {
            pending().await
        }
    }

    struct MockComposer;

    impl oio::Compose for MockComposer {
        async fn compose(&mut self, _: &str, _: OpRead) -> Result<()> {
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            pending().await
        }
    }

    #[test]
    fn registered_timeout_rejects_invalid_durations() {
        let registry = OperatorRegistry::get();
        register_timeout_layer(registry);
        assert!(registry.load("memory://?layers=timeout").is_ok());

        for option in ["timeout", "io_timeout"] {
            for value in ["", "0s", "-1ns", "invalid-config-marker"] {
                let uri = format!("memory://?layers=timeout&layer.timeout.{option}={value}");
                let err = registry.load(uri).unwrap_err();
                assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
                assert!(err.to_string().contains(&format!("option: {option}")));
                assert!(!err.to_string().contains("invalid-config-marker"));
                assert!(!format!("{err:?}").contains("invalid-config-marker"));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn registered_timeout_applies_control_and_io_deadlines() -> Result<()> {
        #[derive(Debug)]
        struct StalledServiceLayer;

        impl Layer for StalledServiceLayer {
            fn apply_service(&self, _: Servicer) -> Servicer {
                Arc::new(MockService {
                    stat_delay: Duration::from_secs(3),
                    ..Default::default()
                })
            }
        }

        let registry = OperatorRegistry::get();
        registry.register_layer("timeout_test_service", |_| Ok(StalledServiceLayer));
        register_timeout_layer(registry);
        let op = registry.load(concat!(
            "memory://?layers=timeout_test_service,timeout&layer.timeout.timeout=500ms",
            "&layer.timeout.io_timeout=PT2S&layer.timeout.future_option=",
        ))?;

        let start = Instant::now();
        let err = op.stat("object").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "operation timeout reached");
        assert_eq!(start.elapsed(), Duration::from_millis(500));

        let mut lister = op.lister("/").await?;
        let start = Instant::now();
        let err = lister.next().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "io operation timeout reached");
        assert_eq!(start.elapsed(), Duration::from_secs(2));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_stat_timeout_override() {
        // The operation wins when it completes on the deadline.
        for (override_secs, should_succeed) in [(1, false), (3, true), (5, true)] {
            let service = MockService {
                stat_delay: Duration::from_secs(3),
                ..Default::default()
            };
            let op = Operator::from_parts(OperationContext::default(), Arc::new(service)).layer(
                TimeoutLayer::new()
                    .with_timeout(Duration::from_secs(2))
                    .with_operation_timeout(TimeoutOperation::Stat, Duration::from_secs(6))
                    .with_operation_timeout(
                        TimeoutOperation::Stat,
                        Duration::from_secs(override_secs),
                    ),
            );

            let start = Instant::now();
            let result = op.stat("test").await;
            if should_succeed {
                assert_eq!(result.unwrap().content_length(), 4);
            } else {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Unexpected);
                assert_eq!(err.message(), "operation timeout reached");
                assert_eq!(start.elapsed().as_secs(), override_secs);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_list_timeout_override_and_default_fallbacks() {
        let service = MockService {
            stat_delay: Duration::from_secs(6),
            ..Default::default()
        };
        let op = Operator::from_parts(OperationContext::default(), Arc::new(service)).layer(
            TimeoutLayer::new()
                .with_timeout(Duration::from_secs(4))
                .with_io_timeout(Duration::from_secs(2))
                .with_operation_timeout(TimeoutOperation::List, Duration::from_secs(1)),
        );

        let mut lister = op.lister("test").await.unwrap();
        let start = Instant::now();
        let err = lister.next().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "io operation timeout reached");
        assert_eq!(start.elapsed().as_secs(), 1);

        let start = Instant::now();
        let err = op.stat("test").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "operation timeout reached");
        assert_eq!(start.elapsed().as_secs(), 4);

        let start = Instant::now();
        let err = op.delete("test").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "io operation timeout reached");
        assert_eq!(start.elapsed().as_secs(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn test_compose_timeout_override_is_not_retried() {
        let op = Operator::from_parts(
            OperationContext::default(),
            Arc::new(MockService::default()),
        )
        .layer(
            TimeoutLayer::new()
                .with_io_timeout(Duration::from_secs(4))
                .with_operation_timeout(TimeoutOperation::Compose, Duration::from_secs(1)),
        )
        .layer(
            RetryLayer::new()
                .with_max_times(1)
                .with_min_delay(Duration::ZERO)
                .with_notify(|_: RetryEvent<'_>| panic!("compose should pass through RetryLayer")),
        );

        let start = Instant::now();
        let err = op.compose(["source"], "target").await.unwrap_err();
        assert_eq!(err.message(), "io operation timeout reached");
        assert!(err.is_temporary());
        assert_eq!(start.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn test_read_and_concurrent_multipart_write_timeout_overrides() {
        for (part_secs, should_succeed) in [(3, true), (6, false)] {
            let service = MockService {
                write_part_delay: Duration::from_secs(part_secs),
                ..Default::default()
            };
            let ctx = OperationContext::default().with_executor(Executor::with(TestExecutor));
            let op = Operator::from_parts(ctx, Arc::new(service)).layer(
                TimeoutLayer::new()
                    .with_io_timeout(Duration::from_secs(2))
                    .with_operation_timeout(TimeoutOperation::Read, Duration::from_secs(1))
                    .with_operation_timeout(TimeoutOperation::Write, Duration::from_secs(5)),
            );

            let reader = op.reader("test").await.unwrap();
            let start = Instant::now();
            let err = reader.read(0..4).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), "io operation timeout reached");
            assert_eq!(start.elapsed().as_secs(), 1);

            let mut writer = op.writer_with("test").concurrent(2).await.unwrap();
            writer.write("a").await.unwrap();
            let start = Instant::now();
            writer.write("b").await.unwrap();
            // Start closing after the first part's timer has started so the
            // part deadline can expire before the close deadline.
            sleep(Duration::from_secs(1)).await;
            let result = writer.close().await;
            if should_succeed {
                assert_eq!(result.unwrap().content_length(), 2);
            } else {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Unexpected);
                assert_eq!(err.message(), "write part timeout");
                assert_eq!(start.elapsed().as_secs(), 5);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_delete_timeout() {
        let srv = MockService::default();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(srv))
            .layer(TimeoutLayer::default().with_io_timeout(Duration::from_secs(1)));

        let fut = async {
            let res = op.delete("test").await;
            assert!(res.is_err());
            let err = res.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(err.to_string().contains("timeout"))
        };

        timeout(Duration::from_secs(2), fut)
            .await
            .expect("this test should not exceed 2 seconds")
    }

    #[tokio::test(start_paused = true)]
    async fn test_io_timeout() {
        let srv = MockService::default();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(srv))
            .layer(TimeoutLayer::default().with_io_timeout(Duration::from_secs(1)));

        let reader = op.reader("test").await.unwrap();

        let res = reader.read(0..4).await;
        assert!(res.is_err());
        let err = res.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("timeout"))
    }

    #[tokio::test(start_paused = true)]
    async fn test_list_timeout() {
        let srv = MockService::default();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(srv)).layer(
            TimeoutLayer::default()
                .with_timeout(Duration::from_secs(1))
                .with_io_timeout(Duration::from_secs(1)),
        );

        let mut lister = op.lister("test").await.unwrap();

        let res = lister.next().await;
        assert!(res.is_err());
        let err = res.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("timeout"))
    }

    #[tokio::test(start_paused = true)]
    async fn test_delete_io_timeout() {
        use oio::Delete;

        let mut deleter =
            TimeoutWrapper::new(MockDeleter, Duration::from_secs(1), Executor::default());

        let res = deleter.delete("test", OpDelete::default()).await;
        assert!(res.is_err());
        let err = res.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("timeout"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_copy_io_timeout() {
        use oio::Copy;

        let service = TimeoutLayer::default()
            .with_io_timeout(Duration::from_millis(100))
            .apply_service(Arc::new(MockService::default()));
        let ctx = OperationContext::new();
        let mut copier = service.copy(&ctx, "f", "t", OpCopy::default()).unwrap();

        let err = copier.next().await.unwrap_err();
        assert!(err.to_string().contains("timeout"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_list_timeout_raw() {
        use oio::List;

        let timeout_layer = TimeoutLayer::default()
            .with_timeout(Duration::from_secs(1))
            .with_io_timeout(Duration::from_secs(1));
        let service = timeout_layer.apply_service(Arc::new(MockService::default()));
        let ctx = OperationContext::new();

        let mut lister = service.list(&ctx, "test", OpList::default()).unwrap();

        let res = lister.next().await;
        assert!(res.is_err());
        let err = res.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("timeout"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_stacked_timeout_layers_preserve_shorter_inner_io_timeout() {
        timeout(Duration::from_secs(10), async {
            let service = MockService {
                write_part_delay: Duration::from_secs(3),
                ..Default::default()
            };
            let ctx = OperationContext::default().with_executor(Executor::with(TestExecutor));
            let op = Operator::from_parts(ctx, Arc::new(service))
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(1)))
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(5)));

            let mut writer = op.writer_with("test").concurrent(2).await.unwrap();
            writer.write("a").await.unwrap();
            let start = Instant::now();
            writer.write("b").await.unwrap();
            sleep(Duration::from_millis(200)).await;

            let err = writer.close().await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), "write part timeout");
            assert_eq!(start.elapsed(), Duration::from_secs(1));
        })
        .await
        .expect("test should not hang");
    }

    #[tokio::test(start_paused = true)]
    async fn test_stacked_timeout_layers_preserve_shorter_outer_io_timeout_over_inner_override() {
        timeout(Duration::from_secs(10), async {
            let service = MockService {
                write_part_delay: Duration::from_secs(3),
                ..Default::default()
            };
            let ctx = OperationContext::default().with_executor(Executor::with(TestExecutor));
            let op = Operator::from_parts(ctx, Arc::new(service))
                .layer(
                    TimeoutLayer::new()
                        .with_io_timeout(Duration::from_secs(10))
                        .with_operation_timeout(TimeoutOperation::Write, Duration::from_secs(5)),
                )
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(1)));

            let mut writer = op.writer_with("test").concurrent(2).await.unwrap();
            writer.write("a").await.unwrap();
            let start = Instant::now();
            writer.write("b").await.unwrap();
            sleep(Duration::from_millis(200)).await;

            let err = writer.close().await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), "write part timeout");
            assert_eq!(start.elapsed(), Duration::from_secs(1));
        })
        .await
        .expect("test should not hang");
    }

    #[tokio::test(start_paused = true)]
    async fn test_stacked_timeout_layers_honor_inner_write_override_longer_than_its_io_timeout() {
        timeout(Duration::from_secs(15), async {
            for (part_secs, should_succeed) in [(3, true), (6, false)] {
                let service = MockService {
                    write_part_delay: Duration::from_secs(part_secs),
                    ..Default::default()
                };
                let ctx = OperationContext::default().with_executor(Executor::with(TestExecutor));
                let op = Operator::from_parts(ctx, Arc::new(service))
                    .layer(
                        TimeoutLayer::new()
                            .with_io_timeout(Duration::from_secs(1))
                            .with_operation_timeout(
                                TimeoutOperation::Write,
                                Duration::from_secs(5),
                            ),
                    )
                    .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(10)));

                let mut writer = op.writer_with("test").concurrent(2).await.unwrap();
                writer.write("a").await.unwrap();
                let start = Instant::now();
                writer.write("b").await.unwrap();
                sleep(Duration::from_secs(1)).await;

                let result = writer.close().await;
                if should_succeed {
                    assert_eq!(result.unwrap().content_length(), 2);
                } else {
                    let err = result.unwrap_err();
                    assert_eq!(err.kind(), ErrorKind::Unexpected);
                    assert_eq!(err.message(), "write part timeout");
                    assert_eq!(start.elapsed(), Duration::from_secs(5));
                }
            }
        })
        .await
        .expect("test should not hang");
    }

    #[tokio::test(start_paused = true)]
    async fn test_stacked_timeout_layers_context_executor_uses_shorter_timeout() {
        timeout(Duration::from_secs(10), async {
            let ctx = OperationContext::default().with_executor(Executor::with(TestExecutor));
            let op = Operator::from_parts(ctx, Arc::new(MockService::default()))
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(1)))
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(5)));

            let start = Instant::now();
            op.context()
                .executor()
                .inner()
                .timeout()
                .expect("stacked timeout layers must configure an executor timeout")
                .await;
            assert_eq!(start.elapsed(), Duration::from_secs(1));
        })
        .await
        .expect("test should not hang");
    }

    #[tokio::test(start_paused = true)]
    async fn writer_deadline_cancels_backoff_on_the_expiring_poll() {
        let service = MockService {
            write_part_delay: Duration::from_secs(3),
            ..Default::default()
        };
        let ctx = OperationContext::default().with_executor(Executor::with(TestExecutor));
        let retries = Arc::new(AtomicUsize::new(0));
        let observed = retries.clone();
        let op = Operator::from_parts(ctx, Arc::new(service))
            .layer(
                RetryLayer::new()
                    .with_min_delay(Duration::from_secs(2))
                    .with_notify(move |event: RetryEvent<'_>| {
                        assert_eq!(event.err.message(), "write part timeout");
                        observed.fetch_add(1, Ordering::SeqCst);
                    }),
            )
            .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(1)));
        let mut writer = op.writer_with("test").concurrent(2).await.unwrap();
        writer.write("a").await.unwrap();
        writer.write("b").await.unwrap();
        // Let the first part time out before close starts its retry backoff.
        sleep(Duration::from_millis(1100)).await;
        {
            let mut close = pin!(writer.close());
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(close.as_mut().poll(&mut cx).is_pending());
            assert_eq!(retries.load(Ordering::SeqCst), 1);
            tokio::time::advance(Duration::from_secs(1)).await;
            let Poll::Ready(Err(err)) = close.as_mut().poll(&mut cx) else {
                panic!("the expired close must not be scheduled again");
            };
            assert_eq!(err.message(), "io operation timeout reached");
            assert!(!err.is_temporary());
        }
        writer.abort().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn test_stacked_timeout_layers_around_retry_layer() {
        timeout(Duration::from_secs(15), async {
            // Transient stall: inner 1s timeout cancels the stalled part attempt
            // so RetryLayer retries it and finishes within the outer 5s deadline.
            let calls = Arc::new(AtomicUsize::new(0));
            let service = MockService {
                write_part_delay: Duration::from_secs(3),
                slow_part_attempts: Some(1),
                write_part_calls: calls.clone(),
                ..Default::default()
            };
            let ctx = OperationContext::default().with_executor(Executor::with(TestExecutor));
            let op = Operator::from_parts(ctx, Arc::new(service))
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(1)))
                .layer(RetryLayer::default())
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(5)));

            let mut writer = op.writer_with("test").concurrent(2).await.unwrap();
            writer.write("a").await.unwrap();
            let start = Instant::now();
            writer.write("b").await.unwrap();
            sleep(Duration::from_millis(200)).await;

            let meta = writer.close().await.unwrap();
            assert_eq!(meta.content_length(), 2);
            // 1s inner timeout + 1s default RetryLayer backoff; faster than the 3s stall.
            assert_eq!(start.elapsed(), Duration::from_secs(2));
            assert_eq!(calls.load(Ordering::SeqCst), 3);

            // A persistent stall reaches the outer deadline during a retried `close()`.
            let calls = Arc::new(AtomicUsize::new(0));
            let service = MockService {
                write_part_delay: Duration::from_secs(3),
                write_part_calls: calls.clone(),
                ..Default::default()
            };
            let ctx = OperationContext::default().with_executor(Executor::with(TestExecutor));
            let op = Operator::from_parts(ctx, Arc::new(service))
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(1)))
                // The first part expires 800ms into close. Resume at 4.8s so the
                // outer deadline interrupts the retry before its own 1s timeout.
                .layer(RetryLayer::default().with_min_delay(Duration::from_secs(4)))
                .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(5)));

            let mut writer = op.writer_with("test").concurrent(2).await.unwrap();
            writer.write("a").await.unwrap();
            writer.write("b").await.unwrap();
            sleep(Duration::from_millis(200)).await;

            let close_start = Instant::now();
            let err = writer.close().await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), "io operation timeout reached");
            assert!(!err.is_temporary());
            assert_eq!(close_start.elapsed(), Duration::from_secs(5));
            assert!(
                calls.load(Ordering::SeqCst) > 2,
                "inner timeout must have triggered retries before outer timeout fired"
            );
        })
        .await
        .expect("test should not hang");
    }
}
