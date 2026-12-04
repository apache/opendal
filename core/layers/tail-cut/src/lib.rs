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
use std::fmt::Debug;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use opendal_core::raw::*;
use opendal_core::*;

/// Register the `tail_cut` layer with an operator registry.
///
/// Set options under `layer.tail_cut.*`. `percentile` accepts an integer from
/// 50 to 99 and `safety_factor` accepts a number from 1 to 5, both inclusive.
/// `min_samples` accepts a nonnegative integer. `window`, `min_deadline`, and
/// `max_deadline` accept nonnegative durations such as `500ms` or `PT1S`.
/// `window` is limited to 120 seconds and `min_deadline` must be at most
/// `max_deadline`, including when one bound retains its default value.
/// Omitted options use the defaults from [`TailCutLayer::builder`].
pub fn register_tail_cut_layer(registry: &OperatorRegistry) {
    registry.register_layer("tail_cut", |options| {
        let mut builder = TailCutLayer::builder();
        if let Some(value) = options.get("percentile") {
            builder.percentile = match value.parse::<u8>() {
                Ok(percentile) if (50..=99).contains(&percentile) => percentile,
                _ => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "percentile must be an integer between 50 and 99",
                    ));
                }
            };
        }
        if let Some(value) = options.get("safety_factor") {
            builder.safety_factor = match value.parse::<f64>() {
                Ok(factor) if (1.0..=5.0).contains(&factor) => factor,
                _ => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "safety_factor must be between 1 and 5",
                    ));
                }
            };
        }
        if let Some(value) = options.get("min_samples") {
            builder.min_samples = value.parse().map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "min_samples must be a nonnegative integer",
                )
            })?;
        }
        for (option, duration) in [
            ("window", &mut builder.window),
            ("min_deadline", &mut builder.min_deadline),
            ("max_deadline", &mut builder.max_deadline),
        ] {
            if let Some(value) = options.get(option) {
                *duration = signed_to_duration(value).map_err(|_| {
                    Error::new(ErrorKind::ConfigInvalid, "expected a nonnegative duration")
                        .with_context("option", option)
                })?;
            }
        }
        if builder.window > Duration::from_millis(MAX_WINDOW_MS) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "window must be at most 120 seconds",
            ));
        }
        if builder.min_deadline > builder.max_deadline {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "min_deadline must be at most max_deadline",
            ));
        }
        Ok(builder.build())
    });
}

/// Builder for TailCutLayer.
///
/// Use this to configure the layer, then call `build()` to create a layer
/// that can be cloned and shared across multiple operators.
/// Set the deadline bounds in either order. The minimum deadline must be less
/// than or equal to the maximum deadline when calling [`Self::build`].
///
/// # Examples
///
/// ```no_run
/// # use std::time::Duration;
/// #
/// # use opendal_core::services;
/// # use opendal_core::Operator;
/// # use opendal_core::Result;
/// # use opendal_layer_tail_cut::TailCutLayer;
/// #
/// # fn main() -> Result<()> {
/// let layer = TailCutLayer::builder()
///     .percentile(95)
///     .window(Duration::from_secs(60))
///     .build();
///
/// let op = Operator::new(services::Memory::default())?
///     .layer(layer);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct TailCutLayerBuilder {
    percentile: u8,
    safety_factor: f64,
    window: Duration,
    min_samples: usize,
    min_deadline: Duration,
    max_deadline: Duration,
}

impl Default for TailCutLayerBuilder {
    fn default() -> Self {
        Self {
            percentile: 95,
            safety_factor: 1.3,
            window: Duration::from_secs(60),
            min_samples: 200,
            min_deadline: Duration::from_millis(500),
            max_deadline: Duration::from_secs(30),
        }
    }
}

impl TailCutLayerBuilder {
    /// Create a new [`TailCutLayerBuilder`] with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the percentile threshold (e.g., 95 for P95, 99 for P99).
    ///
    /// Requests slower than this percentile × safety_factor will be cancelled.
    ///
    /// Default: 95
    ///
    /// # Panics
    ///
    /// Panics if percentile is not between 50 and 99.
    pub fn percentile(mut self, percentile: u8) -> Self {
        assert!(
            (50..=99).contains(&percentile),
            "percentile must be between 50 and 99"
        );
        self.percentile = percentile;
        self
    }

    /// Set the safety factor multiplier.
    ///
    /// The actual deadline is calculated as: P{percentile} × safety_factor.
    /// A higher value reduces false positives but may miss some long tails.
    ///
    /// Default: 1.3 (30% buffer)
    ///
    /// # Panics
    ///
    /// Panics if factor is not between 1.0 and 5.0.
    pub fn safety_factor(mut self, factor: f64) -> Self {
        assert!(
            (1.0..=5.0).contains(&factor),
            "safety_factor must be between 1.0 and 5.0"
        );
        self.safety_factor = factor;
        self
    }

    /// Set the sliding window duration for statistics collection.
    ///
    /// Longer windows provide more stable statistics but react slower to changes.
    /// Shorter windows adapt faster but may be more noisy.
    ///
    /// Default: 60 seconds
    ///
    /// # Panics
    ///
    /// Panics if window is greater than 120 seconds.
    pub fn window(mut self, window: Duration) -> Self {
        assert!(
            window <= Duration::from_millis(MAX_WINDOW_MS),
            "window must be <= {} seconds",
            MAX_WINDOW_MS / 1000
        );
        self.window = window;
        self
    }

    /// Set the minimum number of samples required before enabling adaptive cancellation.
    ///
    /// During cold start (when sample count < min_samples), the layer will not
    /// cancel any requests to avoid false positives.
    ///
    /// Default: 200
    pub fn min_samples(mut self, min_samples: usize) -> Self {
        self.min_samples = min_samples;
        self
    }

    /// Set the minimum deadline (floor).
    ///
    /// Even if calculated deadline is shorter, it will be clamped to this value.
    /// This prevents overly aggressive cancellation on very fast backends.
    ///
    /// Default: 500ms
    pub fn min_deadline(mut self, deadline: Duration) -> Self {
        self.min_deadline = deadline;
        self
    }

    /// Set the maximum deadline (ceiling).
    ///
    /// Even if calculated deadline is longer, it will be clamped to this value.
    /// This acts as a safety fallback timeout.
    ///
    /// Default: 30s
    pub fn max_deadline(mut self, deadline: Duration) -> Self {
        self.max_deadline = deadline;
        self
    }

    /// Build the layer.
    ///
    /// The returned layer can be cloned to share statistics across operators.
    ///
    /// # Panics
    ///
    /// Panics if `min_deadline` is greater than `max_deadline`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// #
    /// # use opendal_core::services;
    /// # use opendal_core::Operator;
    /// # use opendal_core::Result;
    /// # use opendal_layer_tail_cut::TailCutLayer;
    /// #
    /// # fn main() -> Result<()> {
    /// let layer = TailCutLayer::builder()
    ///     .percentile(95)
    ///     .window(Duration::from_secs(60))
    ///     .build();
    ///
    /// // Share the layer across operators
    /// let op1 = Operator::new(services::Memory::default())?
    ///     .layer(layer.clone());
    ///
    /// let op2 = Operator::new(services::Memory::default())?
    ///     .layer(layer.clone());
    /// // op1 and op2 share the same statistics
    /// # Ok(())
    /// # }
    /// ```
    pub fn build(self) -> TailCutLayer {
        assert!(
            self.min_deadline <= self.max_deadline,
            "min_deadline ({:?}) must be <= max_deadline ({:?})",
            self.min_deadline,
            self.max_deadline
        );

        TailCutLayer {
            config: Arc::new(TailCutConfig {
                percentile: self.percentile,
                safety_factor: self.safety_factor,
                window: self.window,
                min_samples: self.min_samples,
                min_deadline: self.min_deadline,
                max_deadline: self.max_deadline,
            }),
            stats: Arc::new(TailCutStats::new()),
        }
    }
}

/// Configuration for TailCutLayer (immutable).
#[derive(Debug)]
struct TailCutConfig {
    percentile: u8,
    safety_factor: f64,
    window: Duration,
    min_samples: usize,
    min_deadline: Duration,
    max_deadline: Duration,
}

/// `TailCutLayer` monitors request latency and cancels requests that run
/// significantly slower than the historical baseline (for example, slower than
/// P95).
///
/// Active deadlines use the operation context's executor timer. The layer
/// falls back to Tokio timers when [`Execute::sleep`] returns `None`.
///
/// Create this layer with [`TailCutLayer::builder()`]. Clone it to share
/// statistics across multiple operators.
///
/// # Examples
///
/// ```no_run
/// # use std::time::Duration;
/// #
/// # use opendal_core::services;
/// # use opendal_core::Operator;
/// # use opendal_core::Result;
/// # use opendal_layer_tail_cut::TailCutLayer;
/// #
/// # fn main() -> Result<()> {
/// let layer = TailCutLayer::builder()
///     .percentile(95)
///     .safety_factor(1.3)
///     .window(Duration::from_secs(60))
///     .build();
///
/// let op = Operator::new(services::Memory::default())?
///     .layer(layer);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct TailCutLayer {
    config: Arc<TailCutConfig>,
    stats: Arc<TailCutStats>,
}

impl Debug for TailCutLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TailCutLayer")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Default for TailCutLayer {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl TailCutLayer {
    /// Create a new [`TailCutLayerBuilder`] to configure the layer.
    pub fn builder() -> TailCutLayerBuilder {
        TailCutLayerBuilder::default()
    }

    /// Create a new [`TailCutLayer`].
    ///
    /// This is equivalent to `TailCutLayer::builder().build()`.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Layer for TailCutLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(TailCutService {
            inner,
            config: self.config.clone(),
            stats: self.stats.clone(),
        })
    }
}

/// Service wrapper that applies tail-cut deadlines to operation calls.
struct TailCutService {
    inner: Servicer,
    config: Arc<TailCutConfig>,
    stats: Arc<TailCutStats>,
}

impl Debug for TailCutService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TailCutService")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl TailCutService {
    /// Calculate the deadline for a given operation and size.
    fn calculate_deadline(&self, op: Operation, size: Option<u64>) -> Option<Duration> {
        let op_stats = self.stats.stats_for(op);

        if op_stats.total_samples(size, self.config.window) < self.config.min_samples {
            return None;
        }

        let q = self.config.percentile as f64 / 100.0;
        let pctl = op_stats.quantile(size, q, self.config.window)?;

        let deadline = Duration::from_secs_f64(pctl.as_secs_f64() * self.config.safety_factor);
        Some(deadline.clamp(self.config.min_deadline, self.config.max_deadline))
    }

    async fn with_deadline<F, T>(
        &self,
        ctx: &OperationContext,
        op: Operation,
        size: Option<u64>,
        fut: F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let start = Instant::now();

        let result = if let Some(deadline) = self.calculate_deadline(op, size) {
            match run_with_deadline(ctx.executor().inner(), deadline, fut).await {
                Some(res) => res,
                None => Err(Error::new(ErrorKind::Unexpected, "cancelled by tail cut")
                    .with_operation(op)
                    .with_context("percentile", format!("P{}", self.config.percentile))
                    .with_context("deadline", format!("{:?}", deadline))
                    .set_temporary()),
            }
        } else {
            fut.await
        };

        if result.is_ok() {
            let latency = start.elapsed();
            self.stats.stats_for(op).record(size, latency);
        }

        result
    }
}

impl Service for TailCutService {
    type Reader = TailCutWrapper<oio::Reader>;
    type Writer = TailCutWrapper<oio::Writer>;
    type Lister = TailCutWrapper<oio::Lister>;
    type Deleter = TailCutWrapper<oio::Deleter>;
    type Copier = TailCutWrapper<oio::Copier>;
    type Composer = TailCutWrapper<oio::Composer>;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args).map(|c| {
            TailCutWrapper::new(
                c,
                self.config.clone(),
                self.stats.clone(),
                ctx.executor().clone(),
            )
        })
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.with_deadline(
            ctx,
            Operation::CreateDir,
            None,
            self.inner.create_dir(ctx, path, args),
        )
        .await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        self.inner.read(ctx, path, args).map(|r| {
            TailCutWrapper::new(
                r,
                self.config.clone(),
                self.stats.clone(),
                ctx.executor().clone(),
            )
        })
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.inner.write(ctx, path, args).map(|w| {
            TailCutWrapper::new(
                w,
                self.config.clone(),
                self.stats.clone(),
                ctx.executor().clone(),
            )
        })
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args).map(|c| {
            TailCutWrapper::new(
                c,
                self.config.clone(),
                self.stats.clone(),
                ctx.executor().clone(),
            )
        })
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.with_deadline(
            ctx,
            Operation::Rename,
            None,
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
        self.with_deadline(
            ctx,
            Operation::Restore,
            None,
            self.inner.restore(ctx, path, args),
        )
        .await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.with_deadline(ctx, Operation::Stat, None, self.inner.stat(ctx, path, args))
            .await
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx).map(|d| {
            TailCutWrapper::new(
                d,
                self.config.clone(),
                self.stats.clone(),
                ctx.executor().clone(),
            )
        })
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args).map(|l| {
            TailCutWrapper::new(
                l,
                self.config.clone(),
                self.stats.clone(),
                ctx.executor().clone(),
            )
        })
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.with_deadline(
            ctx,
            Operation::Presign,
            None,
            self.inner.presign(ctx, path, args),
        )
        .await
    }
}

/// Body wrapper that applies tail-cut deadlines to streaming I/O calls.
struct TailCutWrapper<R> {
    inner: R,
    config: Arc<TailCutConfig>,
    stats: Arc<TailCutStats>,
    executor: Executor,
}

impl<R> TailCutWrapper<R> {
    fn new(
        inner: R,
        config: Arc<TailCutConfig>,
        stats: Arc<TailCutStats>,
        executor: Executor,
    ) -> Self {
        Self {
            inner,
            config,
            stats,
            executor,
        }
    }

    fn calculate_deadline(&self, key: impl Into<StatKey>) -> Option<Duration> {
        self.calculate_deadline_for(key, None)
    }

    fn calculate_deadline_for(
        &self,
        key: impl Into<StatKey>,
        size: Option<u64>,
    ) -> Option<Duration> {
        let op_stats = self.stats.stats_for(key);

        if op_stats.total_samples(size, self.config.window) < self.config.min_samples {
            return None;
        }

        let q = self.config.percentile as f64 / 100.0;
        let pctl = op_stats.quantile(size, q, self.config.window)?;

        let deadline = Duration::from_secs_f64(pctl.as_secs_f64() * self.config.safety_factor);
        Some(deadline.clamp(self.config.min_deadline, self.config.max_deadline))
    }

    #[inline]
    async fn with_io_deadline<F, T>(
        executor: &Executor,
        deadline: Option<Duration>,
        percentile: u8,
        stats: &Arc<TailCutStats>,
        size: Option<u64>,
        key: impl Into<StatKey>,
        fut: F,
    ) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>>,
    {
        let key = key.into();
        let start = Instant::now();

        let result = if let Some(dl) = deadline {
            match run_with_deadline(executor.inner(), dl, fut).await {
                Some(res) => res,
                None => Err(
                    Error::new(ErrorKind::Unexpected, "io cancelled by tail cut")
                        .with_operation(key.operation())
                        .with_context("percentile", format!("P{}", percentile))
                        .with_context("deadline", format!("{:?}", dl))
                        .set_temporary(),
                ),
            }
        } else {
            fut.await
        };

        if result.is_ok() {
            let latency = start.elapsed();
            stats.stats_for(key).record(size, latency);
        }

        result
    }

    /// Like [`Self::with_io_deadline`], but only records a latency sample when
    /// the inner future ever returns `Poll::Pending`.
    ///
    /// Operations like `Delete::delete` and `Compose::compose` are synchronous
    /// buffer pushes on batching backends (`BatchDeleter`, `GcsComposer`), and
    /// `List::next`, `Write::write`, and `ReadStream::read` complete
    /// synchronously when they serve buffered pages, buffered chunks, or
    /// in-memory payloads. Sampling those instant completions would flood the
    /// lowest histogram bucket, pass `min_samples` before any real I/O ran,
    /// and collapse the deadline toward `min_deadline`. The deadline itself is
    /// still enforced so real async work (page fetches, mid-batch flushes,
    /// network reads, and intermediate requests) cannot hang.
    #[inline]
    async fn with_buffered_io_deadline<F, T>(
        executor: &Executor,
        deadline: Option<Duration>,
        percentile: u8,
        stats: &Arc<TailCutStats>,
        size: Option<u64>,
        key: impl Into<StatKey>,
        fut: F,
    ) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>>,
    {
        let key = key.into();
        let start = Instant::now();
        let tracked = YieldTrackingFuture::new(fut);

        let (result, yielded) = if let Some(dl) = deadline {
            match run_with_deadline(executor.inner(), dl, tracked).await {
                Some((res, yielded)) => (res, yielded),
                None => (
                    Err(
                        Error::new(ErrorKind::Unexpected, "io cancelled by tail cut")
                            .with_operation(key.operation())
                            .with_context("percentile", format!("P{}", percentile))
                            .with_context("deadline", format!("{:?}", dl))
                            .set_temporary(),
                    ),
                    true,
                ),
            }
        } else {
            let (res, yielded) = tracked.await;
            (res, yielded)
        };

        if yielded && result.is_ok() {
            let latency = start.elapsed();
            stats.stats_for(key).record(size, latency);
        }

        result
    }
}

async fn run_with_deadline<F: Future>(
    executor: &dyn Execute,
    duration: Duration,
    future: F,
) -> Option<F::Output> {
    let Some(mut timer) = executor.sleep(duration) else {
        return tokio::time::timeout(duration, future).await.ok();
    };

    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| match future.as_mut().poll(cx) {
        Poll::Ready(output) => Poll::Ready(Some(output)),
        Poll::Pending => timer.as_mut().poll(cx).map(|()| None),
    })
    .await
}

/// Future wrapper that reports whether the inner future ever returned
/// `Poll::Pending`, so buffered operations only sample real async work.
struct YieldTrackingFuture<F> {
    inner: Pin<Box<F>>,
    yielded: bool,
}

impl<F> YieldTrackingFuture<F> {
    fn new(inner: F) -> Self {
        Self {
            inner: Box::pin(inner),
            yielded: false,
        }
    }
}

impl<F: Future> Future for YieldTrackingFuture<F> {
    type Output = (F::Output, bool);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.inner.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready((output, self.yielded)),
            Poll::Pending => {
                self.yielded = true;
                Poll::Pending
            }
        }
    }
}

impl<R: oio::ReadStream> oio::ReadStream for TailCutWrapper<R> {
    async fn read(&mut self) -> Result<Buffer> {
        let deadline = self.calculate_deadline(StatKey::ReadStream);
        Self::with_buffered_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            StatKey::ReadStream,
            self.inner.read(),
        )
        .await
    }
}

impl<R: oio::Read> oio::Read for TailCutWrapper<R> {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let deadline = self.calculate_deadline(StatKey::ReadOpen);
        let (rp, stream) = Self::with_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            StatKey::ReadOpen,
            self.inner.open(range),
        )
        .await?;

        Ok((
            rp,
            Box::new(TailCutWrapper::new(
                stream,
                self.config.clone(),
                self.stats.clone(),
                self.executor.clone(),
            )) as Box<dyn oio::ReadStreamDyn>,
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let size = range.size();
        let deadline = self.calculate_deadline_for(Operation::Read, size);
        Self::with_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            size,
            Operation::Read,
            self.inner.read(range),
        )
        .await
    }
}

impl<R: oio::Write> oio::Write for TailCutWrapper<R> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let size = Some(bs.len() as u64);
        let deadline = self.calculate_deadline_for(Operation::Write, size);
        Self::with_buffered_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            size,
            Operation::Write,
            self.inner.write(bs),
        )
        .await
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        let size = range.size();
        let deadline = self.calculate_deadline_for(Operation::Write, size);
        Self::with_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            size,
            Operation::Write,
            self.inner.copy_from(path, args, range),
        )
        .await
    }

    async fn close(&mut self) -> Result<Metadata> {
        let deadline = self.calculate_deadline(Operation::Write);
        Self::with_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Write,
            self.inner.close(),
        )
        .await
    }

    async fn abort(&mut self) -> Result<()> {
        let deadline = self.calculate_deadline(Operation::Write);
        Self::with_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Write,
            self.inner.abort(),
        )
        .await
    }
}

impl<R: oio::List> oio::List for TailCutWrapper<R> {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        let deadline = self.calculate_deadline(Operation::List);
        Self::with_buffered_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::List,
            self.inner.next(),
        )
        .await
    }
}

impl<R: oio::Delete> oio::Delete for TailCutWrapper<R> {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        let deadline = self.calculate_deadline(Operation::Delete);
        Self::with_buffered_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Delete,
            self.inner.delete(path, args),
        )
        .await
    }

    async fn close(&mut self) -> Result<()> {
        let deadline = self.calculate_deadline(Operation::Delete);
        Self::with_buffered_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Delete,
            self.inner.close(),
        )
        .await
    }
}

impl<C: oio::Copy> oio::Copy for TailCutWrapper<C> {
    async fn next(&mut self) -> Result<Option<usize>> {
        let deadline = self.calculate_deadline(Operation::Copy);
        Self::with_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Copy,
            self.inner.next(),
        )
        .await
    }

    async fn close(&mut self) -> Result<Metadata> {
        let deadline = self.calculate_deadline(Operation::Copy);
        Self::with_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Copy,
            self.inner.close(),
        )
        .await
    }

    async fn abort(&mut self) -> Result<()> {
        let deadline = self.calculate_deadline(Operation::Copy);
        Self::with_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Copy,
            self.inner.abort(),
        )
        .await
    }
}

impl<C: oio::Compose> oio::Compose for TailCutWrapper<C> {
    async fn compose(&mut self, path: &str, args: OpRead) -> Result<()> {
        let deadline = self.calculate_deadline(Operation::Compose);
        Self::with_buffered_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Compose,
            self.inner.compose(path, args),
        )
        .await
    }

    async fn close(&mut self) -> Result<Metadata> {
        let deadline = self.calculate_deadline(Operation::Compose);
        Self::with_buffered_io_deadline(
            &self.executor,
            deadline,
            self.config.percentile,
            &self.stats,
            None,
            Operation::Compose,
            self.inner.close(),
        )
        .await
    }
}

/// Identifies a dedicated latency histogram slot in [`TailCutStats`].
#[derive(Clone, Copy, Debug)]
enum StatKey {
    Operation(Operation),
    ReadOpen,
    ReadStream,
}

impl From<Operation> for StatKey {
    fn from(op: Operation) -> Self {
        Self::Operation(op)
    }
}

impl StatKey {
    fn operation(self) -> Operation {
        match self {
            Self::Operation(op) => op,
            Self::ReadOpen | Self::ReadStream => Operation::Read,
        }
    }
}

/// Statistics engine for tail cut layer.
struct TailCutStats {
    // One dedicated histogram per timed operation.
    operations: [Arc<OperationStats>; 11],
    // Dedicated histograms so stream open (TTFB) and per-chunk stream reads
    // stay isolated from full-range `Read::read` baselines.
    read_open: Arc<OperationStats>,
    read_stream: Arc<OperationStats>,
}

impl TailCutStats {
    fn new() -> Self {
        Self {
            operations: std::array::from_fn(|_| Arc::new(OperationStats::new())),
            read_open: Arc::new(OperationStats::new()),
            read_stream: Arc::new(OperationStats::new()),
        }
    }

    fn stats_for(&self, key: impl Into<StatKey>) -> &Arc<OperationStats> {
        match key.into() {
            StatKey::ReadOpen => &self.read_open,
            StatKey::ReadStream => &self.read_stream,
            StatKey::Operation(op) => {
                let idx = match op {
                    Operation::Stat => 0,
                    Operation::CreateDir => 1,
                    Operation::Read => 2,
                    Operation::Write => 3,
                    Operation::Copy => 4,
                    Operation::Compose => 5,
                    Operation::Rename => 6,
                    Operation::Restore => 7,
                    Operation::Delete => 8,
                    Operation::List => 9,
                    Operation::Presign => 10,
                    _ => unreachable!("no TailCut histogram for {op}"),
                };
                &self.operations[idx]
            }
        }
    }
}

/// Statistics for a single operation type.
struct OperationStats {
    buckets: Vec<SizeBucket>,
}

impl OperationStats {
    fn new() -> Self {
        Self {
            buckets: vec![
                SizeBucket::new(0, Some(4 * 1024)),                   // [0, 4KB)
                SizeBucket::new(4 * 1024, Some(64 * 1024)),           // [4KB, 64KB)
                SizeBucket::new(64 * 1024, Some(1024 * 1024)),        // [64KB, 1MB)
                SizeBucket::new(1024 * 1024, Some(16 * 1024 * 1024)), // [1MB, 16MB)
                SizeBucket::new(16 * 1024 * 1024, Some(256 * 1024 * 1024)), // [16MB, 256MB)
                SizeBucket::new(256 * 1024 * 1024, None),             // [256MB, ∞)
            ],
        }
    }

    fn bucket_for(&self, size: Option<u64>) -> &SizeBucket {
        let size = size.unwrap_or(u64::MAX);

        self.buckets
            .iter()
            .find(|b| b.contains(size))
            .unwrap_or(&self.buckets[self.buckets.len() - 1])
    }

    fn record(&self, size: Option<u64>, latency: Duration) {
        self.bucket_for(size).histogram.record(latency);
    }

    fn quantile(&self, size: Option<u64>, q: f64, window: Duration) -> Option<Duration> {
        self.bucket_for(size).histogram.quantile(q, window)
    }

    fn total_samples(&self, size: Option<u64>, window: Duration) -> usize {
        self.bucket_for(size).histogram.total_samples(window)
    }
}

/// Size bucket for categorizing operations by data size.
struct SizeBucket {
    min_size: u64,
    max_size: Option<u64>,
    histogram: WindowedHistogram,
}

impl SizeBucket {
    fn new(min_size: u64, max_size: Option<u64>) -> Self {
        Self {
            min_size,
            max_size,
            histogram: WindowedHistogram::new(),
        }
    }

    fn contains(&self, size: u64) -> bool {
        size >= self.min_size && self.max_size.is_none_or(|max| size < max)
    }
}

const SLICE_DURATION_MS: u64 = 10_000; // 10 seconds per slice
const MAX_WINDOW_MS: u64 = 120_000; // 120 seconds, the largest supported window
// One spare slice ensures a slice is only recycled after it has fallen
// outside `window_ms + SLICE_DURATION_MS` for the largest supported window.
const NUM_SLICES: usize = (MAX_WINDOW_MS / SLICE_DURATION_MS) as usize + 1;
const NUM_BUCKETS: usize = 17; // 17 buckets covering 1ms to 64s

/// Windowed histogram using lock-free atomic operations.
struct WindowedHistogram {
    slices: Box<[TimeSlice; NUM_SLICES]>,
    current_idx: AtomicUsize,
    last_rotate: AtomicU64,
    /// Monotonic anchor for slice timestamps. Slices store elapsed
    /// milliseconds since this instant, so clock steps cannot move them
    /// backwards.
    start: Instant,
}

impl WindowedHistogram {
    fn new() -> Self {
        let start = Instant::now();
        let now = Self::now_ms_from(start);
        Self {
            slices: Box::new(std::array::from_fn(|index| {
                let start_epoch_ms = if index == 0 { now } else { 0 };
                TimeSlice::new(start_epoch_ms)
            })),
            current_idx: AtomicUsize::new(0),
            last_rotate: AtomicU64::new(now),
            start,
        }
    }

    /// Milliseconds elapsed since this histogram was created.
    ///
    /// The value starts at 1 so that `start_epoch_ms == 0` can exclusively
    /// mark a slice that is hidden from snapshots.
    fn now_ms(&self) -> u64 {
        Self::now_ms_from(self.start)
    }

    fn now_ms_from(start: Instant) -> u64 {
        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        elapsed.saturating_add(1)
    }

    fn record(&self, latency: Duration) {
        self.maybe_rotate();

        let bucket_idx = Self::latency_to_bucket(latency);
        let slice_idx = self.current_idx.load(Ordering::Acquire);

        self.slices[slice_idx].buckets[bucket_idx].fetch_add(1, Ordering::Relaxed);
    }

    fn quantile(&self, q: f64, window: Duration) -> Option<Duration> {
        debug_assert!((0.0..=1.0).contains(&q), "quantile must be in [0, 1]");

        let snapshot = self.snapshot(window);
        let total: u64 = snapshot.iter().sum();

        if total == 0 {
            return None;
        }

        let target = (total as f64 * q).ceil() as u64;
        let mut cumsum = 0u64;

        for (bucket_idx, &count) in snapshot.iter().enumerate() {
            cumsum += count;
            if cumsum >= target {
                return Some(Self::bucket_to_latency(bucket_idx));
            }
        }

        Some(Self::bucket_to_latency(NUM_BUCKETS - 1))
    }

    fn total_samples(&self, window: Duration) -> usize {
        self.snapshot(window).iter().map(|&v| v as usize).sum()
    }

    fn snapshot(&self, window: Duration) -> [u64; NUM_BUCKETS] {
        let mut result = [0u64; NUM_BUCKETS];
        let now_ms = self.now_ms();
        let window_ms = window.as_millis() as u64;

        for slice in self.slices.iter() {
            let start = slice.start_epoch_ms.load(Ordering::Acquire);

            if start > 0 && now_ms.saturating_sub(start) < window_ms + SLICE_DURATION_MS {
                for (i, bucket) in slice.buckets.iter().enumerate() {
                    result[i] += bucket.load(Ordering::Relaxed);
                }
            }
        }

        result
    }

    fn maybe_rotate(&self) {
        let now = self.now_ms();
        let last_rotate = self.last_rotate.load(Ordering::Relaxed);

        // A stale `last_rotate`, for example from a concurrent rotation or a
        // clock that moved backwards, can be newer than `now`. Leave the ring
        // untouched instead of underflowing or moving `last_rotate` backwards.
        let Some(elapsed) = now.checked_sub(last_rotate) else {
            return;
        };
        if elapsed < SLICE_DURATION_MS {
            return;
        }

        if self
            .last_rotate
            .compare_exchange(last_rotate, now, Ordering::Release, Ordering::Relaxed)
            .is_err()
        {
            return;
        }

        self.rotate_slice(now);
    }

    fn rotate_slice(&self, now: u64) {
        let old_idx = self.current_idx.load(Ordering::Acquire);
        let new_idx = (old_idx + 1) % NUM_SLICES;

        let new_slice = &self.slices[new_idx];
        // Hide the slice before clearing it, so a concurrent `snapshot`
        // cannot pair the new timestamp with bucket counts from its previous
        // use.
        new_slice.start_epoch_ms.store(0, Ordering::Release);
        for bucket in &new_slice.buckets {
            bucket.store(0, Ordering::Relaxed);
        }
        new_slice.start_epoch_ms.store(now, Ordering::Release);

        self.current_idx.store(new_idx, Ordering::Release);
    }

    fn latency_to_bucket(latency: Duration) -> usize {
        let ms = latency.as_millis() as u64;

        if ms == 0 {
            return 0;
        }

        let bucket = 64 - ms.leading_zeros();
        (bucket as usize).min(NUM_BUCKETS - 1)
    }

    fn bucket_to_latency(bucket_idx: usize) -> Duration {
        if bucket_idx == 0 {
            Duration::from_millis(1)
        } else if bucket_idx >= NUM_BUCKETS - 1 {
            Duration::from_secs(64)
        } else {
            Duration::from_millis(1u64 << bucket_idx)
        }
    }
}

/// Time slice in the sliding window.
struct TimeSlice {
    // 17 buckets covering 1ms to 64s (logarithmic scale)
    buckets: [AtomicU64; NUM_BUCKETS],
    start_epoch_ms: AtomicU64,
}

impl TimeSlice {
    fn new(start_epoch_ms: u64) -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            start_epoch_ms: AtomicU64::new(start_epoch_ms),
        }
    }
}

#[cfg(test)]
mod executor_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::raw::oio::{Compose, Delete};
    use std::sync::atomic::AtomicBool;

    #[test]
    fn test_latency_to_bucket() {
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_millis(0)),
            0
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_millis(1)),
            1
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_millis(2)),
            2
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_millis(4)),
            3
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_millis(8)),
            4
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_millis(500)),
            9
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_secs(1)),
            10
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_secs(2)),
            11
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_secs(64)),
            16
        );
        assert_eq!(
            WindowedHistogram::latency_to_bucket(Duration::from_secs(1000)),
            16
        );
    }

    #[test]
    fn test_size_bucket_contains() {
        let bucket = SizeBucket::new(0, Some(4096));
        assert!(bucket.contains(0));
        assert!(bucket.contains(4095));
        assert!(!bucket.contains(4096));

        let bucket = SizeBucket::new(4096, None);
        assert!(!bucket.contains(4095));
        assert!(bucket.contains(4096));
        assert!(bucket.contains(u64::MAX));
    }

    #[test]
    fn test_histogram_records_initial_samples() {
        let hist = WindowedHistogram::new();
        let window = Duration::from_secs(60);

        hist.record(Duration::from_millis(10));
        hist.record(Duration::from_millis(20));
        hist.record(Duration::from_millis(30));

        assert_eq!(hist.total_samples(window), 3);
        assert_eq!(hist.quantile(0.5, window), Some(Duration::from_millis(32)));
    }

    #[derive(Debug)]
    struct SlowService;

    impl Service for SlowService {
        type Reader = ();
        type Writer = ();
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("test")
        }

        fn capability(&self) -> Capability {
            Capability::new()
                .with_stat(true)
                .with_restore(true)
                .with_create_dir(true)
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn stat(&self, _: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
            let delay = match path {
                "slow" => Duration::from_secs(1),
                "healthy" => Duration::from_millis(900),
                _ => Duration::ZERO,
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            Ok(RpStat::new(MetadataBuilder::file(0).build()))
        }

        async fn restore(
            &self,
            _: &OperationContext,
            path: &str,
            _: OpRestore,
        ) -> Result<RpRestore> {
            if path == "slow" {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Ok(RpRestore::new())
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            path: &str,
            _: OpCreateDir,
        ) -> Result<RpCreateDir> {
            if path == "slow/" {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Ok(RpCreateDir::default())
        }

        fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
            unreachable!()
        }

        fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
            unreachable!()
        }

        fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
            unreachable!()
        }

        fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
            unreachable!()
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
            unreachable!()
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> Result<RpRename> {
            unreachable!()
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            unreachable!()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_create_dir_samples_do_not_cancel_healthy_stat() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.9)
            .min_samples(5)
            .min_deadline(Duration::from_millis(1))
            .max_deadline(Duration::from_secs(30))
            .build();
        let op = Operator::from_parts(OperationContext::default(), Arc::new(SlowService))
            .layer(layer.clone());

        // `std::time::Instant` does not follow the paused Tokio clock, so seed
        // the stat baseline directly instead of sleeping in the stub.
        for millis in [480, 490, 500, 1200, 1400] {
            layer
                .stats
                .stats_for(Operation::Stat)
                .record(None, Duration::from_millis(millis));
        }

        for _ in 0..5 {
            op.create_dir("dir/").await.unwrap();
        }

        let window = layer.config.window;
        assert_eq!(
            layer
                .stats
                .stats_for(Operation::Stat)
                .total_samples(None, window),
            5,
            "create_dir must not record samples in the stat histogram"
        );
        assert_eq!(
            layer
                .stats
                .stats_for(Operation::CreateDir)
                .total_samples(None, window),
            5
        );

        // P50 with the configured safety factor falls between the two request latencies.
        assert!(op.stat("slow").await.unwrap_err().is_temporary());
        op.stat("healthy")
            .await
            .expect("healthy stat must not be cancelled by create_dir samples");
    }

    #[tokio::test(start_paused = true)]
    async fn test_stat_samples_do_not_cancel_create_dir() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.0)
            .min_samples(5)
            .min_deadline(Duration::from_millis(1))
            .max_deadline(Duration::from_secs(30))
            .build();
        let op =
            Operator::from_parts(OperationContext::default(), Arc::new(SlowService)).layer(layer);

        for _ in 0..5 {
            op.stat("fast").await.unwrap();
        }

        op.create_dir("slow/")
            .await
            .expect("create_dir must not be cancelled by stat samples");
    }

    #[tokio::test(start_paused = true)]
    async fn test_tail_cut_cancels_after_initial_samples_on_another_operator() {
        let layer = TailCutLayer::builder()
            .min_samples(5)
            .max_deadline(Duration::from_millis(500))
            .build();
        let other = Operator::from_parts(OperationContext::default(), Arc::new(SlowService))
            .layer(layer.clone());
        let op =
            Operator::from_parts(OperationContext::default(), Arc::new(SlowService)).layer(layer);

        for _ in 0..5 {
            op.stat("fast").await.unwrap();
        }

        let err = other
            .stat("slow")
            .await
            .expect_err("tail cut must cancel the slow stat");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "cancelled by tail cut");
        assert!(err.is_temporary());
    }

    #[tokio::test(start_paused = true)]
    async fn test_tail_cut_cancels_slow_restore() {
        let layer = TailCutLayer::builder()
            .min_samples(5)
            .max_deadline(Duration::from_millis(500))
            .build();
        let op =
            Operator::from_parts(OperationContext::default(), Arc::new(SlowService)).layer(layer);

        for _ in 0..5 {
            op.restore("fast").await.unwrap();
        }

        let err = op
            .restore("slow")
            .await
            .expect_err("tail cut must cancel the slow restore");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "cancelled by tail cut");
        assert!(err.is_temporary());
    }

    #[test]
    fn test_tail_cut_layer_build_sets_max_deadline_first() {
        let layer = TailCutLayer::builder()
            .max_deadline(Duration::from_millis(200))
            .min_deadline(Duration::from_millis(50))
            .build();

        assert_eq!(layer.config.min_deadline, Duration::from_millis(50));
        assert_eq!(layer.config.max_deadline, Duration::from_millis(200));
    }

    #[test]
    #[should_panic(expected = "min_deadline")]
    fn test_tail_cut_layer_build_rejects_inverted_deadlines() {
        TailCutLayer::builder()
            .min_deadline(Duration::from_secs(1))
            .max_deadline(Duration::from_millis(500))
            .build();
    }

    #[test]
    fn test_tail_cut_layer_build_accepts_equal_deadlines() {
        let deadline = Duration::from_secs(31);
        let layer = TailCutLayer::builder()
            .min_deadline(deadline)
            .max_deadline(deadline)
            .build();

        assert_eq!(layer.config.min_deadline, deadline);
        assert_eq!(layer.config.max_deadline, deadline);
    }

    #[test]
    fn test_each_operation_has_its_own_stats() {
        let layer = TailCutLayer::new();
        let keys = [
            Operation::CreateDir.into(),
            Operation::Read.into(),
            Operation::Write.into(),
            Operation::Copy.into(),
            Operation::Compose.into(),
            Operation::Rename.into(),
            Operation::Restore.into(),
            Operation::Stat.into(),
            Operation::Delete.into(),
            Operation::List.into(),
            Operation::Presign.into(),
            StatKey::ReadOpen,
            StatKey::ReadStream,
        ];

        let window = Duration::from_secs(60);
        for key in keys {
            let stats = layer.stats.stats_for(key);
            assert_eq!(
                stats.total_samples(None, window),
                0,
                "unexpected sample for {key:?}"
            );
            stats.record(None, Duration::from_millis(1));
            assert_eq!(stats.total_samples(None, window), 1);
        }
    }

    /// A deleter whose `delete()` either yields once like a one-shot network
    /// call or stays pending forever, for exercising the tail-cut deadline
    /// deterministically.
    struct StubDeleter {
        hang: bool,
    }

    impl oio::Delete for StubDeleter {
        async fn delete(&mut self, _: &str, _: OpDelete) -> Result<()> {
            if self.hang {
                std::future::pending::<Result<()>>().await
            } else {
                tokio::task::yield_now().await;
                Ok(())
            }
        }

        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    /// A deleter that buffers `delete()` calls synchronously like
    /// `BatchDeleter` and only performs async work in `close()`.
    struct BufferedDeleter {
        buffered: usize,
    }

    impl oio::Delete for BufferedDeleter {
        async fn delete(&mut self, _: &str, _: OpDelete) -> Result<()> {
            self.buffered += 1;
            Ok(())
        }

        async fn close(&mut self) -> Result<()> {
            if self.buffered == 0 {
                return Ok(());
            }
            self.buffered = 0;
            tokio::task::yield_now().await;
            Ok(())
        }
    }

    /// A composer that buffers `compose()` calls synchronously like
    /// `GcsComposer` and only performs async work in `close()`.
    struct BufferedComposer {
        buffered: usize,
    }

    impl oio::Compose for BufferedComposer {
        async fn compose(&mut self, _: &str, _: OpRead) -> Result<()> {
            self.buffered += 1;
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            if self.buffered == 0 {
                return Ok(MetadataBuilder::file(0).build());
            }
            self.buffered = 0;
            tokio::task::yield_now().await;
            Ok(MetadataBuilder::file(0).build())
        }
    }

    fn test_deleter(
        layer: &TailCutLayer,
        inner: impl oio::Delete + 'static,
    ) -> TailCutWrapper<oio::Deleter> {
        TailCutWrapper::new(
            Box::new(inner) as oio::Deleter,
            layer.config.clone(),
            layer.stats.clone(),
            Executor::with(()),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn test_delete_cancelled_by_io_deadline() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.0)
            .min_samples(1)
            .min_deadline(Duration::from_secs(1))
            .build();

        // Warm up the Delete estimator with a fast sample so the deadline
        // becomes active.
        let mut warm = test_deleter(&layer, StubDeleter { hang: false });
        warm.delete("warmup", OpDelete::new()).await.unwrap();

        // A deleter whose `delete()` never resolves must be cut by the
        // deadline instead of hanging.
        let mut hung = test_deleter(&layer, StubDeleter { hang: true });
        let err = hung
            .delete("test", OpDelete::new())
            .await
            .expect_err("hung delete must be cancelled by tail cut");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        assert!(err.to_string().contains("io cancelled by tail cut"));
    }

    #[tokio::test(start_paused = true)]
    async fn test_delete_records_latency_samples() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.0)
            .min_samples(1)
            .min_deadline(Duration::from_secs(1))
            .build();
        let mut deleter = test_deleter(&layer, StubDeleter { hang: false });

        deleter.delete("test", OpDelete::new()).await.unwrap();

        let samples = layer
            .stats
            .stats_for(Operation::Delete)
            .total_samples(None, layer.config.window);
        assert_eq!(samples, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_buffered_delete_skips_synchronous_samples() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.0)
            .min_samples(1)
            .min_deadline(Duration::from_secs(1))
            .build();
        let stats = layer.stats.stats_for(Operation::Delete);

        let mut deleter = test_deleter(&layer, BufferedDeleter { buffered: 0 });

        // Synchronous buffer pushes must not feed the estimator: on a real
        // batch deleter hundreds of these run before the first HTTP request,
        // which would pass `min_samples` and collapse the deadline.
        for i in 0..250 {
            deleter
                .delete(&format!("file-{i}"), OpDelete::new())
                .await
                .unwrap();
        }
        assert_eq!(stats.total_samples(None, layer.config.window), 0);
        assert!(deleter.calculate_deadline(Operation::Delete).is_none());

        // The real async flush still counts as a sample.
        deleter.close().await.unwrap();
        assert_eq!(stats.total_samples(None, layer.config.window), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn test_buffered_compose_skips_synchronous_samples() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.0)
            .min_samples(1)
            .min_deadline(Duration::from_secs(1))
            .build();
        let stats = layer.stats.stats_for(Operation::Compose);

        let mut composer = TailCutWrapper::new(
            Box::new(BufferedComposer { buffered: 0 }) as oio::Composer,
            layer.config.clone(),
            layer.stats.clone(),
            Executor::with(()),
        );

        for i in 0..32 {
            composer
                .compose(&format!("src-{i}"), OpRead::new())
                .await
                .unwrap();
        }
        assert_eq!(stats.total_samples(None, layer.config.window), 0);

        composer.close().await.unwrap();
        assert_eq!(stats.total_samples(None, layer.config.window), 1);
    }

    #[test]
    fn test_maybe_rotate_tolerates_last_rotate_in_the_future() {
        let hist = WindowedHistogram::new();
        let ahead = hist.now_ms() + SLICE_DURATION_MS;
        hist.last_rotate.store(ahead, Ordering::Relaxed);

        let current = hist.current_idx.load(Ordering::Acquire);
        hist.record(Duration::from_millis(1));

        assert_eq!(
            hist.current_idx.load(Ordering::Acquire),
            current,
            "a local or concurrent clock step must not rotate the ring"
        );
        assert_eq!(
            hist.last_rotate.load(Ordering::Acquire),
            ahead,
            "a local or concurrent clock step must not move last_rotate backwards"
        );
        assert_eq!(hist.total_samples(Duration::from_secs(60)), 1);
    }

    #[test]
    fn test_ring_buffer_covers_maximum_window_plus_one_slice() {
        assert!(
            NUM_SLICES as u64 * SLICE_DURATION_MS >= MAX_WINDOW_MS + SLICE_DURATION_MS,
            "the recycled slice must fall outside window_ms + SLICE_DURATION_MS"
        );
    }

    #[test]
    fn test_active_slice_epoch_does_not_collide_with_hidden_sentinel() {
        let hist = WindowedHistogram::new();
        let current = hist.current_idx.load(Ordering::Acquire);

        assert!(
            hist.slices[current].start_epoch_ms.load(Ordering::Acquire) >= 1,
            "an active slice must never use the hidden sentinel 0"
        );

        let hidden = (current + 1) % NUM_SLICES;
        assert_eq!(
            hist.slices[hidden].start_epoch_ms.load(Ordering::Acquire),
            0
        );
        hist.slices[hidden].buckets[0].store(7, Ordering::Relaxed);
        assert_eq!(
            hist.total_samples(Duration::from_secs(120)),
            0,
            "a hidden slice must stay out of snapshots"
        );
    }

    #[test]
    fn test_rotation_hides_slice_before_clearing_buckets() {
        const STALE: u64 = 1_000_000;
        const ROUNDS: usize = 2_000;

        let hist = Arc::new(WindowedHistogram::new());
        let pause = Arc::new(AtomicBool::new(false));
        let paused = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));

        let observer = {
            let hist = hist.clone();
            let pause = pause.clone();
            let paused = paused.clone();
            let stop = stop.clone();
            let finished = finished.clone();

            std::thread::spawn(move || {
                let mut observed_stale = false;
                loop {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    if pause.load(Ordering::Acquire) {
                        paused.store(true, Ordering::Release);
                        while pause.load(Ordering::Acquire) && !stop.load(Ordering::Acquire) {
                            std::hint::spin_loop();
                        }
                        paused.store(false, Ordering::Release);
                        continue;
                    }

                    let snapshot = hist.snapshot(Duration::from_secs(120));
                    if snapshot.iter().any(|&count| count >= STALE) {
                        observed_stale = true;
                        break;
                    }
                }
                finished.store(true, Ordering::Release);
                observed_stale
            })
        };

        for _ in 0..ROUNDS {
            if finished.load(Ordering::Acquire) {
                break;
            }

            pause.store(true, Ordering::Release);
            while !paused.load(Ordering::Acquire) && !finished.load(Ordering::Acquire) {
                std::hint::spin_loop();
            }
            if finished.load(Ordering::Acquire) {
                break;
            }

            // Reset every slice while the observer is quiescent, so preparing
            // the next target can never race with a snapshot.
            for slice in hist.slices.iter() {
                slice.start_epoch_ms.store(0, Ordering::Release);
                for bucket in &slice.buckets {
                    bucket.store(0, Ordering::Relaxed);
                }
            }

            pause.store(false, Ordering::Release);
            while paused.load(Ordering::Acquire) && !finished.load(Ordering::Acquire) {
                std::hint::spin_loop();
            }
            if finished.load(Ordering::Acquire) {
                break;
            }

            for _ in 0..(NUM_SLICES - 1) {
                let next = (hist.current_idx.load(Ordering::Acquire) + 1) % NUM_SLICES;
                for bucket in &hist.slices[next].buckets {
                    bucket.store(STALE, Ordering::Relaxed);
                }

                hist.rotate_slice(hist.now_ms());
            }
        }

        stop.store(true, Ordering::Release);
        pause.store(true, Ordering::Release);
        while !finished.load(Ordering::Acquire) {
            std::hint::spin_loop();
        }

        let observed_stale = observer.join().unwrap();
        assert!(
            !observed_stale,
            "snapshot observed bucket counts from a slice being reused"
        );
    }

    /// A paginated lister that serves `page_entries` buffered entries
    /// synchronously after each async page fetch.
    struct AsyncPageList {
        page_entries: usize,
        pages: usize,
        delay: Duration,
        fetched: AtomicUsize,
    }

    impl oio::PageList for AsyncPageList {
        async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
            let page = self.fetched.fetch_add(1, Ordering::Relaxed);
            if page >= self.pages {
                ctx.done = true;
                return Ok(());
            }

            tokio::time::sleep(self.delay).await;

            for index in 0..self.page_entries {
                let path = format!("page-{page}/entry-{index}");
                ctx.entries
                    .push_back(oio::Entry::new(&path, MetadataBuilder::file(0).build()));
            }
            ctx.done = page + 1 >= self.pages;
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_list_buffered_entries_do_not_flood_samples() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.0)
            .min_samples(10)
            .min_deadline(Duration::from_millis(10))
            .max_deadline(Duration::from_secs(1))
            .build();
        let stats = layer.stats.stats_for(Operation::List);

        let lister = oio::PageLister::new(AsyncPageList {
            page_entries: 250,
            pages: 2,
            delay: Duration::from_millis(25),
            fetched: AtomicUsize::new(0),
        });
        let mut lister = TailCutWrapper::new(
            Box::new(lister) as oio::Lister,
            layer.config.clone(),
            layer.stats.clone(),
            Executor::with(()),
        );

        let mut entries = 0;
        while oio::List::next(&mut lister)
            .await
            .expect("the second page must not be cancelled")
            .is_some()
        {
            entries += 1;
        }

        assert_eq!(entries, 500);
        assert_eq!(
            stats.total_samples(None, layer.config.window),
            2,
            "only the two async page fetches should be sampled"
        );
    }

    /// A one-shot writer whose only real I/O happens in `close`.
    struct SlowOneShotWrite {
        delay: Duration,
    }

    impl oio::OneShotWrite for SlowOneShotWrite {
        async fn write_once(&self, _: Buffer) -> Result<Metadata> {
            tokio::time::sleep(self.delay).await;
            Ok(MetadataBuilder::file(0).build())
        }
    }

    #[tokio::test]
    async fn test_buffered_write_skips_synchronous_samples() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.0)
            .min_samples(1)
            .min_deadline(Duration::from_millis(10))
            .max_deadline(Duration::from_secs(1))
            .build();
        let stats = layer.stats.stats_for(Operation::Write);

        let writer = oio::OneShotWriter::new(SlowOneShotWrite {
            delay: Duration::from_millis(25),
        });
        let mut writer = TailCutWrapper::new(
            Box::new(writer) as oio::Writer,
            layer.config.clone(),
            layer.stats.clone(),
            Executor::with(()),
        );

        oio::Write::write(&mut writer, Buffer::from("hello"))
            .await
            .unwrap();

        oio::Write::close(&mut writer)
            .await
            .expect("the healthy close must not be cancelled by a buffered write");
        assert_eq!(
            stats.total_samples(None, layer.config.window),
            1,
            "only the async close should be sampled"
        );
    }

    /// A read stream that serves buffered chunks synchronously before one
    /// async chunk.
    struct MixedReadStream {
        buffered_chunks: usize,
        delay: Duration,
    }

    impl oio::ReadStream for MixedReadStream {
        async fn read(&mut self) -> Result<Buffer> {
            if self.buffered_chunks > 0 {
                self.buffered_chunks -= 1;
                return Ok(Buffer::from("chunk"));
            }

            tokio::time::sleep(self.delay).await;
            Ok(Buffer::new())
        }
    }

    #[tokio::test]
    async fn test_buffered_read_stream_chunks_do_not_flood_samples() {
        let layer = TailCutLayer::builder()
            .percentile(50)
            .safety_factor(1.0)
            .min_samples(1)
            .min_deadline(Duration::from_millis(10))
            .max_deadline(Duration::from_secs(1))
            .build();
        let stream_stats = layer.stats.stats_for(StatKey::ReadStream);
        let read_stats = layer.stats.stats_for(Operation::Read);

        let mut stream = TailCutWrapper::new(
            MixedReadStream {
                buffered_chunks: 2,
                delay: Duration::from_millis(25),
            },
            layer.config.clone(),
            layer.stats.clone(),
            Executor::with(()),
        );

        for _ in 0..2 {
            let chunk = oio::ReadStream::read(&mut stream).await.unwrap();
            assert_eq!(chunk.len(), 5);
        }

        let eof = oio::ReadStream::read(&mut stream)
            .await
            .expect("the healthy read must not be cancelled by buffered chunks");
        assert!(eof.is_empty());
        assert_eq!(
            stream_stats.total_samples(None, layer.config.window),
            1,
            "only the async read should be sampled"
        );
        assert_eq!(
            read_stats.total_samples(None, layer.config.window),
            0,
            "stream chunks must not pollute range read stats"
        );
    }

    struct ChunkedAsyncStream {
        remaining: usize,
        chunk_delay: Duration,
    }

    impl oio::ReadStream for ChunkedAsyncStream {
        async fn read(&mut self) -> Result<Buffer> {
            if self.remaining == 0 {
                return Ok(Buffer::new());
            }
            self.remaining -= 1;
            tokio::time::sleep(self.chunk_delay).await;
            Ok(Buffer::from(vec![0u8; 16 * 1024]))
        }
    }

    struct SplitLatencyReader {
        open_delay: Duration,
        chunk_delay: Duration,
        chunks: usize,
        read_delay: Duration,
    }

    impl oio::Read for SplitLatencyReader {
        async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            tokio::time::sleep(self.open_delay).await;
            Ok((
                RpRead::default(),
                Box::new(ChunkedAsyncStream {
                    remaining: self.chunks,
                    chunk_delay: self.chunk_delay,
                }),
            ))
        }

        async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
            tokio::time::sleep(self.read_delay).await;
            Ok((RpRead::default(), Buffer::from("ok")))
        }
    }

    #[tokio::test]
    async fn test_streaming_read_chunks_do_not_cancel_full_range_read_or_open() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let layer = TailCutLayer::builder()
                .percentile(95)
                .safety_factor(1.0)
                .min_samples(10)
                .min_deadline(Duration::from_millis(20))
                .max_deadline(Duration::from_secs(5))
                .build();

            let range = BytesRange::new(0, Some(32 * 1024 * 1024));
            let fast_open_reader = TailCutWrapper::new(
                SplitLatencyReader {
                    open_delay: Duration::from_millis(1),
                    chunk_delay: Duration::from_millis(1),
                    chunks: 20,
                    read_delay: Duration::from_millis(80),
                },
                layer.config.clone(),
                layer.stats.clone(),
                Executor::with(()),
            );

            let (_, mut stream) = oio::Read::open(&fast_open_reader, range).await.unwrap();
            for _ in 0..20 {
                let chunk = stream.read_dyn().await.unwrap();
                assert_eq!(chunk.len(), 16 * 1024);
            }

            let window = layer.config.window;
            assert_eq!(
                layer
                    .stats
                    .stats_for(StatKey::ReadOpen)
                    .total_samples(None, window),
                1
            );
            assert_eq!(
                layer
                    .stats
                    .stats_for(StatKey::ReadStream)
                    .total_samples(None, window),
                20
            );
            assert_eq!(
                layer
                    .stats
                    .stats_for(Operation::Read)
                    .total_samples(range.size(), window),
                0
            );

            // Fast per-chunk reads must not collapse the deadline of full-range `Read::read`.
            oio::Read::read(&fast_open_reader, range)
                .await
                .expect("healthy full-range read must not be cancelled by stream chunk samples");
            assert_eq!(
                layer
                    .stats
                    .stats_for(Operation::Read)
                    .total_samples(range.size(), window),
                1
            );

            // Fast per-chunk reads must also not collapse the deadline of `Read::open`.
            let slow_open_reader = TailCutWrapper::new(
                SplitLatencyReader {
                    open_delay: Duration::from_millis(80),
                    chunk_delay: Duration::from_millis(1),
                    chunks: 0,
                    read_delay: Duration::from_millis(1),
                },
                layer.config.clone(),
                layer.stats.clone(),
                Executor::with(()),
            );
            oio::Read::open(&slow_open_reader, range)
                .await
                .expect("healthy read open must not be cancelled by stream chunk samples");
            assert_eq!(
                layer
                    .stats
                    .stats_for(StatKey::ReadOpen)
                    .total_samples(None, window),
                2
            );
        })
        .await
        .expect("test should not hang");
    }

    #[tokio::test]
    async fn test_read_open_and_stream_tail_cut_errors_report_read_operation() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let layer = TailCutLayer::builder()
                .percentile(95)
                .safety_factor(1.0)
                .min_samples(1)
                .min_deadline(Duration::from_millis(20))
                .max_deadline(Duration::from_secs(5))
                .build();

            let range = BytesRange::new(0, Some(16 * 1024));
            let fast_reader = TailCutWrapper::new(
                SplitLatencyReader {
                    open_delay: Duration::from_millis(1),
                    chunk_delay: Duration::from_millis(1),
                    chunks: 1,
                    read_delay: Duration::from_millis(1),
                },
                layer.config.clone(),
                layer.stats.clone(),
                Executor::with(()),
            );

            let (_, mut fast_stream) = oio::Read::open(&fast_reader, range).await.unwrap();
            let chunk = fast_stream.read_dyn().await.unwrap();
            assert_eq!(chunk.len(), 16 * 1024);

            let slow_open_reader = TailCutWrapper::new(
                SplitLatencyReader {
                    open_delay: Duration::from_millis(80),
                    chunk_delay: Duration::from_millis(1),
                    chunks: 0,
                    read_delay: Duration::from_millis(1),
                },
                layer.config.clone(),
                layer.stats.clone(),
                Executor::with(()),
            );
            let open_err = match oio::Read::open(&slow_open_reader, range).await {
                Ok(_) => panic!("slow Read::open must be cancelled by tail cut"),
                Err(err) => err,
            };
            assert_eq!(open_err.kind(), ErrorKind::Unexpected);
            assert!(open_err.is_temporary());
            assert!(open_err.to_string().contains("at read"));
            assert!(open_err.to_string().contains("io cancelled by tail cut"));

            let slow_stream_reader = TailCutWrapper::new(
                SplitLatencyReader {
                    open_delay: Duration::from_millis(1),
                    chunk_delay: Duration::from_millis(80),
                    chunks: 1,
                    read_delay: Duration::from_millis(1),
                },
                layer.config.clone(),
                layer.stats.clone(),
                Executor::with(()),
            );
            let (_, mut slow_stream) = oio::Read::open(&slow_stream_reader, range).await.unwrap();
            let stream_err = slow_stream
                .read_dyn()
                .await
                .expect_err("slow ReadStream::read must be cancelled by tail cut");
            assert_eq!(stream_err.kind(), ErrorKind::Unexpected);
            assert!(stream_err.is_temporary());
            assert!(stream_err.to_string().contains("at read"));
            assert!(stream_err.to_string().contains("io cancelled by tail cut"));
        })
        .await
        .expect("test should not hang");
    }

    struct SizeSensitiveWriter {
        small_delay: Duration,
        large_delay: Duration,
    }

    impl oio::Write for SizeSensitiveWriter {
        async fn write(&mut self, bs: Buffer) -> Result<()> {
            let delay = if bs.len() <= 4 * 1024 {
                self.small_delay
            } else {
                self.large_delay
            };
            tokio::time::sleep(delay).await;
            Ok(())
        }

        async fn copy_from(&mut self, _: &str, _: OpRead, range: BytesRange) -> Result<()> {
            let delay = if range.size().is_some_and(|s| s <= 4 * 1024) {
                self.small_delay
            } else {
                self.large_delay
            };
            tokio::time::sleep(delay).await;
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            Ok(MetadataBuilder::file(0).build())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_small_writes_do_not_cancel_large_write_or_copy_from() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let layer = TailCutLayer::builder()
                .percentile(95)
                .safety_factor(1.0)
                .min_samples(10)
                .min_deadline(Duration::from_millis(20))
                .max_deadline(Duration::from_secs(5))
                .build();

            let mut writer = TailCutWrapper::new(
                SizeSensitiveWriter {
                    small_delay: Duration::from_millis(1),
                    large_delay: Duration::from_millis(80),
                },
                layer.config.clone(),
                layer.stats.clone(),
                Executor::with(()),
            );

            let small_size = 1024u64;
            let large_size = 2 * 1024 * 1024u64;

            for _ in 0..15 {
                oio::Write::write(&mut writer, Buffer::from(vec![0u8; small_size as usize]))
                    .await
                    .unwrap();
            }

            let stats = layer.stats.stats_for(Operation::Write);
            let window = layer.config.window;
            assert_eq!(stats.total_samples(Some(small_size), window), 15);
            assert_eq!(stats.total_samples(Some(large_size), window), 0);
            assert_eq!(stats.total_samples(None, window), 0);

            oio::Write::write(&mut writer, Buffer::from(vec![0u8; large_size as usize]))
                .await
                .expect("large write must not be cancelled by small write samples");
            assert_eq!(stats.total_samples(Some(large_size), window), 1);

            oio::Write::copy_from(
                &mut writer,
                "src",
                OpRead::new(),
                BytesRange::new(0, Some(large_size)),
            )
            .await
            .expect("large copy_from must not be cancelled by small write samples");
            assert_eq!(stats.total_samples(Some(large_size), window), 2);
            assert_eq!(stats.total_samples(None, window), 0);
        })
        .await
        .expect("test should not hang");
    }
}
