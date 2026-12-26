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

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures::future::{Either, select};
use futures::stream::{FuturesUnordered, StreamExt};
use http::StatusCode;
use opendal_core::raw::*;
use opendal_core::*;

mod policy;

use policy::{AdaptiveConfig, BudgetConfig, HedgeKey, HedgePolicy, MAX_WINDOW_MS, monotonic_now};

const DEFAULT_ADAPTIVE_PERCENTILE: u8 = 95;
const DEFAULT_ADAPTIVE_WINDOW: Duration = Duration::from_secs(60);
const DEFAULT_ADAPTIVE_MIN_SAMPLES: usize = 64;
const DEFAULT_ADAPTIVE_MIN_DELAY: Duration = Duration::from_millis(10);
const DEFAULT_ADAPTIVE_MAX_DELAY: Duration = Duration::from_secs(5);
const DEFAULT_BUDGET_RATIO: f64 = 0.05;
const DEFAULT_BUDGET_BURST: u32 = 10;

/// Register the `hedge` layer with an operator registry.
///
/// Set options under `layer.hedge.*`:
/// - `delay`, `stat_delay`, and `read_delay` accept nonnegative durations such as
///   `0ms`, `500ms`, or `PT1S`.
/// - `max_hedges` accepts a nonnegative integer. Zero disables hedging.
/// - `hedge_stat` and `hedge_read` accept `true`, `false`, `on`, and `off`,
///   ignoring ASCII case.
/// - `adaptive` (`true`/`false`/`on`/`off`) enables adaptive latency-percentile
///   delays; setting any `adaptive_*` option also enables it unless `adaptive=false`.
/// - `adaptive_percentile` (`50..=99`), `adaptive_window` (positive duration up
///   to `120s`), `adaptive_min_samples` (`>= 1`), `adaptive_min_delay`, and
///   `adaptive_max_delay` tune adaptive delay calculation.
/// - `budget_ratio` (finite number in `(0.0, 1.0]`) and `budget_burst` (`>= 1`)
///   cap extra hedge request amplification.
/// - `throttle_cooldown` accepts a nonnegative duration (`0ms` disables
///   suppression; positive durations pause new hedges after backend HTTP 429/503
///   or [`ErrorKind::RateLimited`] signals).
///
/// Omitted options use the defaults from [`HedgeLayer::builder`].
pub fn register_hedge_layer(registry: &OperatorRegistry) {
    registry.register_layer("hedge", |options| {
        let mut builder = HedgeLayer::builder();
        let parse_duration = |option, value: &str| {
            signed_to_duration(value).map_err(|_| {
                Error::new(ErrorKind::ConfigInvalid, "expected a nonnegative duration")
                    .with_context("option", option)
            })
        };
        let parse_bool = |option, value: &str| match value.to_ascii_lowercase().as_str() {
            "true" | "on" => Ok(true),
            "false" | "off" => Ok(false),
            _ => Err(
                Error::new(ErrorKind::ConfigInvalid, "expected true, false, on, or off")
                    .with_context("option", option),
            ),
        };

        if let Some(value) = options.get("delay") {
            builder = builder.delay(parse_duration("delay", value)?);
        }
        if let Some(value) = options.get("stat_delay") {
            builder = builder.stat_delay(parse_duration("stat_delay", value)?);
        }
        if let Some(value) = options.get("read_delay") {
            builder = builder.read_delay(parse_duration("read_delay", value)?);
        }
        if let Some(value) = options.get("max_hedges") {
            builder = builder.max_hedges(value.parse().map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "max_hedges must be a nonnegative integer",
                )
            })?);
        }
        if let Some(value) = options.get("hedge_stat") {
            builder = builder.hedge_stat(parse_bool("hedge_stat", value)?);
        }
        if let Some(value) = options.get("hedge_read") {
            builder = builder.hedge_read(parse_bool("hedge_read", value)?);
        }
        if let Some(value) = options.get("adaptive") {
            builder = builder.adaptive(parse_bool("adaptive", value)?);
        }
        if let Some(value) = options.get("adaptive_percentile") {
            builder = builder.adaptive_percentile(value.parse().map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "adaptive_percentile must be an integer between 50 and 99",
                )
                .with_context("option", "adaptive_percentile")
            })?);
        }
        if let Some(value) = options.get("adaptive_window") {
            builder = builder.adaptive_window(parse_duration("adaptive_window", value)?);
        }
        if let Some(value) = options.get("adaptive_min_samples") {
            builder = builder.adaptive_min_samples(value.parse().map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "adaptive_min_samples must be a positive integer",
                )
                .with_context("option", "adaptive_min_samples")
            })?);
        }
        if let Some(value) = options.get("adaptive_min_delay") {
            builder = builder.adaptive_min_delay(parse_duration("adaptive_min_delay", value)?);
        }
        if let Some(value) = options.get("adaptive_max_delay") {
            builder = builder.adaptive_max_delay(parse_duration("adaptive_max_delay", value)?);
        }
        if let Some(value) = options.get("budget_ratio") {
            builder = builder.budget_ratio(value.parse().map_err(|_| {
                Error::new(ErrorKind::ConfigInvalid, "budget_ratio must be a number")
                    .with_context("option", "budget_ratio")
            })?);
        }
        if let Some(value) = options.get("budget_burst") {
            builder = builder.budget_burst(value.parse().map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "budget_burst must be a positive integer",
                )
                .with_context("option", "budget_burst")
            })?);
        }
        if let Some(value) = options.get("throttle_cooldown") {
            builder = builder.throttle_cooldown(parse_duration("throttle_cooldown", value)?);
        }

        builder.build()
    });
}

/// Builder for [`HedgeLayer`] with optional adaptive delay, ratio token-bucket
/// budget, and backend throttle suppression.
///
/// Use [`HedgeLayer::builder`] to construct a builder, configure options in any
/// order, and call [`Self::build`] to validate and create a [`HedgeLayer`].
///
/// ```no_run
/// use std::time::Duration;
///
/// use opendal_core::{Operator, Result, services};
/// use opendal_layer_hedge::HedgeLayer;
/// use opendal_layer_retry::RetryLayer;
/// use opendal_layer_timeout::TimeoutLayer;
///
/// fn build_operator() -> Result<Operator> {
///     let hedge = HedgeLayer::builder()
///         .delay(Duration::from_millis(500))
///         .adaptive_percentile(95)
///         .budget_ratio(0.05)
///         .throttle_cooldown(Duration::from_secs(10))
///         .build()?;
///     Ok(Operator::new(services::Memory::default())?
///         .layer(hedge)
///         .layer(TimeoutLayer::new())
///         .layer(RetryLayer::new()))
/// }
/// ```
#[derive(Clone, Debug)]
pub struct HedgeLayerBuilder {
    delay: Duration,
    stat_delay: Option<Duration>,
    read_delay: Option<Duration>,
    max_hedges: usize,
    hedge_stat: bool,
    hedge_read: bool,
    adaptive: Option<bool>,
    adaptive_percentile: Option<u8>,
    adaptive_window: Option<Duration>,
    adaptive_min_samples: Option<usize>,
    adaptive_min_delay: Option<Duration>,
    adaptive_max_delay: Option<Duration>,
    budget_ratio: Option<f64>,
    budget_burst: Option<u32>,
    throttle_cooldown: Option<Duration>,
}

impl Default for HedgeLayerBuilder {
    fn default() -> Self {
        Self {
            delay: Duration::from_secs(5),
            stat_delay: None,
            read_delay: None,
            max_hedges: 1,
            hedge_stat: true,
            hedge_read: true,
            adaptive: None,
            adaptive_percentile: None,
            adaptive_window: None,
            adaptive_min_samples: None,
            adaptive_min_delay: None,
            adaptive_max_delay: None,
            budget_ratio: None,
            budget_burst: None,
            throttle_cooldown: None,
        }
    }
}

impl HedgeLayerBuilder {
    /// Create a new [`HedgeLayerBuilder`] with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the static fallback delay between attempts for both operations. Defaults to `5s`.
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Override the static fallback delay between `stat` attempts.
    pub fn stat_delay(mut self, delay: Duration) -> Self {
        self.stat_delay = Some(delay);
        self
    }

    /// Override the static fallback delay between attempts to open or read a byte range.
    pub fn read_delay(mut self, delay: Duration) -> Self {
        self.read_delay = Some(delay);
        self
    }

    /// Set the maximum number of additional attempts per request. Defaults to `1`.
    pub fn max_hedges(mut self, max_hedges: usize) -> Self {
        self.max_hedges = max_hedges;
        self
    }

    /// Enable or disable hedging for `stat`. Defaults to `true`.
    pub fn hedge_stat(mut self, enabled: bool) -> Self {
        self.hedge_stat = enabled;
        self
    }

    /// Enable or disable hedging for stream opens and bounded range reads. Defaults to `true`.
    pub fn hedge_read(mut self, enabled: bool) -> Self {
        self.hedge_read = enabled;
        self
    }

    /// Enable or disable adaptive latency-percentile hedge delays.
    ///
    /// Setting any `adaptive_*` option enables adaptive delays implicitly unless
    /// `adaptive(false)` is set explicitly.
    pub fn adaptive(mut self, enabled: bool) -> Self {
        self.adaptive = Some(enabled);
        self
    }

    /// Set the latency percentile (`50..=99`) used for adaptive hedge delays. Defaults to `95`.
    pub fn adaptive_percentile(mut self, percentile: u8) -> Self {
        self.adaptive_percentile = Some(percentile);
        self
    }

    /// Set the sliding window duration (`1ms..=120s`) for adaptive statistics. Defaults to `60s`.
    pub fn adaptive_window(mut self, window: Duration) -> Self {
        self.adaptive_window = Some(window);
        self
    }

    /// Set the minimum samples required per bucket before leaving cold start. Defaults to `64`.
    pub fn adaptive_min_samples(mut self, min_samples: usize) -> Self {
        self.adaptive_min_samples = Some(min_samples);
        self
    }

    /// Set the minimum adaptive hedge delay (floor). Defaults to `10ms`.
    pub fn adaptive_min_delay(mut self, min_delay: Duration) -> Self {
        self.adaptive_min_delay = Some(min_delay);
        self
    }

    /// Set the maximum adaptive hedge delay (ceiling). Defaults to `5s`.
    pub fn adaptive_max_delay(mut self, max_delay: Duration) -> Self {
        self.adaptive_max_delay = Some(max_delay);
        self
    }

    /// Cap steady-state hedge amplification as a fraction of primary requests in `(0.0, 1.0]`.
    ///
    /// Defaults to `0.05` (5%) when [`Self::budget_burst`] is set without a ratio.
    pub fn budget_ratio(mut self, max_ratio: f64) -> Self {
        self.budget_ratio = Some(max_ratio);
        self
    }

    /// Set the token-bucket burst capacity (`>= 1`) for hedge budgeting.
    ///
    /// Defaults to `10` when [`Self::budget_ratio`] is set without a burst.
    pub fn budget_burst(mut self, burst: u32) -> Self {
        self.budget_burst = Some(burst);
        self
    }

    /// Pause new hedges for at least `cooldown` after observing backend throttling
    /// (`HTTP 429`, `HTTP 503`, `Retry-After`, or [`ErrorKind::RateLimited`]).
    ///
    /// Passing [`Duration::ZERO`] disables throttle suppression.
    pub fn throttle_cooldown(mut self, cooldown: Duration) -> Self {
        self.throttle_cooldown = (!cooldown.is_zero()).then_some(cooldown);
        self
    }

    /// Validate all configured options and build a [`HedgeLayer`].
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] for out-of-range adaptive bounds,
    /// invalid budget parameters, or a throttle cooldown outside the timer range.
    pub fn build(self) -> Result<HedgeLayer> {
        let adaptive_configured = self.adaptive_percentile.is_some()
            || self.adaptive_window.is_some()
            || self.adaptive_min_samples.is_some()
            || self.adaptive_min_delay.is_some()
            || self.adaptive_max_delay.is_some();
        let enable_adaptive = self.adaptive.unwrap_or(adaptive_configured);

        let adaptive = if enable_adaptive || adaptive_configured {
            let cfg = AdaptiveConfig {
                percentile: self
                    .adaptive_percentile
                    .unwrap_or(DEFAULT_ADAPTIVE_PERCENTILE),
                window: self.adaptive_window.unwrap_or(DEFAULT_ADAPTIVE_WINDOW),
                min_samples: self
                    .adaptive_min_samples
                    .unwrap_or(DEFAULT_ADAPTIVE_MIN_SAMPLES),
                min_delay: self
                    .adaptive_min_delay
                    .unwrap_or(DEFAULT_ADAPTIVE_MIN_DELAY),
                max_delay: self
                    .adaptive_max_delay
                    .unwrap_or(DEFAULT_ADAPTIVE_MAX_DELAY),
            };
            if !(50..=99).contains(&cfg.percentile) {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "adaptive_percentile must be between 50 and 99",
                ));
            }
            if cfg.window.is_zero() || cfg.window > Duration::from_millis(MAX_WINDOW_MS) {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "adaptive_window must be greater than zero and at most 120 seconds",
                ));
            }
            if cfg.min_samples == 0 {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "adaptive_min_samples must be at least 1",
                ));
            }
            if cfg.min_delay > cfg.max_delay {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "adaptive_min_delay must be at most adaptive_max_delay",
                ));
            }
            enable_adaptive.then_some(cfg)
        } else {
            None
        };

        let budget = if self.budget_ratio.is_some() || self.budget_burst.is_some() {
            let max_ratio = self.budget_ratio.unwrap_or(DEFAULT_BUDGET_RATIO);
            let burst = self.budget_burst.unwrap_or(DEFAULT_BUDGET_BURST);
            if !max_ratio.is_finite() || max_ratio <= 0.0 || max_ratio > 1.0 {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "budget_ratio must be finite and in (0.0, 1.0]",
                ));
            }
            if burst == 0 {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "budget_burst must be at least 1",
                ));
            }
            Some(BudgetConfig { max_ratio, burst })
        } else {
            None
        };

        if let Some(cooldown) = self.throttle_cooldown
            && monotonic_now().checked_add(cooldown).is_none()
        {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "throttle_cooldown must fit the timer range",
            ));
        }

        let policy = if adaptive.is_some() || budget.is_some() || self.throttle_cooldown.is_some() {
            Some(Arc::new(HedgePolicy::new(
                adaptive,
                budget,
                self.throttle_cooldown,
            )))
        } else {
            None
        };

        Ok(HedgeLayer {
            delay: self.delay,
            stat_delay: self.stat_delay,
            read_delay: self.read_delay,
            max_hedges: self.max_hedges,
            hedge_stat: self.hedge_stat,
            hedge_read: self.hedge_read,
            policy,
        })
    }
}

/// Issues duplicate attempts for slow `stat` and read requests.
///
/// By default the layer hedges both operations after five seconds, with at most
/// one additional attempt per request. Use [`Self::with_max_hedges`] to change
/// the limit or set it to zero to disable hedging and its timers. Use
/// [`Self::without_stat_hedge`] or [`Self::without_read_hedge`] to disable hedging
/// for a single operation. If the context executor provides no timer, a pending
/// attempt that needs a hedge delay returns [`ErrorKind::ConfigInvalid`] on
/// `wasm32-unknown-unknown`. Other targets fall back to Tokio timers.
///
/// For production workloads with shifting latency baselines or throttling risk,
/// use [`Self::builder`] to configure optional safeguards:
/// - Adaptive per-operation, size-bucketed latency-percentile delays (falling
///   back to the static delay during cold start).
/// - A ratio token-bucket budget capping steady-state request amplification.
/// - Throttle suppression pausing new hedges after backend HTTP `429` / `503`
///   (honoring `Retry-After`) or [`ErrorKind::RateLimited`] errors.
///
/// Cloning a configured [`HedgeLayer`] shares its adaptive latency statistics,
/// token budget, and throttle cooldown state across operators.
///
/// A success or an error for which [`Error::is_temporary`] is false ends the
/// race immediately. A temporary error stops new attempts and lets any attempts
/// already in flight finish. If they all fail temporarily, the layer returns the
/// last observed error. If the primary fails before a hedge is in flight, the
/// layer returns that error immediately.
///
/// Each read races the range I/O, including opening a stream. The caller
/// receives the winning response and stream together, and consumes that stream
/// without hedging its chunks. The layer drops pending attempts when it returns
/// or when the caller cancels the operation. Dropping a client-side future
/// may leave the service processing an already submitted request.
///
/// Add this layer before the timeout, retry, and local throttle layers. The
/// timeout then covers the whole race, the outer retry layer can retry a
/// temporary error from it, and local rate-limit errors from outer layers are
/// not mistaken for backend congestion.
///
/// ```no_run
/// use std::time::Duration;
///
/// use opendal_core::{Operator, Result, services};
/// use opendal_layer_hedge::HedgeLayer;
/// use opendal_layer_retry::RetryLayer;
/// use opendal_layer_timeout::TimeoutLayer;
///
/// fn build_operator() -> Result<Operator> {
///     Ok(Operator::new(services::Memory::default())?
///         .layer(HedgeLayer::new().with_delay(Duration::from_millis(500)))
///         .layer(TimeoutLayer::new())
///         .layer(RetryLayer::new()))
/// }
/// ```
#[derive(Clone, Debug)]
pub struct HedgeLayer {
    delay: Duration,
    stat_delay: Option<Duration>,
    read_delay: Option<Duration>,
    max_hedges: usize,
    hedge_stat: bool,
    hedge_read: bool,
    policy: Option<Arc<HedgePolicy>>,
}

impl Default for HedgeLayer {
    fn default() -> Self {
        Self {
            delay: Duration::from_secs(5),
            stat_delay: None,
            read_delay: None,
            max_hedges: 1,
            hedge_stat: true,
            hedge_read: true,
            policy: None,
        }
    }
}

impl HedgeLayer {
    /// Create a new [`HedgeLayer`] with the default static settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a [`HedgeLayerBuilder`] to configure adaptive delays, hedge
    /// budgets, or throttle suppression.
    pub fn builder() -> HedgeLayerBuilder {
        HedgeLayerBuilder::default()
    }

    /// Set the fallback delay between attempts for both operations.
    pub fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Override the delay between `stat` attempts.
    pub fn with_stat_delay(mut self, delay: Duration) -> Self {
        self.stat_delay = Some(delay);
        self
    }

    /// Override the delay between attempts to open or read a byte range.
    pub fn with_read_delay(mut self, delay: Duration) -> Self {
        self.read_delay = Some(delay);
        self
    }

    /// Set the maximum number of additional attempts per request.
    ///
    /// The default is one additional attempt. Zero disables hedging and its
    /// timers. Each additional attempt waits a full delay after the previous
    /// launch, even if the runtime was stalled.
    pub fn with_max_hedges(mut self, max_hedges: usize) -> Self {
        self.max_hedges = max_hedges;
        self
    }

    /// Disable hedging for `stat`.
    pub fn without_stat_hedge(mut self) -> Self {
        self.hedge_stat = false;
        self
    }

    /// Disable hedging for both stream opens and bounded range reads.
    pub fn without_read_hedge(mut self) -> Self {
        self.hedge_read = false;
        self
    }

    fn is_enabled(&self) -> bool {
        self.max_hedges > 0 && (self.hedge_stat || self.hedge_read)
    }
}

impl Layer for HedgeLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        if !self.is_enabled() {
            return inner;
        }

        Arc::new(HedgeService {
            inner,
            stat_delay: self
                .hedge_stat
                .then(|| self.stat_delay.unwrap_or(self.delay)),
            read_delay: self
                .hedge_read
                .then(|| self.read_delay.unwrap_or(self.delay)),
            max_hedges: self.max_hedges,
            policy: self.policy.clone(),
        })
    }

    fn apply_context(&self, _: Servicer, inner: OperationContext) -> OperationContext {
        if !self.is_enabled() {
            return inner;
        }
        let Some(policy) = self.policy.as_ref().filter(|p| p.observes_http_throttle()) else {
            return inner;
        };
        inner.with_http_transport(HttpTransporter::new(HedgeTransport {
            inner: inner.http_transport().clone(),
            policy: policy.clone(),
        }))
    }
}

struct HedgeTransport {
    inner: HttpTransporter,
    policy: Arc<HedgePolicy>,
}

impl HttpTransport for HedgeTransport {
    async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
        let result = self.inner.fetch(req).await;
        if let Ok(response) = &result
            && matches!(
                response.status(),
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
            )
        {
            let retry_after = parse_retry_after(response.headers(), Timestamp::now());
            self.policy.record_throttle(retry_after);
        }
        result
    }
}

#[derive(Debug)]
struct HedgeService {
    inner: Servicer,
    stat_delay: Option<Duration>,
    read_delay: Option<Duration>,
    max_hedges: usize,
    policy: Option<Arc<HedgePolicy>>,
}

impl Service for HedgeService {
    type Reader = HedgeReader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        match self.stat_delay {
            Some(delay) => {
                hedge(
                    ctx.executor().inner(),
                    delay,
                    self.max_hedges,
                    self.policy.as_deref(),
                    HedgeKey::Stat,
                    || self.inner.stat(ctx, path, args.clone()),
                )
                .await
            }
            None => self.inner.stat(ctx, path, args).await,
        }
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(HedgeReader {
            inner: self.inner.read(ctx, path, args)?,
            executor: ctx.executor().clone(),
            delay: self.read_delay,
            max_hedges: self.max_hedges,
            policy: self.policy.clone(),
        })
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.inner.write(ctx, path, args)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

struct HedgeReader {
    inner: oio::Reader,
    executor: Executor,
    delay: Option<Duration>,
    max_hedges: usize,
    policy: Option<Arc<HedgePolicy>>,
}

impl oio::Read for HedgeReader {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        match self.delay {
            Some(delay) => {
                hedge(
                    self.executor.inner(),
                    delay,
                    self.max_hedges,
                    self.policy.as_deref(),
                    HedgeKey::ReadOpen,
                    || self.inner.open(range),
                )
                .await
            }
            None => self.inner.open(range).await,
        }
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        match self.delay {
            Some(delay) => {
                hedge(
                    self.executor.inner(),
                    delay,
                    self.max_hedges,
                    self.policy.as_deref(),
                    HedgeKey::Read(range.size()),
                    || self.inner.read(range),
                )
                .await
            }
            None => self.inner.read(range).await,
        }
    }
}

async fn hedge<T, F: Future<Output = Result<T>>>(
    executor: &dyn Execute,
    static_delay: Duration,
    mut remaining_hedges: usize,
    policy: Option<&HedgePolicy>,
    key: HedgeKey,
    attempt: impl Fn() -> F,
) -> Result<T> {
    let track_latency = policy.is_some_and(HedgePolicy::tracks_latency);
    let delay = match policy {
        Some(policy) => {
            policy.record_primary();
            if policy.is_suppressed() {
                remaining_hedges = 0;
            }
            policy.delay_for(key, static_delay)
        }
        None => static_delay,
    };

    // Track each attempt's own elapsed duration so hedge wait time does not
    // inflate the adaptive latency histogram in a positive feedback loop.
    let launch = || {
        let started_at = track_latency.then(monotonic_now);
        let fut = attempt();
        async move { (fut.await, started_at) }
    };

    let mut attempts = FuturesUnordered::new();
    attempts.push(launch());

    loop {
        let completed = if remaining_hedges == 0 {
            attempts.next().await
        } else {
            // Poll attempts before creating or polling the timer so that a
            // ready response takes precedence. Each launch gets a fresh delay.
            let timer = pin!(async {
                let timer = executor.sleep(delay);
                #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
                let timer = timer.or_else(|| Some(Box::pin(tokio::time::sleep(delay))));
                let timer = timer.ok_or_else(|| {
                    Error::new(
                        ErrorKind::ConfigInvalid,
                        "HedgeLayer requires Execute::sleep to return a timer on wasm32-unknown-unknown",
                    )
                })?;
                timer.await;
                Ok::<_, Error>(())
            });
            match select(attempts.next(), timer).await {
                Either::Left((completed, _)) => completed,
                Either::Right((elapsed, _)) => {
                    elapsed?;
                    if let Some(policy) = policy
                        && !policy.try_admit_hedge()
                    {
                        remaining_hedges = 0;
                        continue;
                    }
                    attempts.push(launch());
                    remaining_hedges -= 1;
                    continue;
                }
            }
        };

        let (result, started_at) = completed.expect("at least one attempt is in flight");
        if let Err(err) = &result
            && err.kind() == ErrorKind::RateLimited
            && let Some(policy) = policy
        {
            policy.record_throttle(None);
        }
        if matches!(&result, Err(err) if err.is_temporary()) && !attempts.is_empty() {
            remaining_hedges = 0;
        } else {
            if result.is_ok()
                && let (Some(policy), Some(started_at)) = (policy, started_at)
            {
                policy.record_success(key, monotonic_now().saturating_duration_since(started_at));
            }
            return result;
        }
    }
}

#[cfg(test)]
mod tests;
