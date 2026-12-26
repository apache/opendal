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

pub use policy::{AdaptiveHedgeDelay, AdaptiveHedgeDelayBuilder, HedgeBudget};

use policy::{HedgeKey, HedgePolicy, monotonic_now};

/// Register the `hedge` layer with an operator registry.
///
/// Set options under `layer.hedge.*`:
/// - `delay`, `stat_delay`, and `read_delay` accept nonnegative durations such as
///   `0ms`, `500ms`, or `PT1S`.
/// - `max_hedges` accepts a nonnegative integer. Zero disables hedging.
/// - `hedge_stat` and `hedge_read` accept `true`, `false`, `on`, and `off`,
///   ignoring ASCII case.
/// - `adaptive` (`true`/`false`/`on`/`off`) enables adaptive delay calculation;
///   setting any `adaptive_*` option also enables it unless `adaptive=false`.
/// - `adaptive_percentile` (`50..=99`), `adaptive_window` (positive duration up
///   to `120s`), `adaptive_min_samples` (`>= 1`), `adaptive_min_delay`, and
///   `adaptive_max_delay` tune [`AdaptiveHedgeDelay`].
/// - `budget_ratio` (finite number in `(0.0, 1.0]`) and `budget_burst` (`>= 1`)
///   configure [`HedgeBudget`].
/// - `throttle_cooldown` accepts a nonnegative duration (`0ms` disables
///   suppression; positive durations suppress hedges after backend HTTP 429/503
///   or [`ErrorKind::RateLimited`] signals).
///
/// Omitted options use the defaults from [`HedgeLayer::new`].
pub fn register_hedge_layer(registry: &OperatorRegistry) {
    registry.register_layer("hedge", |options| {
        let mut layer = HedgeLayer::new();
        let parse_delay = |option, value: &str| {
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
            layer = layer.with_delay(parse_delay("delay", value)?);
        }
        if let Some(value) = options.get("stat_delay") {
            layer = layer.with_stat_delay(parse_delay("stat_delay", value)?);
        }
        if let Some(value) = options.get("read_delay") {
            layer = layer.with_read_delay(parse_delay("read_delay", value)?);
        }
        if let Some(value) = options.get("max_hedges") {
            layer = layer.with_max_hedges(value.parse().map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "max_hedges must be a nonnegative integer",
                )
            })?);
        }
        for (option, enabled) in [
            ("hedge_stat", &mut layer.hedge_stat),
            ("hedge_read", &mut layer.hedge_read),
        ] {
            if let Some(value) = options.get(option) {
                *enabled = parse_bool(option, value)?;
            }
        }

        let explicit_adaptive = options
            .get("adaptive")
            .map(|value| parse_bool("adaptive", value))
            .transpose()?;
        let mut adaptive_configured = false;
        let mut adaptive_builder = AdaptiveHedgeDelay::builder();
        if let Some(value) = options.get("adaptive_percentile") {
            adaptive_configured = true;
            let percentile = value.parse::<u8>().map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "adaptive_percentile must be an integer between 50 and 99",
                )
                .with_context("option", "adaptive_percentile")
            })?;
            adaptive_builder = adaptive_builder.percentile(percentile);
        }
        if let Some(value) = options.get("adaptive_window") {
            adaptive_configured = true;
            adaptive_builder = adaptive_builder.window(parse_delay("adaptive_window", value)?);
        }
        if let Some(value) = options.get("adaptive_min_samples") {
            adaptive_configured = true;
            let min_samples = value.parse::<usize>().map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "adaptive_min_samples must be a positive integer",
                )
                .with_context("option", "adaptive_min_samples")
            })?;
            adaptive_builder = adaptive_builder.min_samples(min_samples);
        }
        if let Some(value) = options.get("adaptive_min_delay") {
            adaptive_configured = true;
            adaptive_builder =
                adaptive_builder.min_delay(parse_delay("adaptive_min_delay", value)?);
        }
        if let Some(value) = options.get("adaptive_max_delay") {
            adaptive_configured = true;
            adaptive_builder =
                adaptive_builder.max_delay(parse_delay("adaptive_max_delay", value)?);
        }
        let enable_adaptive = explicit_adaptive.unwrap_or(adaptive_configured);
        if enable_adaptive || adaptive_configured {
            let adaptive = adaptive_builder.build()?;
            if enable_adaptive {
                layer = layer.with_adaptive_delay(adaptive);
            }
        }

        let budget_ratio = options
            .get("budget_ratio")
            .map(|value| {
                value.parse::<f64>().map_err(|_| {
                    Error::new(ErrorKind::ConfigInvalid, "budget_ratio must be a number")
                        .with_context("option", "budget_ratio")
                })
            })
            .transpose()?;
        let budget_burst = options
            .get("budget_burst")
            .map(|value| {
                value.parse::<u32>().map_err(|_| {
                    Error::new(
                        ErrorKind::ConfigInvalid,
                        "budget_burst must be a positive integer",
                    )
                    .with_context("option", "budget_burst")
                })
            })
            .transpose()?;
        if budget_ratio.is_some() || budget_burst.is_some() {
            let defaults = HedgeBudget::default();
            let budget = HedgeBudget::new(
                budget_ratio.unwrap_or(defaults.max_ratio()),
                budget_burst.unwrap_or(defaults.burst()),
            )?;
            layer = layer.with_budget(budget);
        }

        if let Some(value) = options.get("throttle_cooldown") {
            layer = layer.with_throttle_suppression(parse_delay("throttle_cooldown", value)?);
        }

        Ok(layer)
    });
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
/// compose the optional safeguards:
/// - [`Self::with_adaptive_delay`] derives per-operation, size-bucketed hedge
///   delays from recent successful completions (falling back to the static
///   delay during cold start).
/// - [`Self::with_budget`] bounds extra request amplification with a ratio
///   token bucket.
/// - [`Self::with_throttle_suppression`] pauses new hedges for a cooldown
///   window after observing HTTP `429` / `503` (honoring `Retry-After`) or
///   [`ErrorKind::RateLimited`] errors.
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
/// use opendal_layer_hedge::{AdaptiveHedgeDelay, HedgeBudget, HedgeLayer};
/// use opendal_layer_retry::RetryLayer;
/// use opendal_layer_timeout::TimeoutLayer;
///
/// fn build_operator() -> Result<Operator> {
///     Ok(Operator::new(services::Memory::default())?
///         .layer(
///             HedgeLayer::new()
///                 .with_delay(Duration::from_millis(500))
///                 .with_adaptive_delay(AdaptiveHedgeDelay::default())
///                 .with_budget(HedgeBudget::default())
///                 .with_throttle_suppression(Duration::from_secs(10)),
///         )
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
    adaptive: Option<AdaptiveHedgeDelay>,
    budget: Option<HedgeBudget>,
    throttle_cooldown: Option<Duration>,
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
            adaptive: None,
            budget: None,
            throttle_cooldown: None,
            policy: None,
        }
    }
}

impl HedgeLayer {
    /// Create a new [`HedgeLayer`] with the default settings.
    pub fn new() -> Self {
        Self::default()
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

    /// Enable adaptive hedge delays based on observed operation latency percentiles.
    pub fn with_adaptive_delay(mut self, adaptive: AdaptiveHedgeDelay) -> Self {
        self.adaptive = Some(adaptive);
        self.rebuild_policy();
        self
    }

    /// Cap steady-state hedge request amplification with a ratio token bucket.
    pub fn with_budget(mut self, budget: HedgeBudget) -> Self {
        self.budget = Some(budget);
        self.rebuild_policy();
        self
    }

    /// Suppress new hedges for at least `cooldown` after observing backend
    /// throttling (`HTTP 429`, `HTTP 503`, `Retry-After`, or [`ErrorKind::RateLimited`]).
    ///
    /// Passing [`Duration::ZERO`] disables throttle suppression.
    pub fn with_throttle_suppression(mut self, cooldown: Duration) -> Self {
        self.throttle_cooldown = (!cooldown.is_zero()).then_some(cooldown);
        self.rebuild_policy();
        self
    }

    fn is_enabled(&self) -> bool {
        self.max_hedges > 0 && (self.hedge_stat || self.hedge_read)
    }

    fn rebuild_policy(&mut self) {
        self.policy =
            if self.adaptive.is_some() || self.budget.is_some() || self.throttle_cooldown.is_some()
            {
                Some(Arc::new(HedgePolicy::new(
                    self.adaptive.clone(),
                    self.budget,
                    self.throttle_cooldown,
                )))
            } else {
                None
            };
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
                        && (policy.is_suppressed() || !policy.try_acquire_hedge())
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
