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

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use opendal_core::raw::Instant;
use opendal_core::{Error, ErrorKind, Result};

const MAX_WINDOW_MS: u64 = 120_000;
// 10 window slices + 1 active filling slice + 1 spare slice so recycling
// never clears data still inside the configured window.
const WINDOW_SLICES: u64 = 10;
const NUM_SLICES: usize = (WINDOW_SLICES as usize) + 2;
// 0..4ms (4 buckets) + 14 octaves x 4 linear sub-buckets (56 buckets) + 1 overflow (>=65536ms).
const NUM_BUCKETS: usize = 61;

pub(crate) fn monotonic_now() -> Instant {
    // Let native unit tests advance both histograms and cooldown clocks with Tokio's paused clock.
    #[cfg(all(test, not(target_family = "wasm")))]
    {
        tokio::time::Instant::now().into_std()
    }
    #[cfg(not(all(test, not(target_family = "wasm"))))]
    {
        Instant::now()
    }
}

/// Adaptive hedge delay derived from observed operation latencies.
///
/// Tracks `stat`, stream `open`, and size-bucketed bounded `read` latencies
/// separately in sliding time windows. Once at least `min_samples` successful
/// completions are recorded in the window for a bucket, [`crate::HedgeLayer`]
/// computes the configured latency percentile, clamps it to
/// `[min_delay, max_delay]`, and uses that as the hedge delay. Before
/// `min_samples` are collected, [`crate::HedgeLayer`] falls back to its static
/// delay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdaptiveHedgeDelay {
    percentile: u8,
    window: Duration,
    min_samples: usize,
    min_delay: Duration,
    max_delay: Duration,
}

impl Default for AdaptiveHedgeDelay {
    fn default() -> Self {
        Self {
            percentile: 95,
            window: Duration::from_secs(60),
            min_samples: 64,
            min_delay: Duration::from_millis(10),
            max_delay: Duration::from_secs(5),
        }
    }
}

impl AdaptiveHedgeDelay {
    /// Create an [`AdaptiveHedgeDelayBuilder`] initialized with default settings.
    pub fn builder() -> AdaptiveHedgeDelayBuilder {
        AdaptiveHedgeDelayBuilder::default()
    }

    /// Return the configured percentile (`50..=99`).
    pub fn percentile(&self) -> u8 {
        self.percentile
    }

    /// Return the sliding statistics window duration.
    pub fn window(&self) -> Duration {
        self.window
    }

    /// Return the minimum sample count required before adaptive delays activate.
    pub fn min_samples(&self) -> usize {
        self.min_samples
    }

    /// Return the lower bound applied to computed adaptive delays.
    pub fn min_delay(&self) -> Duration {
        self.min_delay
    }

    /// Return the upper bound applied to computed adaptive delays.
    pub fn max_delay(&self) -> Duration {
        self.max_delay
    }
}

/// Builder for [`AdaptiveHedgeDelay`].
#[derive(Clone, Debug, Default)]
pub struct AdaptiveHedgeDelayBuilder {
    config: AdaptiveHedgeDelay,
}

impl AdaptiveHedgeDelayBuilder {
    /// Create a new builder with default adaptive delay settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the latency percentile (`50..=99`) used to trigger hedges. Defaults to `95`.
    pub fn percentile(mut self, percentile: u8) -> Self {
        self.config.percentile = percentile;
        self
    }

    /// Set the sliding window duration (`1ms..=120s`). Defaults to `60s`.
    pub fn window(mut self, window: Duration) -> Self {
        self.config.window = window;
        self
    }

    /// Set the minimum samples required per bucket before leaving cold start. Defaults to `64`.
    pub fn min_samples(mut self, min_samples: usize) -> Self {
        self.config.min_samples = min_samples;
        self
    }

    /// Set the minimum adaptive hedge delay (floor). Defaults to `10ms`.
    pub fn min_delay(mut self, min_delay: Duration) -> Self {
        self.config.min_delay = min_delay;
        self
    }

    /// Set the maximum adaptive hedge delay (ceiling). Defaults to `5s`.
    pub fn max_delay(mut self, max_delay: Duration) -> Self {
        self.config.max_delay = max_delay;
        self
    }

    /// Validate and build [`AdaptiveHedgeDelay`].
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if `percentile` is outside `50..=99`,
    /// `window` is zero or exceeds `120s`, `min_samples` is zero, or
    /// `min_delay > max_delay`.
    pub fn build(self) -> Result<AdaptiveHedgeDelay> {
        let c = self.config;
        if !(50..=99).contains(&c.percentile) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "adaptive percentile must be between 50 and 99",
            ));
        }
        if c.window.is_zero() || c.window > Duration::from_millis(MAX_WINDOW_MS) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "adaptive window must be greater than zero and at most 120 seconds",
            ));
        }
        if c.min_samples == 0 {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "adaptive min_samples must be at least 1",
            ));
        }
        if c.min_delay > c.max_delay {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "adaptive min_delay must be at most max_delay",
            ));
        }
        Ok(c)
    }
}

/// Token-bucket budget bounding extra hedge request amplification.
///
/// Each primary hedged-eligible request adds `max_ratio` tokens up to `burst`.
/// Launching a hedge attempt consumes one token. When fewer than one token is
/// available, the hedge attempt is skipped without delaying the primary request.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HedgeBudget {
    max_ratio: f64,
    burst: u32,
}

impl Default for HedgeBudget {
    fn default() -> Self {
        Self {
            max_ratio: 0.05,
            burst: 10,
        }
    }
}

impl HedgeBudget {
    /// Create a validated [`HedgeBudget`].
    ///
    /// `max_ratio` must be finite and in `(0.0, 1.0]` (for example `0.05` caps
    /// steady-state hedge amplification at 5% of primary requests). `burst`
    /// must be at least `1` and sets the initial and maximum token capacity.
    pub fn new(max_ratio: f64, burst: u32) -> Result<Self> {
        if !max_ratio.is_finite() || max_ratio <= 0.0 || max_ratio > 1.0 {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "hedge budget max_ratio must be finite and in (0.0, 1.0]",
            ));
        }
        if burst == 0 {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "hedge budget burst must be at least 1",
            ));
        }
        Ok(Self { max_ratio, burst })
    }

    /// Return the steady-state ratio of hedge requests per primary request.
    pub fn max_ratio(&self) -> f64 {
        self.max_ratio
    }

    /// Return the token bucket burst capacity.
    pub fn burst(&self) -> u32 {
        self.burst
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum HedgeKey {
    Stat,
    ReadOpen,
    Read(Option<u64>),
}

pub(crate) struct HedgePolicy {
    adaptive: Option<AdaptiveTracker>,
    budget: Option<Mutex<BudgetState>>,
    throttle: Option<ThrottleState>,
}

impl std::fmt::Debug for HedgePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HedgePolicy")
            .field("adaptive", &self.adaptive.as_ref().map(|a| &a.config))
            .field("budget_enabled", &self.budget.is_some())
            .field(
                "throttle_cooldown",
                &self.throttle.as_ref().map(|t| t.cooldown),
            )
            .finish()
    }
}

impl HedgePolicy {
    pub(crate) fn new(
        adaptive: Option<AdaptiveHedgeDelay>,
        budget: Option<HedgeBudget>,
        throttle_cooldown: Option<Duration>,
    ) -> Self {
        Self {
            adaptive: adaptive.map(AdaptiveTracker::new),
            budget: budget.map(|b| {
                Mutex::new(BudgetState {
                    tokens: f64::from(b.burst),
                    max_tokens: f64::from(b.burst),
                    ratio: b.max_ratio,
                })
            }),
            throttle: throttle_cooldown.map(|cooldown| ThrottleState {
                cooldown,
                suppressed_until: Mutex::new(None),
            }),
        }
    }

    pub(crate) fn observes_http_throttle(&self) -> bool {
        self.throttle.is_some()
    }

    pub(crate) fn tracks_latency(&self) -> bool {
        self.adaptive.is_some()
    }

    pub(crate) fn delay_for(&self, key: HedgeKey, fallback: Duration) -> Duration {
        self.adaptive
            .as_ref()
            .and_then(|tracker| tracker.delay_for(key))
            .unwrap_or(fallback)
    }

    pub(crate) fn record_success(&self, key: HedgeKey, elapsed: Duration) {
        if let Some(tracker) = &self.adaptive {
            tracker.record(key, elapsed);
        }
    }

    pub(crate) fn record_primary(&self) {
        if let Some(budget) = &self.budget {
            let mut state = budget.lock().expect("hedge budget lock poisoned");
            state.tokens = (state.tokens + state.ratio).min(state.max_tokens);
        }
    }

    pub(crate) fn try_acquire_hedge(&self) -> bool {
        let Some(budget) = &self.budget else {
            return true;
        };
        let mut state = budget.lock().expect("hedge budget lock poisoned");
        // Small epsilon avoids floating-point off-by-one delays (e.g. 10 * 0.1 < 1.0).
        if state.tokens + 1e-9 >= 1.0 {
            state.tokens = (state.tokens - 1.0).max(0.0);
            true
        } else {
            false
        }
    }

    pub(crate) fn is_suppressed(&self) -> bool {
        let Some(throttle) = &self.throttle else {
            return false;
        };
        let now = monotonic_now();
        let guard = throttle
            .suppressed_until
            .lock()
            .expect("hedge throttle lock poisoned");
        guard.is_some_and(|deadline| now < deadline)
    }

    pub(crate) fn record_throttle(&self, retry_after: Option<Duration>) {
        let Some(throttle) = &self.throttle else {
            return;
        };
        let duration = throttle.cooldown.max(retry_after.unwrap_or(Duration::ZERO));
        let now = monotonic_now();
        let Some(deadline) = now.checked_add(duration) else {
            return;
        };
        let mut guard = throttle
            .suppressed_until
            .lock()
            .expect("hedge throttle lock poisoned");
        if guard.is_none_or(|current| deadline > current) {
            *guard = Some(deadline);
        }
    }
}

struct BudgetState {
    tokens: f64,
    max_tokens: f64,
    ratio: f64,
}

struct ThrottleState {
    cooldown: Duration,
    suppressed_until: Mutex<Option<Instant>>,
}

struct AdaptiveTracker {
    config: AdaptiveHedgeDelay,
    stat: WindowedHistogram,
    read_open: WindowedHistogram,
    // Isolate bounded read latencies by size so small reads do not trigger premature hedges on large ranges.
    read_small: WindowedHistogram,  // < 64 KiB
    read_medium: WindowedHistogram, // [64 KiB, 1 MiB)
    read_large: WindowedHistogram,  // [1 MiB, 16 MiB)
    read_huge: WindowedHistogram,   // >= 16 MiB or unknown
}

impl AdaptiveTracker {
    fn new(config: AdaptiveHedgeDelay) -> Self {
        let slice_ms = (config.window.as_millis() as u64 / WINDOW_SLICES).max(1);
        Self {
            config,
            stat: WindowedHistogram::new(slice_ms),
            read_open: WindowedHistogram::new(slice_ms),
            read_small: WindowedHistogram::new(slice_ms),
            read_medium: WindowedHistogram::new(slice_ms),
            read_large: WindowedHistogram::new(slice_ms),
            read_huge: WindowedHistogram::new(slice_ms),
        }
    }

    fn histogram(&self, key: HedgeKey) -> &WindowedHistogram {
        match key {
            HedgeKey::Stat => &self.stat,
            HedgeKey::ReadOpen => &self.read_open,
            HedgeKey::Read(size) => match size {
                Some(n) if n < 64 * 1024 => &self.read_small,
                Some(n) if n < 1024 * 1024 => &self.read_medium,
                Some(n) if n < 16 * 1024 * 1024 => &self.read_large,
                _ => &self.read_huge,
            },
        }
    }

    fn record(&self, key: HedgeKey, latency: Duration) {
        self.histogram(key).record(latency);
    }

    fn delay_for(&self, key: HedgeKey) -> Option<Duration> {
        let hist = self.histogram(key);
        let q = f64::from(self.config.percentile) / 100.0;
        let latency = hist.quantile(q, self.config.window, self.config.min_samples)?;
        Some(latency.clamp(self.config.min_delay, self.config.max_delay))
    }
}

pub(crate) struct WindowedHistogram {
    slices: Box<[TimeSlice; NUM_SLICES]>,
    slice_duration_ms: u64,
    current_idx: AtomicUsize,
    last_rotate: AtomicU64,
    rotate_lock: Mutex<()>,
    start: Instant,
}

impl WindowedHistogram {
    fn new(slice_duration_ms: u64) -> Self {
        let start = monotonic_now();
        let now = Self::now_ms_from(start);
        Self {
            slices: Box::new(std::array::from_fn(|index| {
                let start_epoch_ms = if index == 0 { now } else { 0 };
                TimeSlice::new(start_epoch_ms)
            })),
            slice_duration_ms: slice_duration_ms.max(1),
            current_idx: AtomicUsize::new(0),
            last_rotate: AtomicU64::new(now),
            rotate_lock: Mutex::new(()),
            start,
        }
    }

    fn now_ms(&self) -> u64 {
        Self::now_ms_from(self.start)
    }

    fn now_ms_from(start: Instant) -> u64 {
        let elapsed = u64::try_from(monotonic_now().saturating_duration_since(start).as_millis())
            .unwrap_or(u64::MAX);
        // Reserve 0 exclusively to mark hidden/uninitialized slices.
        elapsed.saturating_add(1)
    }

    fn record(&self, latency: Duration) {
        self.maybe_rotate();
        let bucket_idx = Self::latency_to_bucket(latency);
        let slice_idx = self.current_idx.load(Ordering::Acquire);
        self.slices[slice_idx].buckets[bucket_idx].fetch_add(1, Ordering::Relaxed);
    }

    fn quantile(&self, q: f64, window: Duration, min_samples: usize) -> Option<Duration> {
        let snapshot = self.snapshot(window);
        let total: u64 = snapshot.iter().sum();
        if (total as usize) < min_samples || total == 0 {
            return None;
        }
        let target = ((total as f64) * q).ceil().max(1.0) as u64;
        let mut cumsum = 0u64;
        for (bucket_idx, &count) in snapshot.iter().enumerate() {
            cumsum += count;
            if cumsum >= target {
                return Some(Self::bucket_to_latency(bucket_idx));
            }
        }
        Some(Self::bucket_to_latency(NUM_BUCKETS - 1))
    }

    fn snapshot(&self, window: Duration) -> [u64; NUM_BUCKETS] {
        let mut result = [0u64; NUM_BUCKETS];
        let now_ms = self.now_ms();
        let window_ms = window.as_millis() as u64;

        for slice in self.slices.iter() {
            let start = slice.start_epoch_ms.load(Ordering::Acquire);
            if start > 0 && now_ms.saturating_sub(start) < window_ms + self.slice_duration_ms {
                for (dst, bucket) in result.iter_mut().zip(slice.buckets.iter()) {
                    *dst += bucket.load(Ordering::Relaxed);
                }
            }
        }
        result
    }

    fn maybe_rotate(&self) {
        let now = self.now_ms();
        let last_rotate = self.last_rotate.load(Ordering::Acquire);
        let Some(elapsed) = now.checked_sub(last_rotate) else {
            return;
        };
        if elapsed < self.slice_duration_ms {
            return;
        }
        let Ok(_guard) = self.rotate_lock.try_lock() else {
            return;
        };
        let last_rotate = self.last_rotate.load(Ordering::Acquire);
        let Some(elapsed) = now.checked_sub(last_rotate) else {
            return;
        };
        if elapsed < self.slice_duration_ms {
            return;
        }
        self.last_rotate.store(now, Ordering::Release);
        self.rotate_slice(now);
    }

    fn rotate_slice(&self, now: u64) {
        let old_idx = self.current_idx.load(Ordering::Acquire);
        let new_idx = (old_idx + 1) % NUM_SLICES;
        let new_slice = &self.slices[new_idx];
        // Hide the slice while zeroing so concurrent snapshots never read mixed epochs.
        new_slice.start_epoch_ms.store(0, Ordering::Release);
        for bucket in &new_slice.buckets {
            bucket.store(0, Ordering::Relaxed);
        }
        new_slice.start_epoch_ms.store(now, Ordering::Release);
        self.current_idx.store(new_idx, Ordering::Release);
    }

    pub(crate) fn latency_to_bucket(latency: Duration) -> usize {
        let ms = latency.as_millis() as u64;
        if ms < 4 {
            return ms as usize;
        }
        let exp = (63 - ms.leading_zeros()) as usize;
        if exp >= 16 {
            return NUM_BUCKETS - 1;
        }
        let sub = ((ms >> (exp - 2)) & 0b11) as usize;
        4 + (exp - 2) * 4 + sub
    }

    pub(crate) fn bucket_to_latency(bucket_idx: usize) -> Duration {
        if bucket_idx == 0 {
            Duration::from_millis(1)
        } else if bucket_idx < 4 {
            Duration::from_millis(bucket_idx as u64)
        } else if bucket_idx >= NUM_BUCKETS - 1 {
            Duration::from_millis(65_536)
        } else {
            let octave = (bucket_idx - 4) / 4;
            let sub = (bucket_idx - 4) % 4;
            let step = 1u64 << octave;
            Duration::from_millis((5 + sub as u64) * step)
        }
    }
}

struct TimeSlice {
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
