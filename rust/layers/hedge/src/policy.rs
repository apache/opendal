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

pub(crate) const MAX_WINDOW_MS: u64 = 120_000;
// 10 active window slices + 1 filling slice + 1 spare slice so recycling
// never clears data still inside the configured window.
const WINDOW_SLICES: u64 = 10;
const NUM_SLICES: usize = (WINDOW_SLICES as usize) + 2;
// 0..4ms (4 buckets) + 14 octaves x 4 linear sub-buckets (56 buckets) + 1 overflow (>=65536ms).
const NUM_BUCKETS: usize = 61;

pub(crate) fn monotonic_now() -> Instant {
    // Let native unit tests drive histograms and cooldown clocks with Tokio's paused clock.
    #[cfg(all(test, not(target_family = "wasm")))]
    {
        tokio::time::Instant::now().into_std()
    }
    #[cfg(not(all(test, not(target_family = "wasm"))))]
    {
        Instant::now()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AdaptiveConfig {
    pub(crate) percentile: u8,
    pub(crate) window: Duration,
    pub(crate) min_samples: usize,
    pub(crate) min_delay: Duration,
    pub(crate) max_delay: Duration,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct BudgetConfig {
    pub(crate) max_ratio: f64,
    pub(crate) burst: u32,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum HedgeKey {
    Stat,
    ReadOpen,
    Read(Option<u64>),
}

/// Shared runtime policy decomposed into two orthogonal components:
/// - `delay`: timing strategy (`Fixed` vs. `Adaptive` per-operation/size percentile)
/// - `admission`: sequential guardrails (`Throttle` predicate before `Budget` token)
pub(crate) struct HedgePolicy {
    delay: DelayStrategy,
    admission: AdmissionGate,
}

impl std::fmt::Debug for HedgePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HedgePolicy")
            .field(
                "adaptive",
                &match &self.delay {
                    DelayStrategy::Fixed => None,
                    DelayStrategy::Adaptive(tracker) => Some(&tracker.config),
                },
            )
            .field("budget_enabled", &self.admission.budget.is_some())
            .field(
                "throttle_cooldown",
                &self.admission.throttle.as_ref().map(|t| t.cooldown),
            )
            .finish()
    }
}

impl HedgePolicy {
    pub(crate) fn new(
        adaptive: Option<AdaptiveConfig>,
        budget: Option<BudgetConfig>,
        throttle_cooldown: Option<Duration>,
    ) -> Self {
        Self {
            delay: match adaptive {
                Some(config) => DelayStrategy::Adaptive(Box::new(AdaptiveTracker::new(config))),
                None => DelayStrategy::Fixed,
            },
            admission: AdmissionGate {
                throttle: throttle_cooldown.map(|cooldown| ThrottleGate {
                    cooldown,
                    suppressed_until: Mutex::new(None),
                }),
                budget: budget.map(|cfg| {
                    Mutex::new(BudgetGate {
                        tokens: f64::from(cfg.burst),
                        max_tokens: f64::from(cfg.burst),
                        ratio: cfg.max_ratio,
                    })
                }),
            },
        }
    }

    pub(crate) fn observes_http_throttle(&self) -> bool {
        self.admission.throttle.is_some()
    }

    pub(crate) fn tracks_latency(&self) -> bool {
        matches!(self.delay, DelayStrategy::Adaptive(_))
    }

    pub(crate) fn delay_for(&self, key: HedgeKey, fallback: Duration) -> Duration {
        match &self.delay {
            DelayStrategy::Fixed => fallback,
            DelayStrategy::Adaptive(tracker) => tracker.delay_for(key).unwrap_or(fallback),
        }
    }

    pub(crate) fn record_success(&self, key: HedgeKey, elapsed: Duration) {
        if let DelayStrategy::Adaptive(tracker) = &self.delay {
            tracker.record(key, elapsed);
        }
    }

    pub(crate) fn record_primary(&self) {
        self.admission.record_primary();
    }

    pub(crate) fn is_suppressed(&self) -> bool {
        self.admission.is_suppressed()
    }

    pub(crate) fn try_admit_hedge(&self) -> bool {
        self.admission.try_admit_hedge()
    }

    pub(crate) fn record_throttle(&self, retry_after: Option<Duration>) {
        self.admission.record_throttle(retry_after);
    }
}

enum DelayStrategy {
    Fixed,
    Adaptive(Box<AdaptiveTracker>),
}

struct AdmissionGate {
    throttle: Option<ThrottleGate>,
    budget: Option<Mutex<BudgetGate>>,
}

impl AdmissionGate {
    fn record_primary(&self) {
        if let Some(budget) = &self.budget {
            let mut state = budget.lock().expect("hedge budget lock poisoned");
            state.tokens = (state.tokens + state.ratio).min(state.max_tokens);
        }
    }

    fn is_suppressed(&self) -> bool {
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

    /// Evaluate pure throttle predicate before consuming a linear budget token.
    fn try_admit_hedge(&self) -> bool {
        if self.is_suppressed() {
            return false;
        }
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

    fn record_throttle(&self, retry_after: Option<Duration>) {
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

struct BudgetGate {
    tokens: f64,
    max_tokens: f64,
    ratio: f64,
}

struct ThrottleGate {
    cooldown: Duration,
    suppressed_until: Mutex<Option<Instant>>,
}

struct AdaptiveTracker {
    config: AdaptiveConfig,
    stat: WindowedHistogram,
    read_open: WindowedHistogram,
    // Isolate bounded read latencies by size so small reads do not trigger premature hedges on large ranges.
    read_small: WindowedHistogram,  // < 64 KiB
    read_medium: WindowedHistogram, // [64 KiB, 1 MiB)
    read_large: WindowedHistogram,  // [1 MiB, 16 MiB)
    read_huge: WindowedHistogram,   // >= 16 MiB or unknown
}

impl AdaptiveTracker {
    fn new(config: AdaptiveConfig) -> Self {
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
        let q = f64::from(self.config.percentile) / 100.0;
        let latency =
            self.histogram(key)
                .quantile(q, self.config.window, self.config.min_samples)?;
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
