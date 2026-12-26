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

use std::error::Error as _;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use asyncband::mutex::Mutex as AsyncMutex;
use futures::future::select;
use opendal_core::raw::{Instant, LocalRateLimit, Operation};
use opendal_core::{Error, ErrorKind, Execute, Result};

use crate::{AimdConfig, monotonic_now};

// Browser timers use a signed 32-bit millisecond delay. Long cooldowns can
// use several timer intervals without changing the admission deadline.
const MAX_COOLDOWN_TIMER: Duration = Duration::from_millis(i32::MAX as u64);

#[derive(Debug)]
pub(crate) struct Buckets {
    pub(crate) read: Arc<Bucket>,
    pub(crate) write: Arc<Bucket>,
    pub(crate) delete: Arc<Bucket>,
    pub(crate) list: Arc<Bucket>,
    // Admission and feedback take this lock before touching a bucket state.
    cooldown_until: Arc<RwLock<Option<Instant>>>,
}

impl Buckets {
    pub(crate) fn new(config: AimdConfig, initial_rate: f64) -> Self {
        let cooldown_until = Arc::new(RwLock::new(None));
        Self {
            read: Arc::new(Bucket::new(
                config.clone(),
                initial_rate,
                cooldown_until.clone(),
            )),
            write: Arc::new(Bucket::new(
                config.clone(),
                initial_rate,
                cooldown_until.clone(),
            )),
            delete: Arc::new(Bucket::new(
                config.clone(),
                initial_rate,
                cooldown_until.clone(),
            )),
            list: Arc::new(Bucket::new(config, initial_rate, cooldown_until.clone())),
            cooldown_until,
        }
    }

    pub(crate) fn for_operation(&self, op: Operation) -> Option<&Bucket> {
        match op {
            Operation::Read | Operation::Stat => Some(&self.read),
            Operation::Write
            | Operation::Copy
            | Operation::Compose
            | Operation::Rename
            | Operation::CreateDir
            | Operation::Restore => Some(&self.write),
            Operation::Delete => Some(&self.delete),
            Operation::List => Some(&self.list),
            _ => None,
        }
    }

    pub(crate) fn record_http_throttle(&self, bucket: &Bucket, retry_after: Option<Duration>) {
        let Some(delay) = retry_after else {
            bucket.record_feedback(Feedback::Throttled);
            return;
        };

        let mut cooldown_until = self.cooldown_until.write().expect("AIMD cooldown poisoned");
        let now = monotonic_now();
        if let Some(deadline) = now.checked_add(delay)
            && cooldown_until.is_none_or(|current| deadline > current)
        {
            // Settle every balance now, including budgets that may not be
            // polled until after cooldown. Extending a pause adds no credit.
            for budget in [&self.read, &self.write, &self.delete, &self.list] {
                let mut state = budget.state.lock().expect("AIMD state poisoned");
                state.refill(&budget.config, now);
                state.tokens = state.tokens.min(1.0);
                state.refill = Refill::PausedUntil(deadline);
            }
            *cooldown_until = Some(deadline);
        }
        bucket
            .state
            .lock()
            .expect("AIMD state poisoned")
            .record_feedback(&bucket.config, now, Feedback::Throttled);
        drop(cooldown_until);
        bucket.changed.set();
    }
}

/// One feedback window and token bucket share a lock so rate changes cannot
/// race with token refill or overwrite a newer rate.
#[derive(Debug)]
pub(crate) struct Bucket {
    config: AimdConfig,
    state: Mutex<State>,
    cooldown_until: Arc<RwLock<Option<Instant>>>,
    // The FIFO lock owns the waiting queue. Cancelling an acquire drops
    // its queue position without reserving tokens or leaving token debt.
    admission: AsyncMutex<()>,
    changed: ManualResetEvent,
}

#[derive(Debug)]
struct State {
    rate: f64,
    tokens: f64,
    refill: Refill,
    window_start: Instant,
    active: bool,
    throttled: bool,
}

#[derive(Debug)]
enum Refill {
    Running(Instant),
    PausedUntil(Instant),
}

pub(crate) enum Feedback {
    Active,
    Throttled,
}

impl State {
    fn refill(&mut self, config: &AimdConfig, now: Instant) {
        let since = match self.refill {
            Refill::Running(since) if now > since => since,
            Refill::PausedUntil(deadline) if now >= deadline => {
                // Use the rate at the deadline even if the first poll is late.
                self.advance_window(config, deadline);
                deadline
            }
            Refill::Running(_) | Refill::PausedUntil(_) => return,
        };
        self.tokens = (self.tokens + now.duration_since(since).as_secs_f64() * self.rate)
            .min(f64::from(config.burst));
        self.refill = Refill::Running(now);
    }

    fn advance(&mut self, config: &AimdConfig, now: Instant) {
        // Settle elapsed time before adjusting the rate for the current window.
        self.refill(config, now);
        self.advance_window(config, now);
    }

    fn advance_window(&mut self, config: &AimdConfig, now: Instant) {
        if now.duration_since(self.window_start) >= config.window {
            if self.throttled {
                self.rate = (self.rate * config.decrease_factor).max(config.min_rate);
            } else if self.active {
                self.rate = (self.rate + config.additive_increment).min(config.max_rate);
            }
            // Do not replay empty windows after an idle period.
            self.window_start = now;
            self.active = false;
            self.throttled = false;
        }
    }

    fn record_feedback(&mut self, config: &AimdConfig, now: Instant, feedback: Feedback) {
        self.advance(config, now);
        match feedback {
            Feedback::Active => self.active = true,
            Feedback::Throttled => self.throttled = true,
        }
    }
}

impl Bucket {
    fn new(
        config: AimdConfig,
        initial_rate: f64,
        cooldown_until: Arc<RwLock<Option<Instant>>>,
    ) -> Self {
        let now = monotonic_now();
        Self {
            state: Mutex::new(State {
                rate: initial_rate,
                tokens: f64::from(config.burst),
                refill: Refill::Running(now),
                window_start: now,
                active: false,
                throttled: false,
            }),
            config,
            cooldown_until,
            admission: AsyncMutex::new(()),
            changed: ManualResetEvent::new(),
        }
    }

    pub(crate) async fn acquire(&self, executor: &dyn Execute) -> Result<()> {
        let _turn = self.admission.lock().await;
        loop {
            // Only the queue head waits on this event. Reset before reading
            // state so feedback between the read and the wait remains signalled.
            self.changed.reset();
            let wait = {
                // Hold the shared deadline stable through token deduction.
                let cooldown = self.cooldown_until.read().expect("AIMD cooldown poisoned");
                let mut state = self.state.lock().expect("AIMD state poisoned");
                let now = monotonic_now();
                state.advance(&self.config, now);
                if let Some(deadline) = *cooldown
                    && deadline > now
                {
                    deadline.duration_since(now).min(MAX_COOLDOWN_TIMER)
                } else {
                    if state.tokens >= 1.0 {
                        state.tokens -= 1.0;
                        return Ok(());
                    }
                    let mut wait = Duration::from_secs_f64((1.0 - state.tokens) / state.rate)
                        .max(Duration::from_nanos(1));
                    if state.active || state.throttled {
                        // Revisit pending feedback before a token becomes available.
                        wait =
                            wait.min(self.config.window - now.duration_since(state.window_start));
                    }
                    wait
                }
            };
            let Some(timer) = executor.sleep(wait) else {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "AIMD admission requires an executor with timer support",
                ));
            };
            let changed = std::pin::pin!(self.changed.wait());
            select(timer, changed).await;
        }
    }

    pub(crate) fn record_feedback(&self, feedback: Feedback) {
        {
            let _cooldown = self.cooldown_until.read().expect("AIMD cooldown poisoned");
            let mut state = self.state.lock().expect("AIMD state poisoned");
            state.record_feedback(&self.config, monotonic_now(), feedback);
        }
        self.changed.set();
    }

    pub(crate) fn observe<T>(&self, result: &Result<T>) {
        if let Err(err) = result
            && err.kind() == ErrorKind::RateLimited
            && !err
                .source()
                .is_some_and(|source| source.is::<LocalRateLimit>())
        {
            self.record_feedback(Feedback::Throttled);
        }
    }
}

#[cfg(test)]
impl Bucket {
    pub(crate) fn rate(&self) -> f64 {
        self.state.lock().unwrap().rate
    }
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use futures::{executor::block_on, poll};

    use super::*;
    use crate::tests::PendingExecutor;

    fn config() -> AimdConfig {
        AimdConfig {
            min_rate: 1.0,
            max_rate: 8.0,
            additive_increment: 2.0,
            window: Duration::from_secs(1),
            burst: 1,
            ..Default::default()
        }
    }

    #[test]
    fn active_windows_grow_empty_windows_do_not_and_bounds_hold() {
        let config = config();
        let mut state = Bucket::new(config.clone(), 4.0, Default::default())
            .state
            .into_inner()
            .unwrap();
        let mut now = state.window_start;
        for expected in [6.0, 8.0, 8.0] {
            state.active = true;
            now += config.window;
            state.advance(&config, now);
            assert_eq!(state.rate, expected);
        }
        for expected in [4.0, 2.0, 1.0, 1.0] {
            state.active = true;
            state.throttled = true;
            now += config.window;
            state.advance(&config, now);
            assert_eq!(state.rate, expected);
            state.advance(&config, now);
            assert_eq!(state.rate, expected, "a window must be applied only once");
        }
        now += Duration::from_secs(100);
        state.advance(&config, now);
        assert_eq!(state.rate, 1.0);
        state.active = true;
        now += Duration::from_secs(100);
        state.advance(&config, now);
        assert_eq!(state.rate, 3.0, "idle windows must not be replayed");
    }

    #[test]
    fn only_rate_limited_errors_trigger_decrease() {
        let bucket = Bucket::new(config(), 4.0, Default::default());
        bucket.observe::<()>(&Err(
            Error::new(ErrorKind::Unexpected, "retryable").set_temporary()
        ));
        bucket.observe::<()>(&Err(Error::new(ErrorKind::NotFound, "missing")));
        assert!(!bucket.state.lock().unwrap().throttled);
        assert!(!bucket.state.lock().unwrap().active);
        bucket.observe::<()>(&Err(Error::new(ErrorKind::RateLimited, "limited")));
        assert!(bucket.state.lock().unwrap().throttled);
    }

    #[test]
    fn refill_uses_old_rate_before_applying_window_feedback() {
        let config = AimdConfig {
            window: Duration::from_millis(100),
            ..config()
        };
        for (throttled, expected_rate, remaining) in [
            (true, 2.0, Duration::from_millis(300)),
            (false, 6.0, Duration::from_millis(100)),
        ] {
            let mut state = Bucket::new(config.clone(), 4.0, Default::default())
                .state
                .into_inner()
                .unwrap();
            state.tokens = 0.0;
            state.active = true;
            state.throttled = throttled;
            let now = state.window_start + config.window;
            state.advance(&config, now);
            assert_eq!(state.rate, expected_rate);
            assert!((state.tokens - 0.4).abs() < 1e-9);
            state.advance(&config, now + remaining);
            assert!((state.tokens - 1.0).abs() < 1e-9);
        }
    }

    #[test]
    fn fifo_admission_and_cancellation_leave_no_token_debt() {
        block_on(async {
            let bucket = Bucket::new(
                AimdConfig {
                    min_rate: 0.001,
                    ..config()
                },
                0.001,
                Default::default(),
            );
            bucket.acquire(&PendingExecutor).await.unwrap();
            let mut head = Box::pin(bucket.acquire(&PendingExecutor));
            let mut cancelled = Box::pin(bucket.acquire(&PendingExecutor));
            let mut tail = Box::pin(bucket.acquire(&PendingExecutor));
            assert!(poll!(&mut head).is_pending());
            assert!(poll!(&mut cancelled).is_pending());
            assert!(poll!(&mut tail).is_pending());
            drop(cancelled);
            bucket.state.lock().unwrap().tokens = 1.0;
            bucket.changed.set();
            assert!(poll!(&mut tail).is_pending(), "the queue head goes first");
            assert!(matches!(poll!(&mut head), Poll::Ready(Ok(()))));
            assert!(
                poll!(&mut tail).is_pending(),
                "only one token was available"
            );
            drop(tail);

            let mut cancelled_head = Box::pin(bucket.acquire(&PendingExecutor));
            let mut next = Box::pin(bucket.acquire(&PendingExecutor));
            assert!(poll!(&mut cancelled_head).is_pending());
            assert!(poll!(&mut next).is_pending());
            drop(cancelled_head);
            bucket.state.lock().unwrap().tokens = 1.0;
            bucket.changed.set();
            assert!(matches!(poll!(&mut next), Poll::Ready(Ok(()))));
        });
    }
}
