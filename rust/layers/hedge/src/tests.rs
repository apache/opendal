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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use futures::poll;
use opendal_core::options::ReaderOptions;
use opendal_core::raw::oio::{Read, ReadStream};
use tokio::sync::{mpsc, oneshot};
use tokio::time::advance;

use super::*;

const DEFAULT_DELAY: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq, Eq)]
enum Request {
    Stat,
    Open(BytesRange),
    Read(BytesRange),
}

struct Attempt {
    request: Request,
    read_args: Option<OpRead>,
    reply: oneshot::Sender<Result<&'static str>>,
}

#[derive(Debug, Clone)]
struct TestService {
    attempts: mpsc::UnboundedSender<Attempt>,
    readers: Arc<AtomicUsize>,
}

impl TestService {
    async fn attempt(&self, request: Request, read_args: Option<OpRead>) -> Result<&'static str> {
        let (reply, response) = oneshot::channel();
        assert!(
            self.attempts
                .send(Attempt {
                    request,
                    read_args,
                    reply
                })
                .is_ok()
        );
        response.await.expect("test must supply a response")
    }
}

impl Service for TestService {
    type Reader = TestReader;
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
            .with_read(true)
            .with_read_with_version(true)
            .with_read_with_if_match(true)
    }

    fn hints(&self) -> Hints {
        Hints::new()
    }

    async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
        let body = self.attempt(Request::Stat, None).await?;
        Ok(RpStat::new(
            MetadataBuilder::file(body.len() as u64).build(),
        ))
    }

    fn read(&self, _: &OperationContext, _: &str, args: OpRead) -> Result<Self::Reader> {
        self.readers.fetch_add(1, Ordering::Relaxed);
        Ok(TestReader {
            service: self.clone(),
            args,
        })
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        unreachable!("unexpected create_dir")
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        unreachable!("unexpected write")
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        unreachable!("unexpected delete")
    }

    fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
        unreachable!("unexpected list")
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        unreachable!("unexpected copy")
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        unreachable!("unexpected rename")
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        unreachable!("unexpected presign")
    }
}

struct TestReader {
    service: TestService,
    args: OpRead,
}

impl Read for TestReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let body = self
            .service
            .attempt(Request::Open(range), Some(self.args.clone()))
            .await?;
        Ok((
            RpRead::new(MetadataBuilder::file(100).build()),
            Box::new(Buffer::from(body)),
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let body = self
            .service
            .attempt(Request::Read(range), Some(self.args.clone()))
            .await?;
        Ok((RpRead::default(), Buffer::from(body)))
    }
}

fn setup(layer: HedgeLayer) -> (Operator, mpsc::UnboundedReceiver<Attempt>, Arc<AtomicUsize>) {
    let (attempts, received) = mpsc::unbounded_channel();
    let readers = Arc::new(AtomicUsize::new(0));
    let service = Arc::new(TestService {
        attempts,
        readers: readers.clone(),
    });
    let op = Operator::from_parts(OperationContext::default(), service).layer(layer);
    (op, received, readers)
}

#[derive(Clone, Default)]
struct RecordingExecutor(Arc<Mutex<Vec<Duration>>>);

impl Execute for RecordingExecutor {
    fn execute(&self, _: BoxedStaticFuture<()>) {
        panic!("hedging should not spawn background tasks");
    }

    fn sleep(&self, duration: Duration) -> Option<BoxedStaticFuture<()>> {
        self.0.lock().unwrap().push(duration);
        Some(Box::pin(tokio::time::sleep(duration)))
    }
}

fn temporary(message: &'static str) -> Error {
    Error::new(ErrorKind::Unexpected, message)
        .with_context("status", 503)
        .set_temporary()
}

#[tokio::test(start_paused = true)]
async fn primary_completion_before_delay_returns_directly() {
    let (op, mut attempts, _) = setup(HedgeLayer::new());
    for result in [Ok("primary"), Err(temporary("primary unavailable"))] {
        let mut stat = pin!(op.stat("object"));
        assert!(poll!(&mut stat).is_pending());
        let attempt = attempts.try_recv().unwrap();
        assert_eq!(attempt.request, Request::Stat);
        let success = result.is_ok();
        attempt.reply.send(result).unwrap();

        let Poll::Ready(result) = poll!(&mut stat) else {
            panic!("the primary result must be returned immediately");
        };
        if success {
            assert_eq!(result.unwrap().content_length(), 7);
        } else {
            let err = result.unwrap_err();
            assert!(err.is_temporary());
            assert_eq!(err.message(), "primary unavailable");
        }
        assert!(attempts.try_recv().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn stat_hedge_can_win_with_success_or_permanent_error() {
    let (op, mut attempts, _) = setup(HedgeLayer::new());
    for result in [Ok("hedge"), Err(Error::new(ErrorKind::NotFound, "missing"))] {
        let mut stat = pin!(op.stat("object"));
        assert!(poll!(&mut stat).is_pending());
        let primary = attempts.try_recv().unwrap();
        advance(DEFAULT_DELAY - Duration::from_secs(1)).await;
        assert!(poll!(&mut stat).is_pending());
        assert!(attempts.try_recv().is_err());
        advance(Duration::from_secs(1)).await;
        assert!(poll!(&mut stat).is_pending());
        let hedge = attempts.try_recv().unwrap();
        advance(DEFAULT_DELAY * 2).await;
        assert!(poll!(&mut stat).is_pending());
        assert!(attempts.try_recv().is_err());

        let success = result.is_ok();
        hedge.reply.send(result).unwrap();
        let Poll::Ready(result) = poll!(&mut stat) else {
            panic!("the hedge result must be returned immediately");
        };
        if success {
            assert_eq!(result.unwrap().content_length(), 5);
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
        }
        assert!(primary.reply.is_closed());
        assert!(attempts.try_recv().is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn temporary_error_waits_for_in_flight_attempts_and_stops_new_attempts() {
    let (op, mut attempts, _) = setup(HedgeLayer::new().with_max_hedges(3));
    for result in [Ok("primary"), Err(temporary("primary unavailable"))] {
        let mut stat = pin!(op.stat("object"));
        assert!(poll!(&mut stat).is_pending());
        let primary = attempts.try_recv().unwrap();
        advance(DEFAULT_DELAY).await;
        assert!(poll!(&mut stat).is_pending());
        let hedge = attempts.try_recv().unwrap();
        hedge
            .reply
            .send(Err(temporary("hedge unavailable")))
            .unwrap();
        assert!(poll!(&mut stat).is_pending());

        advance(DEFAULT_DELAY * 3).await;
        assert!(poll!(&mut stat).is_pending());
        assert!(attempts.try_recv().is_err());
        let success = result.is_ok();
        primary.reply.send(result).unwrap();
        let Poll::Ready(result) = poll!(&mut stat) else {
            panic!("the remaining attempt has completed");
        };
        if success {
            assert_eq!(result.unwrap().content_length(), 7);
        } else {
            let err = result.unwrap_err();
            assert!(err.is_temporary());
            assert_eq!(err.message(), "primary unavailable");
            assert!(err.to_string().contains("status: 503"));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn hedges_are_capped_and_spaced_after_a_stall_and_cancel_with_the_caller() {
    let delay = Duration::from_secs(2);
    let (op, mut attempts, _) = setup(HedgeLayer::new().with_max_hedges(2).with_delay(delay));
    let (primary, first_hedge, second_hedge) = {
        let mut stat = pin!(op.stat("object"));
        assert!(poll!(&mut stat).is_pending());
        let primary = attempts.try_recv().unwrap();
        advance(delay * 10).await;
        assert!(poll!(&mut stat).is_pending());
        let first_hedge = attempts.try_recv().unwrap();
        assert!(attempts.try_recv().is_err());
        advance(delay / 2).await;
        assert!(poll!(&mut stat).is_pending());
        assert!(attempts.try_recv().is_err());
        advance(delay / 2).await;
        assert!(poll!(&mut stat).is_pending());
        let second_hedge = attempts.try_recv().unwrap();
        advance(delay * 10).await;
        assert!(poll!(&mut stat).is_pending());
        assert!(attempts.try_recv().is_err());
        (primary, first_hedge, second_hedge)
    };

    assert!(primary.reply.is_closed());
    assert!(first_hedge.reply.is_closed());
    assert!(second_hedge.reply.is_closed());
}

#[tokio::test(start_paused = true)]
async fn stat_hedge_uses_its_delay_override_on_the_context_executor() {
    let delay = Duration::from_secs(1);
    let (op, mut attempts, _) = setup(HedgeLayer::new().with_stat_delay(delay));
    let executor = RecordingExecutor::default();
    let context = op.context().with_executor(Executor::with(executor.clone()));
    let op = op.with_context(context);
    let mut stat = pin!(op.stat("object"));
    assert!(poll!(&mut stat).is_pending());
    assert_eq!(*executor.0.lock().unwrap(), [delay]);
    let primary = attempts.try_recv().unwrap();
    advance(delay).await;
    assert!(poll!(&mut stat).is_pending());
    attempts
        .try_recv()
        .unwrap()
        .reply
        .send(Ok("hedge"))
        .unwrap();
    assert_eq!(stat.await.unwrap().content_length(), 5);
    assert!(primary.reply.is_closed());
}

#[tokio::test(start_paused = true)]
async fn hedging_can_be_disabled_globally_or_per_operation() {
    for layer in [
        HedgeLayer::new().with_max_hedges(0),
        HedgeLayer::new().without_stat_hedge(),
    ] {
        let (op, mut attempts, _) = setup(layer);
        let mut stat = pin!(op.stat("object"));
        assert!(poll!(&mut stat).is_pending());
        let primary = attempts.try_recv().unwrap();
        advance(DEFAULT_DELAY * 2).await;
        assert!(poll!(&mut stat).is_pending());
        assert!(attempts.try_recv().is_err());
        primary.reply.send(Ok("primary")).unwrap();
        assert_eq!(stat.await.unwrap().content_length(), 7);
    }

    let (op, mut attempts, _) = setup(HedgeLayer::new().without_read_hedge());
    let reader = op
        .service()
        .read(op.context(), "object", OpRead::new())
        .unwrap();
    let range = BytesRange::from(7..10);
    let mut open = pin!(reader.open(range));
    let mut read = pin!(reader.read(range));
    assert!(poll!(&mut open).is_pending());
    assert!(poll!(&mut read).is_pending());
    let primary_open = attempts.try_recv().unwrap();
    let primary_read = attempts.try_recv().unwrap();
    advance(DEFAULT_DELAY * 2).await;
    assert!(poll!(&mut open).is_pending());
    assert!(poll!(&mut read).is_pending());
    assert!(attempts.try_recv().is_err());
    primary_open.reply.send(Ok("abc")).unwrap();
    primary_read.reply.send(Ok("abc")).unwrap();
    assert_eq!(open.await.unwrap().1.read().await.unwrap().to_vec(), b"abc");
    assert_eq!(read.await.unwrap().1.to_vec(), b"abc");
}

#[tokio::test(start_paused = true)]
async fn read_hedges_preserve_options_and_return_the_winning_stream_intact() {
    let delay = Duration::from_secs(1);
    let (op, mut attempts, readers) = setup(HedgeLayer::new().with_read_delay(delay));
    let executor = RecordingExecutor::default();
    let context = op.context().with_executor(Executor::with(executor.clone()));
    let op = op.with_context(context);
    let (args, _) = ReaderOptions {
        version: Some("version-1".to_string()),
        if_match: Some("etag-1".to_string()),
        ..Default::default()
    }
    .into();
    let reader = op.service().read(op.context(), "object", args).unwrap();
    drop(op);
    let range = BytesRange::from(7..10);
    let mut open = pin!(reader.open(range));
    let mut read = pin!(reader.read(range));
    assert!(poll!(&mut open).is_pending());
    assert!(poll!(&mut read).is_pending());
    let primary_open = attempts.try_recv().unwrap();
    let primary_read = attempts.try_recv().unwrap();
    assert_eq!(*executor.0.lock().unwrap(), [delay, delay]);
    advance(delay).await;
    assert!(poll!(&mut open).is_pending());
    assert!(poll!(&mut read).is_pending());
    let hedge_open = attempts.try_recv().unwrap();
    let hedge_read = attempts.try_recv().unwrap();
    for attempt in [&primary_open, &hedge_open] {
        assert_eq!(attempt.request, Request::Open(range));
    }
    for attempt in [&primary_read, &hedge_read] {
        assert_eq!(attempt.request, Request::Read(range));
    }
    for attempt in [&primary_open, &primary_read, &hedge_open, &hedge_read] {
        let args = attempt.read_args.as_ref().unwrap();
        assert_eq!(args.version(), Some("version-1"));
        assert_eq!(args.if_match(), Some("etag-1"));
    }

    hedge_open.reply.send(Ok("abc")).unwrap();
    hedge_read.reply.send(Ok("xyz")).unwrap();
    let (rp, mut stream) = open.await.unwrap();
    assert!(primary_open.reply.is_closed());
    assert_eq!(rp.metadata().unwrap().content_length(), 100);
    assert_eq!(stream.read().await.unwrap().to_vec(), b"abc");
    assert!(stream.read().await.unwrap().is_empty());
    assert_eq!(read.await.unwrap().1.to_vec(), b"xyz");
    assert!(primary_read.reply.is_closed());
    assert_eq!(readers.load(Ordering::Relaxed), 1);
    assert!(attempts.try_recv().is_err());
}

#[test]
fn histogram_bucket_mapping_is_monotonic_and_bounded() {
    use crate::policy::WindowedHistogram;

    let mut prev_bucket = 0;
    let mut prev_latency = Duration::ZERO;
    for ms in [
        0u64, 1, 2, 3, 4, 5, 7, 8, 9, 10, 15, 16, 20, 31, 32, 39, 40, 64, 100, 250, 500, 1000,
        5000, 32768, 65535, 65536, 120_000,
    ] {
        let input = Duration::from_millis(ms);
        let bucket = WindowedHistogram::latency_to_bucket(input);
        let upper = WindowedHistogram::bucket_to_latency(bucket);
        assert!(bucket >= prev_bucket, "bucket regressed at {ms}ms");
        assert!(upper >= prev_latency, "upper bound regressed at {ms}ms");
        if ms <= 65535 {
            assert!(
                upper >= input.max(Duration::from_millis(1)),
                "upper bound {upper:?} below input {input:?}"
            );
            if ms >= 8 {
                assert!(
                    upper.as_millis() as f64 <= (ms as f64) * 1.26,
                    "quantization error too wide at {ms}ms: upper={upper:?}"
                );
            }
        }
        prev_bucket = bucket;
        prev_latency = upper;
    }
}

#[test]
fn builder_validates_bounds_and_keeps_static_mode_zero_overhead() {
    // Plain static builder allocates no shared policy state (same identity as HedgeLayer::new()).
    let static_layer = HedgeLayer::builder()
        .delay(Duration::from_millis(200))
        .throttle_cooldown(Duration::ZERO)
        .build()
        .unwrap();
    assert!(static_layer.policy.is_none());

    // Explicit adaptive(false) with valid bounds still keeps adaptive off and policy empty.
    let disabled_adaptive = HedgeLayer::builder()
        .adaptive(false)
        .adaptive_percentile(95)
        .build()
        .unwrap();
    assert!(disabled_adaptive.policy.is_none());

    // Setting max_delay before min_delay works in either order when valid.
    let ordered = HedgeLayer::builder()
        .adaptive_max_delay(Duration::from_millis(300))
        .adaptive_min_delay(Duration::from_millis(50))
        .build()
        .unwrap();
    assert!(ordered.policy.as_ref().is_some_and(|p| p.tracks_latency()));

    // Setting only budget_ratio or only budget_burst fills the other with defaults.
    assert!(HedgeLayer::builder().budget_ratio(0.05).build().is_ok());
    assert!(HedgeLayer::builder().budget_burst(5).build().is_ok());

    // Invalid parameters fail cleanly with ConfigInvalid instead of panicking.
    for invalid in [
        HedgeLayer::builder().adaptive_percentile(49),
        HedgeLayer::builder().adaptive_percentile(100),
        HedgeLayer::builder().adaptive_window(Duration::ZERO),
        HedgeLayer::builder().adaptive_window(Duration::from_secs(121)),
        HedgeLayer::builder().adaptive_min_samples(0),
        HedgeLayer::builder()
            .adaptive_min_delay(Duration::from_millis(200))
            .adaptive_max_delay(Duration::from_millis(100)),
        HedgeLayer::builder()
            .adaptive(false)
            .adaptive_percentile(120),
        HedgeLayer::builder().budget_ratio(0.0),
        HedgeLayer::builder().budget_ratio(-0.1),
        HedgeLayer::builder().budget_ratio(1.01),
        HedgeLayer::builder().budget_ratio(f64::NAN),
        HedgeLayer::builder().budget_burst(0),
    ] {
        assert_eq!(
            invalid.build().unwrap_err().kind(),
            ErrorKind::ConfigInvalid
        );
    }
}

#[tokio::test(start_paused = true)]
async fn adaptive_delay_warms_up_from_fallback_ignores_errors_and_clamps() {
    let fallback = Duration::from_secs(2);
    let layer = HedgeLayer::builder()
        .delay(fallback)
        .adaptive_percentile(95)
        .adaptive_window(Duration::from_secs(10))
        .adaptive_min_samples(4)
        .adaptive_min_delay(Duration::from_millis(25))
        .adaptive_max_delay(Duration::from_millis(500))
        .build()
        .unwrap();
    let (op, mut attempts, _) = setup(layer);
    let executor = RecordingExecutor::default();
    let context = op.context().with_executor(Executor::with(executor.clone()));
    let op = op.with_context(context);

    // Fast errors must not count toward warm-up or drag the adaptive delay down.
    for _ in 0..5 {
        let mut stat = pin!(op.stat("missing"));
        assert!(poll!(&mut stat).is_pending());
        let primary = attempts.try_recv().unwrap();
        advance(Duration::from_millis(2)).await;
        primary
            .reply
            .send(Err(Error::new(ErrorKind::NotFound, "missing")))
            .unwrap();
        assert_eq!(stat.await.unwrap_err().kind(), ErrorKind::NotFound);
    }

    // First 4 successful calls (at 10ms) still use static fallback while warming up.
    for _ in 0..4 {
        let mut stat = pin!(op.stat("object"));
        assert!(poll!(&mut stat).is_pending());
        let primary = attempts.try_recv().unwrap();
        advance(Duration::from_millis(10)).await;
        primary.reply.send(Ok("ok")).unwrap();
        assert_eq!(stat.await.unwrap().content_length(), 2);
    }
    assert!(executor.0.lock().unwrap().iter().all(|&d| d == fallback));
    executor.0.lock().unwrap().clear();

    // After min_samples=4 at 10ms, P95 (~12ms) is clamped up to min_delay (25ms).
    let mut stat = pin!(op.stat("slow"));
    assert!(poll!(&mut stat).is_pending());
    assert_eq!(*executor.0.lock().unwrap(), [Duration::from_millis(25)]);
    let primary = attempts.try_recv().unwrap();
    advance(Duration::from_millis(25)).await;
    assert!(poll!(&mut stat).is_pending());
    let hedge = attempts.try_recv().unwrap();
    hedge.reply.send(Ok("fast")).unwrap();
    assert_eq!(stat.await.unwrap().content_length(), 4);
    assert!(primary.reply.is_closed());
}

#[tokio::test(start_paused = true)]
async fn adaptive_delay_isolates_stat_open_and_read_size_buckets() {
    let fallback = Duration::from_secs(3);
    let layer = HedgeLayer::builder()
        .delay(fallback)
        .adaptive_percentile(95)
        .adaptive_window(Duration::from_secs(30))
        .adaptive_min_samples(4)
        .adaptive_min_delay(Duration::from_millis(10))
        .adaptive_max_delay(Duration::from_secs(2))
        .build()
        .unwrap();
    let (op, mut attempts, _) = setup(layer);
    let executor = RecordingExecutor::default();
    let context = op.context().with_executor(Executor::with(executor.clone()));
    let op = op.with_context(context);

    // Warm up `stat` with fast 15ms calls.
    for _ in 0..4 {
        let mut stat = pin!(op.stat("obj"));
        assert!(poll!(&mut stat).is_pending());
        let p = attempts.try_recv().unwrap();
        advance(Duration::from_millis(15)).await;
        p.reply.send(Ok("ok")).unwrap();
        stat.await.unwrap();
    }

    // Warm up small bounded reads (< 64 KiB) with 20ms calls.
    let reader = op
        .service()
        .read(op.context(), "obj", OpRead::new())
        .unwrap();
    let small_range = BytesRange::from(0..1024);
    for _ in 0..4 {
        let mut read = pin!(reader.read(small_range));
        assert!(poll!(&mut read).is_pending());
        let p = attempts.try_recv().unwrap();
        advance(Duration::from_millis(20)).await;
        p.reply.send(Ok("ok")).unwrap();
        read.await.unwrap();
    }

    executor.0.lock().unwrap().clear();

    // Large bounded read (>= 1 MiB) and stream `open` must still be cold and use fallback.
    let large_range = BytesRange::from(0..(4 * 1024 * 1024));
    let mut large_read = pin!(reader.read(large_range));
    assert!(poll!(&mut large_read).is_pending());
    let p_large = attempts.try_recv().unwrap();
    let mut open = pin!(reader.open(small_range));
    assert!(poll!(&mut open).is_pending());
    let p_open = attempts.try_recv().unwrap();

    assert_eq!(*executor.0.lock().unwrap(), [fallback, fallback]);

    p_large.reply.send(Ok("ok")).unwrap();
    p_open.reply.send(Ok("ok")).unwrap();
    large_read.await.unwrap();
    open.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn adaptive_delay_tracks_baseline_latency_shift_across_window() {
    let layer = HedgeLayer::builder()
        .delay(Duration::from_secs(5))
        .adaptive_percentile(95)
        .adaptive_window(Duration::from_secs(2))
        .adaptive_min_samples(4)
        .adaptive_min_delay(Duration::from_millis(10))
        .adaptive_max_delay(Duration::from_secs(2))
        .build()
        .unwrap();
    let (op, mut attempts, _) = setup(layer);
    let executor = RecordingExecutor::default();
    let context = op.context().with_executor(Executor::with(executor.clone()));
    let op = op.with_context(context);

    // Phase 1: fast 20ms baseline.
    for _ in 0..5 {
        let mut stat = pin!(op.stat("obj"));
        assert!(poll!(&mut stat).is_pending());
        let p = attempts.try_recv().unwrap();
        advance(Duration::from_millis(20)).await;
        p.reply.send(Ok("ok")).unwrap();
        stat.await.unwrap();
    }
    executor.0.lock().unwrap().clear();
    let mut check1 = pin!(op.stat("obj"));
    assert!(poll!(&mut check1).is_pending());
    let fast_delay = executor.0.lock().unwrap()[0];
    assert!(
        fast_delay <= Duration::from_millis(32),
        "expected fast adaptive delay, got {fast_delay:?}"
    );
    attempts.try_recv().unwrap().reply.send(Ok("ok")).unwrap();
    check1.await.unwrap();

    // Advance past the 2s window + 200ms slice margin so Phase 1 samples expire.
    advance(Duration::from_secs(3)).await;

    // Phase 2: backend baseline shifts up to 200ms.
    for _ in 0..5 {
        let mut stat = pin!(op.stat("obj"));
        assert!(poll!(&mut stat).is_pending());
        let p = attempts.try_recv().unwrap();
        advance(Duration::from_millis(200)).await;
        p.reply.send(Ok("ok")).unwrap();
        stat.await.unwrap();
    }
    executor.0.lock().unwrap().clear();
    let mut check2 = pin!(op.stat("obj"));
    assert!(poll!(&mut check2).is_pending());
    let shifted_delay = executor.0.lock().unwrap()[0];
    assert!(
        shifted_delay >= Duration::from_millis(192) && shifted_delay <= Duration::from_millis(260),
        "expected adaptive delay near 200ms after shift, got {shifted_delay:?}"
    );
    attempts.try_recv().unwrap().reply.send(Ok("ok")).unwrap();
    check2.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn budget_caps_hedges_and_refills_proportionally_on_primary_requests() {
    let delay = Duration::from_millis(50);
    let layer = HedgeLayer::builder()
        .delay(delay)
        .budget_ratio(0.1)
        .budget_burst(1)
        .build()
        .unwrap();
    let (op, mut attempts, _) = setup(layer);

    // Request 1 uses the initial burst token of 1.
    let mut stat1 = pin!(op.stat("obj"));
    assert!(poll!(&mut stat1).is_pending());
    let p1 = attempts.try_recv().unwrap();
    advance(delay).await;
    assert!(poll!(&mut stat1).is_pending());
    let h1 = attempts.try_recv().unwrap();
    h1.reply.send(Ok("hedge")).unwrap();
    assert_eq!(stat1.await.unwrap().content_length(), 5);
    assert!(p1.reply.is_closed());

    // Next 9 slow requests accumulate 0.9 tokens (< 1.0): none may fire a hedge,
    // yet each primary still completes without blocking.
    for _ in 0..9 {
        let mut stat = pin!(op.stat("obj"));
        assert!(poll!(&mut stat).is_pending());
        let p = attempts.try_recv().unwrap();
        advance(delay * 2).await;
        assert!(poll!(&mut stat).is_pending());
        assert!(
            attempts.try_recv().is_err(),
            "budget should suppress hedge while tokens < 1.0"
        );
        p.reply.send(Ok("primary")).unwrap();
        assert_eq!(stat.await.unwrap().content_length(), 7);
    }

    // The 10th primary brings tokens to 1.0 (10 * 0.1) so hedging resumes cleanly.
    let mut stat10 = pin!(op.stat("obj"));
    assert!(poll!(&mut stat10).is_pending());
    let p10 = attempts.try_recv().unwrap();
    advance(delay).await;
    assert!(poll!(&mut stat10).is_pending());
    let h10 = attempts.try_recv().unwrap();
    h10.reply.send(Ok("hedge")).unwrap();
    assert_eq!(stat10.await.unwrap().content_length(), 5);
    assert!(p10.reply.is_closed());
}

struct MockHttpTransport {
    status: StatusCode,
    retry_after: Option<&'static str>,
}

impl HttpTransport for MockHttpTransport {
    async fn fetch(&self, _: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
        let mut builder = http::Response::builder().status(self.status);
        if let Some(ra) = self.retry_after {
            builder = builder.header("retry-after", ra);
        }
        Ok(builder
            .body(HttpBody::new(futures::stream::empty(), Some(0)))
            .expect("valid mock response"))
    }
}

#[tokio::test(start_paused = true)]
async fn throttle_suppression_honors_http_503_retry_after_and_resumes_after_cooldown() {
    let delay = Duration::from_millis(50);
    let layer = HedgeLayer::builder()
        .delay(delay)
        .budget_ratio(0.05)
        .budget_burst(1)
        .throttle_cooldown(Duration::from_secs(2))
        .build()
        .unwrap();

    let (attempts_tx, mut attempts) = mpsc::unbounded_channel();
    let service = Arc::new(TestService {
        attempts: attempts_tx,
        readers: Arc::new(AtomicUsize::new(0)),
    });
    let base_ctx =
        OperationContext::default().with_http_transport(HttpTransporter::new(MockHttpTransport {
            status: StatusCode::SERVICE_UNAVAILABLE,
            retry_after: Some("5"),
        }));
    let op = Operator::from_parts(base_ctx, service).layer(layer.clone());

    // Trigger an HTTP 503 with Retry-After: 5 through the wrapped HttpTransport.
    let req = http::Request::builder()
        .uri("https://example.test/object")
        .body(Buffer::new())
        .unwrap();
    let resp = op.context().http_transport().fetch(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    // At t = 3s (> 2s cooldown, < 5s Retry-After), hedging must still be suppressed
    // and must NOT consume the single burst token.
    advance(Duration::from_secs(3)).await;
    let mut stat_suppressed = pin!(op.stat("obj"));
    assert!(poll!(&mut stat_suppressed).is_pending());
    let p_sup = attempts.try_recv().unwrap();
    advance(delay * 2).await;
    assert!(poll!(&mut stat_suppressed).is_pending());
    assert!(attempts.try_recv().is_err());
    p_sup.reply.send(Ok("primary")).unwrap();
    stat_suppressed.await.unwrap();

    // Advance past the 5s Retry-After deadline; a cloned layer shares the same state
    // and now resumes hedging with its burst token intact.
    advance(Duration::from_secs(3)).await;
    let (op2, mut attempts2, _) = setup(layer);
    let mut stat_resumed = pin!(op2.stat("obj"));
    assert!(poll!(&mut stat_resumed).is_pending());
    let p_res = attempts2.try_recv().unwrap();
    advance(delay).await;
    assert!(poll!(&mut stat_resumed).is_pending());
    let h_res = attempts2.try_recv().unwrap();
    h_res.reply.send(Ok("hedge")).unwrap();
    assert_eq!(stat_resumed.await.unwrap().content_length(), 5);
    assert!(p_res.reply.is_closed());
}

#[tokio::test(start_paused = true)]
async fn throttle_suppression_cancels_in_flight_hedge_on_http_429_without_burning_budget() {
    let delay = Duration::from_millis(50);
    let layer = HedgeLayer::builder()
        .delay(delay)
        .budget_ratio(0.05)
        .budget_burst(1)
        .throttle_cooldown(Duration::from_secs(2))
        .build()
        .unwrap();

    let (attempts_tx, mut attempts) = mpsc::unbounded_channel();
    let service = Arc::new(TestService {
        attempts: attempts_tx,
        readers: Arc::new(AtomicUsize::new(0)),
    });
    let base_ctx =
        OperationContext::default().with_http_transport(HttpTransporter::new(MockHttpTransport {
            status: StatusCode::TOO_MANY_REQUESTS,
            retry_after: None,
        }));
    let op = Operator::from_parts(base_ctx, service).layer(layer);

    // Start a request before any throttle signal, so its hedge timer is armed.
    let mut in_flight = pin!(op.stat("obj"));
    assert!(poll!(&mut in_flight).is_pending());
    let primary = attempts.try_recv().unwrap();

    // While primary is waiting, an HTTP 429 arrives on the shared transport.
    let req = http::Request::builder()
        .uri("https://example.test/other")
        .body(Buffer::new())
        .unwrap();
    let resp = op.context().http_transport().fetch(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);

    // When the armed timer fires, try_admit_hedge must reject without burning the burst token.
    advance(delay).await;
    assert!(poll!(&mut in_flight).is_pending());
    assert!(attempts.try_recv().is_err());
    primary.reply.send(Ok("primary")).unwrap();
    in_flight.await.unwrap();

    // After the 2s cooldown expires, the preserved burst token allows the next hedge.
    advance(Duration::from_secs(2)).await;
    let mut after = pin!(op.stat("obj"));
    assert!(poll!(&mut after).is_pending());
    let p2 = attempts.try_recv().unwrap();
    advance(delay).await;
    assert!(poll!(&mut after).is_pending());
    let h2 = attempts.try_recv().unwrap();
    h2.reply.send(Ok("hedge")).unwrap();
    assert_eq!(after.await.unwrap().content_length(), 5);
    assert!(p2.reply.is_closed());
}

#[tokio::test(start_paused = true)]
async fn throttle_suppression_reacts_to_service_rate_limited_errors() {
    let delay = Duration::from_millis(50);
    let layer = HedgeLayer::builder()
        .delay(delay)
        .throttle_cooldown(Duration::from_secs(2))
        .build()
        .unwrap();
    let (op, mut attempts, _) = setup(layer);

    let mut limited = pin!(op.stat("obj"));
    assert!(poll!(&mut limited).is_pending());
    attempts
        .try_recv()
        .unwrap()
        .reply
        .send(Err(
            Error::new(ErrorKind::RateLimited, "slow down").set_temporary()
        ))
        .unwrap();
    assert_eq!(limited.await.unwrap_err().kind(), ErrorKind::RateLimited);

    // Immediately afterward, hedging is suppressed during the 2s cooldown.
    let mut during = pin!(op.stat("obj"));
    assert!(poll!(&mut during).is_pending());
    let p = attempts.try_recv().unwrap();
    advance(delay * 2).await;
    assert!(poll!(&mut during).is_pending());
    assert!(attempts.try_recv().is_err());
    p.reply.send(Ok("primary")).unwrap();
    during.await.unwrap();

    // Once cooldown expires, hedging resumes.
    advance(Duration::from_secs(2)).await;
    let mut after = pin!(op.stat("obj"));
    assert!(poll!(&mut after).is_pending());
    let p2 = attempts.try_recv().unwrap();
    advance(delay).await;
    assert!(poll!(&mut after).is_pending());
    let h2 = attempts.try_recv().unwrap();
    h2.reply.send(Ok("hedge")).unwrap();
    assert_eq!(after.await.unwrap().content_length(), 5);
    assert!(p2.reply.is_closed());
}

#[test]
fn registry_parses_enhanced_hedge_options_and_rejects_invalid_values() {
    let registry = OperatorRegistry::get();
    register_hedge_layer(registry);

    // Valid combined configuration via OperatorRegistry.
    let op = registry
        .load((
            services::MEMORY_SCHEME,
            [
                ("layers", "hedge"),
                ("layer.hedge.delay", "200ms"),
                ("layer.hedge.adaptive", "true"),
                ("layer.hedge.adaptive_percentile", "95"),
                ("layer.hedge.adaptive_window", "30s"),
                ("layer.hedge.adaptive_min_samples", "32"),
                ("layer.hedge.adaptive_min_delay", "15ms"),
                ("layer.hedge.adaptive_max_delay", "2s"),
                ("layer.hedge.budget_ratio", "0.05"),
                ("layer.hedge.budget_burst", "8"),
                ("layer.hedge.throttle_cooldown", "10s"),
            ],
        ))
        .unwrap();
    assert_eq!(op.info().scheme(), services::MEMORY_SCHEME);

    // Invalid option values fail fast with ConfigInvalid.
    for (key, value) in [
        ("layer.hedge.adaptive", "maybe"),
        ("layer.hedge.adaptive_percentile", "40"),
        ("layer.hedge.adaptive_window", "0s"),
        ("layer.hedge.adaptive_window", "121s"),
        ("layer.hedge.adaptive_min_samples", "0"),
        ("layer.hedge.budget_ratio", "0"),
        ("layer.hedge.budget_ratio", "1.5"),
        ("layer.hedge.budget_burst", "0"),
        ("layer.hedge.throttle_cooldown", "-1s"),
    ] {
        let err = registry
            .load((services::MEMORY_SCHEME, [("layers", "hedge"), (key, value)]))
            .unwrap_err();
        assert_eq!(
            err.kind(),
            ErrorKind::ConfigInvalid,
            "expected ConfigInvalid for {key}={value}"
        );
    }

    // Inconsistent adaptive_min_delay > adaptive_max_delay fails even with adaptive=false.
    let err = registry
        .load((
            services::MEMORY_SCHEME,
            [
                ("layers", "hedge"),
                ("layer.hedge.adaptive", "false"),
                ("layer.hedge.adaptive_min_delay", "500ms"),
                ("layer.hedge.adaptive_max_delay", "100ms"),
            ],
        ))
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
}

#[tokio::test(start_paused = true)]
async fn adaptive_delay_records_winning_attempt_latency_without_hedge_wait_inflation() {
    let layer = HedgeLayer::builder()
        .delay(Duration::from_millis(500))
        .adaptive_percentile(95)
        .adaptive_window(Duration::from_secs(30))
        .adaptive_min_samples(4)
        .adaptive_min_delay(Duration::from_millis(10))
        .adaptive_max_delay(Duration::from_secs(2))
        .build()
        .unwrap();
    let (op, mut attempts, _) = setup(layer);
    let executor = RecordingExecutor::default();
    let context = op.context().with_executor(Executor::with(executor.clone()));
    let op = op.with_context(context);

    // Four requests where primary stalls 500ms and the hedge wins in 20ms.
    // Recording the winning attempt's own latency (~20ms) prevents P95 from
    // inflating to ~520ms.
    for _ in 0..4 {
        let mut stat = pin!(op.stat("obj"));
        assert!(poll!(&mut stat).is_pending());
        let primary = attempts.try_recv().unwrap();
        advance(Duration::from_millis(500)).await;
        assert!(poll!(&mut stat).is_pending());
        let hedge = attempts.try_recv().unwrap();
        advance(Duration::from_millis(20)).await;
        hedge.reply.send(Ok("fast")).unwrap();
        stat.await.unwrap();
        assert!(primary.reply.is_closed());
    }

    executor.0.lock().unwrap().clear();
    let mut check = pin!(op.stat("obj"));
    assert!(poll!(&mut check).is_pending());
    let chosen = executor.0.lock().unwrap()[0];
    assert!(
        chosen <= Duration::from_millis(32),
        "expected adaptive delay near winning hedge latency (~20ms), got {chosen:?}"
    );
    attempts.try_recv().unwrap().reply.send(Ok("ok")).unwrap();
    check.await.unwrap();
}
