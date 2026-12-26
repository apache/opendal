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

use std::collections::HashMap;
use std::sync::Mutex;
use std::task::Poll;
use std::time::Duration;

use futures::{channel::oneshot, executor::block_on, poll, stream};
use http::header::{CONTENT_LENGTH, DATE, RETRY_AFTER};
use http::{Request, Response, StatusCode};
use opendal_core::raw::{BoxedStaticFuture, oio::ReadStream};
use opendal_core::*;
use opendal_layer_retry::RetryLayer;
use opendal_layer_throttle::ThrottleLayer;
use opendal_service_http::Http;

use super::*;

#[test]
fn invalid_configuration_is_rejected() {
    let builder = AimdLayer::builder();
    let mut configs = vec![
        builder.clone().initial_rate(0.0),
        builder.clone().min_rate(-1.0),
        builder.clone().initial_rate(6000.0),
        builder.clone().initial_rate(2000.0).min_rate(3000.0),
        builder.clone().min_rate(10.0).max_rate(1.0),
        builder.clone().decrease_factor(1.0),
        builder.clone().additive_increment(0.0),
        builder.clone().burst(0),
        builder.clone().window(Duration::ZERO),
        builder.clone().window(Duration::MAX),
        builder.clone().min_rate(f64::MIN_POSITIVE),
    ];
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        configs.extend([
            builder.clone().initial_rate(value),
            builder.clone().min_rate(value),
            builder.clone().max_rate(value),
            builder.clone().additive_increment(value),
            builder.clone().decrease_factor(value),
        ]);
    }
    for config in configs {
        assert_eq!(config.build().unwrap_err().kind(), ErrorKind::ConfigInvalid);
    }
}

#[test]
fn implicit_initial_rate_respects_the_configured_range() {
    let layer = AimdLayer::builder().max_rate(10.0).build().unwrap();
    assert_eq!(layer.buckets.read.rate(), 10.0);
    let layer = AimdLayer::builder().min_rate(3000.0).build().unwrap();
    assert_eq!(layer.buckets.read.rate(), 3000.0);
}

fn builder() -> AimdLayerBuilder {
    AimdLayer::builder()
        .initial_rate(0.001)
        .min_rate(0.001)
        .max_rate(100.0)
        .additive_increment(10.0)
        .burst(1)
        .window(Duration::from_secs(3600))
}

pub(super) struct PendingExecutor;

impl Execute for PendingExecutor {
    fn execute(&self, _: BoxedStaticFuture<()>) {
        panic!("admission should not spawn background tasks");
    }

    fn sleep(&self, _: Duration) -> Option<BoxedStaticFuture<()>> {
        Some(Box::pin(std::future::pending()))
    }
}

#[derive(Clone, Default)]
struct CountingTransport(Arc<std::sync::atomic::AtomicUsize>);

impl HttpTransport for CountingTransport {
    async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Response::new(HttpBody::new(
            stream::iter([Ok(Buffer::from("a")), Ok(Buffer::from("b"))]),
            Some(2),
        )))
    }
}

#[test]
fn missing_timer_only_rejects_requests_that_need_to_wait() {
    block_on(async {
        let wire = ControlledTransport::default();
        let op = Operator::new(opendal_core::services::Memory::default())
            .unwrap()
            .with_context(wire.context(Executor::with(())))
            .layer(builder().build().unwrap());
        let transport = op.context().http_transport();
        for (path, operation) in [
            ("/read", Operation::Read),
            ("/write", Operation::Write),
            ("/delete", Operation::Delete),
            ("/list", Operation::List),
        ] {
            transport.fetch(request(path, operation)).await.unwrap();
        }

        let mut waiting = Box::pin(transport.fetch(request("/stat", Operation::Stat)));
        let Poll::Ready(Err(err)) = poll!(&mut waiting) else {
            panic!("admission must fail immediately without a timer");
        };
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(!err.is_temporary());
        assert!(err.message().contains("executor with timer support"));

        transport
            .fetch(
                Request::builder()
                    .uri("/unmarked")
                    .body(Buffer::new())
                    .unwrap(),
            )
            .await
            .unwrap();
        transport
            .fetch(request("/presign", Operation::Presign))
            .await
            .unwrap();
        assert_eq!(
            *wire.calls.lock().unwrap(),
            [
                "/read",
                "/write",
                "/delete",
                "/list",
                "/unmarked",
                "/presign"
            ]
        );
    });
}

#[test]
fn every_operation_uses_its_expected_budget() {
    block_on(async {
        let layer = builder().build().unwrap();
        let transport = AimdTransport {
            inner: HttpTransporter::new(CountingTransport::default()),
            buckets: layer.buckets.clone(),
            executor: Executor::with(PendingExecutor),
        };
        for (bucket, operations) in [
            (&layer.buckets.read, vec![Operation::Read, Operation::Stat]),
            (
                &layer.buckets.write,
                vec![
                    Operation::Write,
                    Operation::Copy,
                    Operation::Compose,
                    Operation::Rename,
                    Operation::Restore,
                    Operation::CreateDir,
                ],
            ),
            (&layer.buckets.delete, vec![Operation::Delete]),
            (&layer.buckets.list, vec![Operation::List]),
        ] {
            bucket.acquire(&()).await.unwrap();
            for operation in operations {
                let req = Request::builder()
                    .extension(operation)
                    .body(Buffer::new())
                    .unwrap();
                let mut pending = Box::pin(transport.fetch(req));
                assert!(
                    poll!(&mut pending).is_pending(),
                    "{operation} must use this budget"
                );
            }
        }
    });
}

#[test]
fn memory_operations_are_not_paced() {
    block_on(async {
        let layer = builder().build().unwrap();
        layer.buckets.read.acquire(&()).await.unwrap();
        layer.buckets.write.acquire(&()).await.unwrap();
        let op = Operator::new(opendal_core::services::Memory::default())
            .unwrap()
            .layer(layer);
        op.write("file", "value").await.unwrap();
        assert_eq!(op.read("file").await.unwrap().to_bytes().as_ref(), b"value");
    });
}

#[derive(Clone, Default)]
struct RecordingExecutor(Arc<Mutex<Vec<Duration>>>);

impl Execute for RecordingExecutor {
    fn execute(&self, _: BoxedStaticFuture<()>) {
        panic!("admission should not spawn background tasks");
    }

    fn sleep(&self, duration: Duration) -> Option<BoxedStaticFuture<()>> {
        self.0.lock().unwrap().push(duration);
        Some(Box::pin(tokio::time::sleep(duration)))
    }
}

#[test]
fn cloned_layers_and_context_replay_share_request_admission() {
    block_on(async {
        let layer = builder().build().unwrap();
        let counting = CountingTransport::default();
        let context = OperationContext::from_parts(
            HttpTransporter::new(counting.clone()),
            Executor::with(PendingExecutor),
        );
        let first = Operator::new(opendal_core::services::Memory::default())
            .unwrap()
            .with_context(context.clone())
            .layer(layer.clone());
        let second = Operator::new(opendal_core::services::Memory::default())
            .unwrap()
            .layer(layer.clone())
            .with_context(context.clone());
        let mut response = first
            .context()
            .http_transport()
            .fetch(
                Request::builder()
                    .extension(Operation::Read)
                    .body(Buffer::new())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response
                .body_mut()
                .read_all()
                .await
                .unwrap()
                .to_bytes()
                .as_ref(),
            b"ab"
        );

        let mut blocked = Box::pin(
            second.context().http_transport().fetch(
                Request::builder()
                    .extension(Operation::Read)
                    .body(Buffer::new())
                    .unwrap(),
            ),
        );
        assert!(poll!(&mut blocked).is_pending());
        drop(blocked);

        let replayed = first.with_context(context);
        let mut blocked = Box::pin(
            replayed.context().http_transport().fetch(
                Request::builder()
                    .extension(Operation::Read)
                    .body(Buffer::new())
                    .unwrap(),
            ),
        );
        assert!(
            poll!(&mut blocked).is_pending(),
            "replay must not reset the bucket"
        );
        assert_eq!(counting.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    });
}

#[tokio::test(start_paused = true)]
async fn replacing_the_executor_preserves_cooldown_and_unspent_tokens() {
    let wire = ControlledTransport::default();
    let context = wire.context(Executor::with(()));
    let op = Operator::new(opendal_core::services::Memory::default())
        .unwrap()
        .with_context(context.clone())
        .layer(fixed_rate_layer());
    wire.respond(
        "/read",
        retry_response(StatusCode::TOO_MANY_REQUESTS, "2", "read throttled"),
    );
    let transport = op.context().http_transport();
    let response = transport
        .fetch(request("/read", Operation::Read))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);

    let mut rejected = Box::pin(transport.fetch(request("/rejected", Operation::Write)));
    let Poll::Ready(Err(err)) = poll!(&mut rejected) else {
        panic!("the ambient Tokio runtime must not supply the missing timer");
    };
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(!err.is_temporary());
    drop(rejected);

    let executor = RecordingExecutor::default();
    let op = op.with_context(context.with_executor(Executor::with(executor.clone())));
    let transport = op.context().http_transport();
    let mut waiting = Box::pin(transport.fetch(request("/write", Operation::Write)));
    assert!(poll!(&mut waiting).is_pending());
    assert_eq!(*executor.0.lock().unwrap(), [Duration::from_secs(2)]);
    assert_eq!(*wire.calls.lock().unwrap(), ["/read"]);

    tokio::time::advance(Duration::from_millis(2001)).await;
    assert!(matches!(poll!(&mut waiting), Poll::Ready(Ok(_))));
    assert_eq!(*wire.calls.lock().unwrap(), ["/read", "/write"]);
}

type TestResponse = Response<&'static str>;

#[derive(Clone, Default)]
struct ControlledTransport {
    calls: Arc<Mutex<Vec<String>>>,
    responses: Arc<Mutex<HashMap<&'static str, oneshot::Receiver<TestResponse>>>>,
}

impl ControlledTransport {
    fn hold_response(&self, path: &'static str) -> oneshot::Sender<TestResponse> {
        let (send, recv) = oneshot::channel();
        assert!(self.responses.lock().unwrap().insert(path, recv).is_none());
        send
    }

    fn respond(&self, path: &'static str, response: TestResponse) {
        self.hold_response(path).send(response).unwrap();
    }

    fn context(&self, executor: Executor) -> OperationContext {
        OperationContext::from_parts(HttpTransporter::new(self.clone()), executor)
    }

    fn with_layer(&self, layer: AimdLayer) -> HttpTransporter {
        Operator::new(opendal_core::services::Memory::default())
            .unwrap()
            .with_context(self.context(Executor::with(RecordingExecutor::default())))
            .layer(layer)
            .context()
            .http_transport()
            .clone()
    }
}

impl HttpTransport for ControlledTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        let path = req.uri().path();
        self.calls.lock().unwrap().push(path.to_owned());
        let recv = self.responses.lock().unwrap().remove(path);
        let response = match recv {
            Some(recv) => recv.await.unwrap(),
            None => Response::builder()
                .header(CONTENT_LENGTH, "2")
                .body("ok")
                .unwrap(),
        };
        Ok(response.map(|body| {
            HttpBody::new(
                stream::iter([Ok(Buffer::from(body))]),
                Some(body.len() as u64),
            )
        }))
    }
}

fn fixed_rate_layer() -> AimdLayer {
    // Less than one token refills during the pauses below, so premature token
    // deductions remain visible when the deadline expires.
    AimdLayer::builder()
        .min_rate(0.01)
        .max_rate(0.01)
        .burst(1)
        .build()
        .unwrap()
}

fn request(path: &'static str, op: Operation) -> Request<Buffer> {
    Request::builder()
        .uri(path)
        .extension(op)
        .body(Buffer::new())
        .unwrap()
}

fn retry_response(status: StatusCode, hint: &'static str, body: &'static str) -> TestResponse {
    Response::builder()
        .status(status)
        .header(RETRY_AFTER, hint)
        .body(body)
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn retry_after_pauses_all_classes_on_clones_of_the_same_layer() {
    let wire = ControlledTransport::default();
    let layer = fixed_rate_layer();
    let first = wire.with_layer(layer.clone());
    let second = wire.with_layer(layer);
    let independent_wire = ControlledTransport::default();
    let independent = independent_wire.with_layer(fixed_rate_layer());
    wire.respond(
        "/read",
        retry_response(StatusCode::TOO_MANY_REQUESTS, "33", "original 429 body"),
    );

    let mut read = Box::pin(first.fetch(request("/read", Operation::Read)));
    let Poll::Ready(Ok(mut response)) = poll!(&mut read) else {
        panic!("the 429 response must be returned without waiting for cooldown");
    };
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()[RETRY_AFTER], "33");
    assert_eq!(
        response.body_mut().read_all().await.unwrap().to_bytes(),
        "original 429 body"
    );

    let mut requests = [
        Box::pin(second.fetch(request("/write", Operation::Write))),
        Box::pin(second.fetch(request("/delete", Operation::Delete))),
        Box::pin(second.fetch(request("/list", Operation::List))),
    ];
    for request in &mut requests {
        assert!(poll!(request).is_pending());
    }
    let mut independent_list = Box::pin(independent.fetch(request("/list", Operation::List)));
    assert!(matches!(poll!(&mut independent_list), Poll::Ready(Ok(_))));
    assert_eq!(*independent_wire.calls.lock().unwrap(), ["/list"]);

    tokio::time::advance(Duration::from_millis(32_999)).await;
    for request in &mut requests {
        assert!(poll!(request).is_pending());
    }
    assert_eq!(*wire.calls.lock().unwrap(), ["/read"]);

    tokio::time::advance(Duration::from_millis(2)).await;
    for request in &mut requests {
        assert!(matches!(poll!(request), Poll::Ready(Ok(_))));
    }
    assert_eq!(
        *wire.calls.lock().unwrap(),
        ["/read", "/write", "/delete", "/list"]
    );

    let mut stat = Box::pin(first.fetch(request("/stat", Operation::Stat)));
    assert!(
        poll!(&mut stat).is_pending(),
        "the read budget still needs a token"
    );
    tokio::time::advance(Duration::from_millis(99_998)).await;
    assert!(poll!(&mut stat).is_pending(), "no refill during cooldown");
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(matches!(poll!(&mut stat), Poll::Ready(Ok(_))));
}

#[tokio::test(start_paused = true)]
async fn retry_after_clamps_default_burst_even_on_a_late_first_poll() {
    let wire = ControlledTransport::default();
    let layer = AimdLayer::builder().initial_rate(8.0).build().unwrap();
    let transport = wire.with_layer(layer);
    wire.respond(
        "/prime-write",
        Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body("write throttled")
            .unwrap(),
    );
    transport
        .fetch(request("/prime-write", Operation::Write))
        .await
        .unwrap();
    wire.respond(
        "/read",
        retry_response(StatusCode::TOO_MANY_REQUESTS, "3", "read throttled"),
    );
    transport
        .fetch(request("/read", Operation::Read))
        .await
        .unwrap();

    let mut write = Box::pin(transport.fetch(request("/write", Operation::Write)));
    let mut next_write = Box::pin(transport.fetch(request("/next-write", Operation::Write)));
    assert!(poll!(&mut write).is_pending());
    assert!(poll!(&mut next_write).is_pending());
    assert_eq!(*wire.calls.lock().unwrap(), ["/prime-write", "/read"]);

    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(
        poll!(&mut next_write).is_pending(),
        "the queue head goes first"
    );
    assert!(matches!(poll!(&mut write), Poll::Ready(Ok(_))));
    assert!(poll!(&mut next_write).is_pending());

    tokio::time::advance(Duration::from_millis(50)).await;
    let mut list = Box::pin(transport.fetch(request("/list", Operation::List)));
    let mut next_list = Box::pin(transport.fetch(request("/next-list", Operation::List)));
    assert!(matches!(poll!(&mut list), Poll::Ready(Ok(_))));
    assert!(poll!(&mut next_list).is_pending());

    tokio::time::advance(Duration::from_millis(74)).await;
    assert!(poll!(&mut next_list).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(matches!(poll!(&mut next_list), Poll::Ready(Ok(_))));
    assert!(poll!(&mut next_write).is_pending());

    tokio::time::advance(Duration::from_millis(123)).await;
    assert!(poll!(&mut next_write).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(matches!(poll!(&mut next_write), Poll::Ready(Ok(_))));
    assert_eq!(
        *wire.calls.lock().unwrap(),
        [
            "/prime-write",
            "/read",
            "/write",
            "/list",
            "/next-list",
            "/next-write"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn retry_after_extends_the_wait_without_changing_fifo_or_cancellation() {
    let wire = ControlledTransport::default();
    let transport = wire.with_layer(
        AimdLayer::builder()
            .min_rate(4.0)
            .max_rate(4.0)
            .build()
            .unwrap(),
    );
    let extend_response = wire.hold_response("/extend");
    let shorter_response = wire.hold_response("/shorter");
    let mut extend = Box::pin(transport.fetch(request("/extend", Operation::Write)));
    let mut shorter = Box::pin(transport.fetch(request("/shorter", Operation::Delete)));
    assert!(poll!(&mut extend).is_pending());
    assert!(poll!(&mut shorter).is_pending());
    wire.respond(
        "/read",
        retry_response(StatusCode::TOO_MANY_REQUESTS, "33", "read throttled"),
    );
    transport
        .fetch(request("/read", Operation::Read))
        .await
        .unwrap();

    let mut timed_out = Box::pin(tokio::time::timeout(
        Duration::from_secs(5),
        transport.fetch(request("/timeout", Operation::List)),
    ));
    let mut first = Box::pin(transport.fetch(request("/first", Operation::List)));
    let mut cancelled = Box::pin(transport.fetch(request("/cancelled", Operation::List)));
    let mut second = Box::pin(transport.fetch(request("/second", Operation::List)));
    assert!(poll!(&mut timed_out).is_pending());
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut cancelled).is_pending());
    assert!(poll!(&mut second).is_pending());
    drop(cancelled);

    tokio::time::advance(Duration::from_secs(6)).await;
    assert!(matches!(poll!(&mut timed_out), Poll::Ready(Err(_))));
    drop(timed_out);
    assert!(poll!(&mut first).is_pending());

    tokio::time::advance(Duration::from_secs(4)).await;
    extend_response
        .send(
            Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header(DATE, "Sun, 06 Nov 1994 08:49:37 GMT")
                .header(RETRY_AFTER, "Sun, 06 Nov 1994 08:50:17 GMT")
                .body("original 503 body")
                .unwrap(),
        )
        .unwrap();
    let Poll::Ready(Ok(mut response)) = poll!(&mut extend) else {
        panic!("the 503 response must be returned without waiting for cooldown");
    };
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.headers()[RETRY_AFTER],
        "Sun, 06 Nov 1994 08:50:17 GMT"
    );
    assert_eq!(
        response.body_mut().read_all().await.unwrap().to_bytes(),
        "original 503 body"
    );

    shorter_response
        .send(retry_response(
            StatusCode::TOO_MANY_REQUESTS,
            "1",
            "still throttled",
        ))
        .unwrap();
    assert!(matches!(poll!(&mut shorter), Poll::Ready(Ok(_))));

    tokio::time::advance(Duration::from_secs(24)).await;
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());
    assert_eq!(
        *wire.calls.lock().unwrap(),
        ["/extend", "/shorter", "/read"]
    );

    tokio::time::advance(Duration::from_millis(15_999)).await;
    assert!(poll!(&mut first).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(
        poll!(&mut second).is_pending(),
        "the first live waiter goes first"
    );
    assert!(matches!(poll!(&mut first), Poll::Ready(Ok(_))));
    assert!(
        poll!(&mut second).is_pending(),
        "the list budget only had one token"
    );
    assert_eq!(
        *wire.calls.lock().unwrap(),
        ["/extend", "/shorter", "/read", "/first"]
    );

    tokio::time::advance(Duration::from_millis(248)).await;
    assert!(poll!(&mut second).is_pending());
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(matches!(poll!(&mut second), Poll::Ready(Ok(_))));
    assert_eq!(
        *wire.calls.lock().unwrap(),
        ["/extend", "/shorter", "/read", "/first", "/second"]
    );
}

#[tokio::test(start_paused = true)]
async fn retry_after_requires_a_marked_429_or_503_and_usable_value() {
    let wire = ControlledTransport::default();
    let transport = wire.with_layer(fixed_rate_layer());
    for (op, status, hint, path) in [
        (None, StatusCode::TOO_MANY_REQUESTS, "33", "/unmarked"),
        (Some(Operation::Read), StatusCode::OK, "33", "/ok"),
        (
            Some(Operation::Write),
            StatusCode::TOO_MANY_REQUESTS,
            "+33",
            "/invalid",
        ),
        (
            Some(Operation::Delete),
            StatusCode::SERVICE_UNAVAILABLE,
            "18446744073709551615",
            "/overflow",
        ),
    ] {
        wire.respond(path, retry_response(status, hint, "response"));
        let mut req = Request::builder().uri(path).body(Buffer::new()).unwrap();
        if let Some(op) = op {
            req.extensions_mut().insert(op);
        }
        let mut response = Box::pin(transport.fetch(req));
        let Poll::Ready(Ok(response)) = poll!(&mut response) else {
            panic!("unexpected cooldown before {path}");
        };
        assert_eq!(response.status(), status);
    }
    let mut list = Box::pin(transport.fetch(request("/list", Operation::List)));
    assert!(matches!(poll!(&mut list), Poll::Ready(Ok(_))));
    assert_eq!(
        *wire.calls.lock().unwrap(),
        ["/unmarked", "/ok", "/invalid", "/overflow", "/list"]
    );
}

fn http_stat_operator(wire: &ControlledTransport) -> Operator {
    Operator::new(Http::default().endpoint("https://example.invalid"))
        .unwrap()
        .with_context(wire.context(Executor::with(RecordingExecutor::default())))
}

#[tokio::test(start_paused = true)]
async fn only_backend_throttling_decreases_the_rate_in_either_layer_order() -> Result<()> {
    use opendal_core::raw::{OpRead, Service, oio::Read};

    struct LimitedTransport;

    impl HttpTransport for LimitedTransport {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            Err(Error::new(ErrorKind::RateLimited, "backend quota exceeded")
                .set_source(std::io::Error::other("quota exceeded")))
        }
    }

    for throttle_first in [true, false] {
        let aimd = AimdLayer::builder().initial_rate(8.0).build()?;
        let throttle = ThrottleLayer::new(4, 4);
        let op = Operator::new(Http::default().endpoint("https://example.invalid"))?.with_context(
            OperationContext::from_parts(
                HttpTransporter::new(LimitedTransport),
                Executor::with(()),
            ),
        );
        let op = if throttle_first {
            op.layer(throttle).layer(aimd.clone())
        } else {
            op.layer(aimd.clone()).layer(throttle)
        };
        let reader = op.service().read(op.context(), "file", OpRead::default())?;
        for size in [5, u64::from(u32::MAX) + 1] {
            let err = reader
                .read(BytesRange::new(0, Some(size)))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::RateLimited);
            assert!(err.is_permanent());
        }

        tokio::time::advance(Duration::from_secs(1)).await;
        aimd.buckets.read.acquire(&()).await?;
        assert_eq!(aimd.buckets.read.rate(), 8.0);

        let err = reader.read(BytesRange::from(0..4)).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RateLimited);
        assert_eq!(err.message(), "backend quota exceeded");

        tokio::time::advance(Duration::from_secs(1)).await;
        aimd.buckets.read.acquire(&()).await?;
        assert_eq!(aimd.buckets.read.rate(), 4.0);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn http_503_decreases_the_rate_even_when_parsed_as_unexpected() {
    let wire = ControlledTransport::default();
    let layer = AimdLayer::builder().initial_rate(8.0).build().unwrap();
    let op = http_stat_operator(&wire).layer(layer.clone());
    wire.respond(
        "/stat",
        retry_response(StatusCode::SERVICE_UNAVAILABLE, "invalid", "unavailable"),
    );
    let error = op.stat("stat").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unexpected);
    assert!(error.is_temporary());

    tokio::time::advance(Duration::from_secs(1)).await;
    layer.buckets.read.acquire(&()).await.unwrap();
    layer.buckets.write.acquire(&()).await.unwrap();
    assert_eq!(layer.buckets.read.rate(), 4.0);
    assert_eq!(layer.buckets.write.rate(), 8.0);
}

#[tokio::test(start_paused = true)]
async fn http_429_decreases_the_rate_even_when_an_inner_retry_succeeds() {
    let wire = ControlledTransport::default();
    let layer = AimdLayer::builder().initial_rate(8.0).build().unwrap();
    let op = http_stat_operator(&wire)
        .layer(
            RetryLayer::new()
                .with_min_delay(Duration::ZERO)
                .with_max_times(1),
        )
        .layer(layer.clone());
    let throttled = Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .body("throttled")
        .unwrap();
    wire.respond("/retried", throttled.clone());
    op.stat("retried").await.unwrap();
    assert_eq!(*wire.calls.lock().unwrap(), ["/retried", "/retried"]);

    tokio::time::advance(Duration::from_secs(1)).await;
    layer.buckets.read.acquire(&()).await.unwrap();
    assert_eq!(layer.buckets.read.rate(), 4.0);

    wire.respond("/also-throttled", throttled);
    op.stat("also-throttled").await.unwrap();
    layer.buckets.read.observe::<()>(&Err(Error::new(
        ErrorKind::RateLimited,
        "service-reported throttling",
    )));
    tokio::time::advance(Duration::from_secs(1)).await;
    layer.buckets.read.acquire(&()).await.unwrap();
    assert_eq!(
        layer.buckets.read.rate(),
        2.0,
        "one decrease for both signals"
    );
}

#[tokio::test(start_paused = true)]
async fn late_first_poll_uses_the_same_post_cooldown_rate_as_a_waiting_request() {
    let early_wire = ControlledTransport::default();
    let late_wire = ControlledTransport::default();
    let make_layer = || AimdLayer::builder().initial_rate(8.0).build().unwrap();
    let early = early_wire.with_layer(make_layer());
    let late = late_wire.with_layer(make_layer());
    for (wire, transport) in [(&early_wire, &early), (&late_wire, &late)] {
        wire.respond(
            "/trigger",
            retry_response(StatusCode::TOO_MANY_REQUESTS, "3", "throttled"),
        );
        transport
            .fetch(request("/trigger", Operation::Read))
            .await
            .unwrap();
    }

    let mut early_first = Box::pin(early.fetch(request("/first", Operation::Read)));
    assert!(poll!(&mut early_first).is_pending());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(matches!(poll!(&mut early_first), Poll::Ready(Ok(_))));

    tokio::time::advance(Duration::from_millis(126)).await;
    let mut early_next = Box::pin(early.fetch(request("/next", Operation::Read)));
    assert!(poll!(&mut early_next).is_pending());
    assert_eq!(*early_wire.calls.lock().unwrap(), ["/trigger", "/first"]);

    let mut late_first = Box::pin(late.fetch(request("/first", Operation::Read)));
    let mut late_next = Box::pin(late.fetch(request("/next", Operation::Read)));
    assert!(matches!(poll!(&mut late_first), Poll::Ready(Ok(_))));
    let late_next_poll = poll!(&mut late_next);
    assert_eq!(
        *late_wire.calls.lock().unwrap(),
        ["/trigger", "/first"],
        "the 4 req/s budget needs 250 ms to earn its second token after cooldown"
    );
    assert!(late_next_poll.is_pending());

    tokio::time::advance(Duration::from_millis(123)).await;
    assert!(poll!(&mut early_next).is_pending());
    assert!(poll!(&mut late_next).is_pending());

    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(matches!(poll!(&mut early_next), Poll::Ready(Ok(_))));
    assert!(matches!(poll!(&mut late_next), Poll::Ready(Ok(_))));
    for wire in [&early_wire, &late_wire] {
        assert_eq!(*wire.calls.lock().unwrap(), ["/trigger", "/first", "/next"]);
    }
}
