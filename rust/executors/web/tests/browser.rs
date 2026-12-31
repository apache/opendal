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

#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use std::future::pending;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::oneshot;
use http::Request;
use http::Response;
use opendal_core::Buffer;
use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::Execute;
use opendal_core::Executor;
use opendal_core::HttpBody;
use opendal_core::HttpTransport;
use opendal_core::HttpTransporter;
use opendal_core::Operator;
use opendal_core::Result;
use opendal_executor_web::WebExecutor;
use opendal_layer_retry::RetryLayer;
use opendal_layer_timeout::TimeoutLayer;
use opendal_service_http::Http;
use wasm_bindgen_test::wasm_bindgen_test;
use wasm_bindgen_test::wasm_bindgen_test_configure;

wasm_bindgen_test_configure!(run_in_browser);

/// Records timer calls and fires every timer without waiting for its delay.
struct TimerSpy;

impl TimerSpy {
    fn install() -> Self {
        js_sys::eval(
            "globalThis.timerSpy = { setTimeout, clearTimeout, delays: [], ids: [], cleared: [] };
            globalThis.setTimeout = (callback, delay) => {
                const id = timerSpy.setTimeout.call(globalThis, callback, 0);
                timerSpy.delays.push(delay);
                timerSpy.ids.push(id);
                return id;
            };
            globalThis.clearTimeout = (id) => {
                timerSpy.cleared.push(id);
                timerSpy.clearTimeout.call(globalThis, id);
            };",
        )
        .unwrap();
        Self
    }

    fn eval(&self, expression: &str) -> String {
        js_sys::eval(expression).unwrap().as_string().unwrap()
    }
}

impl Drop for TimerSpy {
    fn drop(&mut self) {
        js_sys::eval(
            "globalThis.setTimeout = timerSpy.setTimeout;
            globalThis.clearTimeout = timerSpy.clearTimeout;
            delete globalThis.timerSpy;",
        )
        .unwrap();
    }
}

fn operator(transport: impl HttpTransport) -> Operator {
    let op = Operator::new(Http::default().endpoint("http://localhost")).unwrap();
    let context = op
        .base_context()
        .with_executor(Executor::with(WebExecutor::default()))
        .with_http_transport(HttpTransporter::new(transport));
    op.with_context(context)
}

#[wasm_bindgen_test]
async fn submitted_task_runs_in_the_background() {
    let (tx, rx) = oneshot::channel();
    WebExecutor::default()
        .try_execute(Box::pin(async move {
            tx.send(()).unwrap();
        }))
        .unwrap();

    assert_eq!(
        rx.try_recv(),
        Err(oneshot::TryRecvError::Empty),
        "submission must not poll the task"
    );
    rx.await.unwrap();
}

#[wasm_bindgen_test]
async fn sleep_waits_for_the_duration() {
    let start = js_sys::Date::now();
    WebExecutor::default()
        .sleep(Duration::from_millis(50))
        .unwrap()
        .await;
    // Allow for clock rounding between `Date` and the timer.
    assert!(js_sys::Date::now() - start >= 45.0);
}

#[wasm_bindgen_test]
async fn dropping_a_pending_sleep_clears_its_timer() {
    let spy = TimerSpy::install();
    let mut sleep = WebExecutor::default()
        .sleep(Duration::from_secs(60))
        .unwrap();
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(sleep.as_mut().poll(&mut cx).is_pending());
    assert_eq!(spy.eval("String(timerSpy.cleared.length)"), "0");

    drop(sleep);
    assert_eq!(spy.eval("String(timerSpy.ids.length)"), "1");
    assert_eq!(
        spy.eval("String(timerSpy.cleared.includes(timerSpy.ids[0]))"),
        "true"
    );
}

#[wasm_bindgen_test]
async fn sleep_rounds_up_and_splits_delays_beyond_the_set_timeout_limit() {
    let spy = TimerSpy::install();
    let executor = WebExecutor::default();

    executor.sleep(Duration::from_micros(1500)).unwrap().await;
    executor
        .sleep(Duration::from_millis(i32::MAX as u64 + 5))
        .unwrap()
        .await;

    assert_eq!(spy.eval("timerSpy.delays.join()"), "2,2147483647,5");
}

#[wasm_bindgen_test]
async fn retry_layer_backs_off_with_the_web_timer() {
    #[derive(Default)]
    struct FailOnce(AtomicUsize);

    impl HttpTransport for FailOnce {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            match self.0.fetch_add(1, Ordering::Relaxed) {
                0 => Err(Error::new(ErrorKind::RateLimited, "temporary failure").set_temporary()),
                1 => Ok(Response::builder()
                    .header(http::header::CONTENT_LENGTH, "8")
                    .body(HttpBody::empty())
                    .unwrap()),
                _ => panic!("unexpected stat attempt"),
            }
        }
    }

    let op = operator(FailOnce::default()).layer(
        RetryLayer::new()
            .with_max_times(1)
            .with_min_delay(Duration::from_millis(1)),
    );
    assert_eq!(op.stat("file").await.unwrap().content_length(), 8);
}

#[wasm_bindgen_test]
async fn timeout_layer_cancels_a_stalled_request() {
    struct Stalled;

    impl HttpTransport for Stalled {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            pending().await
        }
    }

    let op = operator(Stalled).layer(TimeoutLayer::new().with_timeout(Duration::from_millis(10)));
    let err = op.stat("file").await.unwrap_err();
    assert!(err.is_temporary());
    assert!(
        err.to_string().contains("operation timeout reached"),
        "{err}"
    );
}
