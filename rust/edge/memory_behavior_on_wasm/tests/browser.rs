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

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Waker};

// The shared behavior tests import I/O and stream extensions through `futures`.
use futures_util as futures;
use gloo_timers::future::sleep;
use opendal::raw::BoxedStaticFuture;
use opendal::raw::Instant;
use opendal::*;
use wasm_bindgen_test::{console_log, wasm_bindgen_test, wasm_bindgen_test_configure};

#[macro_use]
#[path = "../../../opendal/tests/behavior/utils.rs"]
mod utils;
use utils::*;

#[path = "../../../opendal/tests/behavior/async_create_dir.rs"]
mod async_create_dir;
#[path = "../../../opendal/tests/behavior/async_delete.rs"]
mod async_delete;
#[path = "../../../opendal/tests/behavior/async_read.rs"]
mod async_read;
#[path = "../../../opendal/tests/behavior/async_stat.rs"]
mod async_stat;

#[path = "../../../opendal/tests/behavior/async_write.rs"]
mod async_write;

wasm_bindgen_test_configure!(run_in_browser);

static TEST_FIXTURE: Fixture = Fixture::new();

type Trial = (String, Pin<Box<dyn Future<Output = anyhow::Result<()>>>>);

fn build_async_trial<F>(name: &str, op: &Operator, test: impl FnOnce(Operator) -> F) -> Trial
where
    F: Future<Output = anyhow::Result<()>> + 'static,
{
    (name.to_owned(), Box::pin(test(op.clone())))
}

struct BrowserExecutor;

impl Execute for BrowserExecutor {
    fn execute(&self, future: BoxedStaticFuture<()>) {
        wasm_bindgen_futures::spawn_local(future);
    }
}

#[wasm_bindgen_test]
async fn hedge_requires_executor_sleep_only_for_pending_attempts() {
    #[derive(Debug)]
    struct StatService;

    impl raw::Service for StatService {
        type Reader = ();
        type Writer = ();
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> raw::ServiceInfo {
            raw::ServiceInfo::with_scheme("test")
        }

        fn capability(&self) -> Capability {
            Capability::new().with_stat(true)
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn stat(
            &self,
            _: &OperationContext,
            path: &str,
            _: raw::OpStat,
        ) -> Result<raw::RpStat> {
            if path == "pending" {
                std::future::pending().await
            } else {
                Ok(raw::RpStat::new(MetadataBuilder::file(0).build()))
            }
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: raw::OpCreateDir,
        ) -> Result<raw::RpCreateDir> {
            unreachable!("unexpected create_dir")
        }

        fn write(&self, _: &OperationContext, _: &str, _: raw::OpWrite) -> Result<Self::Writer> {
            unreachable!("unexpected write")
        }

        fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
            unreachable!("unexpected delete")
        }

        fn list(&self, _: &OperationContext, _: &str, _: raw::OpList) -> Result<Self::Lister> {
            unreachable!("unexpected list")
        }

        fn copy(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: raw::OpCopy,
        ) -> Result<Self::Copier> {
            unreachable!("unexpected copy")
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: raw::OpRename,
        ) -> Result<raw::RpRename> {
            unreachable!("unexpected rename")
        }

        async fn presign(
            &self,
            _: &OperationContext,
            _: &str,
            _: raw::OpPresign,
        ) -> Result<raw::RpPresign> {
            unreachable!("unexpected presign")
        }

        fn read(&self, _: &OperationContext, _: &str, _: raw::OpRead) -> Result<Self::Reader> {
            unreachable!("unexpected read")
        }
    }

    let ctx = OperationContext::default().with_executor(Executor::with(BrowserExecutor));
    let op = Operator::from_parts(ctx, std::sync::Arc::new(StatService))
        .layer(layers::HedgeLayer::new());
    op.stat("ready").await.unwrap();
    let err = op.stat("pending").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(err.is_permanent());
}

#[wasm_bindgen_test]
async fn tail_cut_requires_executor_sleep_after_cold_start() {
    let op = Operator::new(services::Memory::default())
        .unwrap()
        .with_context(OperationContext::default().with_executor(Executor::with(BrowserExecutor)))
        .layer(layers::TailCutLayer::builder().min_samples(1).build());
    op.write("key", "value").await.unwrap();
    op.stat("key").await.unwrap();
    let err = op.stat("key").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(err.is_permanent());
}

#[wasm_bindgen_test]
async fn timeout_requires_executor_sleep() {
    let op = Operator::new(services::Memory::default())
        .unwrap()
        .with_context(OperationContext::default().with_executor(Executor::with(BrowserExecutor)))
        .layer(layers::TimeoutLayer::default());

    let err = op.stat("key").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(err.is_permanent());

    let err = op.write("key", "value").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(err.is_permanent());
    assert!(op.context().executor().inner().timeout().is_none());
}

#[wasm_bindgen_test]
async fn timeout_preserves_inner_task_deadline_without_sleep() {
    struct TaskExecutor;

    impl Execute for TaskExecutor {
        fn execute(&self, future: BoxedStaticFuture<()>) {
            wasm_bindgen_futures::spawn_local(future);
        }

        fn timeout(&self) -> Option<BoxedStaticFuture<()>> {
            Some(Box::pin(sleep(std::time::Duration::ZERO)))
        }
    }

    let op = Operator::new(services::Memory::default())
        .unwrap()
        .with_context(OperationContext::default().with_executor(Executor::with(TaskExecutor)))
        .layer(layers::TimeoutLayer::default());
    let mut deadline = op.context().executor().inner().timeout().unwrap();
    assert!(
        deadline
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    deadline.await;
}

#[wasm_bindgen_test]
async fn memory_behavior() {
    let op = Operator::new(services::Memory::default().root("/behavior/"))
        .expect("build Memory operator")
        .with_context(OperationContext::default().with_executor(Executor::with(BrowserExecutor)));

    let mut tests = Vec::new();
    async_read::tests(&op, &mut tests);
    async_stat::tests(&op, &mut tests);
    async_create_dir::tests(&op, &mut tests);
    async_write::tests(&op, &mut tests);
    async_delete::tests(&op, &mut tests);

    assert!(!tests.is_empty(), "Memory should register behavior tests");
    for (name, test) in tests {
        console_log!("behavior::{name}");
        test.await
            .unwrap_or_else(|err| panic!("behavior::{name} failed: {err:#}"));
    }
    TEST_FIXTURE.cleanup(op).await;
}
