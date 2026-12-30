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

use std::future;
use std::future::Future;
use std::pin::pin;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use opendal_service_http::Http;

use super::*;

struct SuspendingTransport;

struct SuspendingBody {
    data: Option<Buffer>,
    yielded: bool,
}

impl HttpBodyStream for SuspendingBody {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        if !self.yielded {
            self.yielded = true;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(self.data.take().map(Ok))
    }
}

impl HttpTransport for SuspendingTransport {
    async fn fetch(&self, request: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
        assert_eq!(request.uri().path(), "/object");
        yield_once().await;

        let data = match *request.method() {
            http::Method::HEAD => None,
            http::Method::GET => Some(Buffer::from("body")),
            _ => panic!("unexpected request method"),
        };
        let size = data.as_ref().map_or(0, Buffer::len) as u64;
        let stream = SuspendingBody {
            data,
            yielded: false,
        };
        Ok(http::Response::builder()
            .header(http::header::CONTENT_LENGTH, "4")
            .body(HttpBody::new(stream, Some(size)))
            .unwrap())
    }
}

#[test]
fn frames_http_dispatch_and_response_consumers() {
    let context =
        OperationContext::default().with_http_transport(HttpTransporter::new(SuspendingTransport));
    let op = Operator::new(Http::default().endpoint("https://example.com"))
        .unwrap()
        .layer(AsyncBacktraceLayer::new())
        .with_context(context);
    let mut cx = Context::from_waker(Waker::noop());

    let mut stat = pin!(op.stat("object"));
    assert!(stat.as_mut().poll(&mut cx).is_pending());
    let dump = async_backtrace::taskdump_tree(true);
    assert!(dump.contains("HttpTransport>::fetch"), "{dump}");

    assert!(stat.as_mut().poll(&mut cx).is_pending());
    let dump = async_backtrace::taskdump_tree(true);
    assert!(dump.contains("Service>::stat"), "{dump}");
    let Poll::Ready(Ok(metadata)) = stat.poll(&mut cx) else {
        panic!("stat did not complete after consuming the response");
    };
    assert_eq!(metadata.content_length(), 4);

    let reader = op
        .service()
        .read(op.context(), "object", OpRead::default())
        .unwrap();
    let mut open = pin!(oio::Read::open(&reader, BytesRange::default()));
    assert!(open.as_mut().poll(&mut cx).is_pending());
    let dump = async_backtrace::taskdump_tree(true);
    assert!(dump.contains("Read>::open"), "{dump}");
    let Poll::Ready(Ok((_, mut stream))) = open.poll(&mut cx) else {
        panic!("reader did not open the response stream");
    };

    {
        let mut read = pin!(oio::ReadStream::read(&mut stream));
        assert!(read.as_mut().poll(&mut cx).is_pending());
        let dump = async_backtrace::taskdump_tree(true);
        assert!(dump.contains("ReadStream>::read"), "{dump}");
    }
    let dump = async_backtrace::taskdump_tree(true);
    assert!(!dump.contains("ReadStream>::read"), "{dump}");

    let Poll::Ready(Ok(data)) = pin!(oio::ReadStream::read_all(&mut stream)).poll(&mut cx) else {
        panic!("body could not be read after cancellation");
    };
    assert_eq!(data.to_vec(), b"body");
}

#[derive(Default)]
struct ExecutorState {
    executed: Mutex<Option<BoxedStaticFuture<()>>>,
    submitted: Mutex<Option<BoxedStaticFuture<()>>>,
    sleep_duration: Mutex<Option<Duration>>,
}

struct QueuedExecutor(Arc<ExecutorState>);

impl Execute for QueuedExecutor {
    fn execute(&self, task: BoxedStaticFuture<()>) {
        *self.0.executed.lock().unwrap() = Some(task);
    }

    fn try_execute(&self, task: BoxedStaticFuture<()>) -> Result<()> {
        let mut submitted = self.0.submitted.lock().unwrap();
        if submitted.is_some() {
            return Err(Error::new(
                ErrorKind::RateLimited,
                "submission queue is full",
            ));
        }
        *submitted = Some(task);
        Ok(())
    }

    fn timeout(&self) -> Option<BoxedStaticFuture<()>> {
        Some(Box::pin(future::ready(())))
    }

    fn sleep(&self, duration: Duration) -> Option<BoxedStaticFuture<()>> {
        *self.0.sleep_duration.lock().unwrap() = Some(duration);
        Some(Box::pin(future::ready(())))
    }
}

#[test]
fn frames_tasks_and_preserves_executor_behavior() {
    let state = Arc::new(ExecutorState::default());
    let context =
        OperationContext::default().with_executor(Executor::with(QueuedExecutor(state.clone())));
    let op = Operator::new(services::Memory::default())
        .unwrap()
        .with_context(context)
        .layer(AsyncBacktraceLayer::new());
    let executor = op.context().executor().inner();

    executor.execute(Box::pin(future::pending()));
    executor.try_execute(Box::pin(future::pending())).unwrap();
    let error = executor
        .try_execute(Box::pin(future::pending()))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);

    let mut executed = state.executed.lock().unwrap().take().unwrap();
    let mut submitted = state.submitted.lock().unwrap().take().unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    assert!(executed.as_mut().poll(&mut cx).is_pending());
    assert!(submitted.as_mut().poll(&mut cx).is_pending());
    let dump = async_backtrace::taskdump_tree(true);
    assert!(dump.contains("Execute>::execute"), "{dump}");
    assert!(dump.contains("Execute>::try_execute"), "{dump}");

    assert!(
        executor
            .timeout()
            .unwrap()
            .as_mut()
            .poll(&mut cx)
            .is_ready()
    );
    let duration = Duration::from_secs(2);
    assert!(
        executor
            .sleep(duration)
            .unwrap()
            .as_mut()
            .poll(&mut cx)
            .is_ready()
    );
    assert_eq!(*state.sleep_duration.lock().unwrap(), Some(duration));
}

#[derive(Debug)]
struct CopyComposeTestService;

impl Service for CopyComposeTestService {
    type Reader = ();
    type Writer = ();
    type Lister = ();
    type Deleter = ();
    type Copier = SuspendingCopier;
    type Composer = SuspendingComposer;

    fn info(&self) -> ServiceInfo {
        ServiceInfo::new("mock", "/", "mock")
    }

    fn capability(&self) -> Capability {
        Capability::new().with_copy(true).with_compose(true)
    }

    fn hints(&self) -> Hints {
        Hints::new()
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        unimplemented!()
    }

    async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
        unimplemented!()
    }

    fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
        unimplemented!()
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        unimplemented!()
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        unimplemented!()
    }

    fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
        unimplemented!()
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        unimplemented!()
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        unimplemented!()
    }

    fn copy(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpCopy,
    ) -> Result<Self::Copier> {
        Ok(SuspendingCopier)
    }

    fn compose(
        &self,
        _ctx: &OperationContext,
        _to: &str,
        _args: OpCompose,
    ) -> Result<Self::Composer> {
        Ok(SuspendingComposer)
    }
}

async fn yield_once() {
    let mut yielded = false;
    future::poll_fn(|cx| {
        if !yielded {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
}

struct SuspendingCopier;

impl oio::Copy for SuspendingCopier {
    async fn next(&mut self) -> Result<Option<usize>> {
        yield_once().await;
        Ok(Some(3))
    }

    async fn close(&mut self) -> Result<Metadata> {
        yield_once().await;
        Ok(MetadataBuilder::file(3).build())
    }

    async fn abort(&mut self) -> Result<()> {
        yield_once().await;
        Ok(())
    }
}

struct SuspendingComposer;

impl oio::Compose for SuspendingComposer {
    async fn compose(&mut self, _path: &str, _args: OpRead) -> Result<()> {
        yield_once().await;
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        yield_once().await;
        Ok(MetadataBuilder::file(4).build())
    }
}

#[test]
fn frames_suspended_copier_and_composer_operations() {
    let service = AsyncBacktraceLayer::new().apply_service(Arc::new(CopyComposeTestService));
    let ctx = OperationContext::default();
    let mut cx = Context::from_waker(Waker::noop());

    let mut copier = service.copy(&ctx, "src", "dst", OpCopy::default()).unwrap();
    {
        let mut fut = pin!(oio::Copy::next(&mut copier));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        let dump = async_backtrace::taskdump_tree(true);
        assert!(dump.contains("Copy>::next"), "{dump}");
        assert!(matches!(fut.poll(&mut cx), Poll::Ready(Ok(Some(3)))));
    }
    {
        let mut fut = pin!(oio::Copy::close(&mut copier));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        let dump = async_backtrace::taskdump_tree(true);
        assert!(dump.contains("Copy>::close"), "{dump}");
        let Poll::Ready(Ok(meta)) = fut.poll(&mut cx) else {
            panic!("copier close did not complete");
        };
        assert_eq!(meta.content_length(), 3);
    }
    {
        let mut fut = pin!(oio::Copy::abort(&mut copier));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        let dump = async_backtrace::taskdump_tree(true);
        assert!(dump.contains("Copy>::abort"), "{dump}");
        assert!(matches!(fut.poll(&mut cx), Poll::Ready(Ok(()))));
    }

    let mut composer = service.compose(&ctx, "dst", OpCompose::default()).unwrap();
    {
        let mut fut = pin!(oio::Compose::compose(
            &mut composer,
            "part1",
            OpRead::default()
        ));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        let dump = async_backtrace::taskdump_tree(true);
        assert!(dump.contains("Compose>::compose"), "{dump}");
        assert!(matches!(fut.poll(&mut cx), Poll::Ready(Ok(()))));
    }
    {
        let mut fut = pin!(oio::Compose::close(&mut composer));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        let dump = async_backtrace::taskdump_tree(true);
        assert!(dump.contains("Compose>::close"), "{dump}");
        let Poll::Ready(Ok(meta)) = fut.poll(&mut cx) else {
            panic!("composer close did not complete");
        };
        assert_eq!(meta.content_length(), 4);
    }
}
