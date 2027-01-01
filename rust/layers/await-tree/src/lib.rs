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

use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;

use await_tree::InstrumentAwait;
use await_tree::Instrumented;
use await_tree::Registry;
use http::Request;
use http::Response;

use opendal_core::raw::*;
use opendal_core::*;

/// `AwaitTreeLayer` instruments service operations, HTTP requests and response bodies,
/// and background tasks for actor-based applications.
///
/// When a registry is available at task submission, the layer gives the
/// background task its own anonymous tree in that registry.
///
/// # AwaitTree
///
/// `await-tree` lets developers dump the execution tree at runtime and annotates
/// each future's span with `instrument_await`.
/// Read more about [await-tree](https://docs.rs/await-tree/latest/await_tree/)
///
/// # Examples
///
/// ```no_run
/// # use opendal_core::services;
/// # use opendal_core::Operator;
/// # use opendal_core::Result;
/// # use opendal_layer_await_tree::AwaitTreeLayer;
/// #
/// # fn main() -> Result<()> {
/// let _ = Operator::new(services::Memory::default())?
///     .layer(AwaitTreeLayer::new());
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct AwaitTreeLayer {}

impl AwaitTreeLayer {
    /// Create a new [`AwaitTreeLayer`].
    pub fn new() -> Self {
        Self::default()
    }
}

impl Layer for AwaitTreeLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(AwaitTreeService { inner })
    }

    fn apply_context(&self, _service: Servicer, inner: OperationContext) -> OperationContext {
        let transport = HttpTransporter::new(AwaitTreeHttpTransport {
            inner: inner.http_transport().clone(),
        });
        let executor = Executor::with(AwaitTreeExecutor {
            inner: inner.executor().clone().into_inner(),
        });

        inner.with_http_transport(transport).with_executor(executor)
    }
}

struct AwaitTreeHttpTransport {
    inner: HttpTransporter,
}

impl HttpTransport for AwaitTreeHttpTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        self.observe(req, |req| self.inner.fetch(req)).await
    }
    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        self.observe(req, |req| self.inner.fetch_stream(req)).await
    }
}
impl AwaitTreeHttpTransport {
    async fn observe<B, F: std::future::Future<Output = Result<Response<HttpBody>>>>(
        &self,
        req: Request<B>,
        send: impl FnOnce(Request<B>) -> F,
    ) -> Result<Response<HttpBody>> {
        let response = send(req).instrument_await("opendal::http::fetch").await?;

        Ok(response.map(|body| body.map_inner(|inner| Box::new(AwaitTreeHttpStream::new(inner)))))
    }
}

struct NextChunk(Option<Box<dyn HttpBodyStream>>);

impl Future for NextChunk {
    type Output = Option<(Box<dyn HttpBodyStream>, Result<Buffer>)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(inner) = self.0.as_mut() else {
            return Poll::Ready(None);
        };
        let item = ready!(inner.poll_next(cx));
        Poll::Ready(self.0.take().zip(item))
    }
}

struct AwaitTreeHttpStream(Option<Instrumented<NextChunk>>);

impl AwaitTreeHttpStream {
    fn new(inner: Box<dyn HttpBodyStream>) -> Self {
        Self(Some(
            NextChunk(Some(inner)).instrument_await("opendal::http::body"),
        ))
    }
}

impl HttpBodyStream for AwaitTreeHttpStream {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        let Some(read) = &mut self.0 else {
            return Poll::Ready(None);
        };
        // Keep the same await span across pending polls, including cancelled waits.
        let Some((inner, item)) = ready!(Pin::new(read).poll(cx)) else {
            self.0 = None;
            return Poll::Ready(None);
        };
        *self = Self::new(inner);
        Poll::Ready(Some(item))
    }
}

struct AwaitTreeExecutor {
    inner: Arc<dyn Execute>,
}

impl AwaitTreeExecutor {
    fn instrument_task(f: BoxedStaticFuture<()>) -> BoxedStaticFuture<()> {
        match Registry::try_current() {
            Some(registry) => {
                let root = registry.register_anonymous("opendal::executor::task");
                Box::pin(root.instrument(f))
            }
            None => f,
        }
    }
}

impl Execute for AwaitTreeExecutor {
    fn execute(&self, f: BoxedStaticFuture<()>) {
        self.inner.execute(Self::instrument_task(f));
    }

    fn try_execute(&self, f: BoxedStaticFuture<()>) -> Result<()> {
        self.inner.try_execute(Self::instrument_task(f))
    }

    fn timeout(&self) -> Option<BoxedStaticFuture<()>> {
        self.inner.timeout()
    }

    fn sleep(&self, duration: Duration) -> Option<BoxedStaticFuture<()>> {
        self.inner.sleep(duration)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

#[derive(Debug)]
struct AwaitTreeService {
    inner: Servicer,
}

impl Service for AwaitTreeService {
    type Reader = AwaitTreeWrapper<oio::Reader>;
    type Writer = AwaitTreeWrapper<oio::Writer>;
    type Lister = AwaitTreeWrapper<oio::Lister>;
    type Deleter = AwaitTreeWrapper<oio::Deleter>;
    type Copier = AwaitTreeWrapper<oio::Copier>;
    type Composer = AwaitTreeWrapper<oio::Composer>;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args).map(AwaitTreeWrapper::new)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner
            .create_dir(ctx, path, args)
            .instrument_await("opendal::create_dir")
            .await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        self.inner.read(ctx, path, args).map(AwaitTreeWrapper::new)
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.inner.write(ctx, path, args).map(AwaitTreeWrapper::new)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner
            .copy(ctx, from, to, args)
            .map(AwaitTreeWrapper::new)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner
            .rename(ctx, from, to, args)
            .instrument_await("opendal::rename")
            .await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner
            .restore(ctx, path, args)
            .instrument_await("opendal::restore")
            .await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner
            .stat(ctx, path, args)
            .instrument_await("opendal::stat")
            .await
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx).map(AwaitTreeWrapper::new)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args).map(AwaitTreeWrapper::new)
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner
            .presign(ctx, path, args)
            .instrument_await("opendal::presign")
            .await
    }
}

struct AwaitTreeWrapper<R> {
    inner: R,
}

impl<R> AwaitTreeWrapper<R> {
    fn new(inner: R) -> Self {
        Self { inner }
    }
}

impl<R: oio::ReadStream> oio::ReadStream for AwaitTreeWrapper<R> {
    async fn read(&mut self) -> Result<Buffer> {
        self.inner.read().instrument_await("opendal::read").await
    }
}

impl<R: oio::Read> oio::Read for AwaitTreeWrapper<R> {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (rp, stream) = self
            .inner
            .open(range)
            .instrument_await("opendal::read")
            .await?;
        Ok((
            rp,
            Box::new(AwaitTreeWrapper::new(stream)) as Box<dyn oio::ReadStreamDyn>,
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        self.inner
            .read(range)
            .instrument_await("opendal::read")
            .await
    }
}

impl<R: oio::Write> oio::Write for AwaitTreeWrapper<R> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.inner
            .write(bs)
            .instrument_await("opendal::write")
            .await
    }

    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        self.inner.resume_token()
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        self.inner
            .write_source(reader, range)
            .instrument_await("opendal::write")
            .await
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        self.inner
            .copy_from(path, args, range)
            .instrument_await("opendal::write")
            .await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().instrument_await("opendal::write").await
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.inner.close().instrument_await("opendal::write").await
    }
}

impl<R: oio::List> oio::List for AwaitTreeWrapper<R> {
    fn resume_token(&self) -> Result<Option<String>> {
        self.inner.resume_token()
    }

    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        self.inner.next().instrument_await("opendal::list").await
    }
}

impl<R: oio::Delete> oio::Delete for AwaitTreeWrapper<R> {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        self.inner
            .delete(path, args)
            .instrument_await("opendal::delete")
            .await
    }

    async fn close(&mut self) -> Result<()> {
        self.inner.close().instrument_await("opendal::delete").await
    }
}

impl<C: oio::Compose> oio::Compose for AwaitTreeWrapper<C> {
    async fn compose(&mut self, path: &str, args: OpRead) -> Result<()> {
        self.inner
            .compose(path, args)
            .instrument_await("opendal::compose")
            .await
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.inner
            .close()
            .instrument_await("opendal::compose")
            .await
    }
}

impl<C: oio::Copy> oio::Copy for AwaitTreeWrapper<C> {
    async fn next(&mut self) -> Result<Option<usize>> {
        self.inner.next().instrument_await("opendal::copy").await
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.inner.close().instrument_await("opendal::copy").await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().instrument_await("opendal::copy").await
    }
}
