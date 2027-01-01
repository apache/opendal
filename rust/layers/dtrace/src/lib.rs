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

#![cfg(target_os = "linux")]
#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
#![deny(missing_docs)]
use std::cell::LazyCell;
use std::ffi::CString;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;

use bytes::Buf;
use opendal_core::raw::*;
use opendal_core::*;
use probe::probe;
use probe::probe_lazy;

#[cfg(test)]
mod tests;

/// Convert a probe argument to a NUL-terminated C string.
///
/// OpenDAL paths can contain NUL bytes, which a C string cannot represent. Such
/// arguments are reported as an empty string instead of panicking.
fn probe_cstring(value: &str) -> CString {
    CString::new(value).unwrap_or_default()
}

/// `DtraceLayer` supports User Statically-Defined Tracing (USDT) on Linux.
///
/// Enable this experimental layer with `features = ["layers-dtrace"]` in
/// `Cargo.toml`.
///
/// For now we have following probes:
///
/// Probe arguments are NUL-terminated C strings. OpenDAL paths can contain NUL
/// bytes; such paths are reported as an empty string.
///
/// ### For Service
///
/// 1. ${operation}_start, arguments: path
///     1. create_dir
///     2. read
///     3. write
///     4. stat
///     5. list
///     6. presign
///
/// 2. ${operation}_end, arguments: path
///     1. create_dir
///     2. read
///     3. write
///     4. stat
///     5. list
///     6. presign
///
/// `delete_start` and `delete_end` surround deleter creation and take no arguments.
///
/// `copy_start` and `copy_end` surround copier creation and take the source path.
///
/// ### For Reader
///
/// 1. reader_read_start, arguments: path, range
/// 2. reader_read_ok, arguments: path, range, length
/// 3. reader_read_error, arguments: path, range
///
/// ### For Writer
///
/// 1. writer_write_start, arguments: path
/// 2. writer_write_ok, arguments: path, length
/// 3. writer_write_error, arguments: path
/// 4. writer_abort_start, arguments: path
/// 5. writer_abort_ok, arguments: path
/// 6. writer_abort_error, arguments: path
/// 7. writer_close_start, arguments: path
/// 8. writer_close_ok, arguments: path
/// 9. writer_close_error, arguments: path
///
/// ### For Lister
///
/// `lister_next_start`, `lister_next_ok`, and `lister_next_error` take the listing
/// path. `lister_next_ok` covers both an entry and the end of the listing.
///
/// ### For Deleter
///
/// `deleter_delete_start`, `deleter_delete_ok`, and `deleter_delete_error` take
/// the path passed to the deleter. `deleter_delete_ok` means the deleter
/// accepted the request, which may still be buffered.
///
/// `deleter_close_start`, `deleter_close_ok`, and `deleter_close_error` take no
/// arguments and trace the final flush.
///
/// ### For Copier
///
/// Each copier probe takes the source path followed by the destination path.
///
/// - `copier_next_start`, `copier_next_ok`, and `copier_next_error` trace each
///   step. `copier_next_ok` covers both progress and completion.
/// - `copier_close_start`, `copier_close_ok`, and `copier_close_error` trace close.
/// - `copier_abort_start`, `copier_abort_ok`, and `copier_abort_error` trace abort.
///
/// ### For HTTP Transport
///
/// The `opendal` provider emits these probes for requests through the operator's
/// [`OperationContext`].
///
/// - `http_request_start` fires before the transport fetches the request.
/// - `http_request_ok` reports the HTTP status code when the transport returns
///   a response, including responses with 4xx and 5xx status codes.
/// - `http_request_error` fires when the transport returns an error.
/// - `http_response_body_chunk` reports the byte length of each streamed chunk.
/// - `http_response_body_end` fires when the underlying stream reports EOF.
/// - `http_response_body_error` fires when the underlying stream returns an error.
///
/// Example:
///
/// ```no_run
/// # use opendal_core::services;
/// # use opendal_core::Operator;
/// # use opendal_core::Result;
/// # use opendal_layer_dtrace::DtraceLayer;
/// #
/// # #[tokio::main]
/// # async fn main() -> Result<()> {
/// // `Service` provides the low level APIs, we will use `Operator` normally.
/// let op: Operator = Operator::new(services::Memory::default().root("/tmp"))?
///     .layer(DtraceLayer::new());
///
/// let path = "/tmp/test.txt";
/// for _ in 1..100000 {
///     let bs = vec![0; 64 * 1024 * 1024];
///     op.write(path, bs).await?;
///     op.read(path).await?;
/// }
/// # Ok(())
/// # }
/// ```
///
/// On Linux, run `readelf -n` on the compiled binary and look for the
/// `opendal` provider in `.note.stapsdt`. The example uses the `write_start`,
/// `write_end`, `read_start`, and `read_end` probes.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct DtraceLayer {}

impl DtraceLayer {
    /// Create a new [`DtraceLayer`].
    pub fn new() -> Self {
        Self::default()
    }
}

impl Layer for DtraceLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(DtraceService { inner })
    }

    fn apply_context(&self, _service: Servicer, inner: OperationContext) -> OperationContext {
        let transport = HttpTransporter::new(DtraceHttpTransport {
            inner: inner.http_transport().clone(),
        });
        inner.with_http_transport(transport)
    }
}

struct DtraceHttpTransport {
    inner: HttpTransporter,
}

macro_rules! http_probe {
    ($name:ident $(, $arg:expr)*) => {{
        #[cfg(test)]
        tests::record_probe(stringify!($name), &[$($arg as isize),*]);
        probe!(opendal, $name $(, $arg)*);
    }};
}

impl HttpTransport for DtraceHttpTransport {
    async fn fetch(&self, request: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
        self.observe(request, |req| self.inner.fetch(req)).await
    }
    async fn fetch_stream(
        &self,
        request: http::Request<HttpBody>,
    ) -> Result<http::Response<HttpBody>> {
        self.observe(request, |req| self.inner.fetch_stream(req))
            .await
    }
}
impl DtraceHttpTransport {
    async fn observe<B, F: std::future::Future<Output = Result<http::Response<HttpBody>>>>(
        &self,
        request: http::Request<B>,
        send: impl FnOnce(http::Request<B>) -> F,
    ) -> Result<http::Response<HttpBody>> {
        http_probe!(http_request_start);
        let response = send(request).await.inspect_err(|_| {
            http_probe!(http_request_error);
        })?;
        http_probe!(http_request_ok, response.status().as_u16());

        Ok(response.map(|body| body.map_inner(|inner| Box::new(DtraceHttpStream { inner }))))
    }
}

struct DtraceHttpStream {
    inner: Box<dyn HttpBodyStream>,
}

impl HttpBodyStream for DtraceHttpStream {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        let result = self.inner.poll_next(cx);
        match &result {
            Poll::Ready(Some(Ok(chunk))) => {
                http_probe!(http_response_body_chunk, chunk.len());
            }
            Poll::Ready(Some(Err(_))) => {
                http_probe!(http_response_body_error);
            }
            Poll::Ready(None) => {
                http_probe!(http_response_body_end);
            }
            Poll::Pending => {}
        }
        result
    }
}

macro_rules! operation_probe {
    ($name:ident, paths: $($path:expr),+ $(,)?) => {{
        #[cfg(test)]
        tests::record_probe_paths(&[$($path.as_c_str()),+]);
        operation_probe!($name, $($path.as_ptr()),+);
    }};
    ($name:ident $(, $arg:expr)* $(,)?) => {{
        #[cfg(test)]
        tests::record_probe(stringify!($name), &[$($arg as isize),*]);
        probe_lazy!(opendal, $name $(, $arg)*);
    }};
}

#[derive(Debug)]
struct DtraceService {
    inner: Servicer,
}

impl Service for DtraceService {
    type Reader = DtraceWrapper<oio::Reader>;
    type Writer = DtraceWrapper<oio::Writer>;
    type Lister = DtraceWrapper<oio::Lister>;
    type Deleter = DtraceWrapper<oio::Deleter>;
    type Copier = DTraceCopier<oio::Copier>;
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

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let c_path = probe_cstring(path);
        operation_probe!(create_dir_start, c_path.as_ptr());
        let result = self.inner.create_dir(ctx, path, args).await;
        operation_probe!(create_dir_end, c_path.as_ptr());
        result
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let c_path = probe_cstring(path);
        operation_probe!(read_start, c_path.as_ptr());
        let result = self
            .inner
            .read(ctx, path, args)
            .map(|r| DtraceWrapper::new(r, path));
        operation_probe!(read_end, c_path.as_ptr());
        result
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let c_path = probe_cstring(path);
        operation_probe!(write_start, c_path.as_ptr());
        let result = self
            .inner
            .write(ctx, path, args)
            .map(|r| DtraceWrapper::new(r, path));

        operation_probe!(write_end, c_path.as_ptr());
        result
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let c_from = probe_cstring(from);
        operation_probe!(copy_start, paths: c_from);
        let result = self.inner.copy(ctx, from, to, args);
        operation_probe!(copy_end, paths: c_from);
        result.map(|inner| DTraceCopier {
            inner,
            from: c_from,
            to: probe_cstring(to),
        })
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

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        let c_path = probe_cstring(path);
        operation_probe!(stat_start, c_path.as_ptr());
        let result = self.inner.stat(ctx, path, args).await;
        operation_probe!(stat_end, c_path.as_ptr());
        result
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        operation_probe!(delete_start);
        let result = self
            .inner
            .delete(ctx)
            .map(|deleter| DtraceWrapper::new(deleter, ""));
        operation_probe!(delete_end);
        result
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let c_path = probe_cstring(path);
        operation_probe!(list_start, c_path.as_ptr());
        let result = self
            .inner
            .list(ctx, path, args)
            .map(|lister| DtraceWrapper::new(lister, path));
        operation_probe!(list_end, c_path.as_ptr());
        result
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        let c_path = probe_cstring(path);
        operation_probe!(presign_start, c_path.as_ptr());
        let result = self.inner.presign(ctx, path, args).await;
        operation_probe!(presign_end, c_path.as_ptr());
        result
    }
}

struct DtraceWrapper<R> {
    inner: R,
    path: String,
    range: Option<BytesRange>,
}

impl<R> DtraceWrapper<R> {
    fn new(inner: R, path: &str) -> Self {
        Self::with_range(inner, path, None)
    }

    fn with_range(inner: R, path: &str, range: Option<BytesRange>) -> Self {
        Self {
            inner,
            path: path.to_string(),
            range,
        }
    }

    fn range_label(&self) -> String {
        self.range
            .map(|range| range.to_string())
            .unwrap_or_default()
    }
}

impl<R: oio::ReadStream> oio::ReadStream for DtraceWrapper<R> {
    async fn read(&mut self) -> Result<Buffer> {
        let c_path = probe_cstring(&self.path);
        let c_range = probe_cstring(&self.range_label());
        operation_probe!(reader_read_start, c_path.as_ptr(), c_range.as_ptr());
        match self.inner.read().await {
            Ok(bs) => {
                operation_probe!(
                    reader_read_ok,
                    c_path.as_ptr(),
                    c_range.as_ptr(),
                    bs.remaining(),
                );
                Ok(bs)
            }
            Err(e) => {
                operation_probe!(reader_read_error, c_path.as_ptr(), c_range.as_ptr());
                Err(e)
            }
        }
    }
}

impl<R: oio::Read> oio::Read for DtraceWrapper<R> {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let c_path = probe_cstring(&self.path);
        let c_range = probe_cstring(&range.to_string());
        operation_probe!(reader_read_start, c_path.as_ptr(), c_range.as_ptr());
        match self.inner.open(range).await {
            Ok((rp, stream)) => {
                operation_probe!(reader_read_ok, c_path.as_ptr(), c_range.as_ptr(), 0);
                Ok((
                    rp,
                    Box::new(DtraceWrapper::with_range(stream, &self.path, Some(range)))
                        as Box<dyn oio::ReadStreamDyn>,
                ))
            }
            Err(e) => {
                operation_probe!(reader_read_error, c_path.as_ptr(), c_range.as_ptr());
                Err(e)
            }
        }
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let c_path = probe_cstring(&self.path);
        let c_range = probe_cstring(&range.to_string());
        operation_probe!(reader_read_start, c_path.as_ptr(), c_range.as_ptr());
        match self.inner.read(range).await {
            Ok((rp, buffer)) => {
                operation_probe!(
                    reader_read_ok,
                    c_path.as_ptr(),
                    c_range.as_ptr(),
                    buffer.len(),
                );
                Ok((rp, buffer))
            }
            Err(e) => {
                operation_probe!(reader_read_error, c_path.as_ptr(), c_range.as_ptr());
                Err(e)
            }
        }
    }
}

impl<R: oio::Write> oio::Write for DtraceWrapper<R> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let c_path = probe_cstring(&self.path);
        let len = bs.len();
        operation_probe!(writer_write_start, c_path.as_ptr());
        self.inner
            .write(bs)
            .await
            .map(|_| {
                operation_probe!(writer_write_ok, c_path.as_ptr(), len);
            })
            .inspect_err(|_| {
                operation_probe!(writer_write_error, c_path.as_ptr());
            })
    }

    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        self.inner.resume_token()
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        let c_path = probe_cstring(&self.path);
        let len = range.end - range.start;
        operation_probe!(writer_write_start, c_path.as_ptr());
        self.inner
            .write_source(reader, range)
            .await
            .map(|_| {
                operation_probe!(writer_write_ok, c_path.as_ptr(), len);
            })
            .inspect_err(|_| {
                operation_probe!(writer_write_error, c_path.as_ptr());
            })
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        let c_path = probe_cstring(&self.path);
        let len = range
            .size()
            .expect("writer copy range must be absolute and bounded");
        operation_probe!(writer_write_start, c_path.as_ptr());
        self.inner
            .copy_from(path, args, range)
            .await
            .map(|_| {
                operation_probe!(writer_write_ok, c_path.as_ptr(), len);
            })
            .inspect_err(|_| {
                operation_probe!(writer_write_error, c_path.as_ptr());
            })
    }

    async fn abort(&mut self) -> Result<()> {
        let c_path = probe_cstring(&self.path);
        operation_probe!(writer_abort_start, c_path.as_ptr());
        self.inner
            .abort()
            .await
            .map(|_| {
                operation_probe!(writer_abort_ok, c_path.as_ptr());
            })
            .inspect_err(|_| {
                operation_probe!(writer_abort_error, c_path.as_ptr());
            })
    }

    async fn close(&mut self) -> Result<Metadata> {
        let c_path = probe_cstring(&self.path);
        operation_probe!(writer_close_start, c_path.as_ptr());
        self.inner
            .close()
            .await
            .inspect(|_| {
                operation_probe!(writer_close_ok, c_path.as_ptr());
            })
            .inspect_err(|_| {
                operation_probe!(writer_close_error, c_path.as_ptr());
            })
    }
}

impl<R: oio::List> oio::List for DtraceWrapper<R> {
    fn resume_token(&self) -> Result<Option<String>> {
        self.inner.resume_token()
    }

    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        let c_path = LazyCell::new(|| probe_cstring(self.path.as_str()));
        operation_probe!(lister_next_start, c_path.as_ptr());
        self.inner
            .next()
            .await
            .inspect(|_| {
                operation_probe!(lister_next_ok, c_path.as_ptr());
            })
            .inspect_err(|_| {
                operation_probe!(lister_next_error, c_path.as_ptr());
            })
    }
}

impl<R: oio::Delete> oio::Delete for DtraceWrapper<R> {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        let c_path = LazyCell::new(|| probe_cstring(path));
        operation_probe!(deleter_delete_start, c_path.as_ptr());
        self.inner
            .delete(path, args)
            .await
            .inspect(|_| {
                operation_probe!(deleter_delete_ok, c_path.as_ptr());
            })
            .inspect_err(|_| {
                operation_probe!(deleter_delete_error, c_path.as_ptr());
            })
    }

    async fn close(&mut self) -> Result<()> {
        operation_probe!(deleter_close_start);
        self.inner
            .close()
            .await
            .inspect(|_| {
                operation_probe!(deleter_close_ok);
            })
            .inspect_err(|_| {
                operation_probe!(deleter_close_error);
            })
    }
}

struct DTraceCopier<C> {
    inner: C,
    from: CString,
    to: CString,
}

impl<C: oio::Copy> oio::Copy for DTraceCopier<C> {
    async fn next(&mut self) -> Result<Option<usize>> {
        operation_probe!(copier_next_start, paths: self.from, self.to);
        self.inner
            .next()
            .await
            .inspect(|_| {
                operation_probe!(copier_next_ok, paths: self.from, self.to);
            })
            .inspect_err(|_| {
                operation_probe!(copier_next_error, paths: self.from, self.to);
            })
    }

    async fn close(&mut self) -> Result<Metadata> {
        operation_probe!(copier_close_start, paths: self.from, self.to);
        self.inner
            .close()
            .await
            .inspect(|_| {
                operation_probe!(copier_close_ok, paths: self.from, self.to);
            })
            .inspect_err(|_| {
                operation_probe!(copier_close_error, paths: self.from, self.to);
            })
    }

    async fn abort(&mut self) -> Result<()> {
        operation_probe!(copier_abort_start, paths: self.from, self.to);
        self.inner
            .abort()
            .await
            .inspect(|_| {
                operation_probe!(copier_abort_ok, paths: self.from, self.to);
            })
            .inspect_err(|_| {
                operation_probe!(copier_abort_error, paths: self.from, self.to);
            })
    }
}

#[cfg(test)]
mod copier_tests {
    use oio::Copy as _;

    use super::tests::assert_copy_probes;
    use super::*;

    #[tokio::test]
    async fn traces_copy_through_close() -> Result<()> {
        let base = Operator::new(services::Memory::default())?;
        base.write("dir/source", "data").await?;
        let op = base.clone().layer(DtraceLayer::new());

        let mut copier = op.copier("dir/source", "dir/target").await?;
        assert_eq!(copier.next().await?, None);
        let metadata = copier.close().await?;
        assert_eq!(metadata.content_length(), 4);
        assert_eq!(base.read("dir/target").await?.to_vec(), b"data");
        assert_copy_probes(
            "dir/source",
            "dir/target",
            &[
                "copy_start",
                "copy_end",
                "copier_next_start",
                "copier_next_ok",
                "copier_close_start",
                "copier_close_ok",
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn traces_abort_after_copy_step_fails() -> Result<()> {
        let op = Operator::new(services::Memory::default())?.layer(DtraceLayer::new());

        let err = op.copy("missing", "target").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert_copy_probes(
            "missing",
            "target",
            &[
                "copy_start",
                "copy_end",
                "copier_next_start",
                "copier_next_error",
                "copier_abort_start",
                "copier_abort_ok",
            ],
        );
        Ok(())
    }

    struct FailingCopier(Option<usize>);

    impl oio::Copy for FailingCopier {
        async fn next(&mut self) -> Result<Option<usize>> {
            Ok(self.0.take())
        }

        async fn close(&mut self) -> Result<Metadata> {
            Err(Error::new(ErrorKind::ConditionNotMatch, "close failed"))
        }

        async fn abort(&mut self) -> Result<()> {
            Err(Error::new(ErrorKind::Unexpected, "abort failed").set_temporary())
        }
    }

    #[tokio::test]
    async fn traces_copier_progress_and_preserves_close_and_abort_errors() -> Result<()> {
        let mut copier = DTraceCopier {
            inner: FailingCopier(Some(42)),
            from: probe_cstring("source"),
            to: probe_cstring("target"),
        };

        assert_eq!(copier.next().await?, Some(42));
        assert_eq!(copier.next().await?, None);
        let err = copier.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(copier.abort().await.unwrap_err().is_temporary());
        assert_copy_probes(
            "source",
            "target",
            &[
                "copier_next_start",
                "copier_next_ok",
                "copier_next_start",
                "copier_next_ok",
                "copier_close_start",
                "copier_close_error",
                "copier_abort_start",
                "copier_abort_error",
            ],
        );
        Ok(())
    }
}
