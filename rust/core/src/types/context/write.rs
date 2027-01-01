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

use bytes::Buf;

use crate::raw::oio::Write;
use crate::raw::*;
use crate::*;

/// WriteContext holds the immutable context for give write operation.
pub struct WriteContext {
    /// The composed context used to execute operations.
    ctx: OperationContext,
    /// The composed service to the underlying object storage.
    srv: Servicer,
    /// Path to the file.
    path: String,
    /// Arguments for the write operation.
    args: OpWrite,
    /// Options for the writer.
    options: OpWriter,
}

impl WriteContext {
    /// Create a new WriteContext.
    #[inline]
    pub fn new(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        args: OpWrite,
        options: OpWriter,
    ) -> Self {
        Self {
            ctx,
            srv,
            path,
            args,
            options,
        }
    }

    /// Get the path.
    #[inline]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Get the composed operation context.
    #[inline]
    pub(crate) fn context(&self) -> &OperationContext {
        &self.ctx
    }

    /// Get the composed service.
    #[inline]
    pub(crate) fn service(&self) -> &Servicer {
        &self.srv
    }

    /// Get the arguments.
    #[inline]
    pub fn args(&self) -> &OpWrite {
        &self.args
    }

    /// Get the options.
    #[inline]
    pub fn options(&self) -> &OpWriter {
        &self.options
    }

    fn calculate_chunk_size(&self) -> (Option<usize>, bool) {
        self.options.calculate_chunk_size(&self.srv.capability())
    }

    fn read_context(&self, path: &str, args: OpRead, options: OpReader) -> Result<ReadContext> {
        let reader = self.service().read(self.context(), path, args.clone())?;
        Ok(ReadContext::new(
            self.context().clone(),
            self.service().clone(),
            path.to_string(),
            args,
            options,
            reader,
        ))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteLifecycle {
    Open,
    /// A write or copy accepted bytes but has not finished.
    RequiresAbort,
    /// Cleanup started and can be retried.
    Aborted,
    Closed,
}

/// WriteState shares chunk buffering and lifecycle rules across writer adapters.
pub struct WriteState {
    w: oio::Writer,

    /// The size for buffer, we will flush the underlying storage at the size of this buffer.
    chunk_size: Option<usize>,
    /// If `exact` is true, the size of the data written to the underlying storage is
    /// exactly `chunk_size` bytes.
    exact: bool,
    /// Whether the composed writer can copy source ranges directly.
    can_copy_from: bool,
    lifecycle: WriteLifecycle,
    buffer: oio::QueueBuf,
}

impl WriteState {
    pub(crate) fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        self.w.resume_token()
    }

    /// Create the write state for the given write context.
    pub fn create(ctx: &WriteContext) -> Result<Self> {
        let (chunk_size, exact) = ctx.calculate_chunk_size();
        // A native copy assembles the source range on the service without
        // passing it through the writer, so a full-file checksum write streams
        // copied ranges like any other content.
        let can_copy_from = ctx.service().capability().write_can_copy_from()
            && !ctx.args().append()
            && ctx.args().checksum().is_none();
        let w = ctx.srv.write(&ctx.ctx, ctx.path(), ctx.args().clone())?;

        Ok(Self {
            w,
            chunk_size,
            exact,
            can_copy_from,
            lifecycle: WriteLifecycle::Open,
            buffer: oio::QueueBuf::new(),
        })
    }

    /// Allow building from existing oio::Writer for easier testing.
    #[cfg(test)]
    pub(crate) fn new(w: oio::Writer, chunk_size: Option<usize>, exact: bool) -> Self {
        Self {
            w,
            chunk_size,
            exact,
            can_copy_from: false,
            lifecycle: WriteLifecycle::Open,
            buffer: oio::QueueBuf::new(),
        }
    }

    /// Return whether an adapter must reject new input.
    #[inline]
    pub(crate) fn is_terminal(&self) -> bool {
        self.lifecycle != WriteLifecycle::Open
    }

    /// Write as much of the buffer as the next chunk can accept.
    pub async fn write(&mut self, bs: Buffer) -> Result<usize> {
        self.check_writable()?;
        self.write_chunk(bs).await
    }

    pub(crate) async fn write_all(&mut self, bs: Buffer) -> Result<()> {
        if bs.is_empty() && self.lifecycle == WriteLifecycle::Closed {
            return Ok(());
        }
        self.check_writable()?;
        self.write_buffer(bs)
            .await
            .map_err(|err| err.with_persistent(self.lifecycle == WriteLifecycle::RequiresAbort))?;
        self.lifecycle = WriteLifecycle::Open;
        Ok(())
    }

    fn check_writable(&self) -> Result<()> {
        match self.lifecycle {
            WriteLifecycle::Open => Ok(()),
            WriteLifecycle::RequiresAbort => Err(Error::new(
                ErrorKind::Unexpected,
                "writer must be aborted after accepting data from a failed write or copy",
            )
            .set_persistent()),
            WriteLifecycle::Aborted => Err(Error::new(
                ErrorKind::Unexpected,
                "writer cannot accept data or close after abort has started",
            )),
            WriteLifecycle::Closed => Err(Error::new(
                ErrorKind::Unexpected,
                "writer cannot accept data or close after close has succeeded",
            )),
        }
    }

    // Keep the writer poisoned across awaits until the entire write or copy
    // succeeds, including any final source verification.
    async fn write_buffer(&mut self, mut bs: Buffer) -> Result<()> {
        while !bs.is_empty() {
            let n = self.write_chunk(bs.clone()).await?;
            bs.advance(n);
            self.lifecycle = WriteLifecycle::RequiresAbort;
        }
        Ok(())
    }

    async fn write_chunk(&mut self, mut bs: Buffer) -> Result<usize> {
        let size = bs.len();
        let Some(chunk_size) = self.chunk_size else {
            self.w.write(bs).await?;
            return Ok(size);
        };

        let buffered = self.buffer.len();
        if !self.exact {
            if buffered + size < chunk_size {
                self.buffer.push(bs);
            } else {
                self.flush_buffer(Some(bs)).await?;
            }
            return Ok(size);
        }

        let remaining = if buffered == chunk_size {
            self.flush_buffer(None).await?;
            chunk_size
        } else {
            chunk_size - buffered
        };

        if size <= remaining {
            self.buffer.push(bs);
            return Ok(size);
        }

        // Flush a full chunk before accepting any input from this call. A
        // failed flush leaves only the bytes accepted by earlier calls queued.
        bs.truncate(remaining);
        self.flush_buffer(Some(bs)).await?;
        Ok(remaining)
    }

    async fn flush_buffer(&mut self, tail: Option<Buffer>) -> Result<()> {
        let mut pending = self.buffer.clone();
        if let Some(tail) = tail {
            pending.push(tail);
        }
        self.w.write(pending.collect()).await?;
        self.buffer.clear();
        Ok(())
    }

    /// Copy a source range into this writer, using native execution when possible.
    pub async fn copy_from(
        &mut self,
        ctx: &WriteContext,
        path: &str,
        args: OpRead,
        options: OpReader,
        range: BytesRange,
        limit: Option<u64>,
    ) -> Result<()> {
        const MAX_COPY_FROM_SIZE: u64 = 5 * 1024 * 1024 * 1024;

        self.check_writable()?;
        let source = ctx.read_context(path, args.clone(), options)?;
        source.check_range(range)?;
        if limit == Some(0) || range.size() == Some(0) {
            return Ok(());
        }

        // An unlimited suffix is capped by its requested size. With a limit,
        // resolve the suffix first so the limit counts from its actual start.
        let planned = match (range.size(), limit) {
            (Some(_), None) => range,
            (Some(size), Some(limit)) if !range.is_suffix() => {
                // Clamp before adding the size to avoid overflowing the end.
                let offset = range.offset();
                BytesRange::new(offset, Some(size.min(limit).min(u64::MAX - offset)))
            }
            _ => {
                let absolute = source.parse_into_range(range).await?;
                let size = absolute.end - absolute.start;
                BytesRange::new(absolute.start, Some(size.min(limit.unwrap_or(u64::MAX))))
            }
        };
        if let Some(size) = planned.size()
            && size > MAX_COPY_FROM_SIZE
        {
            return Err(Error::new(
                ErrorKind::RangeNotSatisfied,
                "copy_from range exceeds the 5 GiB per-call limit",
            )
            .with_context("size", size));
        }
        let absolute = source.parse_into_range(planned).await?;
        if absolute.is_empty() {
            if limit.is_some() && !range.is_suffix() {
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range starts at or beyond the end of the object",
                )
                .with_context("offset", absolute.start));
            }
            return Ok(());
        }

        self.drive_copy(Reader::new(source), path, args, absolute, limit)
            .await
            .map_err(|err| err.with_persistent(self.lifecycle == WriteLifecycle::RequiresAbort))?;
        self.lifecycle = WriteLifecycle::Open;
        Ok(())
    }

    async fn drive_copy(
        &mut self,
        reader: Reader,
        path: &str,
        args: OpRead,
        range: std::ops::Range<u64>,
        limit: Option<u64>,
    ) -> Result<()> {
        let mut offset = range.start;
        let mut remaining = range.end - offset;
        // Native parts must be exact. Limited reads accept EOF after the
        // first byte, so stream them through the reader.
        let Some(chunk_size) = self
            .chunk_size
            .filter(|_| self.can_copy_from && limit.is_none())
        else {
            return self
                .stream_range(reader, range.into(), limit.map(|_| remaining))
                .await;
        };

        if !self.buffer.is_empty() && self.buffer.len() < chunk_size {
            let fill = ((chunk_size - self.buffer.len()) as u64).min(remaining);
            self.stream_range(reader.clone(), BytesRange::new(offset, Some(fill)), None)
                .await?;
            offset += fill;
            remaining -= fill;
        }

        // Exact chunking can leave a full chunk queued ahead of native parts.
        if self.buffer.len() == chunk_size {
            self.flush_buffer(None).await?;
        }

        while remaining >= chunk_size as u64 {
            let part_size = if self.exact {
                chunk_size as u64
            } else {
                remaining
            };
            self.w
                .copy_from(path, args.clone(), BytesRange::new(offset, Some(part_size)))
                .await?;
            self.lifecycle = WriteLifecycle::RequiresAbort;
            offset += part_size;
            remaining -= part_size;
        }

        if remaining > 0 {
            self.stream_range(reader, BytesRange::new(offset, Some(remaining)), None)
                .await?;
        }
        Ok(())
    }

    async fn stream_range(
        &mut self,
        reader: Reader,
        range: BytesRange,
        limit: Option<u64>,
    ) -> Result<()> {
        let mut stream = reader.into_stream_with_limit(range, limit).await?;
        while let Some(bs) = stream.next().await? {
            self.write_buffer(bs).await?;
        }
        Ok(())
    }

    /// Finish the write process.
    pub async fn close(&mut self) -> Result<Metadata> {
        self.check_writable()?;
        if !self.buffer.is_empty() {
            self.flush_buffer(None).await?;
        }
        let meta = self.w.close().await?;
        self.lifecycle = WriteLifecycle::Closed;
        Ok(meta)
    }

    /// Abort the write process.
    pub async fn abort(&mut self) -> Result<()> {
        if self.lifecycle == WriteLifecycle::Closed {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "writer cannot be aborted after close has succeeded",
            ));
        }
        self.lifecycle = WriteLifecycle::Aborted;
        self.buffer.clear();
        self.w.abort().await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use asyncband::mutex::Mutex;
    use bytes::Buf;
    use bytes::BufMut;
    use bytes::Bytes;
    use pretty_assertions::assert_eq;
    use rand::{Rng, RngExt, rng};
    use sha2::Digest;
    use sha2::Sha256;

    use super::*;
    use crate::raw::oio::Write;

    fn sha256_digest(data: impl AsRef<[u8]>) -> String {
        use std::fmt::Write;

        let digest = Sha256::digest(data);
        let mut output = String::with_capacity(digest.len() * 2);
        for byte in digest {
            write!(&mut output, "{byte:02x}").expect("writing to String must succeed");
        }
        output
    }

    struct MockWriter {
        buf: Arc<Mutex<Vec<u8>>>,
        write_sizes: Arc<Mutex<Vec<usize>>>,
    }

    impl Write for MockWriter {
        async fn write(&mut self, bs: Buffer) -> Result<()> {
            let size = bs.len();

            let mut write_sizes = self.write_sizes.lock().await;
            write_sizes.push(size);

            let mut buf = self.buf.lock().await;
            buf.put(bs);
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Debug, Clone, Copy)]
    struct WriteFaults {
        fail_on_write: usize,
        write_error_kind: ErrorKind,
        /// Fail the source stream after yielding this many bytes.
        read_error: Option<(usize, ErrorKind)>,
        fail_on_copy: usize,
        pending_on_copy: usize,
        fail_first_abort: bool,
        fail_first_close: bool,
        can_copy_from: bool,
        read_with_if_match: bool,
    }

    impl Default for WriteFaults {
        fn default() -> Self {
            Self {
                fail_on_write: usize::MAX,
                write_error_kind: ErrorKind::Unexpected,
                read_error: None,
                fail_on_copy: usize::MAX,
                pending_on_copy: usize::MAX,
                fail_first_abort: false,
                fail_first_close: false,
                can_copy_from: true,
                read_with_if_match: false,
            }
        }
    }

    #[derive(Debug)]
    struct WriteFaultService {
        inner: Servicer,
        faults: WriteFaults,
    }

    impl Service for WriteFaultService {
        type Reader = oio::Reader;
        type Writer = WriteFault;
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }

        fn capability(&self) -> Capability {
            self.inner
                .capability()
                .with_write_can_multi(true)
                .with_write_multi_min_size(Some(10))
                .with_write_can_copy_from(self.faults.can_copy_from)
                .with_read_with_if_match(self.faults.read_with_if_match)
        }

        fn hints(&self) -> Hints {
            self.inner.hints()
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> Result<RpCreateDir> {
            unreachable!()
        }

        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            self.inner.stat(ctx, path, args).await
        }

        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            let reader = self.inner.read(ctx, path, args)?;
            if path == "source"
                && let Some((bytes_until_error, kind)) = self.faults.read_error
            {
                return Ok(Box::new(CopyReadFault {
                    reader,
                    bytes_until_error,
                    kind,
                }));
            }
            Ok(reader)
        }

        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
            Ok(WriteFault {
                writer: self.inner.write(ctx, path, args)?,
                source: self.inner.clone(),
                ctx: ctx.clone(),
                faults: self.faults,
                write_attempts: 0,
                copy_attempts: 0,
            })
        }

        fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
            unreachable!()
        }

        fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
            unreachable!()
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
            unreachable!()
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> Result<RpRename> {
            unreachable!()
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            unreachable!()
        }
    }

    struct CopyReadFault {
        reader: oio::Reader,
        bytes_until_error: usize,
        kind: ErrorKind,
    }

    impl oio::Read for CopyReadFault {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let (rp, stream) = self.reader.open(range).await?;
            Ok((
                rp,
                Box::new(CopyStreamFault {
                    stream,
                    bytes_until_error: self.bytes_until_error,
                    kind: self.kind,
                }),
            ))
        }

        async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
            self.reader.read(range).await
        }
    }

    struct CopyStreamFault {
        stream: Box<dyn oio::ReadStreamDyn>,
        bytes_until_error: usize,
        kind: ErrorKind,
    }

    impl oio::ReadStream for CopyStreamFault {
        async fn read(&mut self) -> Result<Buffer> {
            if self.bytes_until_error == 0 {
                let err = Error::new(self.kind, "injected source stream failure");
                return Err(match self.kind {
                    ErrorKind::ChecksumMismatch => err.set_persistent(),
                    _ => err.set_temporary(),
                });
            }
            let mut buf = self.stream.read_dyn().await?;
            buf.truncate(buf.len().min(self.bytes_until_error));
            self.bytes_until_error -= buf.len();
            Ok(buf)
        }
    }

    struct WriteFault {
        writer: oio::Writer,
        source: Servicer,
        ctx: OperationContext,
        faults: WriteFaults,
        write_attempts: usize,
        copy_attempts: usize,
    }

    impl Write for WriteFault {
        async fn write(&mut self, bs: Buffer) -> Result<()> {
            self.write_attempts += 1;
            if self.write_attempts == self.faults.fail_on_write {
                return Err(
                    Error::new(self.faults.write_error_kind, "injected flush failure")
                        .set_temporary(),
                );
            }
            self.writer.write(bs).await
        }

        async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
            self.copy_attempts += 1;

            if self.copy_attempts == self.faults.fail_on_copy {
                return Err(
                    Error::new(ErrorKind::Unexpected, "injected copy failure").set_temporary()
                );
            }
            if self.copy_attempts == self.faults.pending_on_copy {
                std::future::pending::<()>().await;
            }
            if args.if_match().is_some() {
                return Err(Error::new(
                    ErrorKind::ConditionNotMatch,
                    "source etag mismatch",
                ));
            }

            let reader = self.source.read(&self.ctx, path, args)?;
            let (_, bs) = oio::Read::read(&reader, range).await?;
            self.writer.write(bs).await
        }

        async fn close(&mut self) -> Result<Metadata> {
            if std::mem::take(&mut self.faults.fail_first_close) {
                return Err(
                    Error::new(ErrorKind::Unexpected, "temporary close failure").set_temporary()
                );
            }
            self.writer.close().await
        }

        async fn abort(&mut self) -> Result<()> {
            if std::mem::take(&mut self.faults.fail_first_abort) {
                return Err(
                    Error::new(ErrorKind::Unexpected, "injected abort failure").set_temporary()
                );
            }
            self.writer.abort().await
        }
    }

    fn with_write_faults(op: &Operator, faults: WriteFaults) -> Operator {
        let (ctx, inner) = op.clone().into_parts();
        Operator::from_parts(ctx, Arc::new(WriteFaultService { inner, faults }))
    }

    fn with_write_fault(op: &Operator, fail_on_write: usize) -> Operator {
        with_write_faults(
            op,
            WriteFaults {
                fail_on_write,
                ..Default::default()
            },
        )
    }

    #[tokio::test]
    async fn test_chunked_writer_temporary_close_failure_remains_retryable() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let op = with_write_faults(
            &op,
            WriteFaults {
                fail_first_close: true,
                ..Default::default()
            },
        );
        let mut writer = op.writer_with("retry-close").chunk(10).await?;
        writer.write("old").await?;

        let err = writer.close().await.unwrap_err();
        assert_eq!(err.message(), "temporary close failure");
        assert!(err.is_temporary());
        writer.close().await?;
        assert_eq!(op.read("retry-close").await?.to_bytes(), "old");
        assert_eq!(
            writer.write("x").await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_retry_inexact_write_after_flush_failure() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let mut writer = with_write_fault(&op, 1).writer("target").await?;
        writer.write("abcde").await?;

        let err = writer
            .write("0123456789")
            .await
            .expect_err("first flush fails");
        assert_eq!(err.message(), "injected flush failure");
        writer.write("0123456789").await?;
        writer.close().await?;

        assert_eq!(op.read("target").await?.to_vec(), b"abcde0123456789");
        Ok(())
    }

    #[tokio::test]
    async fn test_retry_close_after_flush_failure() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let mut writer = with_write_fault(&op, 1).writer("target").await?;
        writer.write("abcde").await?;

        let err = writer.close().await.expect_err("first flush fails");
        assert_eq!(err.message(), "injected flush failure");
        writer.close().await?;

        assert_eq!(op.read("target").await?.to_vec(), b"abcde");
        Ok(())
    }

    #[tokio::test]
    async fn test_retry_copy_from_after_flush_failure() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789").await?;
        let mut writer = with_write_fault(&op, 1)
            .writer_with("target")
            .chunk(10)
            .await?;
        writer.write("abcdefghij").await?;

        let err = writer
            .copy_from("source", 0..10)
            .await
            .expect_err("first flush fails");
        assert_eq!(err.message(), "injected flush failure");
        writer.copy_from("source", 0..10).await?;
        writer.close().await?;

        assert_eq!(op.read("target").await?.to_vec(), b"abcdefghij0123456789");
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_native_copy_requires_abort() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789abcdefghij").await?;
        let op = with_write_faults(
            &op,
            WriteFaults {
                fail_on_copy: 2,
                ..Default::default()
            },
        );
        let mut writer = op.writer_with("target").chunk(10).await?;
        let err = writer.copy_from("source", 0..20).await.unwrap_err();
        assert_eq!(err.message(), "injected copy failure");
        assert!(err.is_persistent());
        assert_copy_requires_abort(&op, &mut writer).await
    }

    #[tokio::test]
    async fn test_cancelled_native_copy_depends_on_accepted_bytes() -> Result<()> {
        for pending_on_copy in [1, 2] {
            let op = Operator::new(services::Memory::default())?;
            op.write("source", "0123456789abcdefghij").await?;
            op.write("other", "abcdefghij").await?;
            let op = with_write_faults(
                &op,
                WriteFaults {
                    pending_on_copy,
                    ..Default::default()
                },
            );
            let mut writer = op.writer_with("target").chunk(10).await?;
            writer.write("0123456789").await?;
            assert!(futures::poll!(std::pin::pin!(writer.copy_from("source", 0..20))).is_pending());

            if pending_on_copy == 2 {
                assert_copy_requires_abort(&op, &mut writer).await?;
            } else {
                writer.write("fresh-data").await?;
                writer.copy_from("other", 0..10).await?;
                writer.close().await?;
                assert_eq!(
                    op.read("target").await?.to_vec(),
                    b"0123456789fresh-dataabcdefghij"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_streamed_copy_requires_abort() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789abcdefghij").await?;

        // The stream can fail after a flush or with all bytes still queued.
        for (chunk, bytes, kind) in [
            (10, 15, ErrorKind::ChecksumMismatch),
            (20, 20, ErrorKind::ChecksumMismatch),
            (20, 10, ErrorKind::Unexpected),
        ] {
            let op = with_write_faults(
                &op,
                WriteFaults {
                    can_copy_from: false,
                    read_error: Some((bytes, kind)),
                    ..Default::default()
                },
            );
            let mut writer = op.writer_with("target").chunk(chunk).await?;
            let err = writer.copy_from("source", 0..20).await.unwrap_err();
            assert_eq!(err.kind(), kind);
            assert_eq!(err.message(), "injected source stream failure");
            assert!(err.is_persistent());
            assert_copy_requires_abort(&op, &mut writer).await?;
        }
        Ok(())
    }

    async fn assert_copy_requires_abort(op: &Operator, writer: &mut Writer) -> Result<()> {
        for err in [
            writer.copy_from("source", 0..20).await.unwrap_err(),
            writer.copy_from("other", 0..10).await.unwrap_err(),
            writer.write("extra").await.unwrap_err(),
            writer.close().await.unwrap_err(),
        ] {
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(err.is_persistent());
        }
        assert!(!op.exists("target").await?);
        writer.abort().await?;
        assert!(!op.exists("target").await?);
        Ok(())
    }

    #[tokio::test]
    async fn test_source_checksum_mismatch_at_zero_progress_preserves_existing_prefix() -> Result<()>
    {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789").await?;
        op.write("replacement", "valid-data").await?;
        let fault_op = with_write_faults(
            &op,
            WriteFaults {
                can_copy_from: false,
                read_error: Some((0, ErrorKind::ChecksumMismatch)),
                ..Default::default()
            },
        );

        let mut writer = fault_op.writer("target").await?;
        writer.write("known-good:").await?;
        let err = writer.copy_from("source", 0..10).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ChecksumMismatch);
        writer.copy_from("replacement", 0..10).await?;
        writer.close().await?;
        assert_eq!(op.read("target").await?.to_vec(), b"known-good:valid-data");

        let mut writer = fault_op.writer("prefix-only").await?;
        writer.write("known-good:").await?;
        let err = writer.copy_from("source", 0..10).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ChecksumMismatch);
        writer.close().await?;
        assert_eq!(op.read("prefix-only").await?.to_vec(), b"known-good:");
        Ok(())
    }

    #[tokio::test]
    async fn test_write_checksum_disables_native_copy_from() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let data = b"0123456789abcdefghij";
        op.write("source", data.to_vec()).await?;
        let fault_op = with_write_faults(
            &op,
            WriteFaults {
                fail_on_copy: 1,
                ..Default::default()
            },
        );
        // Override checksum admission to exercise copy dispatch with the Memory writer.
        let fault_op = fault_op.layer(layers::CapabilityOverrideLayer::new(|mut capability| {
            capability = capability.with_write_with_checksum(true);
            capability
        }));
        let mut writer = fault_op
            .writer_with("target")
            .checksum(Checksum::new(
                ChecksumAlgo::Sha256,
                Sha256::digest(data).to_vec(),
            ))
            .chunk(10)
            .await?;

        writer.copy_from("source", 0..20).await?;
        writer.close().await?;
        assert_eq!(op.read("target").await?.to_vec(), data);
        Ok(())
    }

    #[tokio::test]
    async fn test_partial_destination_failure_and_abort_retry() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789abcdefghijABCDEFGHIJ").await?;
        for kind in [ErrorKind::Unexpected, ErrorKind::ChecksumMismatch] {
            let op = with_write_faults(
                &op,
                WriteFaults {
                    fail_on_write: 2,
                    write_error_kind: kind,
                    fail_first_abort: true,
                    can_copy_from: false,
                    ..Default::default()
                },
            );
            let mut writer = op.writer_with("target").chunk(10).await?;
            let options = crate::options::ReadOptions {
                range: (0..30).into(),
                chunk: Some(5),
                ..Default::default()
            };

            let err = writer
                .copy_from_options("source", options.clone())
                .await
                .unwrap_err();
            assert_eq!(err.kind(), kind);
            assert_eq!(err.message(), "injected flush failure");
            assert!(err.is_persistent());
            assert!(writer.close().await.unwrap_err().is_persistent());
            assert!(
                writer
                    .copy_from_options("source", options.clone())
                    .await
                    .unwrap_err()
                    .is_persistent()
            );

            let err = writer.abort().await.unwrap_err();
            assert_eq!(err.message(), "injected abort failure");
            assert!(err.is_temporary());
            assert_eq!(
                writer.close().await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            assert_eq!(
                op.read("target").await.unwrap_err().kind(),
                ErrorKind::NotFound
            );
            assert!(writer.write("extra").await.is_err());
            assert!(writer.copy_from_options("source", options).await.is_err());
            writer.abort().await?;
            assert!(!op.exists("target").await?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_limited_copies_always_stream() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789abcdefghij").await?;
        let op = with_write_faults(
            &op,
            WriteFaults {
                fail_on_copy: 1,
                ..Default::default()
            },
        );
        for (range, limit, content_length_hint, expected) in [
            ((0..25).into(), 100, None, "0123456789abcdefghij"),
            (BytesRange::suffix(20), 18, None, "0123456789abcdefgh"),
            ((1_u64..).into(), 18, None, "123456789abcdefghi"),
            ((14_u64..).into(), 20, Some(34), "efghij"),
        ] {
            let mut writer = op.writer_with("target").chunk(10).await?;
            writer.write("XYZ").await?;
            writer
                .copy_from_options(
                    "source",
                    crate::options::ReadOptions {
                        range,
                        limit: Some(limit),
                        content_length_hint,
                        ..Default::default()
                    },
                )
                .await?;
            writer.close().await?;
            assert_eq!(
                op.read("target").await?.to_bytes(),
                format!("XYZ{expected}")
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_from_checks_suffix_before_resolving_range() -> Result<()> {
        let op = Operator::new(services::Memory::default())?.layer(
            crate::layers::CapabilityOverrideLayer::from_overrides("read_with_suffix=false")?,
        );
        op.write("source", "0123456789").await?;
        let range = BytesRange::suffix(4);
        let mut writer = op.writer("target").await?;
        let err = writer.copy_from("source", range).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        let err = writer
            .copy_from_options(
                "source",
                crate::options::ReadOptions {
                    range,
                    limit: Some(0),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        writer.copy_from("missing", BytesRange::suffix(0)).await?;
        writer
            .copy_from_options(
                "source",
                crate::options::ReadOptions {
                    range,
                    content_length_hint: Some(10),
                    ..Default::default()
                },
            )
            .await?;
        writer.close().await?;
        assert_eq!(op.read("target").await?.to_bytes(), "6789");
        Ok(())
    }

    #[tokio::test]
    async fn test_exact_copy_from_flushes_prefix_before_native_parts() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789abcdefghij").await?;
        let op = with_write_faults(&op, WriteFaults::default());
        for prefix in ["XYZ", "ABCDEFGHIJ"] {
            let mut writer = op.writer_with("target").chunk(10).await?;
            writer.write(prefix).await?;
            writer.copy_from("source", 0..20).await?;
            writer.close().await?;
            assert_eq!(
                op.read("target").await?.to_bytes(),
                format!("{prefix}0123456789abcdefghij")
            );
        }
        Ok(())
    }

    /// Consecutive `copy_from` calls with misaligned ranges must preserve call
    /// order even when a call ends with the buffer holding exactly `chunk_size`
    /// bytes or a partial tail.
    #[tokio::test]
    async fn test_exact_copy_from_consecutive_calls_preserve_order() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789abcdefghijklmnopqrstuv")
            .await?;
        let mut writer = with_write_faults(&op, WriteFaults::default())
            .writer_with("target")
            .chunk(10)
            .await?;
        writer.write("XYZ").await?;
        writer.copy_from("source", 0..7).await?;
        writer.copy_from("source", 7..20).await?;
        writer.copy_from("source", 20..32).await?;
        writer.copy_from("source", 0..18).await?;
        writer.write("end").await?;
        writer.close().await?;

        assert_eq!(
            op.read("target").await?.to_vec(),
            b"XYZ0123456789abcdefghijklmnopqrstuv0123456789abcdefghend"
        );
        Ok(())
    }

    /// Without an explicit `.chunk()`, `copy_from` uses the service's minimum
    /// multi size in inexact mode; interleaved writes must keep their order.
    #[tokio::test]
    async fn test_inexact_copy_from_preserves_order() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        op.write("source", "0123456789abcdefghij").await?;
        let mut writer = with_write_faults(&op, WriteFaults::default())
            .writer("target")
            .await?;
        writer.write("XYZ").await?;
        writer.copy_from("source", 0..20).await?;
        writer.write("end").await?;
        writer.close().await?;

        assert_eq!(
            op.read("target").await?.to_vec(),
            b"XYZ0123456789abcdefghijend"
        );
        Ok(())
    }

    /// A bounded-range `copy_from` that fails before accepting any bytes must
    /// leave the writer usable for subsequent writes, other copies, and close.
    #[tokio::test]
    async fn test_copy_from_zero_bytes_error_keeps_writer_usable() -> Result<()> {
        // Streaming path failing on a missing source with a non-zero offset.
        let op = Operator::new(services::Memory::default())?;
        op.write("other", "0123456789").await?;
        let mut writer = op.writer("target-stream").await?;
        writer.write("pre:").await?;

        let err = writer
            .copy_from("missing", 5..15)
            .await
            .expect_err("missing source must fail");
        assert_eq!(err.kind(), ErrorKind::NotFound);

        writer.write("mid:").await?;
        writer.copy_from("other", 0..10).await?;
        writer.close().await?;
        assert_eq!(
            op.read("target-stream").await?.to_vec(),
            b"pre:mid:0123456789"
        );

        // Native copy path failing on missing source and ConditionNotMatch.
        let fault_op = with_write_faults(
            &op,
            WriteFaults {
                read_with_if_match: true,
                ..Default::default()
            },
        );
        let mut writer = fault_op.writer_with("target-native").chunk(10).await?;

        let err = writer
            .copy_from("missing", 0..10)
            .await
            .expect_err("missing source must fail");
        assert_eq!(err.kind(), ErrorKind::NotFound);

        let err = writer
            .copy_from_options(
                "other",
                crate::options::ReadOptions {
                    range: (0..10).into(),
                    if_match: Some("\"stale-etag\"".to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect_err("mismatched etag must fail");
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

        writer.write("abcdefghij").await?;
        writer.copy_from("other", 0..10).await?;
        writer.close().await?;
        assert_eq!(
            op.read("target-native").await?.to_vec(),
            b"abcdefghij0123456789"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_retry_exact_write_after_first_flush_failure() -> Result<()> {
        for (prefix, fail_on_write, expected) in [
            ("abcde", 1, "abcde0123456789xyz"),
            ("abcdefghij", 2, "abcdefghij0123456789xyz"),
        ] {
            let op = Operator::new(services::Memory::default())?;
            let mut writer = with_write_fault(&op, fail_on_write)
                .writer_with("target")
                .chunk(10)
                .await?;
            writer.write(prefix).await?;

            let err = writer
                .write("0123456789xyz")
                .await
                .expect_err("flush fails before accepting any bytes of this call");
            assert_eq!(err.message(), "injected flush failure");
            assert!(err.is_temporary());
            writer.write("0123456789xyz").await?;
            writer.close().await?;

            assert_eq!(op.read("target").await?.to_vec(), expected.as_bytes());
        }
        Ok(())
    }

    #[cfg(feature = "futures")]
    #[tokio::test]
    async fn test_sink_position_after_partial_write() -> Result<()> {
        use futures::SinkExt;

        let op = Operator::new(services::Memory::default())?;
        let mut sink = with_write_fault(&op, 2)
            .writer_with("target")
            .chunk(10)
            .await?
            .into_sink();

        let err = sink
            .send(Buffer::from("abcdefghijklmnopqrstuvwxy"))
            .await
            .expect_err("second flush fails");
        assert_eq!(err.message(), "injected flush failure");
        assert_eq!(sink.position(), 10);
        Ok(())
    }

    #[cfg(feature = "futures")]
    #[tokio::test]
    async fn test_partial_write_rejects_adapter_submissions() -> Result<()> {
        use futures::{AsyncWriteExt, SinkExt};

        let op = Operator::new(services::Memory::default())?;
        let poisoned = async || -> Result<Writer> {
            let mut writer = with_write_fault(&op, 2)
                .writer_with("target")
                .chunk(10)
                .await?;
            assert!(
                writer
                    .write("abcdefghijklmnopqrstuvwxy")
                    .await
                    .unwrap_err()
                    .is_persistent()
            );
            Ok(writer)
        };

        let err = poisoned()
            .await?
            .into_sink()
            .feed(Buffer::from("x"))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        let err = poisoned()
            .await?
            .into_futures_async_write()
            .write_all(b"x")
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Other);
        let err = poisoned()
            .await?
            .into_bytes_sink()
            .feed(Bytes::from_static(b"x"))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Other);
        Ok(())
    }

    #[tokio::test]
    async fn test_exact_write_rejects_replay_after_partial_progress() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let mut writer = with_write_fault(&op, 2)
            .writer_with("target")
            .chunk(10)
            .await?;
        let data = "abcdefghijklmnopqrstuvwxy";

        let err = writer.write(data).await.expect_err("second flush fails");
        assert_eq!(err.message(), "injected flush failure");
        assert!(err.is_persistent());
        assert!(writer.write(data).await.is_err());
        assert!(writer.close().await.is_err());
        writer.abort().await?;

        assert!(!op.exists("target").await?);
        Ok(())
    }

    #[tokio::test]
    async fn test_inexact_buf_writer_accepts_entire_writes() -> Result<()> {
        let data = b"abcdefghijklmnopqrstuvwxyz0123456789AB";
        for sizes in [&[15][..], &[15, 5, 15], &[15, 5, 3, 15]] {
            let buf = Arc::new(Mutex::new(vec![]));
            let mut writer = WriteState::new(
                Box::new(MockWriter {
                    buf: buf.clone(),
                    write_sizes: Arc::new(Mutex::new(vec![])),
                }),
                Some(10),
                false,
            );

            let mut offset = 0;
            for &size in sizes {
                let end = offset + size;
                assert_eq!(writer.write(Buffer::from(&data[offset..end])).await?, size);
                offset = end;
            }
            writer.close().await?;
            assert_eq!(buf.lock().await.as_slice(), &data[..offset]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_fuzz_exact_buf_writer() -> Result<()> {
        let mut rng = rng();
        let mut expected = vec![];

        let buf = Arc::new(Mutex::new(vec![]));
        let buffer_size = rng.random_range(1..10);
        let mut writer = WriteState::new(
            Box::new(MockWriter {
                buf: buf.clone(),
                write_sizes: Arc::new(Mutex::new(vec![])),
            }),
            Some(buffer_size),
            true,
        );

        for _ in 0..1000 {
            let size = rng.random_range(1..20);
            let mut content = vec![0; size];
            rng.fill_bytes(&mut content);

            expected.extend_from_slice(&content);

            let mut bs = Bytes::from(content.clone());
            while !bs.is_empty() {
                let n = writer.write(bs.clone().into()).await?;
                bs.advance(n);
            }
        }
        writer.close().await?;

        let buf = buf.lock().await;
        assert_eq!(buf.len(), expected.len());
        assert_eq!(sha256_digest(&*buf), sha256_digest(&expected));
        Ok(())
    }

    #[tokio::test]
    async fn test_exact_buf_writer_chunk_sizes() -> Result<()> {
        for (data, expected_sizes) in [
            ("abcde", &[5][..]),
            ("abcdefghijklmnopqrstuvwxy", &[10, 10, 5]),
        ] {
            let buf = Arc::new(Mutex::new(vec![]));
            let write_sizes = Arc::new(Mutex::new(vec![]));
            let mut writer = WriteState::new(
                Box::new(MockWriter {
                    buf: buf.clone(),
                    write_sizes: write_sizes.clone(),
                }),
                Some(10),
                true,
            );

            let mut remaining = Buffer::from(data);
            while !remaining.is_empty() {
                let consumed = writer.write(remaining.clone()).await?;
                assert!(consumed > 0);
                remaining.advance(consumed);
            }
            writer.close().await?;
            assert_eq!(buf.lock().await.as_slice(), data.as_bytes());
            assert_eq!(write_sizes.lock().await.as_slice(), expected_sizes);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_write_multi_zero_capability_bounds() -> Result<()> {
        let test = async {
            let make_ctx = |overrides: &str, chunk: Option<usize>| -> Result<WriteContext> {
                let op = Operator::new(services::Memory::default())?
                    .layer(layers::CapabilityOverrideLayer::from_overrides(overrides)?);
                let mut options = OpWriter::new();
                if let Some(chunk) = chunk {
                    options = options.with_chunk(chunk);
                }
                Ok(WriteContext::new(
                    op.context().clone(),
                    op.service().clone(),
                    "a".to_string(),
                    OpWrite::new(),
                    options,
                ))
            };

            assert_eq!(
                make_ctx("write_multi_max_size=0", Some(4))?.calculate_chunk_size(),
                (Some(4), true)
            );
            assert_eq!(
                make_ctx("write_multi_min_size=0", None)?.calculate_chunk_size(),
                (None, false)
            );
            assert_eq!(
                make_ctx("write_multi_min_size=0,write_multi_max_size=0", Some(4))?
                    .calculate_chunk_size(),
                (Some(4), true)
            );
            assert_eq!(
                make_ctx("write_multi_min_size=8,write_multi_max_size=0", Some(4))?
                    .calculate_chunk_size(),
                (Some(8), true)
            );

            let five_gib_chunk = usize::try_from(5_u64 << 30).unwrap_or(usize::MAX);
            assert_eq!(
                make_ctx("write_multi_min_size=5368709120", None)?.calculate_chunk_size(),
                (Some(five_gib_chunk), false)
            );

            let op = Operator::new(services::Memory::default())?.layer(
                layers::CapabilityOverrideLayer::from_overrides("write_multi_max_size=0")?,
            );
            op.write_with("a", "hello").chunk(4).await?;
            assert_eq!(op.read("a").await?.to_bytes(), "hello");
            Ok::<(), Error>(())
        };

        tokio::time::timeout(std::time::Duration::from_secs(5), test)
            .await
            .expect("write with write_multi_max_size=0 must not hang")?;
        Ok(())
    }
}
