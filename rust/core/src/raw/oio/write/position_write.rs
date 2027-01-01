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

use std::ops::Range;
use std::sync::Arc;

use crate::raw::oio::{Read as _, ReadStream};
use crate::raw::*;
use crate::*;

/// PositionWrite is used to implement [`oio::Write`] based on position write.
///
/// # Services
///
/// Services like fs support position write.
///
/// # Architecture
///
/// The architecture after adopting [`PositionWrite`]:
///
/// - Services impl `PositionWrite`
/// - `PositionWriter` impl `Write`
/// - Expose `PositionWriter` as `Service::Writer`
///
/// # Requirements
///
/// Services that implement `PositionWrite` must fulfill the following requirements:
///
/// - Writing data based on position: `offset`.
pub trait PositionWrite: Send + Sync + Unpin + 'static {
    /// write_all_at is used to write the data to underlying storage at the specified offset.
    fn write_all_at(
        &self,
        offset: u64,
        buf: Buffer,
    ) -> impl Future<Output = Result<()>> + MaybeSend;

    /// close is used to close the underlying file with known final size.
    fn close(&self, size: u64) -> impl Future<Output = Result<Metadata>> + MaybeSend;

    /// abort is used to abort the underlying abort.
    fn abort(&self) -> impl Future<Output = Result<()>> + MaybeSend;
}

enum PositionInput {
    Buffer(Buffer),
    Source(Arc<dyn oio::ReadDyn>, Range<u64>),
}

struct PositionTask<W: PositionWrite> {
    w: Arc<W>,
    executor: Executor,
    offset: u64,
    input: PositionInput,
}

impl<W: PositionWrite> PositionTask<W> {
    async fn with_timeout<T>(
        &self,
        offset: u64,
        fut: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let Some(timeout) = self.executor.timeout() else {
            return fut.await;
        };
        race_timeout(fut, timeout).await.unwrap_or_else(|| {
            Err(Error::new(ErrorKind::Unexpected, "write position timeout")
                .with_context("offset", offset)
                .set_temporary())
        })
    }

    async fn run(&self) -> Result<()> {
        let (reader, range) = match &self.input {
            PositionInput::Buffer(bs) => {
                return self
                    .with_timeout(self.offset, self.w.write_all_at(self.offset, bs.clone()))
                    .await;
            }
            PositionInput::Source(reader, range) => (reader, range),
        };

        // Each attempt reopens the absolute range. Only the destination offset
        // is relative to the start of the write.
        let (_, mut stream) = self
            .with_timeout(self.offset, reader.open(range.clone().into()))
            .await?;
        let mut remaining = range.end - range.start;
        let mut offset = self.offset;
        loop {
            let buf = self.with_timeout(offset, stream.read()).await?;
            if buf.is_empty() {
                if remaining != 0 {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "write source ended early",
                    ));
                }
                return Ok(());
            }
            let len = buf.len() as u64;
            remaining = remaining
                .checked_sub(len)
                .ok_or_else(|| Error::new(ErrorKind::Unexpected, "write source exceeded range"))?;
            self.with_timeout(offset, self.w.write_all_at(offset, buf))
                .await?;
            offset += len;
        }
    }
}

enum PositionState {
    Empty,
    Buffered(Option<Buffer>),
    Source,
    // A sequential attempt may already have written a prefix. Only a replay
    // of the range or an abort can safely follow.
    IncompleteSource(Range<u64>),
    Failed,
}

/// PositionWriter will implement [`oio::Write`] based on position write.
pub struct PositionWriter<W: PositionWrite> {
    w: Arc<W>,
    executor: Executor,
    next_offset: u64,
    state: PositionState,
    tasks: ConcurrentTasks<PositionTask<W>, ()>,
}

impl<W: PositionWrite> PositionWriter<W> {
    /// Create a new PositionWriter.
    pub fn new(executor: impl Into<Executor>, inner: W, concurrent: usize) -> Self {
        let executor = executor.into();

        Self {
            w: Arc::new(inner),
            executor: executor.clone(),
            next_offset: 0,
            state: PositionState::Empty,
            tasks: ConcurrentTasks::new(executor, concurrent, 0, |task| {
                Box::pin(async move {
                    let result = task.run().await;
                    (task, result)
                })
            }),
        }
    }

    async fn schedule(&mut self, input: PositionInput) -> Result<()> {
        let len = match &input {
            PositionInput::Buffer(bs) => bs.len() as u64,
            PositionInput::Source(_, range) => range.end - range.start,
        };
        let end = self.next_offset.checked_add(len).ok_or_else(|| {
            Error::new(ErrorKind::ConfigInvalid, "position write offset overflow")
        })?;
        // A full queue can report an earlier failure without accepting this input.
        self.tasks
            .execute(PositionTask {
                w: self.w.clone(),
                executor: self.executor.clone(),
                offset: self.next_offset,
                input,
            })
            .await?;
        self.next_offset = end;
        // Each submission can collect one completion. It carries no receipt.
        let _ = self.tasks.pop_result();
        Ok(())
    }
}

impl<W: PositionWrite> oio::Write for PositionWriter<W> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        match &self.state {
            PositionState::Empty | PositionState::Buffered(None) => {}
            PositionState::Buffered(Some(bytes)) => {
                self.schedule(PositionInput::Buffer(bytes.clone())).await?;
            }
            PositionState::Source => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot mix reader and buffer writes",
                ));
            }
            PositionState::IncompleteSource(_) => {
                return Err(Error::new(ErrorKind::Unexpected, "incomplete write source"));
            }
            PositionState::Failed => {
                return Err(Error::new(ErrorKind::Unexpected, "write source failed"));
            }
        }
        self.state = PositionState::Buffered(Some(bs));
        Ok(())
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: Range<u64>,
    ) -> Result<()> {
        match &self.state {
            PositionState::Buffered(_) => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot mix reader and buffer writes",
                ));
            }
            PositionState::IncompleteSource(pending) if pending != &range => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "must retry the same write source range",
                ));
            }
            PositionState::Failed => {
                return Err(Error::new(ErrorKind::Unexpected, "write source failed"));
            }
            _ => {}
        }
        if range.start > range.end {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "inverted write source range",
            ));
        }
        if !range.is_empty() {
            self.state = PositionState::IncompleteSource(range.clone());
            if let Err(err) = self.schedule(PositionInput::Source(reader, range)).await {
                if !err.is_temporary() {
                    self.state = PositionState::Failed;
                }
                return Err(err);
            }
        }
        self.state = PositionState::Source;
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        match &self.state {
            PositionState::Buffered(Some(bytes)) => {
                self.schedule(PositionInput::Buffer(bytes.clone())).await?;
                self.state = PositionState::Buffered(None);
            }
            PositionState::IncompleteSource(_) => {
                return Err(Error::new(ErrorKind::Unexpected, "incomplete write source"));
            }
            PositionState::Failed => {
                return Err(Error::new(ErrorKind::Unexpected, "write source failed"));
            }
            PositionState::Empty | PositionState::Buffered(None) | PositionState::Source => {}
        }

        while self.tasks.next().await.transpose()?.is_some() {}
        self.w.close(self.next_offset).await
    }

    async fn abort(&mut self) -> Result<()> {
        self.tasks.clear();
        self.state = match self.state {
            PositionState::Empty | PositionState::Buffered(_) => PositionState::Empty,
            _ => PositionState::Failed,
        };
        self.w.abort().await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use pretty_assertions::assert_eq;
    use rand::{Rng, RngExt, rng};
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::raw::oio::Write;
    use crate::types::test_utils::{ReadFault, new_mock_read_context};

    struct TestWrite {
        length: u64,
        bytes: HashSet<u64>,
    }

    impl TestWrite {
        pub fn new() -> Arc<Mutex<Self>> {
            let v = Self {
                bytes: HashSet::new(),
                length: 0,
            };

            Arc::new(Mutex::new(v))
        }
    }

    impl PositionWrite for Arc<Mutex<TestWrite>> {
        async fn write_all_at(&self, offset: u64, buf: Buffer) -> Result<()> {
            // Add an async sleep here to enforce some pending.
            sleep(Duration::from_millis(50)).await;

            // We will have 10% percent rate for write part to fail.
            if rng().random_bool(1.0 / 10.0) {
                return Err(
                    Error::new(ErrorKind::Unexpected, "I'm a crazy monkey!").set_temporary()
                );
            }

            let mut test = self.lock().unwrap();
            let size = buf.len() as u64;
            test.length += size;

            let input = (offset..offset + size).collect::<HashSet<_>>();

            assert!(
                test.bytes.is_disjoint(&input),
                "input should not have overlap"
            );
            test.bytes.extend(input);

            Ok(())
        }

        async fn close(&self, _size: u64) -> Result<Metadata> {
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_position_writer_with_concurrent_errors() {
        let mut rng = rng();

        let mut w = PositionWriter::new(crate::test_executor(), TestWrite::new(), 200);
        let mut total_size = 0u64;

        for _ in 0..1000 {
            let size = rng.random_range(1..1024);
            total_size += size as u64;

            let mut bs = vec![0; size];
            rng.fill_bytes(&mut bs);

            loop {
                match w.write(bs.clone().into()).await {
                    Ok(_) => break,
                    Err(e) => {
                        println!("write error: {e:?}");
                        continue;
                    }
                }
            }
        }

        loop {
            match w.close().await {
                Ok(n) => {
                    println!("close: {n:?}");
                    break;
                }
                Err(e) => {
                    println!("close error: {e:?}");
                    continue;
                }
            }
        }

        let actual_bytes = w.w.lock().unwrap().bytes.clone();
        let expected_bytes: HashSet<_> = (0..total_size).collect();
        assert_eq!(actual_bytes, expected_bytes);

        let actual_size = w.w.lock().unwrap().length;
        assert_eq!(actual_size, total_size);
    }

    struct FailingWrite;

    impl PositionWrite for FailingWrite {
        async fn write_all_at(&self, _offset: u64, _buf: Buffer) -> Result<()> {
            Err(Error::new(ErrorKind::Unexpected, "backend write failed"))
        }

        async fn close(&self, _size: u64) -> Result<Metadata> {
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_position_writer_surfaces_permanent_error_within_concurrent_window() {
        let concurrent = 8;
        let mut w = PositionWriter::new(crate::test_executor(), FailingWrite, concurrent);
        let bs = Buffer::from(vec![0u8; 8]);

        let mut first_error_at = None;
        for i in 1..=concurrent + 4 {
            match w.write(bs.clone()).await {
                Ok(()) => continue,
                Err(_) => {
                    first_error_at = Some(i);
                    break;
                }
            }
        }

        let first_error_at = first_error_at
            .expect("write must surface the backend error inside the concurrent window");
        // One write stays in cache; ConcurrentTasks then holds at most `concurrent`
        // tasks when prefetch is 0. The next write awaits the queue head.
        assert_eq!(first_error_at, concurrent + 2);
    }

    struct TimeoutExecutor {
        exec: Arc<dyn Execute>,
        timeout: Duration,
    }

    impl TimeoutExecutor {
        fn new(timeout: Duration) -> Self {
            Self {
                exec: crate::test_executor().into_inner(),
                timeout,
            }
        }
    }

    impl Execute for TimeoutExecutor {
        fn execute(&self, f: BoxedStaticFuture<()>) {
            self.exec.execute(f)
        }

        fn timeout(&self) -> Option<BoxedStaticFuture<()>> {
            self.exec.sleep(self.timeout)
        }
    }

    struct StallingWrite {
        stall_offset: u64,
        stalled: AtomicBool,
        attempts: AtomicUsize,
        data: Mutex<Vec<u8>>,
        closed_size: Mutex<Option<u64>>,
    }

    impl StallingWrite {
        fn new(stall_offset: u64) -> Arc<Self> {
            Arc::new(Self {
                stall_offset,
                stalled: AtomicBool::new(false),
                attempts: AtomicUsize::new(0),
                data: Mutex::new(Vec::new()),
                closed_size: Mutex::new(None),
            })
        }
    }

    impl PositionWrite for Arc<StallingWrite> {
        async fn write_all_at(&self, offset: u64, buf: Buffer) -> Result<()> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            if offset == self.stall_offset && !self.stalled.swap(true, Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }

            let mut data = self.data.lock().unwrap();
            let start = offset as usize;
            let bytes = buf.to_bytes();
            let end = start + bytes.len();
            if data.len() < end {
                data.resize(end, 0);
            }
            data[start..end].copy_from_slice(&bytes);
            Ok(())
        }

        async fn close(&self, size: u64) -> Result<Metadata> {
            *self.closed_size.lock().unwrap() = Some(size);
            Ok(MetadataBuilder::file(size).build())
        }

        async fn abort(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn position_source_replays_only_the_failed_range() -> Result<()> {
        for concurrent in [1, 2] {
            let fault = Arc::new(ReadFault::new());
            let reader = Reader::new(new_mock_read_context(
                b"_abcdefgh",
                fault.clone(),
                OpReader::new().with_chunk(2),
            ))
            .into_write_source();
            let executor = Executor::with(TimeoutExecutor::new(Duration::from_millis(20)));
            let inner = StallingWrite::new(2);
            let mut writer = PositionWriter::new(executor, inner.clone(), concurrent);

            // The first range stalls after writing its first two bytes. With two
            // slots the failure surfaces when submitting the third range.
            let rejected_start = if concurrent == 1 { 1 } else { 7 };
            for range in [1..5, 5..7, 7..9] {
                let result = timeout(
                    Duration::from_secs(1),
                    writer.write_source(reader.clone(), range.clone()),
                )
                .await
                .expect("stalled chunk must time out");
                if range.start == rejected_start {
                    assert!(result.unwrap_err().is_temporary());
                    assert_eq!(
                        writer.write(Buffer::new()).await.unwrap_err().kind(),
                        ErrorKind::Unexpected
                    );
                    writer.close().await.unwrap_err();
                    writer.write_source(reader.clone(), 0..0).await.unwrap_err();
                    writer.write_source(reader.clone(), range).await?;
                } else {
                    result?;
                }
            }
            assert_eq!(writer.close().await?.content_length(), 8);
            assert_eq!(inner.data.lock().unwrap().as_slice(), b"abcdefgh");
            assert_eq!(inner.attempts.load(Ordering::SeqCst), 6);
            let mut reads = fault.read_ranges();
            reads.sort_by_key(|r| r.offset());
            let expected = [1..3, 1..3, 3..5, 3..5, 5..7, 7..9].map(BytesRange::from);
            assert_eq!(reads, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn position_source_reopens_stalled_read_on_close_retry() -> Result<()> {
        let fault = Arc::new(ReadFault::new().with_pending_read());
        let reader = Reader::new(new_mock_read_context(
            b"abc",
            fault.clone(),
            OpReader::new(),
        ))
        .into_write_source();
        let executor = Executor::with(TimeoutExecutor::new(Duration::from_millis(20)));
        let inner = StallingWrite::new(u64::MAX);
        let mut writer = PositionWriter::new(executor, inner.clone(), 2);
        writer.write_source(reader, 1..3).await?;
        let err = timeout(Duration::from_secs(1), writer.close())
            .await
            .expect("stalled source must time out")
            .unwrap_err();
        assert!(err.is_temporary());
        assert_eq!(writer.close().await?.content_length(), 2);
        assert_eq!(inner.data.lock().unwrap().as_slice(), b"bc");
        assert_eq!(fault.opened_ranges(), vec![BytesRange::from(1..3); 2]);
        Ok(())
    }

    #[tokio::test]
    async fn position_source_checks_length_and_terminal_errors() -> Result<()> {
        struct ExtraRead {
            inner: Buffer,
            error: Option<ErrorKind>,
        }

        impl oio::ReadStream for ExtraRead {
            async fn read(&mut self) -> Result<Buffer> {
                let buf = self.inner.read().await?;
                if !buf.is_empty() {
                    return Ok(buf);
                }
                match self.error {
                    Some(kind) => Err(Error::new(kind, "source verification failed")),
                    None => Ok(Buffer::from("extra")),
                }
            }
        }

        struct Source(Option<ErrorKind>);
        impl oio::StreamRead for Source {
            async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                Ok((
                    RpRead::default(),
                    Box::new(ExtraRead {
                        inner: Buffer::from("abc"),
                        error: self.0,
                    }),
                ))
            }
        }
        for error in [
            None,
            Some(ErrorKind::ChecksumMismatch),
            Some(ErrorKind::Conflict),
        ] {
            let inner = StallingWrite::new(u64::MAX);
            let mut writer = PositionWriter::new(crate::test_executor(), inner.clone(), 1);
            let mapped = Arc::new(oio::StreamReader::new(Source(error)));
            let err = writer.write_source(mapped, 0..3).await.unwrap_err();
            assert_eq!(err.kind(), error.unwrap_or(ErrorKind::Unexpected));
            assert!(err.is_permanent());
            assert_eq!(inner.data.lock().unwrap().as_slice(), b"abc");
            assert_eq!(
                writer.write(Buffer::new()).await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            writer.close().await.unwrap_err();
            assert_eq!(*inner.closed_size.lock().unwrap(), None);
        }

        let mut writer =
            PositionWriter::new(crate::test_executor(), StallingWrite::new(u64::MAX), 1);
        let source = Operator::new(services::Memory::default())?;
        source.write("file", "abc").await?;
        let reader = source.reader("file").await?.into_write_source();
        let err = writer.write_source(reader, 0..4).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        writer.close().await.unwrap_err();
        Ok(())
    }

    #[tokio::test]
    async fn empty_source_skips_reads_and_selects_input_mode() -> Result<()> {
        let fault = Arc::new(ReadFault::new());
        let reader = Reader::new(new_mock_read_context(b"", fault.clone(), OpReader::new()))
            .into_write_source();
        let inner = StallingWrite::new(u64::MAX);
        let mut writer = PositionWriter::new(crate::test_executor(), inner.clone(), 1);
        writer.write_source(reader.clone(), 7..7).await?;
        assert_eq!(
            writer.write(Buffer::from("x")).await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(writer.close().await?.content_length(), 0);
        assert!(fault.opened_ranges().is_empty());
        assert_eq!(inner.attempts.load(Ordering::SeqCst), 0);

        let mut writer =
            PositionWriter::new(crate::test_executor(), StallingWrite::new(u64::MAX), 1);
        writer.write(Buffer::new()).await?;
        assert_eq!(
            writer.write_source(reader, 0..0).await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        Ok(())
    }

    async fn assert_close_timeout_and_retry(concurrent: usize) {
        let executor = Executor::with(TimeoutExecutor::new(Duration::from_millis(20)));
        let inner = StallingWrite::new(0);
        let mut w = PositionWriter::new(executor, inner.clone(), concurrent);

        w.write(Buffer::from("hello")).await.unwrap();

        let err = timeout(Duration::from_secs(1), w.close())
            .await
            .expect("close must honor executor timeout instead of hanging")
            .expect_err("first close must fail with timeout");
        assert!(err.is_temporary(), "timeout error must be temporary: {err}");
        assert!(
            err.to_string().contains("write position timeout"),
            "unexpected timeout error: {err}"
        );

        let meta = timeout(Duration::from_secs(1), w.close())
            .await
            .expect("retry close must complete")
            .expect("retry close must succeed");
        assert_eq!(meta.content_length(), 5);
        assert_eq!(*inner.closed_size.lock().unwrap(), Some(5));
        assert_eq!(inner.data.lock().unwrap().as_slice(), b"hello");
        assert_eq!(inner.attempts.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_position_writer_close_timeout_single_concurrent() {
        assert_close_timeout_and_retry(1).await;
    }

    #[tokio::test]
    async fn test_position_writer_close_timeout_multi_concurrent() {
        assert_close_timeout_and_retry(2).await;
    }

    #[tokio::test]
    async fn test_position_writer_close_timeout_when_queue_full_and_final_chunk_stalls() {
        for stall_offset in [0u64, 4u64] {
            let executor = Executor::with(TimeoutExecutor::new(Duration::from_millis(20)));
            let inner = StallingWrite::new(stall_offset);
            let mut w = PositionWriter::new(executor, inner.clone(), 2);

            w.write(Buffer::from("aa")).await.unwrap();
            w.write(Buffer::from("bb")).await.unwrap();
            w.write(Buffer::from("cc")).await.unwrap();

            let err = timeout(Duration::from_secs(1), w.close())
                .await
                .expect("close must honor executor timeout instead of hanging")
                .expect_err("first close must fail with timeout");
            assert!(err.is_temporary(), "timeout error must be temporary: {err}");
            assert!(
                err.to_string().contains("write position timeout"),
                "unexpected timeout error: {err}"
            );

            let meta = timeout(Duration::from_secs(1), w.close())
                .await
                .expect("retry close must complete")
                .expect("retry close must succeed");
            assert_eq!(meta.content_length(), 6);
            assert_eq!(*inner.closed_size.lock().unwrap(), Some(6));
            assert_eq!(inner.data.lock().unwrap().as_slice(), b"aabbcc");
            assert_eq!(inner.attempts.load(Ordering::SeqCst), 4);
        }
    }
}
