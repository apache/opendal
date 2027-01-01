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

use std::future::Future;
use std::mem;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use hdfs_native::file::FileWriter;

use crate::core::parse_hdfs_error;
use opendal_core::raw::oio::{Read as _, ReadStream};
use opendal_core::raw::*;
use opendal_core::*;

pub(crate) trait HdfsFileSink: Unpin + Send + Sync {
    fn write_bytes(&mut self, bs: Bytes) -> impl Future<Output = Result<()>> + Send;
    fn close(&mut self) -> impl Future<Output = Result<()>> + Send;
}

impl HdfsFileSink for FileWriter {
    async fn write_bytes(&mut self, bs: Bytes) -> Result<()> {
        FileWriter::write_bytes(self, bs)
            .await
            .map_err(parse_hdfs_error)?;
        Ok(())
    }

    async fn close(&mut self) -> Result<()> {
        FileWriter::close(self).await.map_err(parse_hdfs_error)
    }
}

enum WriterState<S> {
    Open(S),
    Closed(Metadata),
    Failed,
}

pub(crate) struct HdfsNativeWriter<S = FileWriter> {
    state: WriterState<S>,
    size: u64,
    /// The source range being streamed and the offset of its next unsent byte.
    /// Sent bytes cannot be replaced, so a retry resumes from this offset.
    source: Option<(Range<u64>, u64)>,
}

impl<S: HdfsFileSink> HdfsNativeWriter<S> {
    pub(crate) fn new(f: S, initial_size: u64) -> Self {
        HdfsNativeWriter {
            state: WriterState::Open(f),
            size: initial_size,
            source: None,
        }
    }

    fn check_open(&self) -> Result<()> {
        match &self.state {
            WriterState::Open(_) => Ok(()),
            WriterState::Closed(_) => Err(Error::new(
                ErrorKind::Unexpected,
                "hdfs-native writer has been closed",
            )),
            WriterState::Failed => Err(Error::new(
                ErrorKind::Unexpected,
                "hdfs-native writer has failed",
            )),
        }
    }

    fn check_source_finished(&self) -> Result<()> {
        if self.source.is_some() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "hdfs-native writer has an unfinished source range",
            ));
        }
        Ok(())
    }

    async fn send(&mut self, mut buf: Buffer) -> Result<()> {
        self.check_open()?;
        // Transition to Failed before awaiting HDFS I/O so cancellation or a
        // destination write error never leaves a partially written file committable.
        let WriterState::Open(mut f) = mem::replace(&mut self.state, WriterState::Failed) else {
            unreachable!("checked Open above");
        };
        for bs in buf.by_ref() {
            let chunk_len = bs.len() as u64;
            f.write_bytes(bs).await.map_err(Error::set_permanent)?;
            self.size += chunk_len;
            if let Some((_, next)) = &mut self.source {
                *next += chunk_len;
            }
        }
        self.state = WriterState::Open(f);
        Ok(())
    }

    pub(crate) async fn write_verified_chunk(&mut self, buf: Buffer) -> Result<()> {
        self.check_open()?;
        self.check_source_finished()?;
        self.send(buf).await
    }

    pub(crate) async fn write_source_stream(
        &mut self,
        range: Range<u64>,
        first: Buffer,
        stream: Box<dyn oio::ReadStreamDyn>,
    ) -> Result<()> {
        self.check_open()?;
        self.check_source_finished()?;
        let start = range.start;
        self.source = Some((range, start));
        self.send(first).await?;
        self.stream_range(stream).await
    }

    async fn stream_range(&mut self, mut stream: Box<dyn oio::ReadStreamDyn>) -> Result<()> {
        let mut remaining = match &self.source {
            Some((range, next)) => range.end - *next,
            None => return Ok(()),
        };
        let mut pending_final: Option<Buffer> = None;

        loop {
            let bs = match stream.read().await {
                Ok(bs) => bs,
                Err(err) => {
                    if !err.is_temporary() {
                        self.state = WriterState::Failed;
                    }
                    return Err(err);
                }
            };
            if bs.is_empty() {
                break;
            }
            let Some(next_remaining) = remaining.checked_sub(bs.len() as u64) else {
                self.state = WriterState::Failed;
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "write source exceeded range",
                ));
            };
            remaining = next_remaining;
            if remaining == 0 {
                // Hold the final chunk until the trailing read confirms EOF so a
                // temporary EOF error can replay and re-verify it without committing.
                pending_final = Some(bs);
            } else {
                self.send(bs).await?;
            }
        }

        if remaining > 0 {
            self.state = WriterState::Failed;
            return Err(Error::new(
                ErrorKind::Unexpected,
                "write source ended early",
            ));
        }

        if let Some(final_bs) = pending_final {
            self.send(final_bs).await?;
        }

        self.source = None;
        Ok(())
    }
}

impl<S: HdfsFileSink> oio::Write for HdfsNativeWriter<S> {
    async fn write(&mut self, buf: Buffer) -> Result<()> {
        self.check_open()?;
        self.check_source_finished()?;
        self.send(buf).await
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: Range<u64>,
    ) -> Result<()> {
        self.check_open()?;
        if range.start > range.end {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "inverted write source range",
            ));
        }

        let next = match &self.source {
            Some((pending, next)) if *pending == range => *next,
            Some(_) => return self.check_source_finished(),
            None if range.is_empty() => return Ok(()),
            None => range.start,
        };

        self.source = Some((range.clone(), next));
        let stream = match reader.open((next..range.end).into()).await {
            Ok((_, stream)) => stream,
            Err(err) => {
                if !err.is_temporary() {
                    self.state = WriterState::Failed;
                }
                return Err(err);
            }
        };
        self.stream_range(stream).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        match &self.state {
            WriterState::Closed(meta) => return Ok(meta.clone()),
            WriterState::Failed => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "hdfs-native writer has failed",
                ));
            }
            WriterState::Open(_) => {}
        }
        self.check_source_finished()?;

        // Transition to Failed before awaiting close so cancellation or an error
        // can never let a follow-up close complete a truncated HDFS file.
        let WriterState::Open(mut f) = mem::replace(&mut self.state, WriterState::Failed) else {
            unreachable!("checked Open above");
        };
        f.close().await.map_err(Error::set_permanent)?;

        let mut metadata = MetadataBuilder::unknown();
        metadata.set_file(self.size);
        let metadata = metadata.build();
        self.state = WriterState::Closed(metadata.clone());
        Ok(metadata)
    }

    async fn abort(&mut self) -> Result<()> {
        self.state = WriterState::Failed;
        Err(Error::new(
            ErrorKind::Unsupported,
            "HdfsNativeWriter doesn't support abort",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use opendal_core::raw::oio::Write;
    use tokio::sync::{Notify, oneshot};

    use super::*;

    #[derive(Default)]
    struct MockSinkState {
        data: Vec<u8>,
        closed: bool,
        fail_write_after: Option<usize>,
        fail_write_temporary: bool,
        fail_close: bool,
        fail_close_temporary: bool,
        block_write: Option<(oneshot::Sender<()>, Arc<Notify>)>,
        block_close: Option<(oneshot::Sender<()>, Arc<Notify>)>,
    }

    #[derive(Clone, Default)]
    struct MockSink {
        state: Arc<Mutex<MockSinkState>>,
    }

    impl MockSink {
        fn with_state(state: MockSinkState) -> Self {
            Self {
                state: Arc::new(Mutex::new(state)),
            }
        }

        fn data(&self) -> Vec<u8> {
            self.state.lock().unwrap().data.clone()
        }

        fn closed(&self) -> bool {
            self.state.lock().unwrap().closed
        }
    }

    impl HdfsFileSink for MockSink {
        async fn write_bytes(&mut self, bs: Bytes) -> Result<()> {
            let block = {
                let mut state = self.state.lock().unwrap();
                state.block_write.take()
            };
            if let Some((entered, release)) = block {
                let _ = entered.send(());
                release.notified().await;
            }
            let mut state = self.state.lock().unwrap();
            if let Some(limit) = state.fail_write_after
                && state.data.len() + bs.len() > limit
            {
                let mut err = Error::new(ErrorKind::Unexpected, "mock hdfs write error");
                if state.fail_write_temporary {
                    err = err.set_temporary();
                }
                return Err(err);
            }
            state.data.extend_from_slice(&bs);
            Ok(())
        }

        async fn close(&mut self) -> Result<()> {
            let block = {
                let mut state = self.state.lock().unwrap();
                state.block_close.take()
            };
            if let Some((entered, release)) = block {
                let _ = entered.send(());
                release.notified().await;
            }
            let mut state = self.state.lock().unwrap();
            if state.fail_close {
                let mut err = Error::new(ErrorKind::Unexpected, "mock hdfs close error");
                if state.fail_close_temporary {
                    err = err.set_temporary();
                }
                return Err(err);
            }
            state.closed = true;
            Ok(())
        }
    }

    struct Source<F>(&'static str, F);

    impl<F, R> oio::StreamRead for Source<F>
    where
        F: Fn(Buffer) -> R + Send + Sync + Unpin + 'static,
        R: ReadStream + 'static,
    {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let data = Buffer::from(self.0);
            let body = data.slice(range.to_content_range(data.len())?);
            Ok((RpRead::default(), Box::new((self.1)(body))))
        }
    }

    fn source<R: ReadStream + 'static>(
        data: &'static str,
        open: impl Fn(Buffer) -> R + Send + Sync + Unpin + 'static,
    ) -> Arc<dyn oio::ReadDyn> {
        Arc::new(oio::StreamReader::new(Source(data, open)))
    }

    struct FailOnce {
        body: Buffer,
        sent: bool,
        failed: Arc<AtomicBool>,
        temporary: bool,
    }

    impl ReadStream for FailOnce {
        async fn read(&mut self) -> Result<Buffer> {
            if self.failed.load(Ordering::SeqCst) {
                return self.body.read().await;
            }
            if self.sent {
                self.failed.store(true, Ordering::SeqCst);
                let mut err = Error::new(ErrorKind::Unexpected, "source interrupted");
                if self.temporary {
                    err = err.set_temporary();
                }
                return Err(err);
            }
            self.sent = true;
            Ok(self.body.read().await?.slice(..1))
        }
    }

    struct FailOnEofOnce {
        body: Buffer,
        failed: Arc<AtomicBool>,
        temporary: bool,
        extra_on_retry: Option<Buffer>,
    }

    impl ReadStream for FailOnEofOnce {
        async fn read(&mut self) -> Result<Buffer> {
            let bs = self.body.read().await?;
            if !bs.is_empty() {
                return Ok(bs);
            }
            if !self.failed.swap(true, Ordering::SeqCst) {
                let mut err = Error::new(ErrorKind::Unexpected, "eof verification failed");
                if self.temporary {
                    err = err.set_temporary();
                }
                return Err(err);
            }
            Ok(self.extra_on_retry.take().unwrap_or_default())
        }
    }

    struct FixedChunks(Vec<Buffer>);

    impl ReadStream for FixedChunks {
        async fn read(&mut self) -> Result<Buffer> {
            if self.0.is_empty() {
                Ok(Buffer::new())
            } else {
                Ok(self.0.remove(0))
            }
        }
    }

    #[tokio::test]
    async fn write_source_streams_exact_range_empty_range_and_mixed_write() {
        let reader = source("0123456789", |body| body);
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);

        writer.write(Buffer::from("head:")).await.unwrap();
        writer.write_source(reader.clone(), 2..5).await.unwrap();
        writer.write_source(reader.clone(), 5..5).await.unwrap();
        writer.write_source(reader.clone(), 5..9).await.unwrap();
        let meta = writer.close().await.unwrap();

        assert_eq!(meta.content_length(), 12);
        assert!(sink.closed());
        assert_eq!(sink.data(), b"head:2345678");

        // Repeat close returns cached metadata; post-close writes and empty write_source fail.
        let repeat_meta = writer.close().await.unwrap();
        assert_eq!(repeat_meta.content_length(), 12);
        assert_eq!(
            writer.write(Buffer::new()).await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert_eq!(
            writer.write(Buffer::from("x")).await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert_eq!(
            writer
                .write_source(reader.clone(), 0..0)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unexpected
        );
        assert_eq!(
            writer.write_source(reader, 0..3).await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
    }

    #[tokio::test]
    async fn write_source_stream_and_verified_chunk_handle_lazy_first_chunk() {
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);
        let mut stream = Box::new(FixedChunks(vec![Buffer::from("b"), Buffer::from("cde")]));
        let first = stream.read().await.unwrap();
        writer
            .write_source_stream(1..5, first, stream)
            .await
            .unwrap();
        writer
            .write_verified_chunk(Buffer::from("!"))
            .await
            .unwrap();
        let meta = writer.close().await.unwrap();

        assert_eq!(meta.content_length(), 5);
        assert!(sink.closed());
        assert_eq!(sink.data(), b"bcde!");
    }

    #[tokio::test]
    async fn write_source_rejects_inverted_range() {
        let reader = source("abcdef", |body| body);
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);

        let err = writer
            .write_source(reader, Range { start: 4, end: 2 })
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(sink.data().is_empty());
    }

    #[tokio::test]
    async fn interrupted_source_resumes_from_next_unsent_byte() {
        let failed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&failed);
        let reader = source("_abcdef_", move |body| FailOnce {
            body,
            sent: false,
            failed: Arc::clone(&flag),
            temporary: true,
        });
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);

        let err = writer.write_source(reader.clone(), 1..7).await.unwrap_err();
        assert!(err.is_temporary(), "{err:?}");
        assert!(failed.load(Ordering::SeqCst));
        assert_eq!(sink.data(), b"a");

        // Nothing may commit or follow an unfinished range except its exact retry.
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert_eq!(
            writer.write(Buffer::from("x")).await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert_eq!(
            writer
                .write_source(reader.clone(), 1..6)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink.closed());

        // Retrying the exact same range resumes at offset 2 without duplicating "a".
        writer.write_source(reader, 1..7).await.unwrap();
        writer.write(Buffer::from("!")).await.unwrap();
        let meta = writer.close().await.unwrap();

        assert_eq!(meta.content_length(), 7);
        assert!(sink.closed());
        assert_eq!(sink.data(), b"abcdef!");
    }

    #[tokio::test]
    async fn temporary_eof_error_holds_final_chunk_and_replays_cleanly() {
        let failed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&failed);
        let reader = source("_abcdef_", move |body| FailOnEofOnce {
            body,
            failed: Arc::clone(&flag),
            temporary: true,
            extra_on_retry: None,
        });
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);

        let err = writer.write_source(reader.clone(), 1..7).await.unwrap_err();
        assert!(err.is_temporary(), "{err:?}");
        assert!(failed.load(Ordering::SeqCst));
        // Final chunk was held back until EOF is confirmed.
        assert!(sink.data().is_empty());
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );

        // Retry replays the held range, verifies EOF, and writes once.
        writer.write_source(reader, 1..7).await.unwrap();
        let meta = writer.close().await.unwrap();
        assert_eq!(meta.content_length(), 6);
        assert!(sink.closed());
        assert_eq!(sink.data(), b"abcdef");

        // If retry reports extra trailing bytes after the range, reject and poison.
        let failed2 = Arc::new(AtomicBool::new(false));
        let flag2 = Arc::clone(&failed2);
        let bad_retry = source("_abcdef_", move |body| FailOnEofOnce {
            body,
            failed: Arc::clone(&flag2),
            temporary: true,
            extra_on_retry: Some(Buffer::from("!")),
        });
        let sink2 = MockSink::default();
        let mut writer2 = HdfsNativeWriter::new(sink2.clone(), 0);

        assert!(
            writer2
                .write_source(bad_retry.clone(), 1..7)
                .await
                .unwrap_err()
                .is_temporary()
        );
        let err = writer2.write_source(bad_retry, 1..7).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert!(sink2.data().is_empty());
        assert_eq!(
            writer2.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink2.closed());
    }

    #[tokio::test]
    async fn permanent_source_error_poisons_writer() {
        let failed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&failed);
        let reader = source("_abcdef_", move |body| FailOnce {
            body,
            sent: false,
            failed: Arc::clone(&flag),
            temporary: false,
        });
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);

        let err = writer.write_source(reader.clone(), 1..7).await.unwrap_err();
        assert!(!err.is_temporary());
        assert_eq!(
            writer.write_source(reader, 1..7).await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink.closed());
    }

    #[tokio::test]
    async fn short_or_oversized_source_poisons_writer() {
        // Source ends early.
        let short_reader = source("abcdef", |_| FixedChunks(vec![Buffer::from("ab")]));
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);
        let err = writer.write_source(short_reader, 0..5).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink.closed());

        // Source yields more bytes than requested range.
        let long_reader = source("abcdef", |_| {
            FixedChunks(vec![Buffer::from("ab"), Buffer::from("cdef")])
        });
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);
        let err = writer.write_source(long_reader, 0..4).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert_eq!(sink.data(), b"ab");
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink.closed());
    }

    #[tokio::test]
    async fn destination_write_error_close_error_and_abort_poison_writer() {
        // Multi-chunk buffer failing on chunk 2 poisons permanently even if sink error was temporary.
        let multi = Buffer::from(vec![Bytes::from_static(b"ab"), Bytes::from_static(b"cd")]);
        let sink = MockSink::with_state(MockSinkState {
            fail_write_after: Some(2),
            fail_write_temporary: true,
            ..Default::default()
        });
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);
        let err = writer.write(multi).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert_eq!(sink.data(), b"ab");
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink.closed());

        // Destination close failure marks the error permanent and poisons future close calls.
        let reader = source("abcdef", |body| body);
        let sink = MockSink::with_state(MockSinkState {
            fail_close: true,
            fail_close_temporary: true,
            ..Default::default()
        });
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);
        writer.write_source(reader.clone(), 0..3).await.unwrap();
        let err = writer.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        sink.state.lock().unwrap().fail_close = false;
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );

        // Abort poisons an open writer so close cannot commit afterward.
        let sink = MockSink::default();
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);
        writer.write_source(reader, 0..3).await.unwrap();
        assert_eq!(
            writer.abort().await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink.closed());
    }

    #[tokio::test]
    async fn cancelling_write_or_close_mid_await_poisons_writer() {
        // Cancel mid-write_bytes.
        let (entered_tx, entered_rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let sink = MockSink::with_state(MockSinkState {
            block_write: Some((entered_tx, Arc::clone(&release))),
            ..Default::default()
        });
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);
        tokio::select! {
            _ = writer.write(Buffer::from("abc")) => panic!("write must stay blocked until cancelled"),
            res = entered_rx => res.unwrap(),
        }
        release.notify_one();
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink.closed());

        // Cancel mid-close.
        let (entered_tx, entered_rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let sink = MockSink::with_state(MockSinkState {
            block_close: Some((entered_tx, Arc::clone(&release))),
            ..Default::default()
        });
        let mut writer = HdfsNativeWriter::new(sink.clone(), 0);
        writer.write(Buffer::from("abc")).await.unwrap();
        tokio::select! {
            _ = writer.close() => panic!("close must stay blocked until cancelled"),
            res = entered_rx => res.unwrap(),
        }
        release.notify_one();
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert!(!sink.closed());
    }
}
