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

use std::collections::VecDeque;
use std::future::ready;
use std::ops::Range;

use russh_sftp::client::rawsession::PendingWrite;

use super::core::OpenHandle;
use super::core::parse_sftp_error;
use opendal_core::raw::*;
use opendal_core::*;

/// Write requests sent before the writer waits for the oldest acknowledgement.
/// Each request needs a round trip, so one request at a time is bound by latency.
const MAX_PENDING_WRITES: usize = 16;

pub struct SftpWriter {
    state: WriterState,
    /// End of the last fully acknowledged write.
    offset: u64,
}

enum WriterState {
    Open {
        file: OpenHandle,
        pending: Option<PendingInput>,
    },
    Failed,
    /// A close was sent, but its result is unknown because it failed or the
    /// caller stopped waiting. The file can be incomplete.
    Closing,
    Closed,
}

// A failed attempt can leave bytes beyond the last acknowledged offset.
enum PendingInput {
    Buffer(Buffer),
    Source(Range<u64>),
}

impl PendingInput {
    fn accepts(&self, next: &Self) -> bool {
        match (self, next) {
            // A resumed copy_from can return different buffer boundaries.
            (Self::Buffer(a), Self::Buffer(b)) => a
                .clone()
                .flatten()
                .zip(b.clone().flatten())
                .all(|(a, b)| a == b),
            (Self::Source(a), Self::Source(b)) => a == b,
            _ => false,
        }
    }
}

impl SftpWriter {
    pub fn new(file: OpenHandle) -> Self {
        SftpWriter {
            state: WriterState::Open {
                file,
                pending: None,
            },
            offset: 0,
        }
    }

    async fn write_stream<R: oio::ReadStream>(
        &mut self,
        size: u64,
        input: PendingInput,
        stream: impl Future<Output = Result<R>>,
    ) -> Result<()> {
        // The future owns the handle until all replies arrive. Cancellation drops
        // it, retiring the session and leaving the writer failed.
        let (file, pending) = match std::mem::replace(&mut self.state, WriterState::Failed) {
            WriterState::Open { file, pending }
                if pending
                    .as_ref()
                    .is_none_or(|previous| previous.accepts(&input)) =>
            {
                (file, pending)
            }
            state => {
                let message = match &state {
                    WriterState::Open { .. } => "must replay the pending bytes or source range",
                    _ => "sftp writer is not open",
                };
                self.state = state;
                return Err(Error::new(ErrorKind::Unexpected, message));
            }
        };

        // A shorter retry covers only a prefix on success and nothing on failure.
        let longer_buffer = match pending {
            Some(PendingInput::Buffer(bs)) if bs.len() as u64 > size => Some(bs),
            _ => None,
        };

        file.client().check_usable()?;
        let result = if size == 0 {
            Ok(self.offset)
        } else {
            match stream.await {
                Ok(stream) => write_at(&file, self.offset, size, stream).await,
                Err(err) => Err(err),
            }
        };
        // Reopening the file could truncate it or violate exclusive creation.
        if let Err(closed) = file.client().check_usable() {
            return Err(match result {
                Ok(_) => closed,
                Err(err) => err.set_permanent(),
            });
        }
        match result {
            Ok(offset) => {
                self.offset = offset;
                self.state = WriterState::Open {
                    file,
                    pending: longer_buffer
                        .map(|bs| PendingInput::Buffer(bs.slice(size as usize..))),
                };
                Ok(())
            }
            Err(err) if err.is_temporary() => {
                self.state = WriterState::Open {
                    file,
                    pending: Some(longer_buffer.map_or(input, PendingInput::Buffer)),
                };
                Err(err)
            }
            Err(err) => {
                // Release the handle without retiring a healthy session on source failure.
                let _ = file.close().await;
                Err(err)
            }
        }
    }

    async fn close_handle(&mut self, on_success: WriterState) -> Result<()> {
        // Keep Closing on failure or cancellation. The server may have released
        // the handle already, so sending CLOSE again is unsafe.
        self.state = match std::mem::replace(&mut self.state, WriterState::Closing) {
            WriterState::Open { file, .. } => {
                file.close().await.map_err(Error::set_permanent)?;
                on_success
            }
            WriterState::Closing => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "an earlier close of the sftp writer did not succeed, so the file can be incomplete",
                )
                .set_permanent());
            }
            state => state,
        };
        Ok(())
    }
}

impl oio::Write for SftpWriter {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.write_stream(
            bs.len() as u64,
            PendingInput::Buffer(bs.clone()),
            ready(Ok(bs)),
        )
        .await
    }

    async fn write_source(&mut self, reader: Reader, range: Range<u64>) -> Result<()> {
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted write source range"))?;
        let stream = open_upload_stream(reader, range.clone());
        self.write_stream(size, PendingInput::Source(range), stream)
            .await
    }

    async fn close(&mut self) -> Result<Metadata> {
        match self.state {
            WriterState::Open {
                pending: Some(_), ..
            } => {
                return Err(Error::new(ErrorKind::Unexpected, "incomplete sftp write"));
            }
            WriterState::Failed => {
                return Err(Error::new(ErrorKind::Unexpected, "sftp write failed"));
            }
            _ => {}
        }

        self.close_handle(WriterState::Closed).await?;
        Ok(MetadataBuilder::unknown().build())
    }

    async fn abort(&mut self) -> Result<()> {
        // Release the handle even with a replay pending. SFTP cannot roll back
        // writes, and a later close must not report an aborted write as complete.
        self.close_handle(WriterState::Failed).await?;
        Err(Error::new(
            ErrorKind::Unsupported,
            "SftpWriter doesn't support abort",
        ))
    }
}

/// Keep the tentative offset local until EOF and all acknowledgements so a
/// retry overwrites the same bytes, even after a partial write.
async fn write_at(
    file: &OpenHandle,
    mut offset: u64,
    size: u64,
    mut input: impl oio::ReadStream,
) -> Result<u64> {
    let end = offset
        .checked_add(size)
        .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "sftp write offset overflow"))?;
    let client = file.client();
    let parse_error = |err| {
        client.retire_on_transport_error(&err);
        let err = parse_sftp_error(err);
        if client.is_retired() {
            err.set_permanent()
        } else {
            err
        }
    };
    let mut pending: VecDeque<PendingWrite> = VecDeque::with_capacity(MAX_PENDING_WRITES);
    let mut result = async {
        loop {
            let bs = input.read().await?;
            if bs.is_empty() {
                if offset != end {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "write source ended early",
                    ));
                }
                return Ok(offset);
            }
            if bs.len() as u64 > end - offset {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "write source exceeded range",
                ));
            }
            for bytes in bs {
                for data in bytes.chunks(client.write_len as usize) {
                    if pending.len() == MAX_PENDING_WRITES
                        && let Some(ack) = pending.pop_front()
                    {
                        ack.await.map_err(parse_error)?;
                    }
                    pending.push_back(
                        client
                            .sftp
                            .write_nowait(file.handle(), offset, data)
                            .map_err(parse_error)?,
                    );
                    offset += data.len() as u64;
                }
            }
        }
    }
    .await;
    // Drain every reply. Keep the first failure unless a later one rules out replay.
    for ack in pending {
        if let Err(err) = ack.await {
            let err = parse_error(err);
            if result.is_ok()
                || (result.as_ref().is_err_and(|e| e.is_temporary()) && !err.is_temporary())
            {
                result = Err(err);
            }
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use opendal_core::raw::oio::{ReadStream, Write};
    use russh_sftp::protocol::{OpenFlags, StatusCode};
    use tokio::sync::Notify;

    use super::*;
    use crate::Sftp;
    use crate::backend::SftpBackend;
    use crate::reader::SftpLazyWriter;
    use crate::test_server::{ControlledWrite, Faults, TEST_PASSWORD, TestServer};

    async fn writer(server: &TestServer) -> SftpWriter {
        let conn = Arc::new(server.core().connect().await.unwrap());
        let file = OpenHandle::open(conn, "file".into(), OpenFlags::WRITE)
            .await
            .unwrap();
        SftpWriter::new(file)
    }

    fn lazy_writer(server: &TestServer) -> SftpLazyWriter {
        let backend = SftpBackend {
            core: Arc::new(server.core()),
        };
        SftpLazyWriter::new(backend, "file", OpWrite::new())
    }

    #[tokio::test]
    async fn retried_write_after_partial_acknowledgement_writes_each_byte_once() -> Result<()> {
        // The first write is one request. The server acknowledges the first
        // request of the second write and fails the next one once.
        let server = TestServer::start(Faults {
            fail_write: Some(3),
            ..Default::default()
        })
        .await;
        let mut writer = writer(&server).await;
        let head = b"head".to_vec();
        let tail: Vec<u8> = (0..100_000u32).map(|i| i as u8).collect();

        writer.write(Buffer::from(head.clone())).await?;
        let err = writer.write(Buffer::from(tail.clone())).await.unwrap_err();
        assert!(err.is_temporary(), "{err:?}");

        let source = Operator::new(services::Memory::default())?;
        source.write("input", tail.clone()).await?;
        let reader = source.reader("input").await?;
        let err = writer
            .write_source(reader, 0..tail.len() as u64)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        for other in [Buffer::from("short"), Buffer::from(vec![0; tail.len()])] {
            assert_eq!(
                writer.write(other).await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
        }
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );

        // A replay can split the same bytes at different boundaries.
        let retry = Buffer::from(tail.clone())
            .chunks(10_000)
            .flatten()
            .collect();
        writer.write(retry).await?;
        writer.close().await?;

        assert_eq!(server.state.lock().unwrap().file, [head, tail].concat());
        Ok(())
    }

    #[tokio::test]
    async fn copy_replay_accepts_changed_read_boundaries() -> Result<()> {
        let source = Operator::new(services::Memory::default())?;
        // Separate requests let the server store "def" even when "abc" fails.
        let data: Buffer = Buffer::from("abcdef").chunks(3).flatten().collect();
        source.write("input", data).await?;
        let reader = source.reader("input").await?;

        for (first_end, retry_end) in [(3, 6), (6, 3)] {
            let server = TestServer::start(Faults {
                fail_write: Some(2),
                ..Default::default()
            })
            .await;
            let mut writer = writer(&server).await;
            writer.write(Buffer::from("head")).await?;
            let err = writer
                .write(reader.read(0..first_end).await?)
                .await
                .unwrap_err();
            assert!(err.is_temporary(), "{err:?}");

            writer.write(reader.read(0..retry_end).await?).await?;
            if retry_end < 6 {
                assert_eq!(server.state.lock().unwrap().file, b"headabcdef");
                writer.close().await.unwrap_err();
                writer.write(Buffer::from("dex")).await.unwrap_err();
                writer
                    .write_source(reader.clone(), retry_end..6)
                    .await
                    .unwrap_err();
                writer.write(reader.read(retry_end..6).await?).await?;
            }
            writer.write(Buffer::from("tail")).await?;
            writer.close().await?;
            assert_eq!(server.state.lock().unwrap().file, b"headabcdeftail");
        }
        Ok(())
    }

    #[tokio::test]
    async fn streams_subrange_across_write_windows_and_source_ranges() -> Result<()> {
        let server = TestServer::start(Faults::default()).await;
        let destination = Operator::new(
            Sftp::default()
                .endpoint(&server.endpoint())
                .user("test")
                .password(TEST_PASSWORD)
                .known_hosts_strategy("accept"),
        )?;
        let source = Operator::new(services::Memory::default())?;
        let data: Vec<u8> = (0..700_000).map(|i| (i % 251) as u8).collect();
        source.write("input", data.clone()).await?;
        let reader = source.reader_with("input").chunk(40_001).await?;

        // The fixture uses 32 KiB requests. The first range spans a full pipeline.
        let meta = destination
            .write_with("file", (reader, 37..699_999))
            .chunk(600_000)
            .if_not_exists(true)
            .await?;
        assert_eq!(meta.content_length(), 699_962);
        assert_eq!(server.state.lock().unwrap().file, data[37..699_999]);

        let missing = source.reader("missing").await?;
        let meta = destination.write_with("file", (missing, 0..0)).await?;
        assert_eq!(meta.content_length(), 0);
        assert!(server.state.lock().unwrap().file.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn buffer_and_reader_writes_share_the_destination_offset() -> Result<()> {
        let server = TestServer::start(Faults::default()).await;
        let mut writer = writer(&server).await;
        let source = Operator::new(services::Memory::default())?;
        source.write("input", "_middle_").await?;
        let reader = source.reader("input").await?;

        writer.write(Buffer::from("head")).await?;
        let reversed = Range { start: 5, end: 2 };
        let err = writer
            .write_source(reader.clone(), reversed)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        writer.write_source(reader.clone(), 5..5).await?;
        writer.write_source(reader, 1..7).await?;
        writer.write(Buffer::from("tail")).await?;
        writer.close().await?;
        assert_eq!(server.state.lock().unwrap().file, b"headmiddletail");
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_open_cannot_truncate_the_destination_again() -> Result<()> {
        let started = Arc::new(Notify::new());
        let server = TestServer::start(Faults {
            stall_open: true,
            open_started: Some(started.clone()),
            ..Default::default()
        })
        .await;
        let mut writer = lazy_writer(&server);
        let source = Operator::new(services::Memory::default())?;
        let reader = source.reader("missing").await?;
        tokio::select! {
            _ = started.notified() => {}
            result = writer.write_source(reader.clone(), 0..0) => {
                panic!("unexpected reply: {result:?}")
            }
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("missing open"),
        }

        server.state.lock().unwrap().file = b"replacement".to_vec();
        writer.write_source(reader, 0..0).await.unwrap_err();
        writer.write(Buffer::from("more")).await.unwrap_err();
        writer.close().await.unwrap_err();
        assert_eq!(server.connections(), 1);
        assert_eq!(server.state.lock().unwrap().file, b"replacement");
        Ok(())
    }

    #[tokio::test]
    async fn open_retry_requires_a_confirmed_rejection() -> Result<()> {
        let source = Operator::new(services::Memory::default())?;
        source.write("input", "abc").await?;
        let reader = source.reader("input").await?;
        for status in [StatusCode::ConnectionLost, StatusCode::Failure] {
            let server = TestServer::start(Faults {
                fail_open: Some(status),
                ..Default::default()
            })
            .await;
            let mut writer = lazy_writer(&server);
            let err = writer.write_source(reader.clone(), 0..3).await.unwrap_err();
            if status == StatusCode::ConnectionLost {
                assert!(err.is_permanent(), "{err:?}");
                writer.write_source(reader.clone(), 0..3).await.unwrap_err();
                writer.close().await.unwrap_err();
                assert!(server.state.lock().unwrap().file.is_empty());
            } else {
                assert!(err.is_temporary(), "{err:?}");
                writer.write_source(reader.clone(), 0..3).await?;
                writer.close().await?;
                assert_eq!(server.state.lock().unwrap().file, b"abc");
            }
            assert_eq!(server.connections(), 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn retried_source_overwrites_partially_acknowledged_range() -> Result<()> {
        let server = TestServer::start(Faults {
            fail_write: Some(3),
            ..Default::default()
        })
        .await;
        let mut writer = writer(&server).await;
        let source = Operator::new(services::Memory::default())?;
        source.write("input", "_abcdefgh_").await?;
        let reader = source.reader_with("input").chunk(2).await?;

        writer.write(Buffer::from("head")).await?;
        let err = writer.write_source(reader.clone(), 1..9).await.unwrap_err();
        assert!(err.is_temporary(), "{err:?}");
        writer.write_source(reader.clone(), 3..9).await.unwrap_err();
        writer.write(Buffer::from("other")).await.unwrap_err();
        writer.close().await.unwrap_err();
        writer.write_source(reader, 1..9).await?;
        writer.write(Buffer::from("tail")).await?;
        writer.close().await?;
        assert_eq!(server.state.lock().unwrap().file, b"headabcdefghtail");
        Ok(())
    }

    #[tokio::test]
    async fn connection_loss_after_partial_acknowledgement_is_permanent() -> Result<()> {
        let server = TestServer::start(Faults {
            fail_write: Some(2),
            fail_write_status: Some(StatusCode::ConnectionLost),
            ..Default::default()
        })
        .await;
        let mut writer = lazy_writer(&server);
        let source = Operator::new(services::Memory::default())?;
        source.write("input", "abcdef").await?;
        let reader = source.reader_with("input").chunk(3).await?;

        let err = writer.write_source(reader.clone(), 0..6).await.unwrap_err();
        assert!(err.is_permanent(), "{err:?}");
        writer.write_source(reader, 0..6).await.unwrap_err();
        writer.write(Buffer::from("more")).await.unwrap_err();
        writer.close().await.unwrap_err();
        assert_eq!(server.connections(), 1);
        assert_eq!(server.state.lock().unwrap().file, b"abc");
        Ok(())
    }

    #[tokio::test]
    async fn stalled_acknowledgement_bounds_source_reads_and_write_payloads() -> Result<()> {
        struct CountReads(HttpBody, Arc<AtomicUsize>);

        impl ReadStream for CountReads {
            async fn read(&mut self) -> Result<Buffer> {
                self.1.fetch_add(1, Ordering::Relaxed);
                self.0.read().await
            }
        }

        for requests_per_read in [1, 2] {
            let controlled = Arc::new(ControlledWrite::default());
            let server = TestServer::start(Faults {
                controlled_write: Some(controlled.clone()),
                ..Default::default()
            })
            .await;
            let conn = Arc::new(server.core().connect().await?);
            let limit = conn.write_len as usize;
            let file = OpenHandle::open(conn, "file".into(), OpenFlags::WRITE)
                .await
                .unwrap();
            let mut writer = SftpWriter::new(file);
            let source = Operator::new(services::Memory::default())?;
            let data = vec![42u8; limit * MAX_PENDING_WRITES * 2 + 1];
            source.write("input", data.clone()).await?;
            let reader = source
                .reader_with("input")
                .chunk(limit * requests_per_read)
                .await?;
            let reads = Arc::new(AtomicUsize::new(0));
            let count = reads.clone();
            let reader = map_upload_stream(reader, move |body| CountReads(body, count.clone()));
            let mut upload = Box::pin(writer.write_source(reader, 0..data.len() as u64));
            tokio::select! {
                biased;
                result = &mut upload => panic!("unexpected reply: {result:?}"),
                _ = controlled.started.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("missing write"),
            }

            // The current buffer waits for a slot behind one full request window.
            assert_eq!(
                reads.load(Ordering::Relaxed),
                MAX_PENDING_WRITES / requests_per_read + 1
            );
            controlled.release.notify_one();
            upload.await?;
            writer.close().await?;
            let state = server.state.lock().unwrap();
            assert!(state.write_sizes.iter().all(|n| (1..=limit).contains(n)));
            assert_eq!(state.file, data);
        }
        Ok(())
    }

    #[tokio::test]
    async fn cancelling_a_pending_acknowledgement_retires_the_writer() -> Result<()> {
        let controlled = Arc::new(ControlledWrite::default());
        let server = TestServer::start(Faults {
            controlled_write: Some(controlled.clone()),
            ..Default::default()
        })
        .await;
        let conn = Arc::new(server.core().connect().await?);
        let file = OpenHandle::open(conn.clone(), "file".into(), OpenFlags::WRITE)
            .await
            .unwrap();
        let mut writer = SftpWriter::new(file);
        let source = Operator::new(services::Memory::default())?;
        source.write("input", "abc").await?;
        let reader = source.reader("input").await?;

        tokio::select! {
            _ = controlled.started.notified() => {}
            result = writer.write_source(reader.clone(), 0..3) => {
                panic!("unexpected reply: {result:?}")
            }
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("missing write"),
        }
        assert!(conn.is_retired());
        controlled.release.notify_one();
        writer.write_source(reader, 0..3).await.unwrap_err();
        writer.write(Buffer::from("more")).await.unwrap_err();
        writer.close().await.unwrap_err();
        assert_eq!(server.state.lock().unwrap().file, b"abc");
        Ok(())
    }

    struct Interrupt(HttpBody, Arc<AtomicUsize>);

    impl ReadStream for Interrupt {
        async fn read(&mut self) -> Result<Buffer> {
            if self.1.fetch_add(1, Ordering::Relaxed) == 1 {
                return Err(Error::new(ErrorKind::Unexpected, "interrupted").set_temporary());
            }
            self.0.read().await
        }
    }

    async fn interrupted_source() -> Result<Reader> {
        let source = Operator::new(services::Memory::default())?;
        source.write("input", "_abcdef_").await?;
        let reader = source.reader_with("input").chunk(3).await?;
        let reads = Arc::new(AtomicUsize::new(0));
        Ok(map_upload_stream(reader, move |body| {
            Interrupt(body, reads.clone())
        }))
    }

    #[tokio::test]
    async fn permanent_ack_failure_overrides_temporary_source_error() -> Result<()> {
        for (status, kind) in [
            (StatusCode::PermissionDenied, ErrorKind::PermissionDenied),
            (StatusCode::ConnectionLost, ErrorKind::Unexpected),
        ] {
            let server = TestServer::start(Faults {
                fail_write: Some(1),
                fail_write_status: Some(status),
                ..Default::default()
            })
            .await;
            let conn = Arc::new(server.core().connect().await?);
            let file = OpenHandle::open(conn.clone(), "file".into(), OpenFlags::WRITE)
                .await
                .unwrap();
            let mut writer = SftpWriter::new(file);
            let reader = interrupted_source().await?;
            let err = writer.write_source(reader.clone(), 1..7).await.unwrap_err();
            assert_eq!(err.kind(), kind);
            assert!(err.is_permanent(), "{err:?}");
            assert_eq!(conn.is_retired(), status == StatusCode::ConnectionLost);
            writer.write_source(reader, 1..7).await.unwrap_err();
            writer.write(Buffer::from("more")).await.unwrap_err();
            writer.close().await.unwrap_err();
            assert!(server.state.lock().unwrap().file.is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn interrupted_source_reopens_at_the_original_offset() -> Result<()> {
        let server = TestServer::start(Faults::default()).await;
        let mut writer = writer(&server).await;
        let reader = interrupted_source().await?;

        let err = writer.write_source(reader.clone(), 1..7).await.unwrap_err();
        assert!(err.is_temporary(), "{err:?}");
        assert_eq!(err.message(), "interrupted");
        assert_eq!(server.state.lock().unwrap().file, b"abc");
        writer.write_source(reader, 1..7).await?;
        writer.close().await?;
        assert_eq!(server.state.lock().unwrap().file, b"abcdef");
        Ok(())
    }

    #[tokio::test]
    async fn failed_source_releases_the_destination_connection() -> Result<()> {
        let server = TestServer::start(Faults::default()).await;
        let destination = Operator::new(
            Sftp::default()
                .endpoint(&server.endpoint())
                .user("test")
                .password(TEST_PASSWORD)
                .known_hosts_strategy("accept"),
        )?;
        let source = Operator::new(services::Memory::default())?;
        source.write("input", "abc").await?;
        let short = source.reader("input").await?;
        let err = destination.write("file", (short, 0..4)).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        assert_eq!(server.state.lock().unwrap().file, b"abc");

        let interrupted = interrupted_source().await?;
        let err = destination
            .write("file", (interrupted, 1..7))
            .await
            .unwrap_err();
        assert!(err.is_temporary(), "{err:?}");
        assert_eq!(err.message(), "interrupted");
        assert_eq!(server.state.lock().unwrap().file, b"abc");
        destination.write("file", "next").await?;
        assert_eq!(server.connections(), 1);
        assert_eq!(server.state.lock().unwrap().file, b"next");
        Ok(())
    }

    #[tokio::test]
    async fn invalid_and_empty_ranges_preserve_lazy_open_semantics() -> Result<()> {
        let server = TestServer::start(Faults::default()).await;
        server.state.lock().unwrap().file = b"original".to_vec();
        let mut writer = lazy_writer(&server);
        let source = Operator::new(services::Memory::default())?;
        let reader = source.reader("missing").await?;
        let reversed = Range { start: 5, end: 2 };
        let err = writer
            .write_source(reader.clone(), reversed)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert_eq!(server.connections(), 0);
        assert_eq!(server.state.lock().unwrap().file, b"original");

        writer.write_source(reader.clone(), 5..5).await?;
        assert_eq!(server.connections(), 1);
        writer.close().await?;
        assert!(server.state.lock().unwrap().file.is_empty());
        for range in [5..5, 0..1] {
            let err = writer
                .write_source(reader.clone(), range)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn short_and_overlong_sources_leave_an_incomplete_file() -> Result<()> {
        struct Truncated(HttpBody);

        impl ReadStream for Truncated {
            async fn read(&mut self) -> Result<Buffer> {
                let mut buf = self.0.read().await?;
                buf.truncate(2);
                Ok(buf)
            }
        }

        struct ExtraByte(HttpBody);

        impl ReadStream for ExtraByte {
            async fn read(&mut self) -> Result<Buffer> {
                let buf = self.0.read().await?;
                if buf.is_empty() {
                    return Ok(Buffer::from("!"));
                }
                Ok(buf)
            }
        }

        let source = Operator::new(services::Memory::default())?;
        source.write("input", "abc").await?;
        let reader = source.reader("input").await?;
        let truncated = map_upload_stream(reader.clone(), Truncated);
        for (reader, range, expected) in [
            (reader.clone(), 0..4, b"headabc".as_slice()),
            (truncated, 0..3, b"headab"),
            (map_upload_stream(reader, ExtraByte), 0..3, b"headabc"),
        ] {
            let server = TestServer::start(Faults::default()).await;
            let mut writer = writer(&server).await;
            writer.write(Buffer::from("head")).await?;
            let err = writer.write_source(reader, range).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(err.is_permanent());
            assert_eq!(server.state.lock().unwrap().file, expected);
            writer.write(Buffer::from("more")).await.unwrap_err();
            writer.close().await.unwrap_err();
        }
        Ok(())
    }

    #[tokio::test]
    async fn abort_reports_close_failure_even_on_retry() {
        let server = TestServer::start(Faults {
            fail_close: true,
            ..Default::default()
        })
        .await;
        let mut writer = writer(&server).await;
        writer.write(Buffer::from("data")).await.unwrap();

        for _ in 0..2 {
            let err = writer.abort().await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected, "{err:?}");
            assert!(!err.is_temporary(), "{err:?}");
        }
    }

    #[tokio::test]
    async fn abort_reports_close_failure_with_pending_replay() -> Result<()> {
        let server = TestServer::start(Faults {
            fail_close: true,
            ..Default::default()
        })
        .await;
        let mut writer = writer(&server).await;
        let reader = interrupted_source().await?;
        let err = writer.write_source(reader, 1..7).await.unwrap_err();
        assert!(err.is_temporary(), "{err:?}");
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );

        let err = writer.abort().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected, "{err:?}");
        assert!(err.is_permanent(), "{err:?}");
        assert!(
            err.source()
                .unwrap()
                .is::<russh_sftp::client::error::Error>()
        );

        let err = writer.abort().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected, "{err:?}");
        assert!(err.is_permanent(), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_abort_leaves_close_unconfirmed() {
        let server = TestServer::start(Faults::default()).await;
        let mut writer = writer(&server).await;
        // The current-thread runtime cannot deliver the reply on the first poll.
        assert!(futures::poll!(Box::pin(writer.abort())).is_pending());
        let err = writer.abort().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected, "{err:?}");
        assert!(!err.is_temporary(), "{err:?}");
    }

    #[tokio::test]
    async fn failed_close_is_reported_again() {
        let server = TestServer::start(Faults {
            fail_close: true,
            ..Default::default()
        })
        .await;
        let mut writer = writer(&server).await;
        writer.write(Buffer::from(b"data".to_vec())).await.unwrap();

        let err = writer.close().await.unwrap_err();
        assert!(!err.is_temporary(), "{err:?}");
        let err = writer.close().await.unwrap_err();
        assert!(err.to_string().contains("can be incomplete"), "{err}");
        writer
            .write(Buffer::from(b"more".to_vec()))
            .await
            .unwrap_err();
        let source = Operator::new(services::Memory::default()).unwrap();
        let reader = source.reader("missing").await.unwrap();
        let err = writer.write_source(reader, 0..0).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    #[tokio::test]
    async fn abort_after_write_closes_handle_without_retiring_connection() -> Result<()> {
        let server = TestServer::start(Faults::default()).await;
        let conn = Arc::new(server.core().connect().await?);
        let file = OpenHandle::open(conn.clone(), "file".into(), OpenFlags::WRITE)
            .await
            .unwrap();
        let mut writer = SftpWriter::new(file);
        writer.write(Buffer::from("data")).await?;

        let err = writer.abort().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert!(!conn.is_retired());
        assert_eq!(
            writer.write(Buffer::from("more")).await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        assert_eq!(
            writer.close().await.unwrap_err().kind(),
            ErrorKind::Unexpected
        );
        Ok(())
    }
}
