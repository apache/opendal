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

use super::core::SftpClient;
use russh_sftp::client::rawsession::PendingWrite;
use russh_sftp::protocol::SftpHandle;

use super::core::OpenHandle;
use super::core::parse_sftp_error;
use opendal_core::raw::*;
use opendal_core::*;

/// Write requests sent before the writer waits for the oldest acknowledgement.
/// Each request needs a round trip, so one request at a time is bound by latency.
const MAX_PENDING_WRITES: usize = 16;

pub struct SftpWriter {
    state: WriterState,
    /// End of the data that the server has acknowledged.
    offset: u64,
}

enum WriterState {
    Open(OpenHandle),
    /// A close was sent, but its result is unknown because it failed or the
    /// caller stopped waiting. The file can be incomplete.
    Closing,
    Closed,
}

impl SftpWriter {
    pub fn new(file: OpenHandle) -> Self {
        SftpWriter {
            state: WriterState::Open(file),
            offset: 0,
        }
    }
}

impl oio::Write for SftpWriter {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let WriterState::Open(file) = &self.state else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "sftp writer has already been closed",
            ));
        };
        let client = file.client();

        // A failed write keeps the offset, so a retry sends the same bytes to
        // the same offsets.
        self.offset = write_at(client, file.handle(), self.offset, bs).await?;
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        match std::mem::replace(&mut self.state, WriterState::Closing) {
            WriterState::Open(file) => {
                // The server releases the handle even when close fails, so a
                // retry cannot help.
                file.close().await.map_err(Error::set_permanent)?;
            }
            WriterState::Closing => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "an earlier close of the sftp writer did not succeed, so the file can be incomplete",
                )
                .set_permanent());
            }
            WriterState::Closed => {}
        }

        self.state = WriterState::Closed;
        Ok(MetadataBuilder::unknown().build())
    }

    async fn abort(&mut self) -> Result<()> {
        // Wait for the server to release the handle before callers delete the
        // file. SFTP cannot roll back writes already sent to the server.
        self.close().await?;
        Err(Error::new(
            ErrorKind::Unsupported,
            "SftpWriter doesn't support abort",
        ))
    }
}

/// Writes `bs` to the file at `offset` and returns the offset after it once
/// the server has acknowledged every request.
async fn write_at(
    client: &SftpClient,
    handle: &SftpHandle,
    mut offset: u64,
    bs: Buffer,
) -> Result<u64> {
    let parse_error = |err| {
        client.retire_on_transport_error(&err);
        parse_sftp_error(err)
    };
    let mut pending: VecDeque<PendingWrite> = VecDeque::with_capacity(MAX_PENDING_WRITES);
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
                    .write_nowait(handle, offset, data)
                    .map_err(parse_error)?,
            );
            offset += data.len() as u64;
        }
    }
    for ack in pending {
        ack.await.map_err(parse_error)?;
    }
    Ok(offset)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use opendal_core::raw::oio::Write;
    use russh_sftp::protocol::OpenFlags;

    use super::*;
    use crate::test_server::{Faults, TestServer};

    async fn writer(server: &TestServer) -> SftpWriter {
        let conn = Arc::new(server.core().connect().await.unwrap());
        let file = OpenHandle::open(conn, "file".into(), OpenFlags::WRITE)
            .await
            .unwrap();
        SftpWriter::new(file)
    }

    #[tokio::test]
    async fn retried_write_after_partial_acknowledgement_writes_each_byte_once() {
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

        writer.write(Buffer::from(head.clone())).await.unwrap();
        let err = writer.write(Buffer::from(tail.clone())).await.unwrap_err();
        assert!(err.is_temporary(), "{err:?}");
        writer.write(Buffer::from(tail.clone())).await.unwrap();
        writer.close().await.unwrap();

        assert_eq!(server.state.lock().unwrap().file, [head, tail].concat());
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
    }
}
