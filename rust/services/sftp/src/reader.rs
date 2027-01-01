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

use log::debug;
use russh_sftp::protocol::OpenFlags;

use super::backend::*;
use super::core::OpenHandle;
use super::core::create_dir_all;
use super::core::is_eof;
use super::core::is_sftp_failure;
use super::core::parse_sftp_error;
use super::writer::SftpWriter;
use opendal_core::raw::*;
use opendal_core::*;

pub struct SftpReadStream {
    /// `None` once the stream has reached the end of the file or range.
    file: Option<OpenHandle>,
    offset: u64,
    remaining: Option<u64>,
    // A cancelled final close must not lose the bytes already read.
    final_chunk: Option<Buffer>,
}

impl SftpReadStream {
    pub fn new(file: OpenHandle, offset: u64, size: Option<u64>) -> Self {
        Self {
            file: Some(file),
            offset,
            remaining: size,
            final_chunk: None,
        }
    }

    async fn finish(&mut self) {
        if let Some(file) = self.file.take()
            && let Err(err) = file.close().await
        {
            // All data has been read, so a failed close loses nothing.
            debug!("failed to close SFTP file after reading: {err}");
        }
    }
}

impl oio::ReadStream for SftpReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        if let Some(chunk) = self.final_chunk.take() {
            return Ok(chunk);
        }
        let Some(file) = self.file.as_ref() else {
            return Ok(Buffer::new());
        };
        let len = match self.remaining {
            Some(0) => {
                self.finish().await;
                return Ok(Buffer::new());
            }
            Some(remaining) => remaining.min(u64::from(file.client().read_len)) as u32,
            None => file.client().read_len,
        };

        let data = match file
            .client()
            .sftp
            .read(file.handle().clone(), self.offset, len)
            .await
        {
            Ok(data) => data.data,
            Err(err) if is_eof(&err) => Vec::new(),
            Err(err) => {
                file.client().retire_on_transport_error(&err);
                return Err(parse_sftp_error(err));
            }
        };
        if data.is_empty() {
            self.finish().await;
            return Ok(Buffer::new());
        }

        // A server can return fewer bytes than requested before the end of the file.
        let read = data.len() as u64;
        self.offset += read;
        if let Some(remaining) = self.remaining.as_mut() {
            *remaining = remaining.saturating_sub(read);
            if *remaining == 0 {
                self.final_chunk = Some(Buffer::from(data));
                self.finish().await;
                return Ok(self.final_chunk.take().expect("final chunk is pending"));
            }
        }
        Ok(Buffer::from(data))
    }
}

/// Reader returned by this backend.
pub struct SftpReader {
    backend: SftpBackend,
    path: String,
}

impl SftpReader {
    pub(super) fn new(backend: SftpBackend, path: &str, _: OpRead) -> Self {
        Self {
            backend,
            path: path.to_string(),
        }
    }
}

impl oio::StreamRead for SftpReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let core = &self.backend.core;
        let client = Arc::new(core.connect().await?);
        let file = OpenHandle::open(client, core.remote_path(&self.path).into(), OpenFlags::READ)
            .await
            .map_err(parse_sftp_error)?;

        let stream = SftpReadStream::new(file, range.offset(), range.size());
        Ok((
            RpRead::default(),
            Box::new(stream) as Box<dyn oio::ReadStreamDyn>,
        ))
    }
}

pub struct SftpLazyWriter {
    backend: SftpBackend,
    path: String,
    op: OpWrite,
    state: LazyWriterState,
}

enum LazyWriterState {
    Unopened,
    Open(SftpWriter),
    Failed,
}

impl SftpLazyWriter {
    pub(super) fn new(backend: SftpBackend, path: &str, op: OpWrite) -> Self {
        Self {
            backend,
            path: path.to_string(),
            op,
            state: LazyWriterState::Unopened,
        }
    }

    async fn inner(&mut self) -> Result<&mut SftpWriter> {
        if matches!(self.state, LazyWriterState::Unopened) {
            let core = &self.backend.core;
            let client = Arc::new(core.connect().await?);

            if let Some((dir, _)) = self.path.rsplit_once('/') {
                create_dir_all(&client, &core.root, dir).await?;
            }

            let path = core.remote_path(&self.path);
            let mut flags = OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::TRUNCATE;
            if self.op.if_not_exists() {
                flags |= OpenFlags::EXCLUDE;
            }

            // A cancelled OPEN may already have created or truncated the file.
            self.state = LazyWriterState::Failed;
            let file = match OpenHandle::open(client.clone(), path.as_str().into(), flags).await {
                Ok(file) => file,
                Err(e) => {
                    if self.op.if_not_exists()
                        && is_sftp_failure(&e)
                        && client
                            .request(client.sftp.stat(path.as_str()))
                            .await
                            .is_ok()
                    {
                        return Err(Error::new(
                            ErrorKind::ConditionNotMatch,
                            "file already exists, doesn't match the condition if_not_exists",
                        )
                        .set_source(e));
                    }
                    let err = parse_sftp_error(e);
                    if client.is_retired() {
                        return Err(err.set_permanent());
                    }
                    if err.is_temporary() {
                        self.state = LazyWriterState::Unopened;
                    }
                    return Err(err);
                }
            };

            self.state = LazyWriterState::Open(SftpWriter::new(file));
        }

        match &mut self.state {
            LazyWriterState::Open(writer) => Ok(writer),
            _ => Err(Error::new(ErrorKind::Unexpected, "sftp writer open failed")),
        }
    }
}

impl oio::Write for SftpLazyWriter {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.inner().await?.write(bs).await
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: Range<u64>,
    ) -> Result<()> {
        // Opening the destination can truncate it, even before the first write.
        if range.start > range.end {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "inverted write source range",
            ));
        }
        self.inner().await?.write_source(reader, range).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.inner().await?.close().await
    }

    async fn abort(&mut self) -> Result<()> {
        match &mut self.state {
            LazyWriterState::Open(w) => w.abort().await,
            _ => Err(Error::new(
                ErrorKind::Unsupported,
                "SftpWriter doesn't support abort",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_server::{Faults, TestServer};
    use opendal_core::raw::oio::ReadStream;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn final_range_read_releases_the_connection_before_eof() {
        let server = TestServer::start(Faults::default()).await;
        server.state.lock().unwrap().file = b"abcdef".to_vec();
        let core = server.core();
        let conn = Arc::new(core.connect().await.unwrap());
        let file = OpenHandle::open(conn, "file".into(), OpenFlags::READ)
            .await
            .unwrap();
        let mut stream = SftpReadStream::new(file, 1, Some(3));
        assert_eq!(stream.read().await.unwrap().to_vec(), b"bcd");
        let _next = core.connect().await.unwrap();
        assert_eq!(server.connections(), 1);
        assert!(stream.read().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_range_close_preserves_the_final_chunk() {
        let started = Arc::new(Notify::new());
        let server = TestServer::start(Faults {
            stall_close: true,
            close_started: Some(started.clone()),
            ..Default::default()
        })
        .await;
        server.state.lock().unwrap().file = b"abcdef".to_vec();
        let conn = Arc::new(server.core().connect().await.unwrap());
        let file = OpenHandle::open(conn.clone(), "file".into(), OpenFlags::READ)
            .await
            .unwrap();
        let mut stream = SftpReadStream::new(file, 1, Some(3));
        tokio::select! {
            _ = started.notified() => {}
            result = stream.read() => panic!("range returned before close: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("missing close"),
        }
        assert!(conn.is_retired());
        assert_eq!(stream.read().await.unwrap().to_vec(), b"bcd");
        assert!(stream.read().await.unwrap().is_empty());
    }
}
