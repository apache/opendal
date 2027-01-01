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

use std::future::poll_fn;
use std::mem;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;

use asyncband::once::OnceCell;
use bytes::Bytes;
use bytes::BytesMut;
use futures_core::Stream;
use opendal_core::raw::oio::{Read as _, ReadStream};
use opendal_core::raw::*;
use opendal_core::*;

use super::core::HdfsNativeCore;
use super::core::parse_hdfs_error;
use super::lister::HdfsNativeLister;
use super::writer::HdfsNativeWriter;

// Preserve coarse buffers for reads to EOF so collecting a large stream does
// not retain a separate allocation for every DataNode packet.
const READ_TO_END_BUFFER_SIZE: usize = 512 * 1024;

/// Reader returned by this backend.
pub struct HdfsNativeReader {
    core: Arc<HdfsNativeCore>,
    path: String,
    file: OnceCell<hdfs_native::file::FileReader>,
}

impl HdfsNativeReader {
    pub(super) fn new(core: Arc<HdfsNativeCore>, path: &str) -> Self {
        Self {
            core,
            path: path.to_string(),
            file: OnceCell::new(),
        }
    }
}

impl oio::Read for HdfsNativeReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        if range.size() == Some(0) {
            return Ok((RpRead::default(), Box::new(Buffer::new())));
        }

        let file = self
            .file
            .get_or_try_init(|| self.core.hdfs_open(&self.path))
            .await?;
        let read_to_end = range.size().is_none();
        let range = range.to_content_range(file.file_length())?;
        if range.is_empty() {
            return Ok((RpRead::default(), Box::new(Buffer::new())));
        }

        let stream = file.read_range_stream(range.start, range.len());
        Ok((
            RpRead::default(),
            Box::new(HdfsNativeReadStream {
                stream: Mutex::new(Box::pin(stream)),
                fused: false,
                buffer: BytesMut::new(),
                buffer_size: if read_to_end {
                    range.len().min(READ_TO_END_BUFFER_SIZE)
                } else {
                    0
                },
            }),
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let size = range
            .size()
            .ok_or_else(|| Error::new(ErrorKind::Unsupported, "read requires a bounded range"))?;
        let (rp, mut stream) = self.open(range).await?;
        let buffer = stream.read_all_dyn().await?;
        if !range.is_suffix() && buffer.len() as u64 != size {
            return Err(
                Error::new(ErrorKind::RangeNotSatisfied, "range exceeds content length")
                    .with_context("offset", range.offset())
                    .with_context("expect", size)
                    .with_context("actual", buffer.len()),
            );
        }
        Ok((rp, buffer))
    }
}

type PacketStream = Pin<Box<dyn Stream<Item = hdfs_native::Result<Bytes>> + Send + 'static>>;

struct HdfsNativeReadStream {
    // The upstream stream is Send. Exclusive access lets us poll it without locking.
    stream: Mutex<PacketStream>,
    fused: bool,
    buffer: BytesMut,
    buffer_size: usize,
}

impl oio::ReadStream for HdfsNativeReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        let stream = self
            .stream
            .get_mut()
            .expect("stream mutex must not be poisoned");
        while !self.fused {
            let Some(packet) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await else {
                self.fused = true;
                break;
            };
            let packet = packet.map_err(parse_hdfs_error)?;
            if self.buffer.is_empty() {
                if packet.len() >= self.buffer_size {
                    return Ok(Buffer::from(packet));
                }
                self.buffer.reserve(self.buffer_size);
            }
            self.buffer.extend_from_slice(&packet);
            if self.buffer.len() >= self.buffer_size {
                break;
            }
        }
        Ok(Buffer::from(mem::take(&mut self.buffer).freeze()))
    }
}

enum LazyWriterState {
    Unopened,
    Open(Box<HdfsNativeWriter>),
    Failed,
}

pub struct HdfsNativeLazyWriter {
    core: Arc<HdfsNativeCore>,
    path: String,
    args: OpWrite,
    state: LazyWriterState,
}

impl HdfsNativeLazyWriter {
    pub(super) fn new(core: Arc<HdfsNativeCore>, path: &str, args: OpWrite) -> Self {
        Self {
            core,
            path: path.to_string(),
            args,
            state: LazyWriterState::Unopened,
        }
    }

    async fn inner(&mut self) -> Result<&mut HdfsNativeWriter> {
        if matches!(self.state, LazyWriterState::Unopened) {
            // Transition to Failed before awaiting NameNode RPC so cancellation or
            // an error never lets a follow-up call reopen or commit a partial file.
            self.state = LazyWriterState::Failed;
            let (f, initial_size) = self
                .core
                .hdfs_write(&self.path, &self.args)
                .await
                .map_err(Error::set_permanent)?;
            self.state = LazyWriterState::Open(Box::new(HdfsNativeWriter::new(f, initial_size)));
        }

        match &mut self.state {
            LazyWriterState::Open(writer) => Ok(writer),
            LazyWriterState::Failed => Err(Error::new(
                ErrorKind::Unexpected,
                "hdfs-native writer has failed",
            )),
            LazyWriterState::Unopened => unreachable!("initialized above"),
        }
    }
}

impl oio::Write for HdfsNativeLazyWriter {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.inner().await?.write(bs).await
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        if self.args.append() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "hdfs-native does not support streaming append writes",
            ));
        }
        if range.start > range.end {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "inverted write source range",
            ));
        }
        match &mut self.state {
            LazyWriterState::Open(writer) => return writer.write_source(reader, range).await,
            LazyWriterState::Failed => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "hdfs-native writer has failed",
                ));
            }
            LazyWriterState::Unopened => {}
        }
        if range.is_empty() {
            return Ok(());
        }

        let mut stream = match reader.open(range.clone().into()).await {
            Ok((_, stream)) => stream,
            Err(err) => {
                if !err.is_temporary() {
                    self.state = LazyWriterState::Failed;
                }
                return Err(err);
            }
        };
        let first = match stream.read().await {
            Ok(first) => first,
            Err(err) => {
                if !err.is_temporary() {
                    self.state = LazyWriterState::Failed;
                }
                return Err(err);
            }
        };
        let expected = range.end - range.start;
        if first.is_empty() {
            self.state = LazyWriterState::Failed;
            return Err(Error::new(
                ErrorKind::Unexpected,
                "write source ended early",
            ));
        }
        if first.len() as u64 > expected {
            self.state = LazyWriterState::Failed;
            return Err(Error::new(
                ErrorKind::Unexpected,
                "write source exceeded range",
            ));
        }
        let eof_verified = if first.len() as u64 == expected {
            match stream.read().await {
                Ok(extra) if extra.is_empty() => true,
                Ok(_) => {
                    self.state = LazyWriterState::Failed;
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "write source exceeded range",
                    ));
                }
                Err(err) => {
                    if !err.is_temporary() {
                        self.state = LazyWriterState::Failed;
                    }
                    return Err(err);
                }
            }
        } else {
            false
        };

        let writer = self.inner().await?;
        if eof_verified {
            writer.write_verified_chunk(first).await
        } else {
            writer.write_source_stream(range, first, stream).await
        }
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.inner().await?.close().await
    }

    async fn abort(&mut self) -> Result<()> {
        match &mut self.state {
            LazyWriterState::Open(w) => w.abort().await,
            LazyWriterState::Unopened | LazyWriterState::Failed => {
                self.state = LazyWriterState::Failed;
                Err(Error::new(
                    ErrorKind::Unsupported,
                    "HdfsNativeWriter doesn't support abort",
                ))
            }
        }
    }
}

pub struct HdfsNativeLazyLister {
    core: Arc<HdfsNativeCore>,
    path: String,
    inner: Option<Option<HdfsNativeLister>>,
}

impl HdfsNativeLazyLister {
    pub(super) fn new(core: Arc<HdfsNativeCore>, path: &str) -> Self {
        Self {
            core,
            path: path.to_string(),
            inner: None,
        }
    }
}

impl oio::List for HdfsNativeLazyLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if self.inner.is_none() {
            self.inner = Some(match self.core.hdfs_list(&self.path).await? {
                Some((p, current_path)) => Some(HdfsNativeLister::new(
                    &self.core.root,
                    &self.core.client,
                    &p,
                    current_path,
                )),
                None => None,
            });
        }

        match self.inner.as_mut().expect("lister must be initialized") {
            Some(lister) => lister.next().await,
            None => Ok(None),
        }
    }
}
