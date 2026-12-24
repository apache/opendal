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

use std::fmt::{Debug, Formatter};
use std::io::SeekFrom;

use bytes::{Buf, Bytes, BytesMut};
use dav_server::fs::{DavFile, OpenOptions};
use dav_server::fs::{DavMetaData, FsResult};
use dav_server::fs::{FsError, FsFuture};
use futures::FutureExt;
use futures::{AsyncReadExt, AsyncSeekExt};
use opendal_core::{FuturesAsyncReader, Operator, Writer};

use super::metadata::OpendalMetaData;
use super::utils::*;

/// OpendalFile is a `DavFile` implementation for opendal.
pub struct OpendalFile {
    op: Operator,
    path: String,
    state: State,
    buf: BytesMut,
}

impl Debug for OpendalFile {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpendalFile")
            .field("path", &self.path)
            .field(
                "state",
                match &self.state {
                    State::Read(_) => &"read",
                    State::Writing(_) => &"writing",
                    State::Appending { .. } => &"appending",
                    State::Closed => &"closed",
                    State::Failed => &"failed",
                },
            )
            .finish()
    }
}

enum State {
    Read(Box<FuturesAsyncReader>),
    Writing(Writer),
    Appending {
        writer: Writer,
        can_seek_to_start: bool,
    },
    Closed,
    Failed,
}

impl OpendalFile {
    /// Create a new opendal file.
    pub async fn open(op: Operator, path: String, options: OpenOptions) -> FsResult<Self> {
        if path.is_empty() || path.ends_with('/') {
            return Err(FsError::Forbidden);
        }

        let state = if options.read {
            let r = op
                .reader(&path)
                .await
                .map_err(convert_error)?
                .into_futures_async_read(..)
                .await
                .map_err(convert_error)?;
            State::Read(Box::new(r))
        } else if options.write {
            // Check that the parent collection exists before opening a writer.
            // RFC 4918 §9.7.1 requires 409 Conflict (mapped from FsError::NotFound
            // by dav-server) when the parent collection is absent instead of
            // implicitly creating missing ancestor collections.
            if let Some((parent, _)) = path.rsplit_once('/')
                && !parent.is_empty()
            {
                let parent_dir = format!("{parent}/");
                if !dir_exists(&op, &parent_dir).await? {
                    // Backends without directory markers or list support (e.g.
                    // Memcached) cannot prove that the parent collection
                    // exists. Replacing an existing resource does not create
                    // one, so only reject when the target itself is absent.
                    let target_exists = op.exists(&path).await.map_err(convert_error)?;
                    if !target_exists {
                        return Err(FsError::NotFound);
                    }
                }
            }

            // Reject opening a path as a file when a collection already exists
            // at `{path}/`. Object stores and memory treat `dir` and `dir/` as
            // separate keys, so writing `dir` would otherwise shadow the
            // collection in `metadata` and `PROPFIND`.
            let dir_path = format!("{path}/");
            if dir_exists(&op, &dir_path).await? {
                return Err(if options.create_new {
                    FsError::Exists
                } else {
                    FsError::Forbidden
                });
            }

            let w = op
                .writer_with(&path)
                .append(options.append)
                .if_not_exists(options.create_new)
                .await
                .map_err(convert_error)?;
            if options.append {
                State::Appending {
                    writer: w,
                    can_seek_to_start: true,
                }
            } else {
                State::Writing(w)
            }
        } else {
            return Err(FsError::NotImplemented);
        };

        Ok(Self {
            op,
            path,
            state,
            buf: BytesMut::new(),
        })
    }

    async fn write(&mut self, buf: impl Buf) -> FsResult<()> {
        let writer = match &mut self.state {
            State::Writing(writer) => writer,
            State::Appending {
                writer,
                can_seek_to_start,
            } => {
                if buf.has_remaining() {
                    *can_seek_to_start = false;
                }
                writer
            }
            _ => return Err(FsError::GeneralFailure),
        };

        if writer.write_from(buf).await.is_err() {
            let _ = writer.abort().await;
            self.state = State::Failed;
            return Err(FsError::GeneralFailure);
        }

        Ok(())
    }
}

impl Drop for OpendalFile {
    /// Abort a write that was never flushed.
    ///
    /// dav-server has no hook for a failed request. It drops the file when the
    /// client disconnects or the request body ends with an error.
    fn drop(&mut self) {
        let (State::Writing(mut writer) | State::Appending { mut writer, .. }) =
            std::mem::replace(&mut self.state, State::Closed)
        else {
            return;
        };

        // Without a running executor there is nothing left to run the cleanup.
        let _ = self
            .op
            .context()
            .executor()
            .inner()
            .try_execute(Box::pin(async move {
                let _ = writer.abort().await;
            }));
    }
}

impl DavFile for OpendalFile {
    fn metadata(&mut self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        async move {
            self.op
                .stat(&self.path)
                .await
                .map(|opendal_metadata| {
                    Box::new(OpendalMetaData::new(opendal_metadata)) as Box<dyn DavMetaData>
                })
                .map_err(convert_error)
        }
        .boxed()
    }

    fn write_buf(&mut self, buf: Box<dyn Buf + Send>) -> FsFuture<'_, ()> {
        self.write(buf).boxed()
    }

    fn write_bytes(&mut self, buf: Bytes) -> FsFuture<'_, ()> {
        self.write(buf).boxed()
    }

    fn read_bytes(&mut self, count: usize) -> FsFuture<'_, Bytes> {
        async move {
            let State::Read(r) = &mut self.state else {
                return Err(FsError::GeneralFailure);
            };

            self.buf.resize(count, 0);
            let len = r
                .read(&mut self.buf)
                .await
                .map_err(|_| FsError::GeneralFailure)?;
            Ok(self.buf.split_to(len).freeze())
        }
        .boxed()
    }

    fn seek(&mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
        async move {
            match &mut self.state {
                State::Read(r) => r.seek(pos).await.map_err(|_| FsError::GeneralFailure),
                State::Appending {
                    can_seek_to_start: true,
                    ..
                } if pos == SeekFrom::Start(0) => Ok(0),
                _ => Err(FsError::GeneralFailure),
            }
        }
        .boxed()
    }

    fn flush(&mut self) -> FsFuture<'_, ()> {
        async move {
            let writer = match &mut self.state {
                State::Writing(writer) | State::Appending { writer, .. } => writer,
                _ => return Err(FsError::GeneralFailure),
            };

            if writer.close().await.is_err() {
                let _ = writer.abort().await;
                self.state = State::Failed;
                return Err(FsError::GeneralFailure);
            }

            self.state = State::Closed;
            Ok(())
        }
        .boxed()
    }
}
