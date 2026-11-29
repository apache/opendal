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

use http::Response;
use http::StatusCode;

use super::backend::RemoteStorageBackend;
use super::core::parse_error;
use opendal_core::raw::*;
use opendal_core::*;

pub struct RemoteStorageReader {
    backend: RemoteStorageBackend,
    ctx: OperationContext,
    path: String,
    args: OpRead,
}

impl RemoteStorageReader {
    pub(super) fn new(
        backend: RemoteStorageBackend,
        ctx: OperationContext,
        path: &str,
        args: OpRead,
    ) -> Self {
        Self {
            backend,
            ctx,
            path: path.to_string(),
            args,
        }
    }
}

impl oio::StreamRead for RemoteStorageReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let path = self.path.as_str();
        let resp = self
            .backend
            .core
            .get(&self.ctx, path, range, &self.args)
            .await?;

        match resp.status() {
            StatusCode::OK if range.is_full() => {
                let rp = match parse_content_length(resp.headers())? {
                    Some(_) => RpRead::new(parse_into_metadata(path, resp.headers())?),
                    None => RpRead::default(),
                };
                Ok((rp, Box::new(resp.into_body())))
            }
            // Range support is optional in remoteStorage (draft section 4),
            // and servers such as armadietto return the whole document.
            // Discard the bytes outside the requested range.
            StatusCode::OK => {
                let total = parse_content_length(resp.headers())?;
                let (skip, remaining) = match (range.is_suffix(), total) {
                    (true, Some(total)) => {
                        let size = range.size().unwrap_or(total).min(total);
                        (total - size, Some(size))
                    }
                    (true, None) => {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "server ignored a suffix range and sent no Content-Length",
                        )
                        .with_context("range", range.to_header()));
                    }
                    (false, _) => (range.offset(), range.size()),
                };
                // Match the 416 a server that supports ranges would send.
                if !range.is_suffix() && total.is_some_and(|total| skip >= total) {
                    return Err(Error::new(
                        ErrorKind::RangeNotSatisfied,
                        "range starts beyond the end of the document",
                    )
                    .with_context("range", range.to_header()));
                }

                let rp = match total {
                    Some(_) => RpRead::new(parse_into_metadata(path, resp.headers())?),
                    None => RpRead::default(),
                };
                let stream = RangeSliceStream {
                    inner: resp.into_body(),
                    skip,
                    remaining,
                };
                Ok((rp, Box::new(stream)))
            }
            StatusCode::PARTIAL_CONTENT => {
                // Content-Length is the range length here; only Content-Range
                // carries the document size.
                let rp = match parse_content_range(resp.headers())?.and_then(|v| v.size()) {
                    Some(_) => RpRead::new(parse_into_metadata(path, resp.headers())?),
                    None => RpRead::default(),
                };
                Ok((rp, Box::new(resp.into_body())))
            }
            _ => {
                let (parts, mut body) = resp.into_parts();
                let buf = body.to_buffer().await?;
                Err(parse_error(
                    ServiceOperation("Get"),
                    Response::from_parts(parts, buf),
                ))
            }
        }
    }
}

/// Streams the requested range out of a full response body.
struct RangeSliceStream<S> {
    inner: S,
    skip: u64,
    remaining: Option<u64>,
}

impl<S: oio::ReadStream> oio::ReadStream for RangeSliceStream<S> {
    async fn read(&mut self) -> Result<Buffer> {
        loop {
            if self.remaining == Some(0) {
                return Ok(Buffer::new());
            }

            let mut buf = self.inner.read().await?;
            if buf.is_empty() {
                return Ok(buf);
            }

            if self.skip > 0 {
                let n = self.skip.min(buf.len() as u64);
                buf.split_to(n as usize);
                self.skip -= n;
                if buf.is_empty() {
                    continue;
                }
            }

            if let Some(remaining) = self.remaining.as_mut() {
                if buf.len() as u64 > *remaining {
                    buf.truncate(*remaining as usize);
                }
                *remaining -= buf.len() as u64;
            }

            return Ok(buf);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opendal_core::raw::oio::ReadStream;

    /// Yields the content in fixed-size chunks, like a network body.
    struct Chunked {
        content: Vec<u8>,
        chunk: usize,
    }

    impl oio::ReadStream for Chunked {
        async fn read(&mut self) -> Result<Buffer> {
            let n = self.chunk.min(self.content.len());
            Ok(Buffer::from(self.content.drain(..n).collect::<Vec<_>>()))
        }
    }

    async fn slice(content: &str, chunk: usize, skip: u64, remaining: Option<u64>) -> String {
        let mut stream = RangeSliceStream {
            inner: Chunked {
                content: content.as_bytes().to_vec(),
                chunk,
            },
            skip,
            remaining,
        };
        String::from_utf8(stream.read_all().await.unwrap().to_vec()).unwrap()
    }

    #[tokio::test]
    async fn range_slice_stream_returns_requested_range_across_chunks() {
        for chunk in [1, 3, 5, 100] {
            assert_eq!(slice("hello world!", chunk, 6, Some(5)).await, "world");
            assert_eq!(slice("hello world!", chunk, 9, None).await, "ld!");
            assert_eq!(slice("hello world!", chunk, 0, Some(0)).await, "");
            assert_eq!(slice("hello world!", chunk, 20, None).await, "");
        }
    }
}
