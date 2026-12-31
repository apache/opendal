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

use std::cmp::Ordering;
use std::task::{Context, Poll};

use crate::raw::oio;
use crate::raw::oio::ReadStream;
use crate::types::Buffer;
use crate::types::Error;
use crate::types::ErrorKind;
use crate::types::Result;

/// Supplies chunks of an HTTP request or response on demand.
#[cfg(not(target_arch = "wasm32"))]
pub trait HttpBodyStream: Unpin + Send + Sync + 'static {
    /// Return the next chunk or error, or `None` at EOF. Register the waker when pending.
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>>;
}

/// Supplies chunks of an HTTP request or response on demand.
#[cfg(target_arch = "wasm32")]
pub trait HttpBodyStream: Unpin + 'static {
    /// Return the next chunk or error, or `None` at EOF. Register the waker when pending.
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>>;
}

struct SingleChunk(Buffer);

impl HttpBodyStream for SingleChunk {
    fn poll_next(&mut self, _: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        Poll::Ready((!self.0.is_empty()).then(|| Ok(std::mem::take(&mut self.0))))
    }
}

/// The streaming body returned by [`HttpTransporter`].
///
/// We implement [`oio::ReadStream`] for `HttpBody`. Services can use
/// `HttpBody` as [`Service::Reader`].
///
/// [`HttpTransporter`]: super::HttpTransporter
/// [`Service::Reader`]: crate::raw::Service::Reader
pub struct HttpBody {
    stream: Box<dyn HttpBodyStream>,
    size: Option<u64>,
    consumed: u64,
}

#[cfg(target_arch = "wasm32")]
// SAFETY: This impl assumes the stream stays on its creation thread through
// polling and drop, including on wasm runtimes with threading support.
unsafe impl Send for HttpBody {}

#[cfg(target_arch = "wasm32")]
// SAFETY: This impl also assumes that access to the stream stays on its
// creation thread.
unsafe impl Sync for HttpBody {}

impl HttpBody {
    /// Declared length in bytes, when known.
    pub fn size(&self) -> Option<u64> {
        self.size
    }

    /// Extract the raw stream. The consumer owns length validation.
    pub fn into_stream(self) -> Box<dyn HttpBodyStream> {
        self.stream
    }

    /// Create a body that checks the declared length at EOF when known.
    pub fn new(stream: impl HttpBodyStream, size: Option<u64>) -> Self {
        Self {
            stream: Box::new(stream),
            size,
            consumed: 0,
        }
    }

    /// Create a zero-length body.
    pub fn empty() -> Self {
        Self::from_buffer(Buffer::new())
    }

    /// Create a body that yields the buffer once, or no chunks if it is empty.
    pub fn from_buffer(buf: Buffer) -> Self {
        let size = buf.len() as u64;
        Self::new(SingleChunk(buf), Some(size))
    }

    /// Wrap the remaining stream while preserving the declared and consumed lengths.
    pub fn map_inner(
        mut self,
        f: impl FnOnce(Box<dyn HttpBodyStream>) -> Box<dyn HttpBodyStream>,
    ) -> Self {
        self.stream = f(self.stream);
        self
    }

    /// Read all data from the stream.
    pub async fn to_buffer(&mut self) -> Result<Buffer> {
        self.read_all().await
    }

    #[inline]
    fn check(&self) -> Result<()> {
        let Some(expect) = self.size else {
            return Ok(());
        };

        let actual = self.consumed;
        match actual.cmp(&expect) {
            Ordering::Equal => Ok(()),
            Ordering::Less => Err(Error::new(
                ErrorKind::Unexpected,
                format!("http response got too little data, expect: {expect}, actual: {actual}"),
            )
            .set_temporary()),
            Ordering::Greater => Err(Error::new(
                ErrorKind::Unexpected,
                format!("http response got too much data, expect: {expect}, actual: {actual}"),
            )
            .set_temporary()),
        }
    }
}

impl oio::ReadStream for HttpBody {
    async fn read(&mut self) -> Result<Buffer> {
        loop {
            match std::future::poll_fn(|cx| self.stream.poll_next(cx))
                .await
                .transpose()?
            {
                Some(buf) if buf.is_empty() => continue,
                Some(buf) => {
                    self.consumed += buf.len() as u64;
                    return Ok(buf);
                }
                None => {
                    self.check()?;
                    return Ok(Buffer::new());
                }
            }
        }
    }
}

#[cfg(test)]
impl<const N: usize> HttpBodyStream for std::array::IntoIter<Result<Buffer>, N> {
    fn poll_next(&mut self, _: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        Poll::Ready(self.next())
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[tokio::test]
    async fn test_http_body_skips_empty_chunks() {
        let mut body = HttpBody::new(
            [
                Ok(Buffer::new()),
                Ok(Buffer::from("ab")),
                Ok(Buffer::new()),
                Ok(Buffer::from("cd")),
            ]
            .into_iter(),
            Some(4),
        );

        let buf = body.to_buffer().await.unwrap();
        assert_eq!(buf.to_bytes().as_ref(), b"abcd");
    }

    #[tokio::test]
    async fn test_http_body_only_empty_chunks_fails_when_size_expected() {
        let mut body = HttpBody::new([Ok(Buffer::new())].into_iter(), Some(5));

        let err = body.to_buffer().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        assert_eq!(
            err.message(),
            "http response got too little data, expect: 5, actual: 0"
        );
    }

    #[tokio::test]
    async fn test_http_body_empty_with_zero_size() {
        let mut empty_stream = HttpBody::empty();
        let buf = empty_stream.to_buffer().await.unwrap();
        assert!(buf.is_empty());

        let mut empty_chunk = HttpBody::new([Ok(Buffer::new())].into_iter(), Some(0));
        let buf = empty_chunk.to_buffer().await.unwrap();
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn test_http_body_preserves_stream_error_and_remaining_bytes() {
        let mut body = HttpBody::new(
            [
                Ok(Buffer::from("ab")),
                Ok(Buffer::new()),
                Err(Error::new(ErrorKind::Unexpected, "body stream interrupted").set_temporary()),
                Ok(Buffer::from("cd")),
            ]
            .into_iter(),
            Some(4),
        );

        let first = body.read().await.unwrap();
        assert_eq!(first.to_bytes().as_ref(), b"ab");

        let err = body.read().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        assert_eq!(err.message(), "body stream interrupted");

        let remaining = body.to_buffer().await.unwrap();
        assert_eq!(remaining.to_bytes().as_ref(), b"cd");
    }
}
