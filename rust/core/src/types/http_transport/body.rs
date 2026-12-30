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
#[cfg(feature = "futures-compat")]
use std::pin::Pin;
#[cfg(feature = "futures-compat")]
use std::task::{Context, Poll};

use neostream::Stream;

use crate::raw::oio;
use crate::raw::oio::ReadStream;
use crate::types::Buffer;
use crate::types::Error;
use crate::types::ErrorKind;
use crate::types::Result;

/// The streaming body returned by [`HttpTransporter`].
///
/// We implement [`oio::ReadStream`] for `HttpBody`. Services can use
/// `HttpBody` as [`Service::Reader`].
///
/// [`HttpTransporter`]: super::HttpTransporter
/// [`Service::Reader`]: crate::raw::Service::Reader
pub struct HttpBody {
    #[cfg(not(target_arch = "wasm32"))]
    stream: Box<dyn Stream<Item = Result<Buffer>> + Send + Sync + Unpin + 'static>,
    #[cfg(target_arch = "wasm32")]
    stream: Box<dyn Stream<Item = Result<Buffer>> + Unpin + 'static>,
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

#[cfg(feature = "futures-compat")]
#[repr(transparent)]
struct FuturesToNeostream<S>(S);

#[cfg(feature = "futures-compat")]
impl<S: futures_core::Stream + Unpin> Stream for FuturesToNeostream<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        futures_core::Stream::poll_next(Pin::new(&mut self.get_mut().0), cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

#[cfg(feature = "futures-compat")]
#[repr(transparent)]
struct NeostreamToFutures<S>(S);

#[cfg(feature = "futures-compat")]
impl<S: Stream + Unpin + ?Sized> futures_core::Stream for NeostreamToFutures<Box<S>> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(self.get_mut().0.as_mut()).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl HttpBody {
    /// Declared length in bytes, when known.
    pub fn size(&self) -> Option<u64> {
        self.size
    }

    /// Create a new `HttpBody` with given stream and optional size.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn from_stream<S>(stream: S, size: Option<u64>) -> Self
    where
        S: Stream<Item = Result<Buffer>> + Send + Sync + Unpin + 'static,
    {
        HttpBody {
            stream: Box::new(stream),
            size,
            consumed: 0,
        }
    }

    /// Create a new `HttpBody` with given stream and optional size.
    #[cfg(target_arch = "wasm32")]
    pub fn from_stream<S>(stream: S, size: Option<u64>) -> Self
    where
        S: Stream<Item = Result<Buffer>> + Unpin + 'static,
    {
        HttpBody {
            stream: Box::new(stream),
            size,
            consumed: 0,
        }
    }

    /// Extract the raw stream for a native transport. The consumer owns length validation.
    #[cfg(feature = "futures-compat")]
    #[cfg(not(target_arch = "wasm32"))]
    pub fn into_stream(
        self,
    ) -> impl futures_core::Stream<Item = Result<Buffer>> + Send + Sync + Unpin {
        NeostreamToFutures(self.stream)
    }

    /// Create a new `HttpBody` with given stream and optional size.
    #[cfg(feature = "futures-compat")]
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new<S>(stream: S, size: Option<u64>) -> Self
    where
        S: futures_core::Stream<Item = Result<Buffer>> + Send + Sync + Unpin + 'static,
    {
        Self::from_stream(FuturesToNeostream(stream), size)
    }

    /// Create a new `HttpBody` with given stream and optional size.
    #[cfg(feature = "futures-compat")]
    #[cfg(target_arch = "wasm32")]
    pub fn new<S>(stream: S, size: Option<u64>) -> Self
    where
        S: futures_core::Stream<Item = Result<Buffer>> + Unpin + 'static,
    {
        Self::from_stream(FuturesToNeostream(stream), size)
    }

    /// Map the inner stream.
    #[cfg(feature = "futures-compat")]
    #[cfg(not(target_arch = "wasm32"))]
    pub fn map_inner(
        mut self,
        f: impl FnOnce(
            Box<dyn futures_core::Stream<Item = Result<Buffer>> + Send + Sync + Unpin + 'static>,
        ) -> Box<
            dyn futures_core::Stream<Item = Result<Buffer>> + Send + Sync + Unpin + 'static,
        >,
    ) -> Self {
        let mapped = f(Box::new(NeostreamToFutures(self.stream)));
        self.stream = Box::new(FuturesToNeostream(mapped));
        self
    }

    /// Map the inner stream.
    #[cfg(feature = "futures-compat")]
    #[cfg(target_arch = "wasm32")]
    pub fn map_inner(
        mut self,
        f: impl FnOnce(
            Box<dyn futures_core::Stream<Item = Result<Buffer>> + Unpin + 'static>,
        )
            -> Box<dyn futures_core::Stream<Item = Result<Buffer>> + Unpin + 'static>,
    ) -> Self {
        let mapped = f(Box::new(NeostreamToFutures(self.stream)));
        self.stream = Box::new(FuturesToNeostream(mapped));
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
            match neostream::StreamExt::next(&mut self.stream.as_mut())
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
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_http_body_skips_empty_chunks() {
        let mut body = HttpBody::from_stream(
            neostream::from_iter([
                Ok(Buffer::new()),
                Ok(Buffer::from("ab")),
                Ok(Buffer::new()),
                Ok(Buffer::from("cd")),
            ]),
            Some(4),
        );

        let buf = body.to_buffer().await.unwrap();
        assert_eq!(buf.to_bytes().as_ref(), b"abcd");
    }

    #[tokio::test]
    async fn test_http_body_only_empty_chunks_fails_when_size_expected() {
        let mut body = HttpBody::from_stream(neostream::from_iter([Ok(Buffer::new())]), Some(5));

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
        let mut empty_stream =
            HttpBody::from_stream(neostream::from_iter(std::iter::empty()), Some(0));
        let buf = empty_stream.to_buffer().await.unwrap();
        assert!(buf.is_empty());

        let mut empty_chunk =
            HttpBody::from_stream(neostream::from_iter([Ok(Buffer::new())]), Some(0));
        let buf = empty_chunk.to_buffer().await.unwrap();
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn test_http_body_preserves_stream_error_and_remaining_bytes() {
        let mut body = HttpBody::from_stream(
            neostream::from_iter([
                Ok(Buffer::from("ab")),
                Ok(Buffer::new()),
                Err(Error::new(ErrorKind::Unexpected, "body stream interrupted").set_temporary()),
                Ok(Buffer::from("cd")),
            ]),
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
