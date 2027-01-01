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

use std::fmt;
use std::io;
#[cfg(feature = "futures")]
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use super::buffer_sink::BufferSink;
use bytes::{Bytes, BytesMut};
#[cfg(feature = "futures")]
use futures_io::AsyncWrite;

use crate::raw::*;
use crate::*;

struct FlexBuf {
    buf: BytesMut,
    frozen: Option<Bytes>,
}

impl FlexBuf {
    const CAPACITY: usize = 256 * 1024;

    fn new() -> Self {
        Self {
            buf: BytesMut::with_capacity(Self::CAPACITY),
            frozen: None,
        }
    }

    fn put(&mut self, bytes: &[u8]) -> usize {
        if self.frozen.is_some() {
            return 0;
        }
        let n = (Self::CAPACITY - self.buf.len()).min(bytes.len());
        self.buf.extend_from_slice(&bytes[..n]);
        n
    }

    fn freeze(&mut self) -> Option<Bytes> {
        if !self.buf.is_empty() {
            self.frozen = Some(self.buf.split().freeze());
        }
        self.frozen.clone()
    }

    fn clear(&mut self) {
        self.frozen = None;
        self.buf.reserve(Self::CAPACITY);
    }
}

/// Adapts a [`Writer`] to [`AsyncWrite`].
///
/// The adapter copies input into a 256 KiB buffer. Writing beyond that buffer
/// or calling `flush()` can produce multiple chunks. Sending multiple chunks
/// to the service requires [`Capability::write_can_multi`]. Call `close()` to
/// send any remaining data and commit the write.
///
/// When this capability is false, pass the complete [`Buffer`] to
/// [`Operator::write`] or to a single [`Writer::write`] call on a default writer.
/// To use this adapter with a known payload size, set `chunk(size)` with
/// [`Operator::writer_with`] so the underlying writer buffers the full payload
/// in one chunk.
#[cfg_attr(not(feature = "futures"), doc(hidden))]
pub struct FuturesAsyncWriter {
    sink: BufferSink,
    buf: FlexBuf,
}

impl fmt::Debug for FuturesAsyncWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FuturesAsyncWriter").finish_non_exhaustive()
    }
}

impl FuturesAsyncWriter {
    /// NOTE: don't allow users to create directly.
    #[inline]
    pub(crate) fn new(w: WriteState) -> Self {
        FuturesAsyncWriter {
            sink: BufferSink::new(w),
            buf: FlexBuf::new(),
        }
    }

    /// Return whether the underlying sink has been closed.
    #[doc(hidden)]
    pub fn is_closed(&self) -> bool {
        self.sink.is_closed()
    }

    #[doc(hidden)]
    pub fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }

        if self.sink.is_closed() {
            return Poll::Ready(Err(format_std_io_error(Error::new(
                ErrorKind::Unexpected,
                "state invalid: sink has been closed",
            ))));
        }

        // Bytes accepted here would stay in `buf` while the sink finishes
        // closing, so they would never reach the service.
        if self.sink.is_closing() {
            return Poll::Ready(Err(format_std_io_error(Error::new(
                ErrorKind::Unexpected,
                "state invalid: sink is closing",
            ))));
        }

        loop {
            let n = self.buf.put(buf);
            if n > 0 {
                return Poll::Ready(Ok(n));
            }

            ready!(self.poll_send_buffer(cx))?;
        }
    }

    // Keep the frozen bytes until the sink accepts them, including across
    // pending writes and retryable failures.
    fn poll_send_buffer(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(bs) = self.buf.freeze() {
            ready!(self.sink.poll_flush(cx)).map_err(format_std_io_error)?;
            self.sink
                .start_send(Buffer::from(bs))
                .map_err(format_std_io_error)?;
            self.buf.clear();
        }
        Poll::Ready(Ok(()))
    }

    #[doc(hidden)]
    pub fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_send_buffer(cx))?;
        self.sink.poll_flush(cx).map_err(format_std_io_error)
    }

    #[doc(hidden)]
    pub fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_send_buffer(cx))?;
        self.sink.poll_close(cx).map_err(format_std_io_error)
    }
}

#[cfg(feature = "futures")]
impl AsyncWrite for FuturesAsyncWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_close(cx)
    }
}

#[cfg(all(test, feature = "futures"))]
mod tests {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::task::Context;
    use std::task::Poll;

    use futures::AsyncWriteExt;

    use super::*;
    use crate::raw::oio;

    struct RecordingWriter {
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
        fail_write: bool,
    }

    impl oio::Write for RecordingWriter {
        async fn write(&mut self, bs: Buffer) -> Result<()> {
            if self.fail_write {
                return Err(Error::new(ErrorKind::Unexpected, "injected write failure"));
            }

            self.writes.lock().unwrap().push(bs.to_vec());
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn new_async_writer(writer: RecordingWriter) -> FuturesAsyncWriter {
        let write_state = WriteState::new(Box::new(writer), None, false);
        FuturesAsyncWriter::new(write_state)
    }

    /// A writer whose `close` stays pending until the test releases the gate.
    struct GatedCloseWriter {
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
        close_started: Arc<AtomicBool>,
        close_gate: Arc<AtomicBool>,
    }

    impl oio::Write for GatedCloseWriter {
        async fn write(&mut self, bs: Buffer) -> Result<()> {
            self.writes.lock().unwrap().push(bs.to_vec());
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            self.close_started.store(true, Ordering::SeqCst);
            std::future::poll_fn(|_| {
                if self.close_gate.load(Ordering::SeqCst) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;

            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_flush_drives_underlying_write() {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let mut w = new_async_writer(RecordingWriter {
            writes: writes.clone(),
            fail_write: false,
        });

        w.write_all(b"hello").await.unwrap();
        assert!(
            writes.lock().unwrap().is_empty(),
            "write must remain buffered until flush"
        );

        w.flush().await.unwrap();
        assert_eq!(*writes.lock().unwrap(), vec![b"hello".to_vec()]);

        w.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_flush_surfaces_underlying_write_error() {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let mut w = new_async_writer(RecordingWriter {
            writes: writes.clone(),
            fail_write: true,
        });

        w.write_all(b"hello").await.unwrap();
        let err = w
            .flush()
            .await
            .expect_err("flush must surface write errors");
        assert!(err.to_string().contains("injected write failure"), "{err}");
    }

    #[tokio::test]
    async fn test_write_and_flush_after_close_return_error() {
        let op = Operator::via_iter(services::MEMORY_SCHEME, []).unwrap();
        let mut w = op
            .writer("test_write_and_flush_after_close_return_error")
            .await
            .unwrap()
            .into_futures_async_write();

        w.close().await.unwrap();

        let err = w
            .write_all(b"after close")
            .await
            .expect_err("write must fail");
        assert!(err.to_string().contains("sink has been closed"), "{err}");

        let err = w.flush().await.expect_err("flush must fail");
        assert!(err.to_string().contains("sink has been closed"), "{err}");
    }

    #[test]
    fn test_poll_write_rejected_while_closing() {
        let writes = Arc::new(Mutex::new(Vec::new()));
        let close_started = Arc::new(AtomicBool::new(false));
        let close_gate = Arc::new(AtomicBool::new(false));

        let write_state = WriteState::new(
            Box::new(GatedCloseWriter {
                writes: writes.clone(),
                close_started: close_started.clone(),
                close_gate: close_gate.clone(),
            }),
            None,
            false,
        );
        let mut w = FuturesAsyncWriter::new(write_state);

        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut w = Pin::new(&mut w);

        // The payload stays in the 256 KiB buffer until close flushes it.
        let written = match w.as_mut().poll_write(&mut cx, b"hello") {
            Poll::Ready(Ok(written)) => written,
            _ => panic!("poll_write must accept the payload"),
        };
        assert_eq!(written, 5);

        // Close sends the buffered payload and then parks in the closing state.
        assert!(w.as_mut().poll_close(&mut cx).is_pending());
        assert!(close_started.load(Ordering::SeqCst));

        let err = match w.as_mut().poll_write(&mut cx, b"late") {
            Poll::Ready(Err(err)) => err,
            _ => panic!("poll_write must fail while the sink is closing"),
        };
        assert!(err.to_string().contains("sink is closing"), "{err}");

        close_gate.store(true, Ordering::SeqCst);
        assert!(w.as_mut().poll_close(&mut cx).is_ready());

        assert_eq!(*writes.lock().unwrap(), vec![b"hello".to_vec()]);
    }

    #[tokio::test]
    async fn test_writer_debug_omits_path_and_payload() {
        let op = Operator::via_iter(services::MEMORY_SCHEME, []).unwrap();
        let path = "private/object";
        let writer = op.writer_with(path).chunk(8).await.unwrap();

        let output = format!("{writer:?}");
        assert!(output.starts_with("Writer {"), "{output}");
        assert!(output.contains("chunk: Some(8)"), "{output}");
        assert!(output.contains("append: false"), "{output}");
        assert!(!output.contains(path), "{output}");

        let payload = "private payload";
        let mut writer = writer.into_futures_async_write();
        writer.write_all(payload.as_bytes()).await.unwrap();
        let output = format!("{writer:?}");
        assert!(output.starts_with("FuturesAsyncWriter {"), "{output}");
        assert!(!output.contains(path), "{output}");
        assert!(!output.contains(payload), "{output}");
        writer.close().await.unwrap();
    }

    #[tokio::test]
    async fn test_empty_write() {
        let op = Operator::via_iter(services::MEMORY_SCHEME, []).unwrap();

        let mut w = op
            .writer("test_empty_write")
            .await
            .unwrap()
            .into_futures_async_write();

        assert_eq!(w.write(b"").await.unwrap(), 0);
        w.write_all(b"hello").await.unwrap();
        assert_eq!(w.write(b"").await.unwrap(), 0);
        w.close().await.unwrap();

        assert_eq!(
            op.read("test_empty_write").await.unwrap().to_vec(),
            b"hello"
        );
    }
}
