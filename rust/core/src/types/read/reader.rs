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
use std::mem;
use std::ops::Range;
use std::sync::Arc;

use bytes::Buf;
use bytes::BufMut;

use crate::raw::ConcurrentTasks;
use crate::raw::RpRead;
use crate::raw::oio;
use crate::raw::oio::Read as _;
use crate::types::BytesRange;
use crate::*;

/// Reader is designed to read data from given path in an asynchronous
/// manner.
///
/// # Usage
///
/// [`Reader`] provides multiple ways to read data from given reader.
///
/// `Reader` implements `Clone` so you can clone it and store in place where ever you want.
///
/// Chunked open-ended reads can plan from the metadata observed by an earlier
/// read. A nonempty plan can extend when a completed chunk reports a longer
/// object. A range starting at the planned end can return EOF without a request.
///
/// ## Direct
///
/// [`Reader`] provides public API including [`Reader::read`]. You can use those APIs directly without extra copy.
///
/// ```
/// use opendal_core::Operator;
/// use opendal_core::Result;
///
/// async fn test(op: Operator) -> Result<()> {
///     let r = op.reader("path/to/file").await?;
///     let bs = r.read(0..1024).await?;
///     Ok(())
/// }
/// ```
///
/// ## Read like `Stream` (requires `futures`)
///
/// ```
/// # #[cfg(feature = "futures")]
/// # mod example_with_futures {
/// use anyhow::Result;
/// use bytes::Bytes;
/// use opendal_core::Operator;
///
/// async fn test(op: Operator) -> Result<()> {
///     use futures::TryStreamExt;
///     let s = op
///         .reader("path/to/file")
///         .await?
///         .into_bytes_stream(1024..2048)
///         .await?;
///     let bs: Vec<Bytes> = s.try_collect().await?;
///     Ok(())
/// }
/// # }
/// ```
///
/// ## Read like `AsyncRead` and `AsyncBufRead` (requires `futures`)
///
/// ```
/// # #[cfg(feature = "futures")]
/// # mod example_with_futures {
/// use anyhow::Result;
/// use bytes::Bytes;
/// use futures::AsyncReadExt;
/// use opendal_core::Operator;
///
/// async fn test(op: Operator) -> Result<()> {
///     let mut r = op
///         .reader("path/to/file")
///         .await?
///         .into_futures_async_read(1024..2048)
///         .await?;
///     let mut bs = vec![];
///     let n = r.read_to_end(&mut bs).await?;
///     Ok(())
/// }
/// # }
/// ```
#[derive(Clone)]
pub struct Reader {
    ctx: Arc<ReadContext>,
}

// Reopen through BufferStream so replays use the source's chunk plan and
// update the metadata shared with the caller's reader.
struct WriteSource(Arc<ReadContext>);

impl oio::Read for WriteSource {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.0.check_range(range)
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let stream = BufferStream::create(self.0.clone(), range, None).await?;
        Ok((
            RpRead::default(),
            Box::new(SourceStream(std::sync::Mutex::new(stream))),
        ))
    }

    #[cfg(target_arch = "wasm32")]
    async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "streaming writes require a native target",
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let (rp, mut stream) = self.open(range).await?;
        Ok((rp, stream.read_all_dyn().await?))
    }
}

// BufferStream can hold Send-only futures. Exclusive access avoids locking.
#[cfg(not(target_arch = "wasm32"))]
struct SourceStream(std::sync::Mutex<BufferStream>);

#[cfg(not(target_arch = "wasm32"))]
impl oio::ReadStream for SourceStream {
    async fn read(&mut self) -> Result<Buffer> {
        Ok(self.0.get_mut().unwrap().next().await?.unwrap_or_default())
    }
}

/// [`Reader::fetch_with`] returns this future.
///
/// Use its methods to configure multi-range fetch options before awaiting it.
pub struct FutureFetch<F: Future<Output = Result<Vec<Buffer>>>> {
    reader: Reader,
    ranges: Vec<Range<u64>>,
    options: options::FetchOptions,
    f: fn(Reader, Vec<Range<u64>>, options::FetchOptions) -> F,
}

impl<F: Future<Output = Result<Vec<Buffer>>>> FutureFetch<F> {
    /// Merge ranges separated by at most this many bytes before chunking.
    ///
    /// See [`options::FetchOptions::gap`] for full semantics.
    pub fn gap(mut self, gap_size: usize) -> Self {
        self.options.gap = gap_size;
        self
    }
}

impl<F: Future<Output = Result<Vec<Buffer>>>> IntoFuture for FutureFetch<F> {
    type Output = Result<Vec<Buffer>>;
    type IntoFuture = F;

    fn into_future(self) -> Self::IntoFuture {
        let Self {
            reader,
            ranges,
            options,
            f,
        } = self;
        (f)(reader, ranges, options)
    }
}

struct FetchReadInput {
    ctx: Arc<ReadContext>,
    range_idx: usize,
    range: BytesRange,
}

struct FetchReadOutput {
    range_idx: usize,
    offset: u64,
    size: u64,
    rp: RpRead,
    buffer: Buffer,
}

impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let options = self.ctx.options();
        f.debug_struct("Reader")
            .field("chunk", &options.chunk())
            .field("concurrent", &options.concurrent())
            .finish_non_exhaustive()
    }
}

impl Reader {
    /// Create a new reader.
    ///
    /// Create will use internal information to decide the most suitable
    /// implementation for users.
    ///
    /// We don't want to expose those details to users so keep this function
    /// in crate only.
    pub(crate) fn new(ctx: ReadContext) -> Self {
        Reader { ctx: Arc::new(ctx) }
    }

    pub(crate) fn into_write_source(self) -> Arc<dyn oio::ReadDyn> {
        Arc::new(WriteSource(self.ctx))
    }

    /// Get complete object metadata observed by this reader.
    ///
    /// This method doesn't perform I/O. It returns `None` if no read has
    /// observed complete object metadata yet, or if the underlying service
    /// doesn't return metadata while opening read operations.
    pub fn metadata(&self) -> Option<&Metadata> {
        self.ctx.metadata()
    }

    /// Read give range from reader into [`Buffer`].
    ///
    /// This operation is zero-copy, which means it keeps the [`bytes::Bytes`] returned by underlying
    /// storage services without any extra copy or intensive memory allocations.
    pub async fn read(&self, range: impl Into<BytesRange>) -> Result<Buffer> {
        self.read_with_limit(range.into(), None).await
    }

    pub(crate) async fn read_with_limit(
        &self,
        range: BytesRange,
        limit: Option<u64>,
    ) -> Result<Buffer> {
        let mut stream = BufferStream::create(self.ctx.clone(), range, limit).await?;
        let mut bufs = Vec::new();
        while let Some(buf) = stream.next().await? {
            bufs.push(buf);
        }
        match bufs.len() {
            0 => Ok(Buffer::new()),
            1 => Ok(bufs.pop().expect("len checked")),
            _ => Ok(bufs.into_iter().flatten().collect()),
        }
    }

    /// Read all data from reader into given [`BufMut`].
    ///
    /// This operation will copy and write bytes into given [`BufMut`]. Allocation happens while
    /// [`BufMut`] doesn't have enough space.
    pub async fn read_into(
        &self,
        buf: &mut impl BufMut,
        range: impl Into<BytesRange>,
    ) -> Result<usize> {
        let mut stream = self.clone().into_stream(range).await?;

        let mut read = 0;
        loop {
            let Some(bs) = stream.next().await? else {
                return Ok(read);
            };
            read += bs.len();
            buf.put(bs);
        }
    }

    /// Fetch ranges with a 1 MiB merge gap and return buffers in input order.
    ///
    /// See [`Reader::fetch_options`] for range handling and errors.
    pub async fn fetch(&self, ranges: Vec<Range<u64>>) -> Result<Vec<Buffer>> {
        self.fetch_options(ranges, options::FetchOptions::default())
            .await
    }

    /// Fetch ranges with per-call options. The builder owns a clone of the reader.
    ///
    /// Defaults and errors match [`Reader::fetch`].
    ///
    /// ```
    /// # use opendal_core::*;
    /// # async fn example(reader: Reader) -> Result<()> {
    /// let buffers = reader.fetch_with(vec![0..4, 16..20]).gap(0).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn fetch_with(
        &self,
        ranges: Vec<Range<u64>>,
    ) -> FutureFetch<impl Future<Output = Result<Vec<Buffer>>> + use<>> {
        FutureFetch {
            reader: self.clone(),
            ranges,
            options: options::FetchOptions::default(),
            f: |reader, ranges, options| async move { reader.fetch_options(ranges, options).await },
        }
    }

    /// Fetch ranges with an explicit [`options::FetchOptions::gap`] for this call.
    ///
    /// Returns one buffer per input range in the original order, including
    /// duplicates. Empty and reversed ranges yield empty buffers. The reader
    /// slices merged buffers without copying, so results can share storage.
    /// It splits merged ranges by `chunk` and schedules reads using the reader's
    /// `concurrent` and `prefetch` settings.
    ///
    /// Propagates storage errors, including [`ErrorKind::RangeNotSatisfied`],
    /// and returns [`ErrorKind::Unexpected`] if a read returns too few bytes.
    pub async fn fetch_options(
        &self,
        ranges: Vec<Range<u64>>,
        options: options::FetchOptions,
    ) -> Result<Vec<Buffer>> {
        if ranges.is_empty() {
            return Ok(vec![]);
        }

        let mut bufs = vec![Buffer::new(); ranges.len()];
        let mut indexed_ranges = ranges
            .into_iter()
            .enumerate()
            .filter(|(_, range)| range.start < range.end)
            .collect::<Vec<_>>();
        if indexed_ranges.is_empty() {
            return Ok(bufs);
        }

        // Sort once by start offset so merging avoids an extra allocation/sort
        // and slicing can advance monotonically through each merged buffer.
        indexed_ranges.sort_unstable_by_key(|(_, range)| range.start);

        let merged_ranges =
            Self::merge_sorted_ranges(indexed_ranges.iter().map(|(_, range)| range), options.gap);
        let merged_bufs = self.fetch_merged_ranges(&merged_ranges).await?;

        let mut merged_iter = merged_ranges.into_iter().zip(merged_bufs);
        let (mut cur_range, mut cur_buf) = merged_iter
            .next()
            .expect("non-empty ranges must produce at least one merged range");
        let mut cursor_pos = cur_range.start;

        for (i, &(output_idx, ref range)) in indexed_ranges.iter().enumerate() {
            while range.start >= cur_range.end {
                (cur_range, cur_buf) = merged_iter
                    .next()
                    .expect("merged ranges must cover every input range");
                cursor_pos = cur_range.start;
            }

            let advance = (range.start - cursor_pos) as usize;
            if advance > 0 {
                cur_buf.advance(advance);
                cursor_pos = range.start;
            }

            let len = (range.end - range.start) as usize;
            let is_last_in_span = indexed_ranges
                .get(i + 1)
                .is_none_or(|(_, next)| next.start >= cur_range.end);
            bufs[output_idx] = if is_last_in_span {
                cur_buf.truncate(len);
                mem::take(&mut cur_buf)
            } else {
                let mut slice = cur_buf.clone();
                slice.truncate(len);
                slice
            };
        }

        Ok(bufs)
    }

    async fn fetch_merged_ranges(&self, ranges: &[Range<u64>]) -> Result<Vec<Buffer>> {
        let inputs = self.plan_fetch_reads(ranges);
        let mut parts = (0..ranges.len())
            .map(|_| Vec::new())
            .collect::<Vec<Vec<(u64, Buffer)>>>();
        let mut tasks = ConcurrentTasks::new(
            self.ctx.context().executor().clone(),
            self.ctx.options().concurrent(),
            self.ctx.options().prefetch(),
            |input: FetchReadInput| {
                Box::pin(async move {
                    let ctx = input.ctx.clone();
                    let range = input.range;
                    let range_idx = input.range_idx;

                    let offset = range.offset();
                    let size = range
                        .size()
                        .expect("fetch planner must only create bounded ranges");
                    let result = match ctx.reader().read(range).await {
                        Ok((rp, buffer)) => Ok(FetchReadOutput {
                            range_idx,
                            offset,
                            size,
                            rp,
                            buffer,
                        }),
                        Err(err) => Err(err),
                    };

                    (input, result)
                })
            },
        );

        for input in inputs {
            tasks.execute(input).await?;
            while tasks.has_result() {
                let output = tasks
                    .next()
                    .await
                    .transpose()?
                    .expect("task result must exist");
                self.push_fetch_output(&mut parts, output)?;
            }
        }

        while let Some(output) = tasks.next().await.transpose()? {
            self.push_fetch_output(&mut parts, output)?;
        }

        Ok(parts
            .into_iter()
            .map(|mut v| match v.len() {
                0 => Buffer::new(),
                1 => v.pop().expect("len checked").1,
                _ => {
                    v.sort_unstable_by_key(|(offset, _)| *offset);
                    v.into_iter().flat_map(|(_, buffer)| buffer).collect()
                }
            })
            .collect())
    }

    fn plan_fetch_reads(&self, ranges: &[Range<u64>]) -> Vec<FetchReadInput> {
        let chunk = self.ctx.options().chunk().map(|v| v as u64);
        let mut inputs = Vec::with_capacity(ranges.len());

        for (range_idx, range) in ranges.iter().enumerate() {
            let mut offset = range.start;
            while offset < range.end {
                let remaining = range.end - offset;
                let size = chunk.map_or(remaining, |v| remaining.min(v));
                inputs.push(FetchReadInput {
                    ctx: self.ctx.clone(),
                    range_idx,
                    range: BytesRange::new(offset, Some(size)),
                });
                offset += size;
            }
        }

        inputs
    }

    fn push_fetch_output(
        &self,
        parts: &mut [Vec<(u64, Buffer)>],
        output: FetchReadOutput,
    ) -> Result<()> {
        if output.buffer.len() as u64 != output.size {
            return Err(
                Error::new(ErrorKind::Unexpected, "reader got unexpected data size")
                    .with_context("expect", output.size)
                    .with_context("actual", output.buffer.len() as u64),
            );
        }

        self.ctx.observe_read_response(output.rp);
        parts[output.range_idx].push((output.offset, output.buffer));
        Ok(())
    }

    /// Merge ranges already sorted by `start` into a list of non-overlapping ranges.
    fn merge_sorted_ranges<'a>(
        ranges: impl IntoIterator<Item = &'a Range<u64>>,
        gap: usize,
    ) -> Vec<Range<u64>> {
        let gap = gap as u64;
        let mut iter = ranges.into_iter();
        let Some(first) = iter.next() else {
            return Vec::new();
        };

        let mut merged = Vec::new();
        let mut cur = first.clone();

        for range in iter {
            if range.start <= cur.end.saturating_add(gap) {
                // There is an overlap or the gap is small enough to merge
                cur.end = cur.end.max(range.end);
            } else {
                // No overlap and the gap is too large, push the current range to the list and start a new one
                merged.push(cur);
                cur = range.clone();
            }
        }

        // Push the last range
        merged.push(cur);

        merged
    }

    /// Create a buffer stream to read specific range from given reader.
    ///
    /// # Notes
    ///
    /// BufferStream is a zero-cost abstraction. It doesn't involve extra copy of data.
    /// It will return underlying [`Buffer`] directly.
    ///
    /// The [`Buffer`] this stream yields can be seen as an iterator of
    /// [`bytes::Bytes`].
    ///
    /// # Inputs
    ///
    /// - `range`: The range of data to read. range like `..` it will read all data from reader.
    ///
    /// # Examples
    ///
    /// ## Basic Usage
    ///
    /// ```
    /// use std::io;
    ///
    /// use bytes::Bytes;
    /// use opendal_core::Buffer;
    /// use opendal_core::Operator;
    /// use opendal_core::Result;
    ///
    /// async fn test(op: Operator) -> io::Result<()> {
    ///     let mut s = op
    ///         .reader("hello.txt")
    ///         .await?
    ///         .into_stream(1024..2048)
    ///         .await?;
    ///
    ///     let mut bs = Vec::new();
    ///     while let Some(buf) = s.next().await? {
    ///         bs.push(buf);
    ///     }
    ///     // We can use those buffer as bytes if we want.
    ///     let bytes_vec: Vec<Bytes> = bs.clone().into_iter().flatten().collect();
    ///     // Or we can merge them into a single [`Buffer`] and later use it as [`bytes::Buf`].
    ///     let new_buffer: Buffer = bs.into_iter().flatten().collect::<Buffer>();
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ## Concurrent Read
    ///
    /// The following example reads data in 256B chunks with 8 concurrent.
    ///
    /// ```
    /// use std::io;
    ///
    /// use bytes::Bytes;
    /// use opendal_core::Buffer;
    /// use opendal_core::Operator;
    /// use opendal_core::Result;
    ///
    /// async fn test(op: Operator) -> io::Result<()> {
    ///     let mut s = op
    ///         .reader_with("hello.txt")
    ///         .concurrent(8)
    ///         .chunk(256)
    ///         .await?
    ///         .into_stream(1024..2048)
    ///         .await?;
    ///
    ///     // Every buffer except the last one in the stream will be 256B.
    ///     let mut bs = Vec::new();
    ///     while let Some(buf) = s.next().await? {
    ///         bs.push(buf);
    ///     }
    ///     // We can use those buffer as bytes if we want.
    ///     let bytes_vec: Vec<Bytes> = bs.clone().into_iter().flatten().collect();
    ///     // Or we can merge them into a single [`Buffer`] and later use it as [`bytes::Buf`].
    ///     let new_buffer: Buffer = bs.into_iter().flatten().collect::<Buffer>();
    ///
    ///     Ok(())
    /// }
    /// ```
    pub async fn into_stream(self, range: impl Into<BytesRange>) -> Result<BufferStream> {
        self.into_stream_with_limit(range, None).await
    }

    /// Convert reader into a [`BufferStream`] that returns at most `limit`
    /// bytes from the start of `range` and accepts EOF after a valid starting
    /// byte.
    pub(crate) async fn into_stream_with_limit(
        self,
        range: impl Into<BytesRange>,
        limit: Option<u64>,
    ) -> Result<BufferStream> {
        BufferStream::create(self.ctx, range, limit).await
    }

    #[doc(hidden)]
    pub async fn into_buffered_reader(
        self,
        range: impl Into<BytesRange>,
    ) -> Result<FuturesAsyncReader> {
        FuturesAsyncReader::new(self.ctx, range).await
    }

    /// Convert reader into [`FuturesAsyncReader`] which implements [`futures_io::AsyncRead`],
    /// [`futures_io::AsyncSeek`] and [`futures_io::AsyncBufRead`].
    ///
    /// Unbounded ranges resolve the object length only for operations that require it, such as
    /// seeking relative to the end. Seeking from the start or current position can move beyond
    /// the end without resolving the length, and subsequent reads return EOF. Explicit bounded
    /// ranges continue to reject seeks beyond their logical end.
    ///
    /// When a native suffix read has no complete object length, this adapter
    /// streams the suffix directly. A seek that needs the suffix length can
    /// drain the response to determine it. If that seek fails or is cancelled,
    /// the next read can reopen the suffix and resume at the same logical position.
    ///
    /// # Notes
    ///
    /// FuturesAsyncReader is not a zero-cost abstraction. The underlying reader
    /// returns an owned [`Buffer`], which involves an extra copy operation.
    ///
    /// # Inputs
    ///
    /// - `range`: The range of data to read. range like `..` it will read all data from reader.
    ///
    /// # Examples
    ///
    /// ## Basic Usage
    ///
    /// ```
    /// use std::io;
    ///
    /// use futures::io::AsyncReadExt;
    /// use opendal_core::Operator;
    /// use opendal_core::Result;
    ///
    /// async fn test(op: Operator) -> io::Result<()> {
    ///     let mut r = op
    ///         .reader("hello.txt")
    ///         .await?
    ///         .into_futures_async_read(1024..2048)
    ///         .await?;
    ///     let mut bs = Vec::new();
    ///     r.read_to_end(&mut bs).await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ## Concurrent Read
    ///
    /// The following example reads data in 256B chunks with 8 concurrent.
    ///
    /// ```
    /// use std::io;
    ///
    /// use futures::io::AsyncReadExt;
    /// use opendal_core::Operator;
    /// use opendal_core::Result;
    ///
    /// async fn test(op: Operator) -> io::Result<()> {
    ///     let mut r = op
    ///         .reader_with("hello.txt")
    ///         .concurrent(8)
    ///         .chunk(256)
    ///         .await?
    ///         .into_futures_async_read(1024..2048)
    ///         .await?;
    ///     let mut bs = Vec::new();
    ///     r.read_to_end(&mut bs).await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    #[inline]
    #[cfg(feature = "futures")]
    pub async fn into_futures_async_read(
        self,
        range: impl Into<BytesRange>,
    ) -> Result<FuturesAsyncReader> {
        FuturesAsyncReader::new(self.ctx, range).await
    }

    /// Convert reader into [`FuturesBytesStream`] which implements [`futures_core::Stream`].
    ///
    /// # Inputs
    ///
    /// - `range`: The range of data to read. range like `..` it will read all data from reader.
    ///
    /// # Examples
    ///
    /// ## Basic Usage
    ///
    /// ```
    /// use std::io;
    ///
    /// use bytes::Bytes;
    /// use opendal_core::Operator;
    /// use opendal_core::Result;
    ///
    /// async fn test(op: Operator) -> io::Result<()> {
    ///     use futures::TryStreamExt;
    ///     let s = op
    ///         .reader("hello.txt")
    ///         .await?
    ///         .into_bytes_stream(1024..2048)
    ///         .await?;
    ///     let bs: Vec<Bytes> = s.try_collect().await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    ///
    /// ## Concurrent Read
    ///
    /// The following example reads data in 256B chunks with 8 concurrent.
    ///
    /// ```
    /// use std::io;
    ///
    /// use bytes::Bytes;
    /// use opendal_core::Operator;
    /// use opendal_core::Result;
    ///
    /// async fn test(op: Operator) -> io::Result<()> {
    ///     use futures::TryStreamExt;
    ///     let s = op
    ///         .reader_with("hello.txt")
    ///         .concurrent(8)
    ///         .chunk(256)
    ///         .await?
    ///         .into_bytes_stream(1024..2048)
    ///         .await?;
    ///     let bs: Vec<Bytes> = s.try_collect().await?;
    ///
    ///     Ok(())
    /// }
    /// ```
    #[inline]
    #[cfg(feature = "futures")]
    pub async fn into_bytes_stream(
        self,
        range: impl Into<BytesRange>,
    ) -> Result<FuturesBytesStream> {
        FuturesBytesStream::new(self.ctx, range).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    use bytes::Bytes;
    use rand::{Rng, RngExt};

    use super::*;
    use crate::Operator;
    use crate::raw::*;
    use crate::services;
    use crate::*;

    struct MockRangeReader {
        content: Bytes,
        ranges: Arc<Mutex<Vec<BytesRange>>>,
    }

    impl MockRangeReader {
        fn new(content: Bytes, ranges: Arc<Mutex<Vec<BytesRange>>>) -> Self {
            Self { content, ranges }
        }
    }

    impl oio::Read for MockRangeReader {
        async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            Err(Error::new(ErrorKind::Unsupported, "open is not supported"))
        }

        async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
            let size = range
                .size()
                .ok_or_else(|| Error::new(ErrorKind::Unexpected, "range must be bounded"))?;
            if size == 0 {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "zero-size raw read must not be called",
                ));
            }

            self.ranges.lock().unwrap().push(range);

            let start = range.offset() as usize;
            let end = start + size as usize;
            if range.offset() == 0 && range.size() == Some(4) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if end > self.content.len() {
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range exceeds content length",
                ));
            }

            Ok((
                RpRead::new({
                    let metadata = MetadataBuilder::file(self.content.len() as u64);
                    metadata.build()
                }),
                Buffer::from(self.content.slice(start..end)),
            ))
        }
    }

    fn new_mock_reader(
        content: Bytes,
        options: crate::raw::OpReader,
        ranges: Arc<Mutex<Vec<BytesRange>>>,
    ) -> Reader {
        let op = Operator::new(services::Memory::default()).unwrap();
        Reader::new(ReadContext::new(
            op.context().with_executor(crate::test_executor()),
            op.service().clone(),
            "test_file".to_string(),
            OpRead::new(),
            options,
            Box::new(MockRangeReader::new(content, ranges)),
        ))
    }

    #[tokio::test]
    async fn test_reader_with_prefetch() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use std::task::{Context, Waker};

        struct EagerExecutor(Arc<AtomicUsize>);

        impl Execute for EagerExecutor {
            fn execute(&self, mut future: BoxedStaticFuture<()>) {
                assert!(
                    future
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_ready()
                );
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let op = Operator::new(services::Memory::default())?;
        op.write("file", "0123456789").await?;

        for (prefetch, expected_reads) in [(0, 2), (1, 3)] {
            let completed = Arc::new(AtomicUsize::new(0));
            let executor = Executor::with(EagerExecutor(completed.clone()));
            let op = op
                .clone()
                .with_context(op.context().with_executor(executor));
            let reader = op
                .reader_with("file")
                .chunk(1)
                .concurrent(2)
                .prefetch(prefetch)
                .await?;
            let mut stream = reader.into_stream(0..10).await?;

            assert_eq!(stream.next().await?.unwrap().to_bytes(), "0");
            assert_eq!(completed.load(Ordering::Relaxed), expected_reads);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_metadata_after_read() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        op.write("test", Buffer::from("HelloWorld")).await?;

        let reader = op.reader("test").await?;
        assert_eq!(reader.metadata(), None);

        let buf = reader.read(4..8).await?;
        assert_eq!(&buf.to_vec(), b"oWor");

        let meta = reader.metadata().expect("metadata must be observed");
        assert_eq!(meta.content_length(), 10);

        Ok(())
    }

    #[tokio::test]
    async fn test_stream_metadata_updates_reader_metadata() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        op.write("test", Buffer::from("HelloWorld")).await?;

        let reader = op.reader("test").await?;
        let mut stream = reader.clone().into_stream(4..8).await?;

        let stream_meta = stream.metadata().await?;
        assert_eq!(stream_meta.content_length(), 10);

        let mut bufs = Vec::new();
        while let Some(buf) = stream.next().await? {
            bufs.push(buf);
        }
        let buf: Buffer = bufs.into_iter().flatten().collect();
        assert_eq!(&buf.to_vec(), b"oWor");

        let reader_meta = reader.metadata().expect("reader metadata must be observed");
        assert_eq!(reader_meta.content_length(), 10);

        Ok(())
    }

    #[tokio::test]
    async fn test_chunked_stream_metadata_updates_reader_metadata() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        op.write("test", Buffer::from("HelloWorld")).await?;

        let reader = op.reader_with("test").chunk(2).await?;
        let mut stream = reader.clone().into_stream(4..8).await?;

        let stream_meta = stream.metadata().await?;
        assert_eq!(stream_meta.content_length(), 10);

        let mut bufs = Vec::new();
        while let Some(buf) = stream.next().await? {
            bufs.push(buf);
        }
        let buf: Buffer = bufs.into_iter().flatten().collect();
        assert_eq!(&buf.to_vec(), b"oWor");

        let reader_meta = reader.metadata().expect("reader metadata must be observed");
        assert_eq!(reader_meta.content_length(), 10);

        Ok(())
    }

    fn gen_random_bytes() -> Vec<u8> {
        let mut rng = rand::rng();
        // Generate size between 1B..16MB.
        let size = rng.random_range(1..16 * 1024 * 1024);
        let mut content = vec![0; size];
        rng.fill_bytes(&mut content);
        content
    }

    fn gen_fixed_bytes(size: usize) -> Vec<u8> {
        let mut rng = rand::rng();
        let mut content = vec![0; size];
        rng.fill_bytes(&mut content);
        content
    }

    #[tokio::test]
    async fn test_reader_read() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let path = "test_file";

        let content = gen_random_bytes();
        op.write(path, content.clone())
            .await
            .expect("write must succeed");

        let reader = op.reader(path).await.unwrap();
        let buf = reader.read(..).await.expect("read to end must succeed");

        assert_eq!(buf.to_bytes(), content);
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_with_chunk() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let path = "test_file";

        let content = gen_random_bytes();
        op.write(path, content.clone())
            .await
            .expect("write must succeed");

        let reader = op.reader_with(path).chunk(16).await.unwrap();
        let buf = reader.read(..).await.expect("read to end must succeed");

        assert_eq!(buf.to_bytes(), content);
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_with_chunk_zero() -> Result<()> {
        let op = Operator::new(services::Memory::default()).unwrap();
        let path = "test_file";

        let content = gen_fixed_bytes(1024);
        op.write(path, content.clone())
            .await
            .expect("write must succeed");

        let reader = op.reader_with(path).chunk(0).await.unwrap();
        assert_eq!(reader.ctx.options().chunk(), None);
        let buf = reader.read(..).await.expect("read to end must succeed");

        assert_eq!(buf.to_bytes(), content);
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_with_concurrent() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let ctx = op.context().with_executor(crate::test_executor());
        let op = op.with_context(ctx);
        let path = "test_file";

        let content = gen_random_bytes();
        op.write(path, content.clone())
            .await
            .expect("write must succeed");

        let reader = op
            .reader_with(path)
            .chunk(128)
            .concurrent(16)
            .await
            .unwrap();
        let buf = reader.read(..).await.expect("read to end must succeed");

        assert_eq!(buf.to_bytes(), content);
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_suffix() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let path = "test_file";
        let content = Bytes::from_static(b"HelloWorld");
        op.write(path, Buffer::from(content.clone())).await?;

        let reader = op.reader(path).await?;
        let buf = reader.read(BytesRange::suffix(4)).await?;

        assert_eq!(buf.to_bytes(), b"orld".as_slice());
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_suffix_after_overwrite() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let path = "test_file";

        for (original, replacement, expected_suffix) in
            [("ab", "abcdef", "cdef"), ("abcdef", "ab", "ab")]
        {
            op.write(path, original).await?;
            let reader = op.reader(path).await?;
            assert_eq!(reader.read(..).await?.to_bytes(), original);
            let first_metadata = reader
                .metadata()
                .expect("first read must observe metadata")
                .clone();

            op.write(path, replacement).await?;
            let suffix = reader.read(BytesRange::suffix(4)).await?;

            assert_eq!(suffix.to_bytes(), expected_suffix);
            assert_eq!(reader.metadata(), Some(&first_metadata));
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_suffix_larger_than_content() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let path = "test_file";
        let content = Bytes::from_static(b"HelloWorld");
        op.write(path, Buffer::from(content.clone())).await?;

        let reader = op.reader(path).await?;
        let buf = reader.read(BytesRange::suffix(20)).await?;

        assert_eq!(buf.to_bytes(), content);
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_suffix_zero() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let path = "test_file";
        op.write(path, Buffer::from("HelloWorld")).await?;

        let reader = op.reader(path).await?;
        let buf = reader.read(BytesRange::suffix(0)).await?;

        assert!(buf.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_suffix_empty_content() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let path = "test_file";
        op.write(path, Buffer::new()).await?;

        let reader = op.reader(path).await?;
        let buf = reader.read(BytesRange::suffix(4)).await?;

        assert!(buf.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_suffix_with_chunk_and_concurrent() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let ctx = op.context().with_executor(crate::test_executor());
        let op = op.with_context(ctx);
        let path = "test_file";
        op.write(path, Buffer::from("HelloWorld")).await?;

        let reader = op.reader_with(path).chunk(2).concurrent(2).await.unwrap();
        let buf = reader.read(BytesRange::suffix(5)).await?;

        assert_eq!(buf.to_bytes(), b"World".as_slice());
        Ok(())
    }

    #[cfg(feature = "futures")]
    #[tokio::test]
    async fn test_reader_into_futures_async_read_suffix() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let path = "test_file";
        op.write(path, Buffer::from("HelloWorld")).await?;

        let mut reader = op
            .reader(path)
            .await?
            .into_futures_async_read(BytesRange::suffix(5))
            .await?;
        let mut buf = Vec::new();
        futures::AsyncReadExt::read_to_end(&mut reader, &mut buf)
            .await
            .unwrap();

        assert_eq!(buf, b"World".as_slice());
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_read_into() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let path = "test_file";

        let content = gen_random_bytes();
        op.write(path, content.clone())
            .await
            .expect("write must succeed");

        let reader = op.reader(path).await.unwrap();
        let mut buf = Vec::new();
        reader
            .read_into(&mut buf, ..)
            .await
            .expect("read to end must succeed");

        assert_eq!(buf, content);
        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_gap_per_call() -> Result<()> {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let reader = new_mock_reader(Bytes::from_static(&[0; 60]), OpReader::new(), calls.clone());
        let ranges = vec![0..10, 10..20, 21..30, 40..50, 40..60, 45..59];
        let take_calls = || mem::take(&mut *calls.lock().unwrap());
        let separated = [
            BytesRange::from(0..20),
            BytesRange::from(21..30),
            BytesRange::from(40..60),
        ];
        reader.fetch_with(ranges.clone()).gap(0).await?;
        assert_eq!(take_calls(), separated);
        reader.fetch_with(ranges.clone()).gap(1).await?;
        assert_eq!(
            take_calls(),
            [BytesRange::from(0..30), BytesRange::from(40..60)]
        );
        reader
            .fetch_options(ranges.clone(), options::FetchOptions { gap: 0 })
            .await?;
        assert_eq!(take_calls(), separated);
        reader.fetch_with(ranges).gap(usize::MAX).await?;
        assert_eq!(take_calls(), [BytesRange::from(0..60)]);

        let end = u64::MAX;
        let merged = Reader::merge_sorted_ranges(&[end - 5..end - 3, end - 1..end], 4);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0], end - 5..end);
        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_default_gap() -> Result<()> {
        const MIB: u64 = 1024 * 1024;
        assert_eq!(options::FetchOptions::default().gap, MIB as usize);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let reader = new_mock_reader(
            Bytes::from(vec![0; (2 * MIB + 4) as usize]),
            OpReader::new(),
            calls.clone(),
        );
        let ranges = vec![0..1, MIB + 1..MIB + 2, 2 * MIB + 3..2 * MIB + 4];
        let expected = [
            BytesRange::from(0..MIB + 2),
            BytesRange::from(2 * MIB + 3..2 * MIB + 4),
        ];
        reader.fetch(ranges.clone()).await?;
        assert_eq!(mem::take(&mut *calls.lock().unwrap()), expected);
        let fetch = reader.fetch_with(ranges);
        drop(reader);
        #[cfg(not(target_arch = "wasm32"))]
        fn assert_send_static<T: Send + 'static>(_: &T) {}
        #[cfg(not(target_arch = "wasm32"))]
        assert_send_static(&fetch);
        let future = fetch.into_future();
        #[cfg(not(target_arch = "wasm32"))]
        assert_send_static(&future);
        future.await?;
        assert_eq!(*calls.lock().unwrap(), expected);
        Ok(())
    }

    #[tokio::test]
    async fn test_fetch() -> Result<()> {
        let op = Operator::new(services::Memory::default()).unwrap();
        let path = "test_file";

        let content = gen_fixed_bytes(1024);
        op.write(path, content.clone())
            .await
            .expect("write must succeed");

        let reader = op.reader(path).await.unwrap();

        let ranges = vec![
            0..10,
            40..50,
            45..59,
            10..20,
            21..30,
            40..50,
            40..60,
            45..59,
        ];
        let merged = reader
            .fetch_with(ranges.clone())
            .gap(1)
            .await
            .expect("fetch must succeed");

        for (i, range) in ranges.iter().enumerate() {
            assert_eq!(
                merged[i].to_bytes(),
                content[range.start as usize..range.end as usize]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_with_chunk_zero() -> Result<()> {
        let op = Operator::new(services::Memory::default()).unwrap();
        let path = "test_file";

        let content = gen_fixed_bytes(1024);
        op.write(path, content.clone())
            .await
            .expect("write must succeed");

        let reader = op.reader_with(path).chunk(0).await.unwrap();
        assert_eq!(reader.ctx.options().chunk(), None);
        let bufs = reader
            .fetch(vec![0..100, 200..300])
            .await
            .expect("fetch must succeed");

        assert_eq!(bufs[0].to_bytes(), content[0..100]);
        assert_eq!(bufs[1].to_bytes(), content[200..300]);
        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_empty_ranges() -> Result<()> {
        let op = Operator::new(services::Memory::default()).unwrap();
        let path = "test_file";

        let content = gen_fixed_bytes(1024);
        op.write(path, content.clone())
            .await
            .expect("write must succeed");

        let reader = op.reader(path).await.unwrap();
        let result = reader
            .fetch(vec![])
            .await
            .expect("fetch with empty ranges must not panic");
        assert!(result.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_skips_zero_length_ranges() -> Result<()> {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let reader = new_mock_reader(
            Bytes::from_static(b"abcdef"),
            OpReader::new(),
            calls.clone(),
        );

        let bufs = reader
            .fetch(vec![0..0, 1..3, 5..5, Range { start: 5, end: 2 }])
            .await?;

        assert!(bufs[0].is_empty());
        assert_eq!(bufs[1].to_bytes(), b"bc".as_slice());
        assert!(bufs[2].is_empty());
        assert!(bufs[3].is_empty());
        assert_eq!(*calls.lock().unwrap(), vec![BytesRange::new(1, Some(2))]);

        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_plans_merged_ranges_with_chunk() -> Result<()> {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let reader = new_mock_reader(
            Bytes::from_static(b"abcdef"),
            OpReader::new()
                .with_chunk(4)
                .with_concurrent(2)
                .with_prefetch(1),
            calls.clone(),
        );

        let bufs = reader.fetch_with(vec![0..2, 3..6]).gap(1).await?;

        assert_eq!(bufs[0].to_bytes(), b"ab".as_slice());
        assert_eq!(bufs[1].to_bytes(), b"def".as_slice());

        let mut calls = calls.lock().unwrap().clone();
        calls.sort_by_key(|range| range.offset());
        assert_eq!(
            calls,
            vec![BytesRange::new(0, Some(4)), BytesRange::new(4, Some(2))]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_fetch_unsorted_overlapping_duplicates_empty_and_multi_span() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        let path = "non_contig_file";

        // Build a NonContiguous multi-part buffer with varied part lengths.
        let parts: Vec<Bytes> = (0u8..32)
            .map(|i| Bytes::from(vec![i; 7 + (i as usize % 5)]))
            .collect();
        let expected: Vec<u8> = parts.iter().flat_map(|b| b.iter().copied()).collect();
        op.write(path, Buffer::from(parts)).await?;

        let reader = op.reader(path).await?;
        let ranges = vec![
            180..210, // span 3 (out of order)
            5..5,     // empty range
            10..40,   // span 1
            20..30,   // nested inside 10..40
            10..40,   // exact duplicate
            10..25,   // same start, shorter end
            90..120,  // span 2
            100..135, // overlapping in span 2
            0..0,     // empty range at start
            15..50,   // overlapping in span 1
            180..195, // same start in span 3
            212..220, // merged into span 3 (gap == 2)
            50..50,   // empty range in middle
            90..120,  // duplicate in span 2
        ];

        let bufs = reader.fetch_with(ranges.clone()).gap(2).await?;
        assert_eq!(bufs.len(), ranges.len());
        for (buf, range) in bufs.iter().zip(ranges.iter()) {
            assert_eq!(
                buf.to_bytes(),
                &expected[range.start as usize..range.end as usize]
            );
        }

        // All-empty ranges produce empty buffers without error.
        let all_empty = reader.fetch(vec![0..0, 10..10, 50..50]).await?;
        assert_eq!(all_empty.len(), 3);
        assert!(all_empty.iter().all(Buffer::is_empty));

        // Single-chunk read on NonContiguous buffer returns exact bytes.
        let single = reader.read(..).await?;
        assert_eq!(single.to_bytes(), expected);

        // Single-range fetch (hits single-chunk + last-in-span fast paths).
        let single_range = 13..77;
        let single_fetch = reader.fetch(vec![single_range]).await?;
        assert_eq!(single_fetch.len(), 1);
        assert_eq!(single_fetch[0].to_bytes(), &expected[13..77]);

        // Chunked fetch over multi-part buffer with out-of-order ranges across spans.
        let chunked_reader = op.reader_with(path).chunk(17).await?;
        let chunked_bufs = chunked_reader.fetch_with(ranges.clone()).gap(2).await?;
        assert_eq!(chunked_bufs.len(), ranges.len());
        for (buf, range) in chunked_bufs.iter().zip(ranges.iter()) {
            assert_eq!(
                buf.to_bytes(),
                &expected[range.start as usize..range.end as usize]
            );
        }

        Ok(())
    }
}
