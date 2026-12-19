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

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;

use super::*;

#[derive(Debug, Clone)]
struct MockRangeReader {
    content: Bytes,
    content_length: Option<u64>,
    ranges: Arc<Mutex<Vec<BytesRange>>>,
    /// For each failed open, return this many bytes before a temporary error.
    /// Opens after this list return the full requested slice.
    failed_reads: Vec<usize>,
}

impl MockRangeReader {
    fn new(content: &'static [u8], content_length: Option<u64>, failed_reads: Vec<usize>) -> Self {
        Self {
            content: Bytes::from_static(content),
            content_length,
            ranges: Arc::new(Mutex::new(Vec::new())),
            failed_reads,
        }
    }

    fn ranges(&self) -> Vec<BytesRange> {
        self.ranges.lock().unwrap().clone()
    }
}

impl oio::StreamRead for MockRangeReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let failed_read = {
            let mut ranges = self.ranges.lock().unwrap();
            ranges.push(range);
            self.failed_reads.get(ranges.len() - 1).copied()
        };
        let content_range = range.to_content_range(self.content.len())?;
        let rp = match self.content_length {
            Some(content_length) => RpRead::new(MetadataBuilder::file(content_length).build()),
            None => RpRead::default(),
        };
        let mut buf = Buffer::from(self.content.slice(content_range));
        if let Some(size) = failed_read {
            buf = buf.slice(..size.min(buf.len()));
        }
        Ok((
            rp,
            Box::new(MockRangeStream {
                buf,
                fail_after: failed_read.is_some(),
            }),
        ))
    }
}

struct MockRangeStream {
    buf: Buffer,
    fail_after: bool,
}

impl oio::ReadStream for MockRangeStream {
    async fn read(&mut self) -> Result<Buffer> {
        if !self.buf.is_empty() {
            return Ok(std::mem::take(&mut self.buf));
        }
        if self.fail_after {
            return Err(
                Error::new(ErrorKind::RateLimited, "temporary failure while reading")
                    .set_temporary(),
            );
        }
        Ok(Buffer::new())
    }
}

#[derive(Default, Clone)]
struct RetryRecorder {
    events: Arc<Mutex<Vec<(RetryOperation, u32)>>>,
}

impl RetryRecorder {
    fn events(&self) -> Vec<(RetryOperation, u32)> {
        self.events.lock().unwrap().clone()
    }
}

impl RetryInterceptor for RetryRecorder {
    fn intercept(&self, event: RetryEvent<'_>) {
        self.events.lock().unwrap().push((event.op, event.attempt));
    }
}

#[derive(Debug, Clone, Default)]
struct RecordingBudget {
    reservations: Arc<AtomicUsize>,
    deposits: Arc<AtomicUsize>,
}

impl RecordingBudget {
    fn reservations(&self) -> usize {
        self.reservations.load(Ordering::Relaxed)
    }

    fn deposits(&self) -> usize {
        self.deposits.load(Ordering::Relaxed)
    }
}

impl RetryBudget for RecordingBudget {
    fn deposit(&self, _: RetryOperation) {
        self.deposits.fetch_add(1, Ordering::Relaxed);
    }

    fn try_reserve(&self, _: RetryOperation) -> bool {
        self.reservations.fetch_add(1, Ordering::Relaxed);
        true
    }

    fn release(&self, _: RetryOperation) {}
}

fn retry_reader_with_notify<I: RetryInterceptor>(
    inner: MockRangeReader,
    notify: I,
) -> RetryReader<oio::StreamReader<MockRangeReader>, I> {
    RetryReader::new(
        oio::StreamReader::new(inner),
        RetryLayer::new()
            .with_min_delay(Duration::ZERO)
            .with_max_delay(Duration::ZERO)
            .with_notify(notify)
            .policy,
        test_executor(),
    )
}

fn retry_reader(
    inner: MockRangeReader,
) -> RetryReader<oio::StreamReader<MockRangeReader>, DefaultRetryInterceptor> {
    retry_reader_with_notify(inner, DefaultRetryInterceptor)
}

#[test]
fn resolve_range_clamps_to_object_size() {
    let file = RpRead::new(MetadataBuilder::file(5).build());
    assert_eq!(
        resolve_range(BytesRange::default(), &file),
        BytesRange::new(0, Some(5))
    );
    assert_eq!(
        resolve_range(BytesRange::from(0..10), &file),
        BytesRange::new(0, Some(5))
    );
    assert_eq!(
        resolve_range(BytesRange::new(5, None), &file),
        BytesRange::new(5, Some(0))
    );
    assert_eq!(
        resolve_range(BytesRange::from(8..12), &file),
        BytesRange::new(8, Some(0))
    );
    assert_eq!(
        resolve_range(BytesRange::new(3, Some(0)), &file),
        BytesRange::new(3, Some(0))
    );
    assert_eq!(
        resolve_range(BytesRange::suffix(10), &file),
        BytesRange::new(0, Some(5))
    );
    assert_eq!(
        resolve_range(BytesRange::suffix(2), &file),
        BytesRange::new(3, Some(2))
    );

    let empty = RpRead::new(MetadataBuilder::file(0).build());
    assert_eq!(
        resolve_range(BytesRange::default(), &empty),
        BytesRange::new(0, Some(0))
    );

    let dir = RpRead::new(MetadataBuilder::dir().build());
    assert_eq!(
        resolve_range(BytesRange::default(), &dir),
        BytesRange::default()
    );

    let missing = RpRead::default();
    assert_eq!(
        resolve_range(BytesRange::default(), &missing),
        BytesRange::default()
    );
}

#[tokio::test]
async fn over_eof_range_does_not_reopen_at_eof() -> Result<()> {
    let inner = MockRangeReader::new(b"01234", Some(5), vec![5]);
    let recorder = RetryRecorder::default();
    let reader = retry_reader_with_notify(inner.clone(), recorder.clone());

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::from(0..10)).await?;
    let buf = oio::ReadStream::read_all(&mut stream).await?;

    assert_eq!(buf.to_bytes(), Bytes::from_static(b"01234"));
    assert_eq!(inner.ranges(), vec![BytesRange::from(0..10)]);
    assert!(recorder.events().is_empty());
    Ok(())
}

#[tokio::test]
async fn unbounded_range_reaches_eof_without_retry() -> Result<()> {
    let inner = MockRangeReader::new(b"01234", Some(5), vec![5]);
    let recorder = RetryRecorder::default();
    let budget = RecordingBudget::default();
    let reader = RetryReader::new(
        oio::StreamReader::new(inner.clone()),
        RetryLayer::new()
            .with_min_delay(Duration::ZERO)
            .with_max_delay(Duration::ZERO)
            .with_notify(recorder.clone())
            .with_budget(budget.clone())
            .policy,
        test_executor(),
    );

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::default()).await?;
    let buf = oio::ReadStream::read_all(&mut stream).await?;

    assert_eq!(buf.to_bytes(), Bytes::from_static(b"01234"));
    assert_eq!(inner.ranges(), vec![BytesRange::default()]);
    assert!(recorder.events().is_empty());
    assert_eq!(budget.reservations(), 0);
    assert_eq!(budget.deposits(), 1);
    Ok(())
}

#[tokio::test]
async fn midstream_error_resumes_without_duplication() -> Result<()> {
    let inner = MockRangeReader::new(b"01234", Some(5), vec![2]);
    let recorder = RetryRecorder::default();
    let reader = retry_reader_with_notify(inner.clone(), recorder.clone());

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::from(0..10)).await?;
    let buf = oio::ReadStream::read_all(&mut stream).await?;

    assert_eq!(buf.to_bytes(), Bytes::from_static(b"01234"));
    assert_eq!(
        inner.ranges(),
        vec![BytesRange::from(0..10), BytesRange::new(2, Some(3))]
    );
    assert_eq!(recorder.events(), vec![(RetryOperation::Read, 1)]);
    Ok(())
}

#[tokio::test]
async fn suffix_larger_than_object_resumes_without_duplication() -> Result<()> {
    let inner = MockRangeReader::new(b"abcd", Some(4), vec![2]);
    let reader = retry_reader(inner);

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::suffix(6)).await?;
    let buf = oio::ReadStream::read_all(&mut stream).await?;

    assert_eq!(buf.to_bytes(), Bytes::from_static(b"abcd"));
    Ok(())
}

#[tokio::test]
async fn suffix_within_object_resumes_without_duplication() -> Result<()> {
    let inner = MockRangeReader::new(b"0123456789", Some(10), vec![2]);
    let reader = retry_reader(inner);

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::suffix(4)).await?;
    let buf = oio::ReadStream::read_all(&mut stream).await?;

    assert_eq!(buf.to_bytes(), Bytes::from_static(b"6789"));
    Ok(())
}

#[tokio::test]
async fn known_object_size_resolves_retry_to_absolute_range() -> Result<()> {
    let inner = MockRangeReader::new(b"abcd", Some(4), vec![2]);
    let reader = retry_reader(inner.clone());

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::suffix(6)).await?;
    let _ = oio::ReadStream::read_all(&mut stream).await?;

    assert_eq!(
        inner.ranges(),
        vec![BytesRange::suffix(6), BytesRange::new(2, Some(2))]
    );
    Ok(())
}

#[tokio::test]
async fn unknown_object_size_fails_without_retry_after_progress() -> Result<()> {
    let inner = MockRangeReader::new(b"abcd", None, vec![2]);
    let recorder = RetryRecorder::default();
    let reader = retry_reader_with_notify(inner.clone(), recorder.clone());

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::suffix(6)).await?;
    let err = oio::ReadStream::read_all(&mut stream)
        .await
        .expect_err("resuming an unresolved suffix range after progress is unsafe");

    assert_eq!(err.kind(), ErrorKind::RateLimited);
    assert!(err.is_persistent());
    assert!(recorder.events().is_empty());
    assert_eq!(inner.ranges(), vec![BytesRange::suffix(6)]);
    Ok(())
}

#[tokio::test]
async fn unknown_object_size_reopens_suffix_before_progress() -> Result<()> {
    let inner = MockRangeReader::new(b"abcd", None, vec![0]);
    let reader = retry_reader(inner.clone());

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::suffix(6)).await?;
    let buf = oio::ReadStream::read_all(&mut stream).await?;

    assert_eq!(buf.to_bytes(), Bytes::from_static(b"abcd"));
    assert_eq!(
        inner.ranges(),
        vec![BytesRange::suffix(6), BytesRange::suffix(6)]
    );
    Ok(())
}

#[tokio::test]
async fn unknown_object_size_suffix_reaches_eof_idempotently() -> Result<()> {
    let inner = MockRangeReader::new(b"abcd", None, vec![4]);
    let reader = retry_reader(inner.clone());

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::suffix(4)).await?;
    assert_eq!(
        oio::ReadStream::read(&mut stream).await?.to_bytes(),
        Bytes::from_static(b"abcd")
    );
    assert!(oio::ReadStream::read(&mut stream).await?.is_empty());
    assert!(oio::ReadStream::read(&mut stream).await?.is_empty());
    assert_eq!(inner.ranges(), vec![BytesRange::suffix(4)]);
    Ok(())
}

#[tokio::test]
async fn resolved_suffix_range_resumes_across_multiple_failures() -> Result<()> {
    let inner = MockRangeReader::new(b"0123456789", Some(10), vec![1, 2]);
    let reader = retry_reader(inner.clone());

    let (_, mut stream) = oio::Read::open(&reader, BytesRange::suffix(4)).await?;
    let buf = oio::ReadStream::read_all(&mut stream).await?;

    assert_eq!(buf.to_bytes(), Bytes::from_static(b"6789"));
    assert_eq!(
        inner.ranges(),
        vec![
            BytesRange::suffix(4),
            BytesRange::new(7, Some(3)),
            BytesRange::new(9, Some(1)),
        ]
    );
    Ok(())
}

#[derive(Clone)]
struct PermanentFailReader {
    opens: Arc<AtomicUsize>,
}

impl oio::StreamRead for PermanentFailReader {
    async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        Ok((RpRead::default(), Box::new(PermanentFailStream)))
    }
}

struct PermanentFailStream;

impl oio::ReadStream for PermanentFailStream {
    async fn read(&mut self) -> Result<Buffer> {
        Err(Error::new(ErrorKind::PermissionDenied, "access denied"))
    }
}

#[derive(Clone)]
struct ReopenPermanentFailReader {
    opens: Arc<AtomicUsize>,
}

impl oio::StreamRead for ReopenPermanentFailReader {
    async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let open = self.opens.fetch_add(1, Ordering::SeqCst);
        if open == 0 {
            return Ok((
                RpRead::new(MetadataBuilder::file(5).build()),
                Box::new(MockRangeStream {
                    buf: Buffer::from(Bytes::from_static(b"01")),
                    fail_after: true,
                }),
            ));
        }
        Err(Error::new(ErrorKind::PermissionDenied, "reopen denied"))
    }
}

#[tokio::test]
async fn terminal_read_failure_poisons_stream_without_reopening() -> Result<()> {
    // 1. Permanent error poisons the stream so a second read does not reopen.
    let opens = Arc::new(AtomicUsize::new(0));
    let reader = RetryReader::new(
        oio::StreamReader::new(PermanentFailReader {
            opens: opens.clone(),
        }),
        RetryLayer::new()
            .with_min_delay(Duration::ZERO)
            .with_max_delay(Duration::ZERO)
            .policy,
        test_executor(),
    );
    let (_, mut stream) = oio::Read::open(&reader, BytesRange::default()).await?;
    let err1 = oio::ReadStream::read(&mut stream)
        .await
        .expect_err("permanent read error must fail");
    assert_eq!(err1.kind(), ErrorKind::PermissionDenied);
    assert!(err1.is_permanent());
    assert_eq!(opens.load(Ordering::SeqCst), 1);

    let err2 = oio::ReadStream::read(&mut stream)
        .await
        .expect_err("poisoned stream must stay failed");
    assert_eq!(err2.kind(), ErrorKind::PermissionDenied);
    assert!(err2.is_permanent());
    assert_eq!(err2.message(), err1.message());
    assert!(err2.to_string().contains("at RetryReadStream::read"));
    assert_eq!(opens.load(Ordering::SeqCst), 1);

    // 2. Exhausting max_times poisons the stream instead of starting a fresh retry loop.
    let inner = MockRangeReader::new(b"01234", Some(5), vec![1, 0, 0]);
    let reader = RetryReader::new(
        oio::StreamReader::new(inner.clone()),
        RetryLayer::new()
            .with_max_times(1)
            .with_min_delay(Duration::ZERO)
            .with_max_delay(Duration::ZERO)
            .policy,
        test_executor(),
    );
    let (_, mut stream) = oio::Read::open(&reader, BytesRange::from(0..5)).await?;
    assert_eq!(
        oio::ReadStream::read(&mut stream).await?.to_bytes(),
        Bytes::from_static(b"0")
    );
    let err1 = oio::ReadStream::read(&mut stream)
        .await
        .expect_err("exhausting max_times must fail");
    assert_eq!(err1.kind(), ErrorKind::RateLimited);
    assert!(err1.is_persistent());
    assert_eq!(inner.ranges().len(), 2);

    let err2 = oio::ReadStream::read(&mut stream)
        .await
        .expect_err("exhausted stream must stay failed without reopening");
    assert_eq!(err2.kind(), ErrorKind::RateLimited);
    assert!(err2.is_persistent());
    assert_eq!(err2.message(), err1.message());
    assert_eq!(inner.ranges().len(), 2);

    // 3. Unresolved suffix failure after progress preserves the original error with and without budget.
    for with_budget in [false, true] {
        let inner = MockRangeReader::new(b"abcd", None, vec![2]);
        let mut layer = RetryLayer::new()
            .with_min_delay(Duration::ZERO)
            .with_max_delay(Duration::ZERO);
        if with_budget {
            layer = layer.with_budget(RecordingBudget::default());
        }
        let reader = RetryReader::new(
            oio::StreamReader::new(inner.clone()),
            layer.policy,
            test_executor(),
        );
        let (_, mut stream) = oio::Read::open(&reader, BytesRange::suffix(6)).await?;
        assert_eq!(
            oio::ReadStream::read(&mut stream).await?.to_bytes(),
            Bytes::from_static(b"ab")
        );
        let err1 = oio::ReadStream::read(&mut stream)
            .await
            .expect_err("unresolved suffix error after progress must fail");
        assert_eq!(err1.kind(), ErrorKind::RateLimited);
        assert!(err1.is_persistent());

        let err2 = oio::ReadStream::read(&mut stream)
            .await
            .expect_err("second read after suffix failure must preserve original error");
        assert_eq!(err2.kind(), ErrorKind::RateLimited);
        assert!(err2.is_persistent());
        assert_eq!(err2.message(), err1.message());
        assert!(err2.to_string().contains("at RetryReadStream::read"));
        assert_eq!(inner.ranges(), vec![BytesRange::suffix(6)]);
    }

    // 4. Terminal failure while reopening after progress poisons the stream without a third open.
    let opens = Arc::new(AtomicUsize::new(0));
    let reader = RetryReader::new(
        oio::StreamReader::new(ReopenPermanentFailReader {
            opens: opens.clone(),
        }),
        RetryLayer::new()
            .with_min_delay(Duration::ZERO)
            .with_max_delay(Duration::ZERO)
            .policy,
        test_executor(),
    );
    let (_, mut stream) = oio::Read::open(&reader, BytesRange::from(0..5)).await?;
    assert_eq!(
        oio::ReadStream::read(&mut stream).await?.to_bytes(),
        Bytes::from_static(b"01")
    );
    let err1 = oio::ReadStream::read(&mut stream)
        .await
        .expect_err("permanent reopen failure must fail");
    assert_eq!(err1.kind(), ErrorKind::PermissionDenied);
    assert!(err1.is_permanent());
    assert_eq!(opens.load(Ordering::SeqCst), 2);

    let err2 = oio::ReadStream::read(&mut stream)
        .await
        .expect_err("reopen failure must poison the stream");
    assert_eq!(err2.kind(), ErrorKind::PermissionDenied);
    assert!(err2.is_permanent());
    assert_eq!(err2.message(), err1.message());
    assert!(err2.to_string().contains("at RetryReadStream::read"));
    assert_eq!(opens.load(Ordering::SeqCst), 2);

    // 5. Missing executor timer on a temporary error poisons the stream with ConfigInvalid.
    let inner = MockRangeReader::new(b"01234", Some(5), vec![1]);
    let reader = RetryReader::new(
        oio::StreamReader::new(inner.clone()),
        RetryLayer::new()
            .with_min_delay(Duration::ZERO)
            .with_max_delay(Duration::ZERO)
            .policy,
        Executor::with(()),
    );
    let (_, mut stream) = oio::Read::open(&reader, BytesRange::from(0..5)).await?;
    assert_eq!(
        oio::ReadStream::read(&mut stream).await?.to_bytes(),
        Bytes::from_static(b"0")
    );
    let err1 = oio::ReadStream::read(&mut stream)
        .await
        .expect_err("missing timer must fail with ConfigInvalid");
    assert_eq!(err1.kind(), ErrorKind::ConfigInvalid);
    assert!(err1.is_permanent());
    assert_eq!(inner.ranges().len(), 1);

    let err2 = oio::ReadStream::read(&mut stream)
        .await
        .expect_err("missing timer failure must poison the stream");
    assert_eq!(err2.kind(), ErrorKind::ConfigInvalid);
    assert!(err2.is_permanent());
    assert_eq!(err2.message(), err1.message());
    assert!(err2.to_string().contains("at RetryReadStream::read"));
    assert_eq!(inner.ranges().len(), 1);

    Ok(())
}
