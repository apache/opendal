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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use super::*;
use opendal_core::raw::oio::{Read as _, ReadStream as _, Write as _};

fn test_limiter(burst: u32) -> Arc<BandwidthLimiter> {
    Arc::new(BandwidthLimiter::new(
        Quota::with_period(Duration::from_secs(60))
            .unwrap()
            .allow_burst(NonZeroU32::new(burst).unwrap()),
    ))
}

async fn poll_once<F: IntoFuture>(future: F) -> Poll<F::Output> {
    let mut future = std::pin::pin!(future.into_future());
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

#[derive(Default)]
struct ReadCalls {
    exact: AtomicUsize,
    open: AtomicUsize,
    body: AtomicUsize,
}

struct CountingReader {
    calls: Arc<ReadCalls>,
}

impl CountingReader {
    fn data(range: BytesRange) -> Result<Buffer> {
        let data = Buffer::from("abcdef");
        Ok(data.slice(range.to_content_range(data.len())?))
    }
}

impl oio::Read for CountingReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        self.calls.open.fetch_add(1, Ordering::Relaxed);
        Ok((
            RpRead::new(MetadataBuilder::file(6).build()),
            Box::new(CountingStream {
                chunks: vec![Self::data(range)?].into_iter(),
                calls: self.calls.clone(),
            }),
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        self.calls.exact.fetch_add(1, Ordering::Relaxed);
        Ok((
            RpRead::new(MetadataBuilder::file(6).build()),
            Self::data(range)?,
        ))
    }
}

struct CountingStream {
    chunks: std::vec::IntoIter<Buffer>,
    calls: Arc<ReadCalls>,
}

impl oio::ReadStream for CountingStream {
    async fn read(&mut self) -> Result<Buffer> {
        self.calls.body.fetch_add(1, Ordering::Relaxed);
        Ok(self.chunks.next().unwrap_or_default())
    }
}

#[test]
fn registered_throttle_requires_positive_u32_limits() {
    let registry = OperatorRegistry::get();
    register_throttle_layer(registry);

    for (option, other_option) in [("bandwidth", "burst"), ("burst", "bandwidth")] {
        let uri = format!("memory://?layers=throttle&layer.throttle.{other_option}=1");
        let err = registry.load(uri.as_str()).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(err.to_string().contains(&format!("option: {option}")));

        for value in ["", "0", "-1", "4294967296", "invalid-limit-marker"] {
            let err = registry
                .load((uri.as_str(), [(format!("layer.throttle.{option}"), value)]))
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert!(err.to_string().contains(&format!("option: {option}")));
            assert!(!err.to_string().contains("invalid-limit-marker"));
            assert!(!format!("{err:?}").contains("invalid-limit-marker"));
        }
    }
}

#[tokio::test]
async fn registered_throttle_enforces_burst_with_independent_quotas() -> Result<()> {
    let registry = OperatorRegistry::get();
    register_throttle_layer(registry);
    let uri = concat!(
        "memory://?layers=throttle&layer.throttle.bandwidth=1",
        "&layer.throttle.burst=4&layer.throttle.future_option=",
    );
    let first = registry.load(uri)?;
    let second = registry.load(uri)?;

    let err = first.write("oversized", "abcde").await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::RateLimited);
    first.write("object", "abcd").await?;

    let Poll::Ready(result) = poll_once(second.write("object", "1234")).await else {
        panic!("a separately loaded operator should have its own full burst");
    };
    result?;
    assert_eq!(second.stat("object").await?.content_length(), 4);
    Ok(())
}

#[tokio::test]
async fn exact_reads_acquire_quota_before_dispatch() -> Result<()> {
    let calls = Arc::new(ReadCalls::default());
    let reader = ThrottleWrapper::new(
        CountingReader {
            calls: calls.clone(),
        },
        test_limiter(4),
    );
    for size in [5, u64::from(u32::MAX), u64::from(u32::MAX) + 1] {
        let Poll::Ready(result) = poll_once(reader.read(BytesRange::new(0, Some(size)))).await
        else {
            panic!("oversized exact read must fail immediately");
        };
        assert_eq!(result.unwrap_err().kind(), ErrorKind::RateLimited);
        assert_eq!(calls.exact.load(Ordering::Relaxed), 0);
    }

    let Poll::Ready(result) = poll_once(reader.read(BytesRange::from(0..4))).await else {
        panic!("an exact range equal to the burst must fit in the initial quota");
    };
    let (_, data) = result?;
    assert_eq!(data.to_vec(), b"abcd");
    assert_eq!(calls.exact.load(Ordering::Relaxed), 1);

    assert!(
        poll_once(reader.read(BytesRange::from(4..5)))
            .await
            .is_pending()
    );
    assert_eq!(calls.exact.load(Ordering::Relaxed), 1);
    assert_eq!(calls.open.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn streams_open_before_waiting_for_delivery_quota() -> Result<()> {
    let calls = Arc::new(ReadCalls::default());
    let reader = ThrottleWrapper::new(
        CountingReader {
            calls: calls.clone(),
        },
        test_limiter(4),
    );
    reader.limiter.acquire(4).await?;

    for (index, range) in [
        BytesRange::default(),
        BytesRange::from(0..4),
        BytesRange::from(0..6),
        BytesRange::new(0, Some(u64::from(u32::MAX) + 1)),
    ]
    .into_iter()
    .enumerate()
    {
        let Poll::Ready(result) = poll_once(reader.open(range)).await else {
            panic!("stream open must succeed with an exhausted delivery quota");
        };
        let (_, mut stream) = result?;
        assert_eq!(calls.open.load(Ordering::Relaxed), index + 1);
        assert_eq!(calls.body.load(Ordering::Relaxed), index);
        assert!(poll_once(stream.read()).await.is_pending());
        assert_eq!(calls.body.load(Ordering::Relaxed), index + 1);
    }
    assert_eq!(calls.exact.load(Ordering::Relaxed), 0);
    Ok(())
}

#[tokio::test]
async fn stream_delivers_buffered_bytes_after_cancelling_quota_wait() -> Result<()> {
    let calls = Arc::new(ReadCalls::default());
    let limiter = test_limiter(4);
    limiter.acquire(4).await?;
    let large_buffer = [Buffer::from("abc"), Buffer::from("def")]
        .into_iter()
        .flatten()
        .collect();
    let mut stream = ThrottleReadStream {
        inner: Box::new(CountingStream {
            chunks: vec![large_buffer, Buffer::from("XY")].into_iter(),
            calls: calls.clone(),
        }),
        limiter,
        pending: Buffer::new(),
    };

    assert!(poll_once(stream.read()).await.is_pending());
    assert_eq!(calls.body.load(Ordering::Relaxed), 1);

    // Replenish quota without waiting for the real clock.
    stream.limiter = test_limiter(4);
    let Poll::Ready(result) = poll_once(stream.read()).await else {
        panic!("the first part of the buffered data must fit within the refreshed burst");
    };
    assert_eq!(result?.to_vec(), b"abcd");
    assert_eq!(calls.body.load(Ordering::Relaxed), 1);
    assert!(poll_once(stream.read()).await.is_pending());
    assert_eq!(calls.body.load(Ordering::Relaxed), 1);

    stream.limiter = test_limiter(4);
    for (expected, body_reads) in [(b"ef".as_slice(), 1), (b"XY", 2), (b"", 3)] {
        let Poll::Ready(result) = poll_once(stream.read()).await else {
            panic!("remaining data and EOF must fit within the refreshed burst");
        };
        assert_eq!(result?.to_vec(), expected);
        assert_eq!(calls.body.load(Ordering::Relaxed), body_reads);
    }
    assert!(stream.limiter.inner.check().is_err());
    Ok(())
}

#[tokio::test]
async fn public_memory_streaming_and_chunked_reads_share_quota() {
    let base = Operator::new(services::Memory::default()).unwrap();
    base.write("data", "abcdef").await.unwrap();
    let limiter = test_limiter(20);
    let op = base.layer(ThrottleLayer {
        rate_limiter: limiter.clone(),
    });

    assert_eq!(
        op.read_with("data").range(1..5).await.unwrap().to_vec(),
        b"bcde"
    );
    assert_eq!(
        op.read_with("data")
            .range(0..6)
            .chunk(2)
            .await
            .unwrap()
            .to_vec(),
        b"abcdef"
    );
    assert_eq!(op.read("data").await.unwrap().to_vec(), b"abcdef");
    for _ in 0..4 {
        assert!(limiter.inner.check().is_ok());
    }
    assert!(limiter.inner.check().is_err());
}

#[tokio::test]
async fn public_memory_large_range_streams_but_exact_fetch_rejects() -> Result<()> {
    let base = Operator::new(services::Memory::default())?;
    base.write("data", "abcdef").await?;
    let op = base.layer(ThrottleLayer::new(1024, 4));
    assert_eq!(op.read_with("data").range(0..6).await?.to_vec(), b"abcdef");

    let reader = op.reader("data").await?;
    let error = reader
        .fetch(vec![0..3, 3..6])
        .await
        .expect_err("a merged exact range larger than the burst must fail");
    assert_eq!(error.kind(), ErrorKind::RateLimited);
    Ok(())
}

#[tokio::test]
async fn public_memory_limit_charges_only_bytes_delivered() -> Result<()> {
    let base = Operator::new(services::Memory::default())?;
    base.write("data", "abcdefghij").await?;
    let burst = 32 * 1024;
    let limiter = test_limiter(burst);
    let op = base.layer(ThrottleLayer {
        rate_limiter: limiter.clone(),
    });

    let Poll::Ready(result) = poll_once(op.read_with("data").limit(10 * 1024 * 1024)).await else {
        panic!("a 10-byte object must fit in the initial quota");
    };
    assert_eq!(result?.to_vec(), b"abcdefghij");

    assert!(
        limiter
            .inner
            .check_n(NonZeroU32::new(burst - 9).unwrap())
            .unwrap()
            .is_err()
    );
    assert!(
        limiter
            .inner
            .check_n(NonZeroU32::new(burst - 10).unwrap())
            .unwrap()
            .is_ok()
    );
    Ok(())
}

#[tokio::test]
async fn pull_writes_share_delivery_quota_across_reopens() -> Result<()> {
    struct ReopeningWriter;

    impl oio::Write for ReopeningWriter {
        async fn write(&mut self, _: Buffer) -> Result<()> {
            panic!("expected a source range")
        }

        async fn write_source(
            &mut self,
            source: Arc<dyn oio::ReadDyn>,
            range: std::ops::Range<u64>,
        ) -> Result<()> {
            let (_, mut first) = source.open(range.clone().into()).await?;
            let Poll::Ready(chunk) = poll_once(first.read()).await else {
                panic!("the first burst must be available immediately");
            };
            assert_eq!(chunk?.to_vec(), b"bcd");
            assert!(poll_once(first.read()).await.is_pending());
            drop(first);

            let (_, mut retry) = source.open(range.into()).await?;
            assert!(poll_once(retry.read()).await.is_pending());
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            unreachable!()
        }
        async fn abort(&mut self) -> Result<()> {
            unreachable!()
        }
    }

    let calls = Arc::new(ReadCalls::default());
    let reader = Arc::new(CountingReader {
        calls: calls.clone(),
    });
    let mut writer = ThrottleWrapper::new(ReopeningWriter, test_limiter(3));
    let Poll::Ready(result) = poll_once(writer.write_source(reader, 1..6)).await else {
        panic!("forwarding the range must not wait for delivery quota");
    };
    result?;
    assert_eq!(calls.open.load(Ordering::Relaxed), 2);
    assert_eq!(calls.body.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn public_memory_writes_keep_buffer_quota() {
    let base = Operator::new(services::Memory::default()).unwrap();
    let limiter = test_limiter(20);
    let op = base.clone().layer(ThrottleLayer {
        rate_limiter: limiter.clone(),
    });
    op.write("data", "abcd").await.unwrap();
    op.write("empty", "").await.unwrap();
    assert_eq!(base.read("data").await.unwrap().to_vec(), b"abcd");
    assert!(base.read("empty").await.unwrap().is_empty());
    for _ in 0..16 {
        assert!(limiter.inner.check().is_ok());
    }
    assert!(limiter.inner.check().is_err());
}
