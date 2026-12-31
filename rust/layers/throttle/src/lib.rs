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

#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
#![deny(missing_docs)]
use std::mem;
use std::num::NonZeroU32;
use std::sync::Arc;

use governor::DefaultDirectRateLimiter;
use governor::Quota;
use governor::RateLimiter;
use opendal_core::raw::*;
use opendal_core::*;

/// Register the `throttle` layer with an operator registry.
///
/// Requires positive `u32` values for `bandwidth` in bytes per second and
/// `burst` in bytes. Operators loaded separately have independent quotas.
pub fn register_throttle_layer(registry: &OperatorRegistry) {
    registry.register_layer("throttle", |options| {
        let parse_limit = |option: &'static str| -> Result<u32> {
            let value = options.get(option).ok_or_else(|| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "required throttle option is missing",
                )
                .with_context("option", option)
            })?;
            value
                .parse::<NonZeroU32>()
                .map(NonZeroU32::get)
                .map_err(|_| {
                    Error::new(
                        ErrorKind::ConfigInvalid,
                        "expected a positive 32-bit integer",
                    )
                    .with_context("option", option)
                })
        };

        let bandwidth = parse_limit("bandwidth")?;
        let burst = parse_limit("burst")?;
        Ok(ThrottleLayer::new(bandwidth, burst))
    });
}

/// `ThrottleLayer` limits bandwidth for storage services.
///
/// # Throttle
///
/// This layer uses the Generic Cell Rate Algorithm (GCRA) from
/// [Governor](https://docs.rs/governor/latest/governor/index.html).
/// Set `bandwidth` and `burst` to control the byte-flow rate.
///
/// Reads via [`oio::Read::open`], including unbounded reads and unchunked reads
/// with a range or limit, acquire quota for the bytes they deliver. They split
/// buffers larger than `burst` and charge only the bytes available before EOF.
/// The inner reader can open the stream and fetch data before delivery quota
/// is available. Use a transport-level limiter to control HTTP request admission
/// for these reads.
///
/// Exact range requests via [`oio::Read::read`], such as those issued by
/// [`Reader::fetch`], acquire quota for the requested size before dispatch.
/// Writes acquire quota for each buffer before sending it to the service.
/// An exact range or write buffer larger than `burst` fails with
/// [`ErrorKind::RateLimited`].
///
/// Read more about [Quota](https://docs.rs/governor/latest/governor/struct.Quota.html#examples)
///
/// # Examples
///
/// This example limits bandwidth to 10 KiB/s and burst size to 10 MiB.
///
/// ```no_run
/// # use opendal_core::services;
/// # use opendal_core::Operator;
/// # use opendal_core::Result;
/// # use opendal_layer_throttle::ThrottleLayer;
/// #
/// # fn main() -> Result<()> {
/// let _ = Operator::new(services::Memory::default())
///     .expect("must init")
///     .layer(ThrottleLayer::new(10 * 1024, 10000 * 1024));
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct ThrottleLayer {
    rate_limiter: Arc<BandwidthLimiter>,
}

impl ThrottleLayer {
    /// Create a new `ThrottleLayer` with given bandwidth and burst.
    ///
    /// `bandwidth` sets the rate in bytes per second. `burst` sets the maximum
    /// number of bytes for a single quota acquisition.
    ///
    /// <!-- @param bandwidth: Maximum sustained throughput in bytes per second. Must be a positive 32-bit integer. -->
    /// <!-- @param burst: Maximum bytes for a single quota acquisition. Must be a positive 32-bit integer. -->
    /// <!-- @param-example bandwidth 1048576 -->
    /// <!-- @param-example burst 8388608 -->
    pub fn new(bandwidth: u32, burst: u32) -> Self {
        assert!(bandwidth > 0);
        assert!(burst > 0);
        let quota = Quota::per_second(NonZeroU32::new(bandwidth).unwrap())
            .allow_burst(NonZeroU32::new(burst).unwrap());
        Self {
            rate_limiter: Arc::new(BandwidthLimiter::new(quota)),
        }
    }
}

impl Layer for ThrottleLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(ThrottleService {
            inner,
            rate_limiter: self.rate_limiter.clone(),
        })
    }
}

#[derive(Debug)]
struct BandwidthLimiter {
    inner: DefaultDirectRateLimiter,
    burst: usize,
}

impl BandwidthLimiter {
    fn new(quota: Quota) -> Self {
        Self {
            inner: RateLimiter::direct(quota),
            burst: quota.burst_size().get() as usize,
        }
    }

    async fn acquire(&self, len: u64) -> Result<()> {
        let len = u32::try_from(len).map_err(|_| {
            Error::new(
                ErrorKind::RateLimited,
                "request size exceeds throttle quota capacity",
            )
        })?;
        let Some(len) = NonZeroU32::new(len) else {
            return Ok(());
        };

        // Governor multiplies the size by the refill interval before checking capacity.
        if len.get() as usize > self.burst {
            return Err(Error::new(
                ErrorKind::RateLimited,
                "burst size is smaller than the request size",
            ));
        }
        self.inner.until_n_ready(len).await.map_err(|_| {
            Error::new(
                ErrorKind::RateLimited,
                "burst size is smaller than the request size",
            )
        })
    }
}

#[derive(Debug)]
struct ThrottleService {
    inner: Servicer,
    rate_limiter: Arc<BandwidthLimiter>,
}

impl Service for ThrottleService {
    type Reader = ThrottleWrapper<oio::Reader>;
    type Writer = ThrottleWrapper<oio::Writer>;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let limiter = self.rate_limiter.clone();

        self.inner
            .read(ctx, path, args)
            .map(|r| ThrottleWrapper::new(r, limiter))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let limiter = self.rate_limiter.clone();

        self.inner
            .write(ctx, path, args)
            .map(|w| ThrottleWrapper::new(w, limiter))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}

struct ThrottleWrapper<R> {
    inner: R,
    limiter: Arc<BandwidthLimiter>,
}

impl<R> ThrottleWrapper<R> {
    fn new(inner: R, limiter: Arc<BandwidthLimiter>) -> Self {
        Self { inner, limiter }
    }
}

impl<R: oio::Read> oio::Read for ThrottleWrapper<R> {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (rp, stream) = self.inner.open(range).await?;
        Ok((
            rp,
            Box::new(ThrottleReadStream {
                inner: stream,
                limiter: self.limiter.clone(),
                pending: Buffer::new(),
            }),
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        if let Some(size) = range.size() {
            self.limiter.acquire(size).await?;
        }
        self.inner.read(range).await
    }
}

struct ThrottleReadStream<R> {
    inner: R,
    limiter: Arc<BandwidthLimiter>,
    pending: Buffer,
}

impl<R: oio::ReadStream> oio::ReadStream for ThrottleReadStream<R> {
    async fn read(&mut self) -> Result<Buffer> {
        if self.pending.is_empty() {
            self.pending = self.inner.read().await?;
        }

        // Keep undelivered bytes on the stream while waiting so a cancelled read can resume.
        let len = self.pending.len().min(self.limiter.burst);
        self.limiter.acquire(len as u64).await?;
        if len == self.pending.len() {
            return Ok(mem::take(&mut self.pending));
        }
        Ok(self.pending.split_to(len))
    }
}

impl<R: oio::Write> oio::Write for ThrottleWrapper<R> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.limiter.acquire(bs.len() as u64).await?;
        self.inner.write(bs).await
    }

    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        self.inner.resume_token()
    }

    async fn write_source(
        &mut self,
        reader: opendal_core::Reader,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        let limiter = self.limiter.clone();
        let reader = map_upload_stream(reader, move |body| ThrottleReadStream {
            inner: body,
            limiter: limiter.clone(),
            pending: Buffer::new(),
        });
        self.inner.write_source(reader, range).await
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        self.inner.copy_from(path, args, range).await
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.inner.close().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
mod tests;
