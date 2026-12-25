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

use std::ops::Range;
use std::sync::OnceLock;

use crate::raw::oio::Read as _;
use crate::raw::*;
use crate::*;

/// ReadContext holds the immutable context for a given read operation.
pub struct ReadContext {
    /// The composed context used to execute operations.
    ctx: OperationContext,
    /// The composed service to the underlying object storage.
    srv: Servicer,
    /// Path to the file.
    path: String,
    /// Arguments for the read operation.
    args: OpRead,
    /// Options for the reader.
    options: OpReader,
    /// Raw reader returned by [`Service::read`].
    reader: oio::Reader,
    /// Complete object metadata observed from successful read opens.
    metadata: OnceLock<Metadata>,
}

impl ReadContext {
    /// Create a new ReadContext.
    #[inline]
    pub fn new(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        args: OpRead,
        options: OpReader,
        reader: oio::Reader,
    ) -> Self {
        Self {
            ctx,
            srv,
            path,
            args,
            options,
            reader,
            metadata: OnceLock::new(),
        }
    }

    /// Get the composed context.
    #[inline]
    pub(crate) fn context(&self) -> &OperationContext {
        &self.ctx
    }

    /// Get the path.
    #[inline]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Get the arguments.
    #[inline]
    pub fn args(&self) -> &OpRead {
        &self.args
    }

    /// Get the options.
    #[inline]
    pub fn options(&self) -> &OpReader {
        &self.options
    }

    /// Get the raw reader.
    #[inline]
    pub fn reader(&self) -> &oio::Reader {
        &self.reader
    }

    /// Get complete object metadata observed by this reader.
    #[inline]
    pub fn metadata(&self) -> Option<&Metadata> {
        self.metadata.get()
    }

    /// Set cached object metadata observed from successful read opens once.
    pub(crate) fn set_metadata(&self, metadata: Metadata) {
        let _ = self.metadata.set(metadata);
    }

    /// Observe read response and cache metadata if available.
    pub(crate) fn observe_read_response(&self, rp: RpRead) {
        if let Some(metadata) = rp.into_metadata()
            && self.metadata().is_none()
        {
            self.set_metadata(metadata);
        }
    }

    pub(crate) fn check_range(&self, range: BytesRange) -> Result<()> {
        if matches!(range, BytesRange::Suffix { size } if size > 0) {
            self.args
                .check_range(&self.srv.capability(), range)
                .map_err(|err| err.with_context("service", self.srv.info().scheme()))?;
            self.reader.check_range(range)?;
        }
        Ok(())
    }

    async fn stat_content_length(&self, op_stat: OpStat) -> Result<u64> {
        op_stat
            .check(&self.srv.capability())
            .map_err(|err| err.with_context("service", self.srv.info().scheme()))?;

        stat_read_length(&self.ctx, &self.srv, self.path(), op_stat).await
    }

    pub(crate) async fn content_length(&self) -> Result<u64> {
        if let Some(v) = self
            .args()
            .content_length_hint()
            .or_else(|| self.metadata().map(|v| v.content_length()))
        {
            return Ok(v);
        }

        self.stat_content_length(OpStat::from_read(self.args()))
            .await
    }

    pub(crate) async fn suffix_content_length(&self) -> Result<Option<u64>> {
        if let Some(metadata) = self.metadata().filter(|metadata| metadata.is_file()) {
            return Ok(Some(metadata.content_length()));
        }

        // A reader can stream a suffix directly when a stat cannot supply its length.
        let Some(args) = OpStat::for_suffix_length(self.args()) else {
            return Ok(None);
        };
        match self.stat_content_length(args).await {
            Ok(length) => Ok(Some(length)),
            Err(err) if err.kind() == ErrorKind::Unsupported => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Open the first range of a suffix read resolved ahead of time, revalidating
    /// the object size against `RpRead` metadata or re-stating once on
    /// `RangeNotSatisfied`.
    pub(crate) async fn open_revalidated_suffix(
        &self,
        reval: &mut SuffixRevalidation,
        plan_first: impl Fn(Range<u64>) -> Option<BytesRange>,
    ) -> Result<Option<RevalidatedSuffixOpen>> {
        let mut retried = false;
        loop {
            let full_range = reval.resolved_range();
            let Some(first_range) = plan_first(full_range.clone()) else {
                return Ok(None);
            };
            match self.reader.open(first_range).await {
                Ok((rp, reader)) => {
                    if let Some(actual_len) = rp
                        .metadata()
                        .filter(|m| m.is_file())
                        .map(Metadata::content_length)
                        && actual_len != reval.expected_len
                    {
                        drop(reader);
                        let expected_len = reval.expected_len;
                        reval.expected_len = actual_len;
                        if !retried {
                            retried = true;
                            continue;
                        }
                        return Err(Error::new(
                            ErrorKind::Conflict,
                            "object size changed while resolving suffix read",
                        )
                        .set_temporary()
                        .with_operation(Operation::Read)
                        .with_context("service", self.srv.info().scheme())
                        .with_context("path", &self.path)
                        .with_context("expected_size", expected_len.to_string())
                        .with_context("actual_size", actual_len.to_string()));
                    }
                    return Ok(Some(RevalidatedSuffixOpen {
                        full_range,
                        first_range,
                        rp,
                        reader,
                    }));
                }
                Err(err) if err.kind() == ErrorKind::RangeNotSatisfied && !retried => {
                    let Some(args) = OpStat::for_suffix_length(self.args()) else {
                        return Err(err);
                    };
                    let new_len = match self.stat_content_length(args).await {
                        Ok(length) => length,
                        Err(stat_error) if stat_error.kind() == ErrorKind::Unsupported => {
                            return Err(err);
                        }
                        Err(stat_error) => return Err(stat_error),
                    };
                    if new_len == reval.expected_len {
                        return Err(err);
                    }
                    retried = true;
                    reval.expected_len = new_len;
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Parse the range into an absolute bounded range.
    pub(crate) async fn parse_into_range(
        &self,
        range: impl Into<BytesRange>,
    ) -> Result<Range<u64>> {
        let range = range.into();
        let (start, end) = match range {
            BytesRange::Range { offset, size } => {
                let end = match size {
                    Some(size) => offset.checked_add(size).ok_or_else(|| {
                        Error::new(
                            ErrorKind::RangeNotSatisfied,
                            "range end overflow: offset + size exceeds u64::MAX",
                        )
                    })?,
                    None => self.content_length().await?,
                };
                (offset, end)
            }
            BytesRange::Suffix { size } => {
                let content_length = self.content_length().await?;
                (content_length.saturating_sub(size), content_length)
            }
        };

        if start > end {
            return Err(Error::new(
                ErrorKind::RangeNotSatisfied,
                "range starts after the end of the object",
            )
            .with_context("offset", start)
            .with_context("content_length", end));
        }

        Ok(start..end)
    }
}

/// Stat a path to resolve a read range against its length.
///
/// Directories report a zero length, which would resolve to an empty range and
/// succeed without opening the path. Return [`ErrorKind::IsADirectory`] instead.
pub(crate) async fn stat_read_length(
    ctx: &OperationContext,
    srv: &Servicer,
    path: &str,
    args: OpStat,
) -> Result<u64> {
    let metadata = srv.stat(ctx, path, args).await?.into_metadata();
    if metadata.is_dir() {
        return Err(
            Error::new(ErrorKind::IsADirectory, "read path is a directory")
                .with_operation(Operation::Read)
                .with_context("service", srv.info().scheme())
                .with_context("path", path),
        );
    }
    Ok(metadata.content_length())
}

/// State required to revalidate a suffix range that was resolved via `stat`
/// before opening the first read request.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SuffixRevalidation {
    suffix_size: u64,
    expected_len: u64,
}

impl SuffixRevalidation {
    pub(crate) fn new(suffix_size: u64, expected_len: u64) -> Self {
        Self {
            suffix_size,
            expected_len,
        }
    }

    pub(crate) fn resolved_range(&self) -> Range<u64> {
        let start = self.expected_len.saturating_sub(self.suffix_size);
        start..self.expected_len
    }
}

pub(crate) struct RevalidatedSuffixOpen {
    pub(crate) full_range: Range<u64>,
    pub(crate) first_range: BytesRange,
    pub(crate) rp: RpRead,
    pub(crate) reader: Box<dyn oio::ReadStreamDyn>,
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    fn new_read_context(
        ctx: OperationContext,
        srv: Servicer,
        path: &str,
        options: crate::raw::OpReader,
    ) -> crate::Result<ReadContext> {
        new_read_context_with_args(ctx, srv, path, crate::raw::OpRead::new(), options)
    }

    fn new_read_context_with_args(
        ctx: OperationContext,
        srv: Servicer,
        path: &str,
        args: crate::raw::OpRead,
        options: crate::raw::OpReader,
    ) -> crate::Result<ReadContext> {
        let reader = srv.read(&ctx, path, args.clone())?;
        Ok(ReadContext::new(
            ctx,
            srv,
            path.to_string(),
            args,
            options,
            reader,
        ))
    }

    #[tokio::test]
    async fn test_parse_into_range_bounded_end_overflow() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        op.write("test", Buffer::from(Bytes::new())).await?;

        let ctx = op.context().clone();
        let srv = op.service().clone();
        let ctx = new_read_context(ctx, srv, "test", OpReader::new())?;

        let result = ctx
            .parse_into_range(BytesRange::new(u64::MAX, Some(1)))
            .await;
        assert!(
            result.is_err(),
            "bounded range whose end overflows should return error"
        );
        assert_eq!(result.unwrap_err().kind(), ErrorKind::RangeNotSatisfied);
        Ok(())
    }

    #[tokio::test]
    async fn test_parse_into_range_uses_content_length_hint() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let (_, args, options) = options::ReadOptions {
            content_length_hint: Some(42),
            ..Default::default()
        }
        .into();

        let ctx = op.context().clone();
        let srv = op.service().clone();
        let ctx = new_read_context_with_args(ctx, srv, "test", args, options)?;

        let range = ctx.parse_into_range(10..).await?;

        pretty_assertions::assert_eq!(range, 10..42);
        Ok(())
    }

    #[tokio::test]
    async fn test_parse_into_range_suffix_uses_content_length_hint() -> Result<()> {
        let op = Operator::via_iter(services::MEMORY_SCHEME, [])?;
        let (_, args, options) = options::ReadOptions {
            content_length_hint: Some(42),
            ..Default::default()
        }
        .into();

        let ctx = op.context().clone();
        let srv = op.service().clone();
        let ctx = new_read_context_with_args(ctx, srv, "test", args, options)?;

        let range = ctx.parse_into_range(BytesRange::suffix(10)).await?;

        pretty_assertions::assert_eq!(range, 32..42);
        Ok(())
    }
}
