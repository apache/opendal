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
use std::fmt::Formatter;
use std::sync::Arc;

mod flat_list;
mod glob;

use crate::raw::oio::{self, Delete, List};
use crate::raw::*;
use crate::*;
use flat_list::{FlatTraversal, ServicerFlatLister, is_delete_target};

/// CompleteLayer enforces core storage contracts, completion wrappers, and
/// configured client-side fallbacks.
pub(crate) struct CompleteLayer {
    fallbacks: Fallbacks,
}

impl CompleteLayer {
    pub(crate) fn new(fallbacks: Fallbacks) -> Self {
        Self { fallbacks }
    }
}

impl std::fmt::Debug for CompleteLayer {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompleteLayer")
            .field("fallbacks", &self.fallbacks)
            .finish()
    }
}

impl Layer for CompleteLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(CompleteService {
            inner,
            fallbacks: self.fallbacks,
        })
    }
}

/// Provide core completion and configured fallback wrappers for a backend.
struct CompleteService {
    inner: Servicer,
    fallbacks: Fallbacks,
}

impl std::fmt::Debug for CompleteService {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

impl CompleteService {
    fn effective_capability(fallbacks: Fallbacks, mut cap: Capability) -> Capability {
        if fallbacks.suffix_read() && cap.read() && cap.stat() {
            cap = cap.with_read_with_suffix(true);
        }
        if fallbacks.recursive_list() && cap.list() {
            cap = cap.with_list_with_recursive(true);
        }
        if fallbacks.glob_list() && cap.list() {
            cap = cap.with_list_with_glob(true);
        }
        if fallbacks.recursive_delete() && cap.list() && cap.delete() && cap.list_with_recursive() {
            cap = cap.with_delete_with_recursive(true);
        }
        cap
    }

    fn simulates_dir_stat(&self, capability: Capability, hints: Hints) -> bool {
        self.fallbacks.dir_stat() && !hints.dir_stat() && capability.stat() && capability.list()
    }

    fn list_without_glob(
        srv: &Servicer,
        fallbacks: Fallbacks,
        ctx: &OperationContext,
        path: &str,
        args: OpList,
    ) -> Result<oio::Lister> {
        let cap = srv.capability();
        if cap.list()
            && args.recursive()
            && !cap.list_with_recursive()
            && fallbacks.recursive_list()
        {
            if args.resume_token().is_some() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot resume simulated recursive listing",
                )
                .with_operation(Operation::List)
                .with_context("service", srv.info().scheme())
                .with_context("path", path));
            }
            let directory = if path.ends_with('/') {
                path
            } else {
                get_parent(path)
            };
            let lister = ServicerFlatLister::new(ctx.clone(), srv.clone(), directory, args);
            return Ok(if directory == path {
                Box::new(lister)
            } else {
                Box::new(oio::PrefixLister::new(lister, path))
            });
        }

        if cap.list() && !args.recursive() && !path.ends_with('/') && !cap.list_with_recursive() {
            let inner = srv.list(ctx, get_parent(path), args)?;
            return Ok(Box::new(oio::PrefixLister::new(inner, path)));
        }

        srv.list(ctx, path, args)
    }
}

impl Service for CompleteService {
    type Reader = CompleteReader<oio::Reader>;
    type Writer = CompleteWriter;
    type Lister = CompleteLister;
    type Deleter = CompleteDeleter;
    type Copier = CompleteCopier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        Self::effective_capability(self.fallbacks, self.inner.capability())
    }

    fn hints(&self) -> Hints {
        let hints = self.inner.hints();
        if self.simulates_dir_stat(self.inner.capability(), hints) {
            hints.with_dir_stat(true)
        } else {
            hints
        }
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let capability = self.inner.capability();
        // A length hint can resolve a suffix even when the service has no stat.
        if self.fallbacks.suffix_read() && capability.read() && !capability.read_with_suffix() {
            let reader = self.inner.read(ctx, path, args.clone())?;
            return Ok(CompleteReader::new(Box::new(SuffixReader {
                ctx: ctx.clone(),
                srv: self.inner.clone(),
                path: path.to_string(),
                args,
                inner: reader,
            })));
        }
        Ok(CompleteReader::new(self.inner.read(ctx, path, args)?))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let append = args.append();
        let size = args.resume_token().map_or(0, WriteResumeToken::offset);
        let w = self.inner.write(ctx, path, args)?;
        Ok(CompleteWriter::new(w, append, size))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let source_content_length_hint = args.source_content_length_hint();
        let copier = self.inner.copy(ctx, from, to, args)?;
        Ok(CompleteCopier::new(copier, source_content_length_hint))
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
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

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        if path == "/" && args.version().is_none() {
            if args.is_conditional() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "stat conditions are not supported for a synthesized root",
                )
                .with_operation(Operation::Stat)
                .with_context("service", self.inner.info().scheme())
                .with_context("path", path));
            }
            return Ok(RpStat::new(MetadataBuilder::dir().build()));
        }

        let capability = self.inner.capability();
        if path != "/"
            && path.ends_with('/')
            && args.version().is_none()
            && !args.is_conditional()
            && self.simulates_dir_stat(capability, self.inner.hints())
        {
            let mut lister = self.inner.list(
                ctx,
                path,
                options::ListOptions {
                    recursive: capability.list_with_recursive(),
                    limit: Some(1),
                    ..Default::default()
                }
                .into(),
            )?;

            return if lister.next().await?.is_some() {
                Ok(RpStat::new(MetadataBuilder::dir().build()))
            } else {
                Err(
                    Error::new(ErrorKind::NotFound, "the directory is not found")
                        .with_operation(Operation::Stat)
                        .with_context("service", self.inner.info().scheme())
                        .with_context("path", path),
                )
            };
        }

        let metadata = self.inner.stat(ctx, path, args).await?.into_metadata();
        if path.ends_with('/') && metadata.is_file() {
            return Err(Error::new(
                ErrorKind::NotFound,
                "stat expected a directory, but found a file",
            )
            .with_operation(Operation::Stat)
            .with_context("service", self.inner.info().scheme())
            .with_context("path", path));
        }
        Ok(RpStat::new(metadata))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        let deleter = self.inner.delete(ctx)?;
        Ok(CompleteDeleter {
            ctx: ctx.clone(),
            srv: self.inner.clone(),
            fallbacks: self.fallbacks,
            inner: deleter,
        })
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let cap = self.inner.capability();
        let lister = if args.glob().is_some() {
            if !cap.list() || cap.list_with_glob() || !self.fallbacks.glob_list() {
                self.inner.list(ctx, path, args)?
            } else if args.resume_token().is_some() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot resume simulated glob listing",
                )
                .with_operation(Operation::List)
                .with_context("service", self.inner.info().scheme())
                .with_context("path", path));
            } else {
                glob::simulate_list(&self.inner, self.fallbacks, ctx, path, args)?
            }
        } else {
            Self::list_without_glob(&self.inner, self.fallbacks, ctx, path, args)?
        };
        Ok(CompleteLister::new(ctx.clone(), self.inner.clone(), lister))
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        if let PresignOperation::Read(range, _) = args.operation()
            && range.is_suffix()
            && !self.inner.capability().read_with_suffix()
        {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "presigned suffix reads require native suffix support",
            )
            .with_operation(Operation::Presign)
            .with_context("service", self.inner.info().scheme())
            .with_context("path", path));
        }
        self.inner.presign(ctx, path, args).await
    }
}

struct CompleteDeleter {
    ctx: OperationContext,
    srv: Servicer,
    fallbacks: Fallbacks,
    inner: oio::Deleter,
}

impl CompleteDeleter {
    async fn simulate_delete_with_recursive(&mut self, path: &str, args: OpDelete) -> Result<()> {
        let cap = self.srv.capability();
        if !cap.list()
            || !cap.delete()
            || (!cap.list_with_recursive() && !self.fallbacks.recursive_list())
        {
            return Err(
                Error::new(ErrorKind::Unsupported, "recursive delete is not supported")
                    .with_operation(Operation::Delete)
                    .with_context("service", self.srv.info().scheme())
                    .with_context("path", path),
            );
        }

        if args.is_conditional() || args.version().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "simulated recursive delete does not support conditions or version selectors",
            )
            .with_operation(Operation::Delete)
            .with_context("service", self.srv.info().scheme())
            .with_context("path", path));
        }

        // Drain all pages before mutation. A recursive listing can return deep
        // keys without any parent entries, or directories before their children.
        let mut targets = Vec::new();
        if cap.list_with_recursive() {
            let mut lister = self.srv.list(
                &self.ctx,
                path,
                options::ListOptions {
                    recursive: true,
                    ..Default::default()
                }
                .into(),
            )?;
            while let Some(entry) = lister.next().await? {
                if is_delete_target(path, entry.path()) {
                    targets.push(entry.into_parts().0);
                }
            }
        } else {
            let directory = if path.ends_with('/') {
                path
            } else {
                get_parent(path)
            };
            let traversal = FlatTraversal::Delete {
                target: path,
                // Only a self entry proves a marker exists on stores with independent object names.
                explicit_markers: self.srv.hints().file_and_dir_coexist()
                    || cap.delete_with_version(),
            };
            let mut lister = ServicerFlatLister::new(
                self.ctx.clone(),
                self.srv.clone(),
                directory,
                OpList::new(),
            );
            while let Some(entry) = lister.next_entry(traversal).await? {
                if is_delete_target(path, entry.path()) {
                    targets.push(entry.into_parts().0);
                }
            }
        }

        // A prefix sorts before all its descendants. Reverse that order and
        // collapse repeated self entries before submitting any deletes.
        targets.sort_unstable_by(|a, b| b.cmp(a));
        targets.dedup();
        let single = args.into_non_recursive();
        for key in targets {
            self.inner.delete(&key, single.clone()).await?;
        }
        Ok(())
    }
}

impl oio::Delete for CompleteDeleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        if args.recursive() {
            let cap = self.srv.capability();

            args.check_root(path, &cap)
                .map_err(|err| err.with_context("service", self.srv.info().scheme()))?;
            if cap.delete_with_recursive() {
                return self.inner.delete(path, args).await;
            }

            if self.fallbacks.recursive_delete() {
                return self.simulate_delete_with_recursive(path, args).await;
            }
        }

        self.inner.delete(path, args).await
    }

    async fn close(&mut self) -> Result<()> {
        self.inner.close().await
    }
}

struct CompleteCopier {
    inner: oio::Copier,
    source_content_length_hint: Option<u64>,
    copied: Option<u64>,
}

impl CompleteCopier {
    fn new(inner: oio::Copier, source_content_length_hint: Option<u64>) -> Self {
        Self {
            inner,
            source_content_length_hint,
            copied: None,
        }
    }

    fn complete_metadata(&self, metadata: Metadata) -> Result<Metadata> {
        if metadata.is_file() {
            if let Some(copied) = self.copied
                && metadata.content_length() != copied
            {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "copy result content length does not match copied bytes",
                )
                .with_operation("CompleteCopier::close")
                .with_context("expected", copied)
                .with_context("actual", metadata.content_length()));
            }

            return Ok(metadata);
        }

        let Some(copied) = self.copied.or(self.source_content_length_hint) else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "copy result does not contain enough information to determine content length",
            )
            .with_operation("CompleteCopier::close"));
        };
        let mut builder = metadata.into_builder();
        builder.set_file(copied);
        Ok(builder.build())
    }
}

impl oio::Copy for CompleteCopier {
    async fn next(&mut self) -> Result<Option<usize>> {
        let progress = self.inner.next().await?;
        if let Some(progress) = progress {
            let copied = self.copied.unwrap_or_default();
            self.copied = Some(copied.checked_add(progress as u64).ok_or_else(|| {
                Error::new(ErrorKind::Unexpected, "copied byte count overflowed u64")
                    .with_operation("CompleteCopier::next")
            })?);
        }
        Ok(progress)
    }

    async fn close(&mut self) -> Result<Metadata> {
        let metadata = self.inner.close().await?;
        self.complete_metadata(metadata)
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

struct CompleteLister {
    inner: oio::Lister,
    ctx: OperationContext,
    srv: Servicer,
    // Keep the entry being completed until stat finishes so retries and
    // cancelled polls do not drop an already-pulled listing entry.
    pending: Option<oio::Entry>,
}

impl CompleteLister {
    fn new(ctx: OperationContext, srv: Servicer, inner: oio::Lister) -> Self {
        Self {
            inner,
            ctx,
            srv,
            pending: None,
        }
    }

    fn apply_stat_metadata(entry: oio::Entry, stat_metadata: Metadata) -> oio::Entry {
        if stat_metadata.mode() == EntryMode::Unknown {
            return entry;
        }

        let (mut path, metadata) = entry.into_parts();
        let mut builder = metadata.into_builder();
        if stat_metadata.is_file() {
            builder.set_file(stat_metadata.content_length());
        } else {
            builder.set_dir();
            if !path.ends_with('/') {
                path.push('/');
            }
        }
        oio::Entry::with(path, builder.build())
    }
}

impl oio::List for CompleteLister {
    fn resume_token(&self) -> Result<Option<String>> {
        self.inner.resume_token()
    }

    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        let entry = match self.pending.as_ref() {
            Some(entry) => entry,
            None => {
                let Some(entry) = self.inner.next().await? else {
                    return Ok(None);
                };

                if entry.mode() != EntryMode::Unknown || entry.metadata().is_deleted() {
                    return Ok(Some(entry));
                }

                self.pending.insert(entry)
            }
        };

        let path = entry.path().to_string();
        let op = options::StatOptions {
            version: entry.metadata().version().map(str::to_owned),
            ..Default::default()
        }
        .into();

        let stat_metadata = match self.srv.stat(&self.ctx, &path, op).await {
            Ok(rp) => Some(rp.into_metadata()),
            // The entry comes from the service's own listing, so a stat that
            // cannot see its target — a dangling symlink in fs, whose stat
            // follows the link — cannot refine the mode, but it does not mean
            // the entry is gone. Keep the entry as listed.
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => {
                if !err.is_temporary() {
                    self.pending = None;
                }
                return Err(err);
            }
        };

        let entry = self
            .pending
            .take()
            .expect("pending entry must be present during completion");
        Ok(Some(match stat_metadata {
            Some(meta) => Self::apply_stat_metadata(entry, meta),
            None => entry,
        }))
    }
}

struct SuffixReader {
    ctx: OperationContext,
    srv: Servicer,
    path: String,
    args: OpRead,
    inner: oio::Reader,
}

impl SuffixReader {
    async fn stat_content_length(&self) -> Result<u64> {
        self.check_stat_for_suffix()?;
        let args = options::StatOptions {
            version: self.args.version().map(str::to_owned),
            ..Default::default()
        }
        .into();

        stat_read_length(&self.ctx, &self.srv, &self.path, args).await
    }

    fn check_stat_for_suffix(&self) -> Result<()> {
        let capability = self.srv.capability();
        if !capability.stat() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "suffix read simulation requires stat or a content length hint",
            )
            .with_operation(Operation::Read)
            .with_context("service", self.srv.info().scheme())
            .with_context("path", &self.path));
        }
        if self.args.version().is_some() && !capability.stat_with_version() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "suffix read simulation needs stat for the requested version",
            )
            .with_operation(Operation::Read)
            .with_context("service", self.srv.info().scheme())
            .with_context("path", &self.path));
        }
        Ok(())
    }

    fn suffix_to_range(content_length: u64, size: u64) -> BytesRange {
        let start = content_length.saturating_sub(size);
        BytesRange::new(start, Some(content_length - start))
    }

    fn size_changed_error(&self, expected_size: u64, actual_size: u64) -> Error {
        Error::new(
            ErrorKind::Conflict,
            "object size changed while simulating suffix read",
        )
        .set_temporary()
        .with_operation(Operation::Read)
        .with_context("service", self.srv.info().scheme())
        .with_context("path", &self.path)
        .with_context("expected_size", expected_size.to_string())
        .with_context("actual_size", actual_size.to_string())
    }

    async fn read_suffix<T, F>(
        &self,
        size: u64,
        read_range: impl Fn(BytesRange) -> F,
    ) -> Result<(RpRead, T)>
    where
        F: std::future::Future<Output = Result<(RpRead, T)>>,
    {
        if let Some(hint) = self.args.content_length_hint() {
            return read_range(Self::suffix_to_range(hint, size)).await;
        }

        let mut expected_len = self.stat_content_length().await?;
        let mut retried = false;
        loop {
            let resolved = Self::suffix_to_range(expected_len, size);
            match read_range(resolved).await {
                Ok((rp, body)) => {
                    if let Some(actual_len) = rp
                        .metadata()
                        .filter(|m| m.is_file())
                        .map(Metadata::content_length)
                        && actual_len != expected_len
                    {
                        // Release the current response before opening another range.
                        drop(body);
                        if !retried {
                            retried = true;
                            expected_len = actual_len;
                            continue;
                        }
                        return Err(self.size_changed_error(expected_len, actual_len));
                    }
                    return Ok((rp, body));
                }
                Err(err) if err.kind() == ErrorKind::RangeNotSatisfied && !retried => {
                    let new_len = self.stat_content_length().await?;
                    if new_len == expected_len {
                        return Err(err);
                    }
                    retried = true;
                    expected_len = new_len;
                }
                Err(err) => return Err(err),
            }
        }
    }
}

impl oio::Read for SuffixReader {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        if matches!(range, BytesRange::Suffix { size } if size > 0) {
            if self.args.content_length_hint().is_none() {
                self.check_stat_for_suffix()?;
            }
            return Ok(());
        }
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        match range {
            BytesRange::Suffix { size } => {
                self.read_suffix(size, |resolved| self.inner.open(resolved))
                    .await
            }
            _ => self.inner.open(range).await,
        }
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        match range {
            BytesRange::Suffix { size } => {
                self.read_suffix(size, |resolved| self.inner.read(resolved))
                    .await
            }
            _ => self.inner.read(range).await,
        }
    }
}

struct CompleteReader<R> {
    inner: R,
}

impl<R> CompleteReader<R> {
    fn new(inner: R) -> Self {
        Self { inner }
    }
}

impl<R: oio::Read> oio::Read for CompleteReader<R> {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (rp, stream) = self.inner.open(range).await?;
        let require_start = !range.is_suffix() && range.size().is_some_and(|size| size > 0);
        let available = rp
            .metadata()
            .filter(|metadata| metadata.is_file())
            .map(|metadata| {
                let length = metadata.content_length();
                match range {
                    BytesRange::Range { offset, size } => {
                        let remaining = length.saturating_sub(offset);
                        size.map_or(remaining, |size| size.min(remaining))
                    }
                    BytesRange::Suffix { size } => size.min(length),
                }
            });
        if require_start && available == Some(0) {
            return Err(Error::new(
                ErrorKind::RangeNotSatisfied,
                "range starts at or beyond the end of the object",
            )
            .with_context("offset", range.offset()));
        }
        let stream = CompleteReadStream {
            inner: stream,
            max_size: available.or(range.size()),
            expected_size: available,
            require_start: require_start && available.is_none(),
            read: 0,
        };
        Ok((rp, Box::new(stream)))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let (rp, buffer) = self.inner.read(range).await?;
        let actual = buffer.len() as u64;
        match range {
            BytesRange::Range { size, .. } => check_complete(size, actual)?,
            BytesRange::Suffix { size } => {
                if let Some(metadata) = rp.metadata().filter(|metadata| metadata.is_file()) {
                    check_complete(Some(size.min(metadata.content_length())), actual)?;
                } else if actual > size {
                    check_complete(Some(size), actual)?;
                }
            }
        }
        Ok((rp, buffer))
    }
}

struct CompleteReadStream<R> {
    inner: R,
    max_size: Option<u64>,
    expected_size: Option<u64>,
    require_start: bool,
    read: u64,
}

impl<R: oio::ReadStream> oio::ReadStream for CompleteReadStream<R> {
    async fn read(&mut self) -> Result<Buffer> {
        let buf = self.inner.read().await?;
        if buf.is_empty() {
            if self.require_start && self.read == 0 {
                return Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "range starts at or beyond the end of the object",
                ));
            }
            check_complete(self.expected_size, self.read)?;
        } else {
            self.read += buf.len() as u64;
            if self.max_size.is_some_and(|size| self.read > size) {
                check_complete(self.max_size, self.read)?;
            }
        }
        Ok(buf)
    }
}

pub(crate) fn check_complete(size: Option<u64>, actual: u64) -> Result<()> {
    let Some(size) = size else {
        return Ok(());
    };

    match actual.cmp(&size) {
        Ordering::Equal => Ok(()),
        Ordering::Less => Err(
            Error::new(ErrorKind::Unexpected, "reader got too little data")
                .with_context("expect", size)
                .with_context("actual", actual),
        ),
        Ordering::Greater => Err(
            Error::new(ErrorKind::Unexpected, "reader got too much data")
                .with_context("expect", size)
                .with_context("actual", actual),
        ),
    }
}

/// State of a [`CompleteWriter`].
///
/// The writer lives in the state because each phase decides what to do with it:
/// `Open` and `Written` keep it for the next write, `Failed` keeps it so the
/// caller can still abort, and `Closed` holds none.
///
/// A failure stays recorded until the writer is closed or aborted, so a later
/// successful operation does not clear it.
enum State {
    /// The writer has not accepted data yet.
    Open(oio::Writer),
    /// The writer accepted data and must be closed or aborted.
    Written(oio::Writer),
    /// The writer is closed or aborted and accepts no more data.
    Closed,
    /// A write, copy, or close failed. The writer is kept so the caller can
    /// still abort it.
    Failed(oio::Writer),
}

impl State {
    /// Record that the writer accepted data.
    fn written(self) -> State {
        match self {
            State::Open(writer) | State::Written(writer) => State::Written(writer),
            State::Failed(writer) => State::Failed(writer),
            State::Closed => State::Closed,
        }
    }

    /// Record that a write, copy, or close failed.
    fn failed(self) -> State {
        match self {
            State::Open(writer) | State::Written(writer) | State::Failed(writer) => {
                State::Failed(writer)
            }
            State::Closed => State::Closed,
        }
    }
}

struct CompleteWriter {
    append: bool,
    size: u64,
    state: State,
}

impl CompleteWriter {
    fn new(inner: oio::Writer, append: bool, size: u64) -> CompleteWriter {
        CompleteWriter {
            append,
            size,
            state: State::Open(inner),
        }
    }

    fn check(&self, content_length: u64) -> Result<()> {
        if self.append {
            return Ok(());
        }

        match self.size.cmp(&content_length) {
            Ordering::Equal => Ok(()),
            Ordering::Less => Err(
                Error::new(ErrorKind::Unexpected, "writer got too little data")
                    .with_context("expect", content_length)
                    .with_context("actual", self.size),
            ),
            Ordering::Greater => Err(
                Error::new(ErrorKind::Unexpected, "writer got too much data")
                    .with_context("expect", content_length)
                    .with_context("actual", self.size),
            ),
        }
    }

    /// Validate the metadata returned by the inner writer on close.
    ///
    /// An append cannot verify the written size, so it requires the service to
    /// report the final content length. A service that reports unknown metadata
    /// gets the size written through this writer promoted onto it.
    fn check_close(&self, metadata: Metadata) -> Result<Metadata> {
        if metadata.is_file() {
            self.check(metadata.content_length())?;
            return Ok(metadata);
        }
        if self.append {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "append result does not contain the final content length",
            )
            .with_operation("CompleteWriter::close"));
        }

        let mut builder = metadata.into_builder();
        builder.set_file(self.size);
        Ok(builder.build())
    }

    /// Move the state out so an operation can record its outcome on it.
    ///
    /// The writer moves to the next state through this call. `State::Closed`
    /// fills the slot during the move, and no await point is crossed here.
    fn take_state(&mut self) -> State {
        std::mem::replace(&mut self.state, State::Closed)
    }
}

impl oio::Write for CompleteWriter {
    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        match &self.state {
            State::Open(w) | State::Written(w) | State::Failed(w) => w.resume_token(),
            State::Closed => Ok(None),
        }
    }

    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let len = bs.len() as u64;

        // The writer stays in the state while the write runs, so a canceled
        // write never loses it.
        let result = match &mut self.state {
            State::Open(writer) | State::Written(writer) | State::Failed(writer) => {
                writer.write(bs).await
            }
            State::Closed => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "writer has been closed or aborted",
                ));
            }
        };

        let state = self.take_state();
        self.state = if result.is_ok() {
            state.written()
        } else {
            state.failed()
        };
        result?;
        self.size += len;

        Ok(())
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        let len = range.end - range.start;

        // The writer stays in the state while the write runs, so a canceled
        // write never loses it.
        let result = match &mut self.state {
            State::Open(writer) | State::Written(writer) | State::Failed(writer) => {
                writer.write_source(reader, range).await
            }
            State::Closed => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "writer has been closed or aborted",
                ));
            }
        };

        let state = self.take_state();
        self.state = if result.is_ok() {
            state.written()
        } else {
            state.failed()
        };
        result?;
        self.size += len;

        Ok(())
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        // The writer stays in the state while the copy runs, so a canceled copy
        // never loses it.
        let writer = match &mut self.state {
            State::Open(writer) | State::Written(writer) | State::Failed(writer) => writer,
            State::Closed => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "writer has been closed or aborted",
                ));
            }
        };
        let size = range.size().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "native writer copy requires a bounded range",
            )
        })?;
        let result = writer.copy_from(path, args, range).await;

        let state = self.take_state();
        self.state = if result.is_ok() {
            state.written()
        } else {
            state.failed()
        };
        result?;
        self.size += size;

        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        // The writer stays in the state while closing, so a failed close can be
        // retried.
        let result = match &mut self.state {
            State::Open(writer) | State::Written(writer) | State::Failed(writer) => {
                writer.close().await
            }
            State::Closed => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "writer has been closed or aborted",
                ));
            }
        };
        let result = result.and_then(|metadata| self.check_close(metadata));

        // Keep the writer when closing failed: `RetryLayer` closes it again.
        let state = self.take_state();
        self.state = if result.is_ok() {
            State::Closed
        } else {
            state.failed()
        };
        result
    }

    async fn abort(&mut self) -> Result<()> {
        let result = match &mut self.state {
            State::Open(writer) | State::Written(writer) | State::Failed(writer) => {
                writer.abort().await
            }
            State::Closed => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "writer has been closed or aborted",
                ));
            }
        };

        // Keep the writer when aborting failed, so `abort` can be retried.
        let state = self.take_state();
        self.state = if result.is_ok() {
            State::Closed
        } else {
            state.failed()
        };
        result
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;
    use crate::raw::oio::Copy as _;
    use crate::raw::oio::Write as _;

    struct MockCopier {
        progress: VecDeque<usize>,
        metadata: Metadata,
    }

    impl MockCopier {
        fn new(progress: impl IntoIterator<Item = usize>, metadata: Metadata) -> Self {
            Self {
                progress: progress.into_iter().collect(),
                metadata,
            }
        }
    }

    impl oio::Copy for MockCopier {
        async fn next(&mut self) -> Result<Option<usize>> {
            Ok(self.progress.pop_front())
        }

        async fn close(&mut self) -> Result<Metadata> {
            Ok(self.metadata.clone())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn incomplete_copy_metadata() -> Metadata {
        MetadataBuilder::unknown().build()
    }

    #[tokio::test]
    async fn test_copy_uses_source_content_length_hint() -> Result<()> {
        let inner = Box::new(MockCopier::new([], incomplete_copy_metadata()));
        let mut copier = CompleteCopier::new(inner, Some(8));

        let metadata = copier.close().await?;

        assert!(metadata.is_file());
        assert_eq!(metadata.content_length(), 8);
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_uses_reported_progress() -> Result<()> {
        let inner = Box::new(MockCopier::new([3, 5], incomplete_copy_metadata()));
        let mut copier = CompleteCopier::new(inner, Some(7));

        while copier.next().await?.is_some() {}
        let metadata = copier.close().await?;

        assert!(metadata.is_file());
        assert_eq!(metadata.content_length(), 8);
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_uses_result_metadata_over_source_hint() -> Result<()> {
        let metadata = MetadataBuilder::file(8);
        let inner = Box::new(MockCopier::new([], metadata.build()));
        let mut copier = CompleteCopier::new(inner, Some(7));

        let metadata = copier.close().await?;

        assert_eq!(metadata.content_length(), 8);
        Ok(())
    }

    #[tokio::test]
    async fn test_copy_requires_authoritative_content_length() {
        let inner = Box::new(MockCopier::new([], incomplete_copy_metadata()));
        let mut copier = CompleteCopier::new(inner, None);

        let err = copier
            .close()
            .await
            .expect_err("copy without an authoritative content length must fail");

        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    struct UnsupportedCopyWriter;

    impl oio::Write for UnsupportedCopyWriter {
        async fn write(&mut self, _: Buffer) -> Result<()> {
            Ok(())
        }

        async fn copy_from(&mut self, _: &str, _: OpRead, _: BytesRange) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "copy is unsupported"))
        }

        async fn close(&mut self) -> Result<Metadata> {
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    struct MockWriter {
        metadata: Metadata,
        /// Number of `write` calls that fail before one succeeds.
        write_failures: usize,
        /// Number of `close` calls that fail before one succeeds.
        close_failures: usize,
    }

    impl MockWriter {
        fn new(metadata: Metadata) -> Self {
            Self {
                metadata,
                write_failures: 0,
                close_failures: 0,
            }
        }
    }

    impl oio::Write for MockWriter {
        async fn write(&mut self, _: Buffer) -> Result<()> {
            if self.write_failures > 0 {
                self.write_failures -= 1;
                return Err(Error::new(ErrorKind::Unexpected, "mock write failed"));
            }
            Ok(())
        }

        async fn close(&mut self) -> Result<Metadata> {
            if self.close_failures > 0 {
                self.close_failures -= 1;
                return Err(Error::new(ErrorKind::Unexpected, "mock close failed"));
            }
            Ok(self.metadata.clone())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    struct TestReadStream {
        buffer: Buffer,
        object_length: Option<u64>,
    }

    impl oio::StreamRead for TestReadStream {
        async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let rp = self.object_length.map_or_else(RpRead::default, |length| {
                RpRead::new(MetadataBuilder::file(length).build())
            });
            Ok((rp, Box::new(self.buffer.clone())))
        }
    }

    #[tokio::test]
    async fn test_open_validates_available_bytes() -> Result<()> {
        let range = BytesRange::from(2..6);
        for length in [None, Some(4)] {
            let reader = CompleteReader::new(oio::StreamReader::new(TestReadStream {
                buffer: Buffer::from("ab"),
                object_length: length,
            }));
            let (_, mut stream) = oio::Read::open(&reader, range).await?;
            assert_eq!(stream.read_all_dyn().await?.to_bytes(), "ab");
        }

        for (length, content, message) in [
            (Some(5), "ab", "reader got too little data"),
            (Some(3), "ab", "reader got too much data"),
            (None, "abcde", "reader got too much data"),
        ] {
            let reader = CompleteReader::new(oio::StreamReader::new(TestReadStream {
                buffer: Buffer::from(content),
                object_length: length,
            }));
            let (_, mut stream) = oio::Read::open(&reader, range).await?;
            let err = stream.read_all_dyn().await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), message);
        }
        Ok(())
    }

    struct MockReadReader {
        rp: RpRead,
        buffer: Buffer,
    }

    impl oio::Read for MockReadReader {
        async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            Err(Error::new(ErrorKind::Unsupported, "open is not supported"))
        }

        async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
            Ok((self.rp.clone(), self.buffer.clone()))
        }
    }

    fn new_test_reader(buffer: impl Into<Buffer>) -> CompleteReader<MockReadReader> {
        let buffer = buffer.into();
        CompleteReader::new(MockReadReader {
            rp: RpRead::new(MetadataBuilder::file(buffer.len() as u64).build()),
            buffer,
        })
    }

    #[tokio::test]
    async fn test_read_suffix_with_file_length() -> Result<()> {
        let range = BytesRange::suffix(3);
        for (length, content) in [(0, ""), (2, "ab"), (5, "abc")] {
            let reader = CompleteReader::new(MockReadReader {
                rp: RpRead::new(MetadataBuilder::file(length).build()),
                buffer: Buffer::from(content),
            });
            let (_, buffer) = oio::Read::read(&reader, range).await?;
            assert_eq!(buffer.to_bytes(), content);
        }
        for (length, content, message) in [
            (5, "ab", "reader got too little data"),
            (2, "abc", "reader got too much data"),
        ] {
            let reader = CompleteReader::new(MockReadReader {
                rp: RpRead::new(MetadataBuilder::file(length).build()),
                buffer: Buffer::from(content),
            });
            let err = oio::Read::read(&reader, range).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), message);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_read_suffix_without_file_length() -> Result<()> {
        for rp in [
            RpRead::default(),
            RpRead::new(MetadataBuilder::unknown().build()),
        ] {
            let reader = CompleteReader::new(MockReadReader {
                rp,
                buffer: Buffer::from("ab"),
            });
            let (_, buffer) = oio::Read::read(&reader, BytesRange::suffix(3)).await?;
            assert_eq!(buffer.to_bytes(), "ab");
            let err = oio::Read::read(&reader, BytesRange::suffix(1))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert_eq!(err.message(), "reader got too much data");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_read_rejects_short_buffer() {
        let reader = new_test_reader("a");

        let err = oio::Read::read(&reader, BytesRange::from(0_u64..2))
            .await
            .expect_err("read should reject short buffer");

        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    #[tokio::test]
    async fn test_read_rejects_extra_buffer() {
        let reader = new_test_reader("ab");

        let err = oio::Read::read(&reader, BytesRange::from(0_u64..1))
            .await
            .expect_err("read should reject extra buffer");

        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    #[tokio::test]
    async fn test_writer_copy_from_error_can_be_aborted() {
        let mut writer = CompleteWriter::new(Box::new(UnsupportedCopyWriter), false, 0);

        let err = writer
            .copy_from("source", OpRead::new(), BytesRange::new(0, Some(8)))
            .await
            .expect_err("copy_from should fail");
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert!(matches!(writer.state, State::Failed(_)));

        writer.abort().await.unwrap();
        assert!(writer.close().await.is_err());
    }

    #[tokio::test]
    async fn test_writer_close_is_terminal() -> Result<()> {
        let mut writer = CompleteWriter::new(
            Box::new(MockWriter::new(MetadataBuilder::unknown().build())),
            false,
            0,
        );
        writer.write(Buffer::from("abc")).await?;
        writer.close().await?;

        // A closed writer accepts no more writes and can't be closed or
        // aborted again.
        assert!(writer.write(Buffer::from("a")).await.is_err());
        assert!(writer.close().await.is_err());
        assert!(writer.abort().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_failed_close_keeps_writer_for_retry() -> Result<()> {
        let mut inner = MockWriter::new(MetadataBuilder::unknown().build());
        inner.close_failures = 1;
        let mut writer = CompleteWriter::new(Box::new(inner), false, 0);
        writer.write(Buffer::from("abc")).await?;

        let err = writer.close().await.expect_err("first close must fail");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(matches!(writer.state, State::Failed(_)));

        // The failed close keeps the writer, so a retry can still close it.
        let metadata = writer.close().await?;
        assert!(metadata.is_file());
        assert_eq!(metadata.content_length(), 3);
        assert!(writer.close().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_records_failure_until_closed_or_aborted() -> Result<()> {
        let mut inner = MockWriter::new(MetadataBuilder::unknown().build());
        inner.write_failures = 1;
        let mut writer = CompleteWriter::new(Box::new(inner), false, 0);

        assert!(writer.write(Buffer::from("abc")).await.is_err());
        assert!(matches!(writer.state, State::Failed(_)));

        // A later successful write does not clear the recorded failure.
        writer.write(Buffer::from("abc")).await?;
        assert!(matches!(writer.state, State::Failed(_)));

        writer.abort().await?;
        assert!(writer.close().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_promotes_unknown_metadata_with_written_size() -> Result<()> {
        let inner = MockWriter::new(MetadataBuilder::unknown().build());
        let mut writer = CompleteWriter::new(Box::new(inner), false, 0);
        writer.write(Buffer::from("abc")).await?;

        let metadata = writer.close().await?;
        assert!(metadata.is_file());
        assert_eq!(metadata.content_length(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_preserves_explicit_empty_file_length() -> Result<()> {
        let inner = MockWriter::new(MetadataBuilder::file(0).build());
        let mut writer = CompleteWriter::new(Box::new(inner), false, 0);

        let metadata = writer.close().await?;
        assert!(metadata.is_file());
        assert_eq!(metadata.content_length(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_writer_rejects_explicit_zero_after_writing() {
        let inner = MockWriter::new(MetadataBuilder::file(0).build());
        let mut writer = CompleteWriter::new(Box::new(inner), false, 0);
        writer.write(Buffer::from("a")).await.unwrap();

        let err = writer
            .close()
            .await
            .expect_err("an explicit empty-file result must not mean missing length");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    #[tokio::test]
    async fn test_append_requires_final_content_length() {
        let inner = MockWriter::new(MetadataBuilder::unknown().build());
        let mut writer = CompleteWriter::new(Box::new(inner), true, 0);
        writer.write(Buffer::from("a")).await.unwrap();

        let err = writer
            .close()
            .await
            .expect_err("append without the final content length must fail");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
    }

    enum UnknownStatAction {
        Return(Result<Metadata>),
        Pending,
    }

    impl std::fmt::Debug for UnknownStatAction {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Return(res) => f.debug_tuple("Return").field(res).finish(),
                Self::Pending => f.write_str("Pending"),
            }
        }
    }

    type ObservedUnknownStats = std::sync::Arc<std::sync::Mutex<Vec<(String, Option<String>)>>>;

    #[derive(Debug)]
    struct UnknownEntryService {
        capability: Capability,
        expected_path: &'static str,
        entries: Vec<oio::Entry>,
        stat_actions: std::sync::Arc<std::sync::Mutex<VecDeque<UnknownStatAction>>>,
        observed_stats: ObservedUnknownStats,
    }

    struct VecLister(VecDeque<oio::Entry>);

    impl oio::List for VecLister {
        async fn next(&mut self) -> Result<Option<oio::Entry>> {
            Ok(self.0.pop_front())
        }
    }

    impl Service for UnknownEntryService {
        type Reader = ();
        type Writer = ();
        type Lister = VecLister;
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("mock")
        }

        fn capability(&self) -> Capability {
            self.capability
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        fn list(&self, _: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
            assert_eq!(path, self.expected_path);
            Ok(VecLister(self.entries.clone().into()))
        }

        async fn stat(&self, _: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            self.observed_stats
                .lock()
                .expect("mutex must not poison")
                .push((path.to_string(), args.version().map(str::to_owned)));
            let action = self
                .stat_actions
                .lock()
                .expect("mutex must not poison")
                .pop_front()
                .expect("unexpected extra stat call");
            match action {
                UnknownStatAction::Return(Ok(meta)) => Ok(RpStat::new(meta)),
                UnknownStatAction::Return(Err(err)) => Err(err),
                UnknownStatAction::Pending => std::future::pending().await,
            }
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> Result<RpCreateDir> {
            Err(Error::new(ErrorKind::Unsupported, "unsupported"))
        }

        fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
            Err(Error::new(ErrorKind::Unsupported, "unsupported"))
        }

        fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
            Err(Error::new(ErrorKind::Unsupported, "unsupported"))
        }

        fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
            Err(Error::new(ErrorKind::Unsupported, "unsupported"))
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
            Err(Error::new(ErrorKind::Unsupported, "unsupported"))
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> Result<RpRename> {
            Err(Error::new(ErrorKind::Unsupported, "unsupported"))
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            Err(Error::new(ErrorKind::Unsupported, "unsupported"))
        }
    }

    #[tokio::test]
    async fn prefix_listing_filters_before_stat() -> Result<()> {
        for (native_recursive, fallbacks) in [
            (false, Fallbacks::none()),
            (false, Fallbacks::all()),
            (false, Fallbacks::default().with_recursive_list(false)),
            (true, Fallbacks::none()),
            (true, Fallbacks::all()),
        ] {
            let observed_stats = Arc::new(std::sync::Mutex::new(Vec::new()));
            let srv = Arc::new(UnknownEntryService {
                capability: Capability::new()
                    .with_list(true)
                    .with_stat(true)
                    .with_list_with_recursive(native_recursive),
                expected_path: if native_recursive { "dir/rep" } else { "dir/" },
                entries: if native_recursive {
                    vec!["dir/report.txt"]
                } else {
                    vec!["dir/other", "dir/report.txt", "dir/rest"]
                }
                .into_iter()
                .map(|path| oio::Entry::new(path, MetadataBuilder::unknown().build()))
                .collect(),
                stat_actions: Arc::new(std::sync::Mutex::new(VecDeque::from([
                    UnknownStatAction::Return(Ok(MetadataBuilder::file(42).build())),
                    UnknownStatAction::Return(Ok(MetadataBuilder::file(42).build())),
                ]))),
                observed_stats: observed_stats.clone(),
            });
            let op = Operator::assemble(srv, OperationContext::new(), fallbacks, vec![]);
            let listed = op.list("dir/rep").await?;
            let mut lister = op.lister("dir/rep").await?;
            let mut streamed = Vec::new();
            while let Some(entry) = lister.next().await? {
                streamed.push(entry);
            }
            for entries in [listed, streamed] {
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].path(), "dir/report.txt");
                assert_eq!(entries[0].metadata().content_length(), 42);
            }
            assert_eq!(
                *observed_stats.lock().unwrap(),
                vec![("dir/report.txt".to_string(), None); 2]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_complete_lister_stats_the_listed_version() -> Result<()> {
        let ctx = OperationContext::new();

        let mut versioned_unknown = MetadataBuilder::unknown();
        versioned_unknown.version("v1");
        let versioned_entry = oio::Entry::new("a", versioned_unknown.build());

        let observed_stats = Arc::new(std::sync::Mutex::new(Vec::new()));
        let srv = Arc::new(UnknownEntryService {
            capability: Capability::new()
                .with_list(true)
                .with_list_with_versions(true)
                .with_stat(true)
                .with_stat_with_version(true),
            expected_path: "/",
            entries: vec![versioned_entry],
            stat_actions: Arc::new(std::sync::Mutex::new(VecDeque::from([
                UnknownStatAction::Return(Ok(MetadataBuilder::file(42).build())),
            ]))),
            observed_stats: observed_stats.clone(),
        }) as Servicer;
        let completed = CompleteLayer::new(Fallbacks::none()).apply_service(srv);
        let mut lister = completed.list_dyn(&ctx, "/", OpList::new())?;
        let entry = oio::List::next(&mut lister)
            .await?
            .expect("entry must be yielded");
        assert_eq!(entry.mode(), EntryMode::FILE);
        assert_eq!(entry.metadata().content_length(), 42);
        assert_eq!(entry.metadata().version(), Some("v1"));
        assert_eq!(
            *observed_stats.lock().expect("mutex must not poison"),
            vec![("a".to_string(), Some("v1".to_string()))]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_complete_lister_preserves_pending_entry_across_retry_and_cancel() -> Result<()> {
        let ctx = OperationContext::new();

        let mut meta_a = MetadataBuilder::unknown();
        meta_a.version("v1");
        let entries = vec![
            oio::Entry::new("a", meta_a.build()),
            oio::Entry::new("b", MetadataBuilder::unknown().build()),
            oio::Entry::new("c", MetadataBuilder::unknown().build()),
            oio::Entry::new("d", MetadataBuilder::unknown().build()),
        ];

        let stat_actions = Arc::new(std::sync::Mutex::new(VecDeque::from([
            // "a": temporary stat failure, then succeeds as file
            UnknownStatAction::Return(Err(
                Error::new(ErrorKind::Unexpected, "transient").set_temporary()
            )),
            UnknownStatAction::Return(Ok(MetadataBuilder::file(42).build())),
            // "b": cancelled in flight, then succeeds as dir
            UnknownStatAction::Pending,
            UnknownStatAction::Return(Ok(MetadataBuilder::dir().build())),
            // "c": permanent failure must not block advancing to "d"
            UnknownStatAction::Return(Err(Error::new(ErrorKind::PermissionDenied, "denied"))),
            // "d": succeeds as file
            UnknownStatAction::Return(Ok(MetadataBuilder::file(7).build())),
        ])));
        let observed_stats = Arc::new(std::sync::Mutex::new(Vec::new()));

        let srv = Arc::new(UnknownEntryService {
            capability: Capability::new()
                .with_list(true)
                .with_list_with_versions(true)
                .with_stat(true)
                .with_stat_with_version(true),
            expected_path: "/",
            entries,
            stat_actions,
            observed_stats: observed_stats.clone(),
        }) as Servicer;
        let completed = CompleteLayer::new(Fallbacks::none()).apply_service(srv);
        let mut lister = completed.list_dyn(&ctx, "/", OpList::new())?;

        // 1. Temporary failure keeps "a" pending for the next call.
        let err = oio::List::next(&mut lister)
            .await
            .expect_err("first stat for a must fail temporarily");
        assert!(err.is_temporary());

        let entry_a = oio::List::next(&mut lister)
            .await?
            .expect("a must be retried instead of dropped");
        assert_eq!(entry_a.path(), "a");
        assert_eq!(entry_a.mode(), EntryMode::FILE);
        assert_eq!(entry_a.metadata().content_length(), 42);
        assert_eq!(entry_a.metadata().version(), Some("v1"));

        // 2. Dropping an in-flight next() future keeps "b" pending for retry.
        {
            let fut = oio::List::next(&mut lister);
            assert!(
                std::pin::pin!(fut)
                    .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                    .is_pending()
            );
        }

        let entry_b = oio::List::next(&mut lister)
            .await?
            .expect("b must survive in-flight cancellation");
        assert_eq!(entry_b.path(), "b/");
        assert_eq!(entry_b.mode(), EntryMode::DIR);

        // 3. Permanent error clears the pending entry so later calls advance to "d".
        let err = oio::List::next(&mut lister)
            .await
            .expect_err("c must report permanent stat error");
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(!err.is_temporary());

        let entry_d = oio::List::next(&mut lister)
            .await?
            .expect("lister must advance to d after permanent error");
        assert_eq!(entry_d.path(), "d");
        assert_eq!(entry_d.mode(), EntryMode::FILE);
        assert_eq!(entry_d.metadata().content_length(), 7);

        assert!(oio::List::next(&mut lister).await?.is_none());
        assert_eq!(
            *observed_stats.lock().expect("mutex must not poison"),
            vec![
                ("a".to_string(), Some("v1".to_string())),
                ("a".to_string(), Some("v1".to_string())),
                ("b".to_string(), None),
                ("b".to_string(), None),
                ("c".to_string(), None),
                ("d".to_string(), None),
            ]
        );

        Ok(())
    }
}

#[cfg(test)]
mod fallback_tests;
