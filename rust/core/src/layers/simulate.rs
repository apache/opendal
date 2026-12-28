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

use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;

mod glob;

use crate::raw::oio::Delete;
use crate::raw::oio::List;
use crate::raw::oio::PrefixLister;
use crate::raw::*;
use crate::*;

/// Simulate missing capabilities for a storage service.
///
/// The default `auto-simulate` Cargo feature applies this layer automatically
/// when you create an operator with [`Operator::new`]. To opt in per operator,
/// set `default-features = false` on your `opendal` or `opendal-core` dependency,
/// leave `auto-simulate` disabled, and add the layer with [`Operator::layer`].
///
/// # Examples
///
/// The memory service has no native glob listing. This example uses Tokio with
/// the `macros` and `rt` features.
///
/// ```
/// use opendal_core::layers::SimulateLayer;
/// use opendal_core::services::Memory;
/// use opendal_core::{Operator, Result};
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> Result<()> {
///     let op = Operator::new(Memory::default())?;
///     # #[cfg(not(feature = "auto-simulate"))]
///     # assert!(!op.info().capability().list_with_glob());
///     let op = op.layer(SimulateLayer::default());
///
///     assert!(op.info().capability().list_with_glob());
///     op.write("reports/summary.txt", "summary").await?;
///     let entries = op.list_with("reports/").glob("*.txt").await?;
///     assert_eq!(entries[0].path(), "reports/summary.txt");
///     Ok(())
/// }
/// ```
#[derive(Debug, Clone)]
pub struct SimulateLayer {
    read_with_suffix: bool,
    list_recursive: bool,
    list_glob: bool,
    stat_dir: bool,
    delete_recursive: bool,
    root_only: bool,
}

impl Default for SimulateLayer {
    fn default() -> Self {
        Self {
            read_with_suffix: true,
            list_recursive: true,
            list_glob: true,
            stat_dir: true,
            delete_recursive: true,
            root_only: false,
        }
    }
}

impl SimulateLayer {
    // Native root protection also applies without optional simulations.
    pub(crate) fn protect_root(srv: Servicer) -> Servicer {
        if !srv.capability().delete_with_recursive() || srv.preserves_root_on_delete() {
            return srv;
        }
        Self {
            read_with_suffix: false,
            list_recursive: false,
            list_glob: false,
            stat_dir: false,
            delete_recursive: false,
            root_only: true,
        }
        .apply_service(srv)
    }

    /// Enable or disable suffix read simulation. Default: true.
    pub fn with_read_with_suffix(mut self, enabled: bool) -> Self {
        self.read_with_suffix = enabled;
        self
    }

    /// Enable or disable recursive list simulation. Default: true.
    pub fn with_list_recursive(mut self, enabled: bool) -> Self {
        self.list_recursive = enabled;
        self
    }

    /// Enable or disable glob list simulation. Default: true.
    ///
    /// Services that advertise native [`Capability::list_with_glob`] receive
    /// glob requests unchanged. Otherwise this simulation evaluates
    /// [`options::ListOptions::glob`] client-side by pruning unrelated
    /// directories or filtering an underlying listing. It skips leading literal
    /// directories and walks matching branches one at a time. When a pattern
    /// visits an entire subtree and the service supports recursive listing,
    /// the layer filters one recursive listing of that subtree. Requests with
    /// a start marker, versions, or deleted entries filter the underlying
    /// listing directly to preserve those options.
    pub fn with_list_glob(mut self, enabled: bool) -> Self {
        self.list_glob = enabled;
        self
    }

    /// Enable or disable directory stat via listing. Defaults to enabled.
    ///
    /// This layer uses a one-entry listing for an unconditional, unversioned
    /// directory stat when the inner service supports stat and list and its
    /// [`Hints::dir_stat`] is false.
    pub fn with_stat_dir(mut self, enabled: bool) -> Self {
        self.stat_dir = enabled;
        self
    }

    /// Enable or disable recursive delete simulation. Default: true.
    pub fn with_delete_recursive(mut self, enabled: bool) -> Self {
        self.delete_recursive = enabled;
        self
    }
}

impl Layer for SimulateLayer {
    fn apply_service(&self, srv: Servicer) -> Servicer {
        Arc::new(SimulateService {
            srv,
            config: self.clone(),
        })
    }
}

/// Service that applies capability simulation.
struct SimulateService {
    srv: Servicer,
    config: SimulateLayer,
}

impl Debug for SimulateService {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.srv.fmt(f)
    }
}

impl SimulateService {
    fn simulate_capability(config: &SimulateLayer, mut cap: Capability) -> Capability {
        if config.read_with_suffix && cap.read() && cap.stat() {
            cap = cap.with_read_with_suffix(true);
        }
        if config.list_recursive && cap.list() {
            cap = cap.with_list_with_recursive(true);
        }
        if config.list_glob && cap.list() {
            cap = cap.with_list_with_glob(true);
        }
        if config.delete_recursive && cap.list() && cap.delete() && cap.list_with_recursive() {
            cap = cap.with_delete_with_recursive(true);
        }
        cap
    }

    fn simulates_dir_stat(&self, capability: Capability, hints: Hints) -> bool {
        self.config.stat_dir && !hints.dir_stat() && capability.stat() && capability.list()
    }

    async fn simulate_stat(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpStat,
    ) -> Result<RpStat> {
        if path == "/" && args.version().is_none() {
            if args.is_conditional() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "stat conditions are not supported for a synthesized root",
                )
                .with_operation(Operation::Stat));
            }
            return Ok(RpStat::new(MetadataBuilder::dir().build()));
        }

        if !path.ends_with('/') {
            return self.srv.stat(ctx, path, args).await;
        }

        let capability = self.srv.capability();
        if args.version().is_none()
            && !args.is_conditional()
            && self.simulates_dir_stat(capability, self.srv.hints())
        {
            let mut lister = self.srv.list(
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
                Err(Error::new(
                    ErrorKind::NotFound,
                    "the directory is not found",
                ))
            };
        }

        let metadata = self.srv.stat(ctx, path, args).await?.into_metadata();
        if metadata.is_file() {
            return Err(Error::new(
                ErrorKind::NotFound,
                "stat expected a directory, but found a file",
            ));
        }
        Ok(RpStat::new(metadata))
    }

    fn simulate_list(
        srv: &Servicer,
        config: &SimulateLayer,
        ctx: &OperationContext,
        path: &str,
        args: OpList,
    ) -> Result<SimulateLister> {
        let cap = srv.capability();
        if args.glob().is_some() {
            if !cap.list() || cap.list_with_glob() || !config.list_glob {
                return srv.list(ctx, path, args).map(SimulateLister::Direct);
            }
            if args.resume_token().is_some() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot resume simulated glob listing",
                ));
            }
            return glob::simulate_list(srv, config, ctx, path, args).map(SimulateLister::Glob);
        }

        Self::simulate_list_without_glob(srv, config, ctx, path, args)
    }

    fn simulate_list_without_glob(
        srv: &Servicer,
        config: &SimulateLayer,
        ctx: &OperationContext,
        path: &str,
        args: OpList,
    ) -> Result<SimulateLister> {
        let cap = srv.capability();
        let lister = match (
            args.recursive(),
            cap.list_with_recursive(),
            config.list_recursive,
        ) {
            // Backend supports recursive list, forward directly.
            (_, true, _) => {
                let p = srv.list(ctx, path, args)?;
                SimulateLister::Direct(p)
            }
            // Simulate recursive via flat list when enabled.
            (true, false, true) => {
                if args.resume_token().is_some() {
                    return Err(Error::new(
                        ErrorKind::Unsupported,
                        "cannot resume simulated recursive listing",
                    ));
                }
                let directory = if path.ends_with('/') {
                    path
                } else {
                    get_parent(path)
                };
                let lister = ServicerFlatLister::new(ctx.clone(), srv.clone(), directory, args);
                if directory == path {
                    SimulateLister::Flat(lister)
                } else {
                    SimulateLister::PrefixFlat(PrefixLister::new(lister, path))
                }
            }
            // Recursive requested but simulation disabled; rely on backend and propagate errors.
            (true, false, false) => {
                let p = srv.list(ctx, path, args)?;
                SimulateLister::Direct(p)
            }
            (false, false, _) => {
                if path.ends_with('/') {
                    let p = srv.list(ctx, path, args)?;
                    SimulateLister::Direct(p)
                } else {
                    let parent = get_parent(path);
                    // Let an inner CompleteLayer skip unrelated entries before stat.
                    // A bare service still needs the outer filter.
                    let p = srv.list(ctx, parent, args.with_prefix(path))?;
                    let p = PrefixLister::new(p, path);
                    SimulateLister::Prefix(p)
                }
            }
        };

        Ok(lister)
    }
}

impl Service for SimulateService {
    type Reader = SimulateReader;
    type Writer = oio::Writer;
    type Lister = SimulateLister;
    type Deleter = SimulateDeleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.srv.info()
    }

    fn capability(&self) -> Capability {
        Self::simulate_capability(&self.config, self.srv.capability())
    }

    fn hints(&self) -> Hints {
        let hints = self.srv.hints();
        if self.simulates_dir_stat(self.srv.capability(), hints) {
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
        self.srv.create_dir(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let capability = self.srv.capability();
        // A length hint can resolve a suffix even when the service has no stat.
        let simulate_read_with_suffix =
            self.config.read_with_suffix && capability.read() && !capability.read_with_suffix();
        let reader = self.srv.read(ctx, path, args.clone())?;
        let reader = SimulateReader::new(
            ctx.clone(),
            self.srv.clone(),
            path.to_string(),
            args,
            reader,
            simulate_read_with_suffix,
        );
        Ok(reader)
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.srv.write(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.srv.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.srv.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.srv.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.srv.restore(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        if self.config.root_only {
            return self.srv.stat(ctx, path, args).await;
        }
        self.simulate_stat(ctx, path, args).await
    }

    fn preserves_root_on_delete(&self) -> bool {
        true
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        let deleter = self.srv.delete(ctx)?;
        Ok(SimulateDeleter::new(
            ctx.clone(),
            self.srv.clone(),
            self.config.clone(),
            deleter,
        ))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        if self.config.root_only {
            return self.srv.list(ctx, path, args).map(SimulateLister::Direct);
        }
        Self::simulate_list(&self.srv, &self.config, ctx, path, args)
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        if !self.config.root_only
            && let PresignOperation::Read(range, _) = args.operation()
            && range.is_suffix()
            && !self.srv.capability().read_with_suffix()
        {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "presigned suffix reads require native suffix support",
            )
            .with_operation(Operation::Presign));
        }
        self.srv.presign(ctx, path, args).await
    }
}

enum SimulateLister {
    Direct(oio::Lister),
    Flat(ServicerFlatLister),
    Prefix(PrefixLister<oio::Lister>),
    PrefixFlat(PrefixLister<ServicerFlatLister>),
    Glob(glob::GlobLister),
}

impl SimulateLister {
    fn into_oio_lister(self) -> oio::Lister {
        match self {
            Self::Direct(lister) => lister,
            other => Box::new(other),
        }
    }
}

impl oio::List for SimulateLister {
    fn resume_token(&self) -> Result<Option<String>> {
        match self {
            Self::Direct(lister) => lister.resume_token(),
            Self::Prefix(lister) => lister.resume_token(),
            _ => Err(Error::new(
                ErrorKind::Unsupported,
                "cannot resume simulated traversal",
            )),
        }
    }

    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        match self {
            Self::Direct(lister) => lister.next().await,
            Self::Flat(lister) => lister.next().await,
            Self::Prefix(lister) => lister.next().await,
            Self::PrefixFlat(lister) => lister.next().await,
            Self::Glob(lister) => lister.next().await,
        }
    }
}

struct SimulateReader {
    ctx: OperationContext,
    srv: Servicer,
    path: String,
    args: OpRead,
    inner: oio::Reader,
    simulate_read_with_suffix: bool,
}

impl SimulateReader {
    fn new(
        ctx: OperationContext,
        srv: Servicer,
        path: String,
        args: OpRead,
        inner: oio::Reader,
        simulate_read_with_suffix: bool,
    ) -> Self {
        Self {
            ctx,
            srv,
            path,
            args,
            inner,
            simulate_read_with_suffix,
        }
    }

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
        F: Future<Output = Result<(RpRead, T)>>,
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

impl oio::Read for SimulateReader {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        if self.simulate_read_with_suffix
            && matches!(range, BytesRange::Suffix { size } if size > 0)
        {
            if self.args.content_length_hint().is_none() {
                self.check_stat_for_suffix()?;
            }
            return Ok(());
        }
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        match range {
            BytesRange::Suffix { size } if self.simulate_read_with_suffix => {
                self.read_suffix(size, |range| self.inner.open(range)).await
            }
            _ => self.inner.open(range).await,
        }
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        match range {
            BytesRange::Suffix { size } if self.simulate_read_with_suffix => {
                self.read_suffix(size, |range| self.inner.read(range)).await
            }
            _ => self.inner.read(range).await,
        }
    }
}

// A signing failure can also be PermissionDenied, but the storage service
// did not deny access to the directory. Propagate it to the caller.
fn is_directory_permission_denied(error: &Error) -> bool {
    error.kind() == ErrorKind::PermissionDenied && !error.is_request_signing_failure()
}

/// A directory waiting to be listed.
///
/// The initial directory comes from the caller and has not been validated yet.
/// `oio::Entry` rejects paths whose metadata exceeds the compact block limit,
/// so materialize it only after listing succeeds and produces entries.
enum PendingDir {
    Initial(String),
    Discovered(oio::Entry),
}

impl PendingDir {
    fn path(&self) -> &str {
        match self {
            PendingDir::Initial(path) => path,
            PendingDir::Discovered(entry) => entry.path(),
        }
    }

    fn is_discovered(&self) -> bool {
        matches!(self, PendingDir::Discovered(_))
    }

    fn try_into_entry(self) -> Result<oio::Entry> {
        match self {
            PendingDir::Initial(path) => {
                // `oio::Entry` stores `path` inside a `CompactValues` block
                // bounded by `u16::MAX` bytes (2-byte bitmap + 2-byte offset + path).
                let encoded_len = 2 * size_of::<u16>() + path.len();
                if encoded_len > u16::MAX as usize {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "directory path exceeds compact entry metadata limit",
                    ));
                }
                Ok(oio::Entry::with(path, MetadataBuilder::dir().build()))
            }
            PendingDir::Discovered(entry) => Ok(entry),
        }
    }
}

// Keep the lister in `next_dir` until its first entry arrives so cancelling
// `ServicerFlatLister::next` cannot detach the lister from its directory.
enum NextDir {
    Directory(PendingDir),
    Listing(PendingDir, oio::Lister),
}

struct ActiveLister {
    entry: oio::Entry,
    lister: oio::Lister,
    discovered: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FlatTraversal {
    List,
    DeleteDirectories,
    DeleteExplicitMarkers,
}

struct ServicerFlatLister {
    ctx: OperationContext,
    srv: Servicer,
    directory_args: OpList,
    start_after: Option<String>,
    traversal: FlatTraversal,
    next_dir: Option<NextDir>,
    active_lister: Vec<ActiveLister>,
}

impl ServicerFlatLister {
    fn new(ctx: OperationContext, srv: Servicer, path: &str, args: OpList) -> Self {
        let initial_path = if path.is_empty() {
            "/".to_string()
        } else {
            path.to_string()
        };
        Self {
            ctx,
            srv,
            directory_args: options::ListOptions {
                versions: args.versions(),
                deleted: args.deleted(),
                ..Default::default()
            }
            .into(),
            start_after: args.start_after().map(str::to_owned),
            traversal: FlatTraversal::List,
            next_dir: Some(NextDir::Directory(PendingDir::Initial(initial_path))),
            active_lister: vec![],
        }
    }

    async fn next_entry(&mut self) -> Result<Option<oio::Entry>> {
        loop {
            if matches!(self.next_dir.as_ref(), Some(NextDir::Directory(_))) {
                let Some(NextDir::Directory(de)) = self.next_dir.take() else {
                    unreachable!("next_dir must contain a directory")
                };
                let lister = match self
                    .srv
                    .list(&self.ctx, de.path(), self.directory_args.clone())
                {
                    Ok(v) => v,
                    Err(e)
                        if self.traversal == FlatTraversal::List
                            && de.is_discovered()
                            && is_directory_permission_denied(&e) =>
                    {
                        log::warn!(
                            "ServicerFlatLister skipping directory due to permission denied: {}",
                            de.path()
                        );
                        continue;
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        log::warn!(
                            "ServicerFlatLister skipping directory due to not found during listing: {}",
                            de.path()
                        );
                        continue;
                    }
                    Err(e) => {
                        self.next_dir = Some(NextDir::Directory(de));
                        return Err(e);
                    }
                };
                self.next_dir = Some(NextDir::Listing(de, lister));
            }

            if matches!(self.next_dir.as_ref(), Some(NextDir::Listing(..))) {
                let first = {
                    let Some(NextDir::Listing(_, lister)) = self.next_dir.as_mut() else {
                        unreachable!("next_dir must contain a lister")
                    };
                    lister.next().await
                };

                let Some(NextDir::Listing(de, lister)) = self.next_dir.take() else {
                    unreachable!("next_dir must contain a lister")
                };
                let first = match first {
                    Ok(v) => v,
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        log::warn!(
                            "ServicerFlatLister skipping directory due to not found during listing: {}",
                            de.path()
                        );
                        continue;
                    }
                    Err(e)
                        if self.traversal == FlatTraversal::List
                            && de.is_discovered()
                            && is_directory_permission_denied(&e) =>
                    {
                        log::warn!(
                            "ServicerFlatLister skipping directory due to permission denied during listing: {}",
                            de.path()
                        );
                        continue;
                    }
                    Err(e) => {
                        // No entry has been yielded from this lister, so restart
                        // the directory when the caller retries after an error.
                        self.next_dir = Some(NextDir::Directory(de));
                        return Err(e);
                    }
                };

                let v = match first {
                    Some(v) => v,
                    // A non-recursive listing may omit the self-entry of an
                    // empty directory. Yield the exhausted directory in
                    // post-order only if a parent listing established its existence.
                    None if de.is_discovered()
                        && self.traversal == FlatTraversal::DeleteExplicitMarkers =>
                    {
                        continue;
                    }
                    None if de.is_discovered() => return de.try_into_entry().map(Some),
                    None => return Ok(None),
                };

                let discovered = de.is_discovered();
                let de = de.try_into_entry()?;
                self.active_lister.push(ActiveLister {
                    entry: de.clone(),
                    lister,
                    discovered,
                });

                if v.mode().is_dir() {
                    if v.path() != de.path() {
                        self.next_dir = Some(NextDir::Directory(PendingDir::Discovered(v)));
                        continue;
                    }
                    if self.traversal == FlatTraversal::DeleteExplicitMarkers {
                        return Ok(Some(v));
                    }
                } else {
                    return Ok(Some(v));
                }
            }

            let active = match self.active_lister.last_mut() {
                Some(active) => active,
                None => return Ok(None),
            };

            match active.lister.next().await {
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    log::warn!(
                        "ServicerFlatLister skipping directory due to not found during recursive listing: {}",
                        active.entry.path()
                    );
                    let _ = self.active_lister.pop();
                    continue;
                }
                Err(e)
                    if self.traversal == FlatTraversal::List
                        && active.discovered
                        && is_directory_permission_denied(&e) =>
                {
                    log::warn!(
                        "ServicerFlatLister skipping directory due to permission denied during recursive listing: {}",
                        active.entry.path()
                    );
                    let _ = self.active_lister.pop();
                    continue;
                }
                Err(e) => return Err(e),
                Ok(Some(v)) if v.mode().is_dir() => {
                    if v.path() != active.entry.path() {
                        self.next_dir = Some(NextDir::Directory(PendingDir::Discovered(v)));
                        continue;
                    }
                    if self.traversal == FlatTraversal::DeleteExplicitMarkers {
                        return Ok(Some(v));
                    }
                }
                Ok(Some(v)) => return Ok(Some(v)),
                Ok(None) => {
                    let active = self
                        .active_lister
                        .pop()
                        .expect("the exhausted lister must still be active");
                    if self.traversal != FlatTraversal::DeleteExplicitMarkers {
                        return Ok(Some(active.entry));
                    }
                }
            }
        }
    }
}

impl oio::List for ServicerFlatLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        // Directories at or before the marker can still contain later entries.
        while let Some(entry) = self.next_entry().await? {
            if self
                .start_after
                .as_deref()
                .is_none_or(|start_after| entry.path() > start_after)
            {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }
}

/// Deleter wrapper that simulates recursive deletion.
struct SimulateDeleter {
    ctx: OperationContext,
    srv: Servicer,
    config: SimulateLayer,
    inner: oio::Deleter,
}

impl SimulateDeleter {
    fn new(
        ctx: OperationContext,
        srv: Servicer,
        config: SimulateLayer,
        inner: oio::Deleter,
    ) -> Self {
        Self {
            ctx,
            srv,
            config,
            inner,
        }
    }

    async fn simulate_delete_with_recursive(&mut self, path: &str, args: OpDelete) -> Result<()> {
        if !SimulateService::simulate_capability(&self.config, self.srv.capability())
            .delete_with_recursive()
        {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "recursive delete is not supported",
            ));
        }

        let mut lister = SimulateService::simulate_list(
            &self.srv,
            &self.config,
            &self.ctx,
            path,
            options::ListOptions {
                recursive: true,
                ..Default::default()
            }
            .into(),
        )?;

        let flat = match &mut lister {
            SimulateLister::Flat(flat) => Some(flat),
            SimulateLister::PrefixFlat(prefix) => Some(&mut prefix.lister),
            _ => None,
        };
        if let Some(flat) = flat {
            // Delimiter listings can synthesize directories. Only a self entry
            // proves a marker exists on stores with independent object names.
            flat.traversal = if self.srv.hints().file_and_dir_coexist()
                || self.srv.capability().delete_with_version()
            {
                FlatTraversal::DeleteExplicitMarkers
            } else {
                FlatTraversal::DeleteDirectories
            };
        }

        // Drain all pages before mutation. A recursive listing can return deep
        // keys without any parent entries, or directories before their children.
        let directory = path.trim_end_matches('/');
        let mut targets = Vec::new();
        while let Some(entry) = lister.next().await? {
            let key = entry.path();
            let in_tree = key
                .strip_prefix(directory)
                .is_some_and(|suffix| suffix.starts_with('/'));
            if key != "/" && (path == "/" || key == path || in_tree) {
                targets.push(entry.into_parts().0);
            }
        }
        drop(lister);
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

impl oio::Delete for SimulateDeleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        if args.recursive() {
            let cap = self.srv.capability();

            args.check_root(path, &cap)?;
            if cap.delete_with_recursive() {
                if path == "/" && !self.srv.preserves_root_on_delete() {
                    // Native recursive deletion removes its target. Finish all
                    // pages before mutating an offset-paginated directory.
                    let mut lister = self.srv.list(&self.ctx, path, OpList::default())?;
                    let mut children = Vec::new();
                    while let Some(entry) = lister.next().await? {
                        if entry.path() != "/" {
                            children.push(entry.into_parts().0);
                        }
                    }
                    drop(lister);
                    for child in children {
                        let opts = if child.ends_with('/') {
                            args.clone()
                        } else {
                            OpDelete::new()
                        };
                        self.inner.delete(&child, opts).await?;
                    }
                    return Ok(());
                }
                return self.inner.delete(path, args).await;
            }

            if self.config.delete_recursive {
                return self.simulate_delete_with_recursive(path, args).await;
            }
        }

        self.inner.delete(path, args).await
    }

    async fn close(&mut self) -> Result<()> {
        self.inner.close().await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::future::{Future, poll_fn};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;
    use std::time::Duration;

    use super::*;

    #[derive(Debug, Default)]
    struct MockService {
        capability: Capability,
        tree: Option<Arc<TreeState>>,
    }

    struct MockLister(bool);

    /// A directory tree for `TreeLister`, with one-shot listing faults.
    ///
    /// Temporary errors model a 503 or a dropped connection after `RetryLayer`
    /// has classified it. A pending first entry models cancellation while a
    /// directory is being opened.
    #[derive(Debug, Default)]
    struct TreeState {
        hints: Hints,
        /// Directory path to its children, as `(path, is_dir)`.
        tree: HashMap<String, Vec<(String, bool)>>,
        fail_first_list_on: Option<String>,
        fail_first_next_on: Option<String>,
        pending_once_on: Option<(String, usize)>,
        list_injected: Mutex<bool>,
        next_injected: Mutex<bool>,
        pending_injected: Mutex<bool>,
        /// Every path passed to `list`, so a test can assert on retries.
        listed: Mutex<Vec<String>>,
        /// Every path passed to `delete`, in order.
        deleted: Mutex<Vec<String>>,
    }

    impl TreeState {
        /// Claim a one-shot fault for `path`, if it is armed and unused.
        fn take_fault(&self, armed: &Option<String>, used: &Mutex<bool>, path: &str) -> bool {
            if armed.as_deref() != Some(path) {
                return false;
            }
            let mut used = used.lock().expect("mutex must not poison");
            let first_time = !*used;
            *used = true;
            first_time
        }

        fn take_pending_call(&self, path: &str) -> Option<usize> {
            let (target, call) = self.pending_once_on.as_ref()?;
            if target != path {
                return None;
            }
            let mut used = self.pending_injected.lock().expect("mutex must not poison");
            if *used {
                return None;
            }
            *used = true;
            Some(*call)
        }
    }

    struct TreeLister {
        entries: std::vec::IntoIter<(String, bool)>,
        fail_first: bool,
        pending_on_call: Option<usize>,
        next_calls: usize,
    }

    impl TreeLister {
        fn new(state: &Arc<TreeState>, path: &str) -> Self {
            Self {
                entries: state
                    .tree
                    .get(path)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter(),
                fail_first: state.take_fault(&state.fail_first_next_on, &state.next_injected, path),
                pending_on_call: state.take_pending_call(path),
                next_calls: 0,
            }
        }

        fn next_ready(&mut self) -> Result<Option<oio::Entry>> {
            if self.fail_first {
                self.fail_first = false;
                return Err(
                    Error::new(ErrorKind::Unexpected, "injected listing failure").set_temporary(),
                );
            }

            Ok(self.entries.next().map(|(path, is_dir)| {
                let meta = if is_dir {
                    MetadataBuilder::dir().build()
                } else {
                    MetadataBuilder::file(0).build()
                };
                oio::Entry::new(&path, meta)
            }))
        }
    }

    impl oio::List for TreeLister {
        async fn next(&mut self) -> Result<Option<oio::Entry>> {
            self.next_calls += 1;
            let mut pending = self.pending_on_call == Some(self.next_calls);
            if pending {
                self.pending_on_call = None;
            }
            poll_fn(move |cx| {
                if pending {
                    pending = false;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(self.next_ready())
                }
            })
            .await
        }
    }

    impl oio::List for MockLister {
        async fn next(&mut self) -> Result<Option<oio::Entry>> {
            if self.0 {
                return Ok(None);
            }
            self.0 = true;
            Ok(Some(oio::Entry::new(
                "parent/file",
                MetadataBuilder::file(0).build(),
            )))
        }
    }

    struct MockDeleter {
        state: Arc<TreeState>,
    }

    impl oio::Delete for MockDeleter {
        async fn delete(&mut self, path: &str, _: OpDelete) -> Result<()> {
            self.state
                .deleted
                .lock()
                .expect("mutex must not poison")
                .push(path.to_string());
            Ok(())
        }

        async fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    impl Service for MockService {
        type Reader = ();
        type Writer = ();
        type Lister = TwoWays<MockLister, TreeLister>;
        type Deleter = MockDeleter;
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("mock")
        }

        fn capability(&self) -> Capability {
            self.capability
        }

        fn hints(&self) -> Hints {
            self.tree
                .as_ref()
                .map_or_else(Hints::new, |state| state.hints)
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> Result<RpCreateDir> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }

        async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }

        fn read(&self, _ctx: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }

        fn write(&self, _ctx: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }

        fn delete(&self, _ctx: &OperationContext) -> Result<Self::Deleter> {
            let Some(state) = &self.tree else {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "operation is not supported",
                ));
            };
            Ok(MockDeleter {
                state: state.clone(),
            })
        }

        fn list(&self, _ctx: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
            if let Some(state) = &self.tree {
                state
                    .listed
                    .lock()
                    .expect("mutex must not poison")
                    .push(path.to_string());

                if state.take_fault(&state.fail_first_list_on, &state.list_injected, path) {
                    return Err(
                        Error::new(ErrorKind::Unexpected, "injected list failure").set_temporary()
                    );
                }

                return Ok(TwoWays::Two(TreeLister::new(state, path)));
            }
            if self.capability.list() {
                return Ok(TwoWays::One(MockLister(false)));
            }
            Err(Error::new(ErrorKind::Unsupported, "list is not supported"))
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> Result<RpRename> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            ))
        }
    }

    struct MockReader {
        observed_range: Arc<Mutex<Option<BytesRange>>>,
    }

    impl oio::Read for MockReader {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            *self.observed_range.lock().expect("mutex must not poison") = Some(range);
            Ok((
                RpRead::new({
                    let metadata = MetadataBuilder::file(0);
                    metadata.build()
                }),
                Box::new(Buffer::new()),
            ))
        }

        async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
            *self.observed_range.lock().expect("mutex must not poison") = Some(range);
            Ok((
                RpRead::new({
                    let metadata = MetadataBuilder::file(0);
                    metadata.build()
                }),
                Buffer::new(),
            ))
        }
    }

    #[test]
    fn suffix_read_capability() {
        let read = Capability::new().with_read(true);
        let read_and_stat = read.with_stat(true);
        for (capability, simulate, expected) in [
            (read, true, false),
            (read_and_stat, false, false),
            (read_and_stat, true, true),
            (read.with_read_with_suffix(true), false, true),
            (Capability::new().with_stat(true), true, false),
        ] {
            let srv = Arc::new(MockService {
                capability,
                ..Default::default()
            }) as Servicer;
            let srv = SimulateLayer::default()
                .with_read_with_suffix(simulate)
                .apply_service(srv);
            assert_eq!(srv.capability().read_with_suffix(), expected);
        }
    }

    #[tokio::test]
    async fn simulate_stat_dir_without_recursive_list() -> Result<()> {
        let capability = Capability::new()
            .with_stat(true)
            .with_list(true)
            .with_list_with_recursive(false);
        let srv = Arc::new(MockService {
            capability,
            ..Default::default()
        }) as Servicer;
        let srv = SimulateLayer::default().apply_service(srv);

        let metadata = srv
            .stat(&OperationContext::new(), "parent/", OpStat::default())
            .await?
            .into_metadata();

        assert_eq!(metadata.mode(), EntryMode::DIR);
        Ok(())
    }

    #[tokio::test]
    async fn versioned_stat_bypasses_simulated_directories() -> Result<()> {
        let srv = Arc::new(MockService {
            capability: Capability::new()
                .with_stat(true)
                .with_stat_with_version(true)
                .with_list(true),
            ..Default::default()
        }) as Servicer;
        let op = Operator::from_parts(OperationContext::new(), srv).layer(SimulateLayer::default());

        for path in ["/", "parent/"] {
            assert_eq!(op.stat(path).await?.mode(), EntryMode::DIR);
            let error = op.stat_with(path).version("version").await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Unsupported);
        }
        Ok(())
    }

    #[tokio::test]
    async fn simulated_traversals_cannot_resume() -> Result<()> {
        let srv = Arc::new(MockService {
            capability: Capability::new()
                .with_list(true)
                .with_list_with_resume_token(true),
            tree: Some(Arc::new(TreeState::default())),
        });
        let op =
            Operator::from_parts(OperationContext::default(), srv).layer(SimulateLayer::default());
        for request in [
            op.lister_with("/").recursive(true),
            op.lister_with("/").glob("**/*.txt"),
        ] {
            let err = request
                .resume_token("0:")
                .await
                .err()
                .expect("simulation must reject checkpoints");
            assert_eq!(err.kind(), ErrorKind::Unsupported);
        }
        for mut stream in [
            op.lister_with("/").recursive(true).await?,
            op.lister_with("/").glob("**/*.txt").await?,
        ] {
            assert_eq!(
                stream.resume_token().unwrap_err().kind(),
                ErrorKind::Unsupported
            );
            assert!(futures::StreamExt::next(&mut stream).await.is_none());
            assert_eq!(
                stream.resume_token().unwrap_err().kind(),
                ErrorKind::Unsupported
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn simulate_recursive_list_with_start_after() -> Result<()> {
        let srv = Arc::new(MockService {
            capability: Capability::new()
                .with_list(true)
                .with_list_with_start_after(true),
            tree: Some(Arc::new(TreeState {
                tree: HashMap::from([
                    ("/".into(), vec![("a/".into(), true), ("b".into(), false)]),
                    (
                        "a/".into(),
                        vec![
                            ("a/z".into(), false),
                            ("a/a".into(), false),
                            ("a/m".into(), false),
                        ],
                    ),
                ]),
                ..Default::default()
            })),
        });
        let op =
            Operator::from_parts(OperationContext::default(), srv).layer(SimulateLayer::default());

        let entries = op.list_with("/").recursive(true).start_after("a/m").await?;
        let paths: Vec<_> = entries.iter().map(Entry::path).collect();
        assert_eq!(paths, ["a/z", "b"]);

        let entries = op.list_with("a").recursive(true).start_after("a/m").await?;
        let paths: Vec<_> = entries.iter().map(Entry::path).collect();
        assert_eq!(paths, ["a/z"]);
        Ok(())
    }

    #[tokio::test]
    async fn simulate_reader_uses_content_length_hint_for_suffix() -> Result<()> {
        let observed_range = Arc::new(Mutex::new(None));
        let (_, args, _) = options::ReadOptions {
            content_length_hint: Some(42),
            ..Default::default()
        }
        .into();
        let reader = SimulateReader::new(
            OperationContext::new(),
            Arc::new(MockService {
                capability: Capability::default(),
                ..Default::default()
            }),
            "test".to_string(),
            args,
            Box::new(MockReader {
                observed_range: observed_range.clone(),
            }),
            true,
        );

        oio::Read::read(&reader, BytesRange::suffix(10)).await?;

        assert_eq!(
            *observed_range.lock().expect("mutex must not poison"),
            Some(BytesRange::new(32, Some(10)))
        );

        Ok(())
    }

    /// Recursively list a two-directory tree in which `a/` fails once.
    ///
    /// Returns the files yielded, how many errors surfaced, and every path
    /// that reached `list`.
    async fn list_tree_with_one_fault(state: Arc<TreeState>) -> (Vec<String>, u32, Vec<String>) {
        let srv = Arc::new(MockService {
            capability: Capability::new().with_list(true),
            tree: Some(state.clone()),
        }) as Servicer;

        let mut lister = ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new());

        // Drain it the way RetryLayer does: a temporary error is retried by
        // calling `next()` again on the same lister.
        let mut files = Vec::new();
        let mut errors = 0;
        loop {
            match oio::List::next(&mut lister).await {
                Ok(Some(entry)) => {
                    if entry.mode().is_file() {
                        files.push(entry.path().to_string());
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    assert!(err.is_temporary(), "injected error is temporary: {err}");
                    errors += 1;
                    assert!(errors <= 2, "the fault is injected once, not repeatedly");
                }
            }
        }
        files.sort();

        let listed = state.listed.lock().expect("mutex must not poison").clone();
        (files, errors, listed)
    }

    fn tree_with_two_dirs() -> HashMap<String, Vec<(String, bool)>> {
        // `oio::Entry` normalizes an empty path to "/", so the root is listed
        // under that name.
        HashMap::from([
            (
                "/".to_string(),
                vec![("a/".to_string(), true), ("b/".to_string(), true)],
            ),
            ("a/".to_string(), vec![("a/one.txt".to_string(), false)]),
            ("b/".to_string(), vec![("b/two.txt".to_string(), false)]),
        ])
    }

    #[tokio::test]
    async fn servicer_flat_lister_preserves_a_directory_when_cancelled() {
        let state = Arc::new(TreeState {
            tree: tree_with_two_dirs(),
            pending_once_on: Some(("a/".to_string(), 1)),
            ..Default::default()
        });
        let srv = Arc::new(MockService {
            capability: Capability::new().with_list(true),
            tree: Some(state),
        }) as Servicer;
        let mut lister = ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new());

        let mut next = Box::pin(oio::List::next(&mut lister));
        poll_fn(|cx| {
            assert!(
                next.as_mut().poll(cx).is_pending(),
                "the injected pending point must be reached"
            );
            Poll::Ready(())
        })
        .await;
        drop(next);

        let mut paths = Vec::new();
        while let Some(entry) = oio::List::next(&mut lister)
            .await
            .expect("listing must succeed")
        {
            paths.push(entry.path().to_string());
        }
        assert_eq!(paths, ["a/one.txt", "a/", "b/two.txt", "b/", "/"]);
    }

    #[tokio::test]
    async fn servicer_flat_lister_preserves_an_active_directory_when_cancelled() {
        let state = Arc::new(TreeState {
            tree: HashMap::from([
                ("/".to_string(), vec![("a/".to_string(), true)]),
                (
                    "a/".to_string(),
                    vec![("a/file".to_string(), false), ("a/sub/".to_string(), true)],
                ),
                (
                    "a/sub/".to_string(),
                    vec![("a/sub/file2".to_string(), false)],
                ),
            ]),
            pending_once_on: Some(("a/sub/".to_string(), 2)),
            ..Default::default()
        });
        let srv = Arc::new(MockService {
            capability: Capability::new().with_list(true),
            tree: Some(state),
        }) as Servicer;
        let mut lister = ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new());

        let mut paths = Vec::new();
        while paths.last().map(String::as_str) != Some("a/sub/file2") {
            let entry = oio::List::next(&mut lister)
                .await
                .expect("listing must succeed")
                .expect("the nested file must be reached");
            paths.push(entry.path().to_string());
        }

        let mut next = Box::pin(oio::List::next(&mut lister));
        poll_fn(|cx| {
            assert!(
                next.as_mut().poll(cx).is_pending(),
                "the injected pending point must be reached"
            );
            Poll::Ready(())
        })
        .await;
        drop(next);

        while let Some(entry) = oio::List::next(&mut lister)
            .await
            .expect("listing must succeed")
        {
            paths.push(entry.path().to_string());
        }
        assert_eq!(paths, ["a/file", "a/sub/file2", "a/sub/", "a/", "/"]);
    }

    /// The directory is lost when its first `next()` fails.
    #[tokio::test]
    async fn servicer_flat_lister_retries_a_directory_whose_first_entry_failed() {
        let state = Arc::new(TreeState {
            tree: tree_with_two_dirs(),
            fail_first_next_on: Some("a/".to_string()),
            ..Default::default()
        });

        let (files, errors, listed) = list_tree_with_one_fault(state).await;

        assert_eq!(
            errors, 1,
            "the injected fault must surface; listed {listed:?}"
        );
        assert_eq!(
            files,
            vec!["a/one.txt".to_string(), "b/two.txt".to_string()],
            "the directory that failed must be listed again, not skipped"
        );
        assert_eq!(
            listed.iter().filter(|path| path.as_str() == "a/").count(),
            2,
            "a/ must be requested again after the temporary error; listed {listed:?}"
        );
    }

    /// The same loss happens one step earlier, when `list` itself fails.
    #[tokio::test]
    async fn servicer_flat_lister_retries_a_directory_whose_list_failed() {
        let state = Arc::new(TreeState {
            tree: tree_with_two_dirs(),
            fail_first_list_on: Some("a/".to_string()),
            ..Default::default()
        });

        let (files, errors, listed) = list_tree_with_one_fault(state).await;

        assert_eq!(
            errors, 1,
            "the injected fault must surface; listed {listed:?}"
        );
        assert_eq!(
            files,
            vec!["a/one.txt".to_string(), "b/two.txt".to_string()],
            "the directory that failed must be listed again, not skipped"
        );
        assert_eq!(
            listed.iter().filter(|path| path.as_str() == "a/").count(),
            2,
            "a/ must be requested again after the temporary error; listed {listed:?}"
        );
    }

    /// The same loss, but two levels down, where the restored `next_dir` has to
    /// coexist with a non-empty `active_lister` stack.
    ///
    /// The flat cases above fail a directory while only the root's lister is on
    /// the stack. Here `/` and `a/` are both open when `a/b/` fails, so a lost
    /// entry would be masked by the parent resuming instead: the listing would
    /// pop back to `/`, move on to `c/`, and return `Ok` without `deep.txt`.
    #[tokio::test]
    async fn servicer_flat_lister_retries_a_nested_directory() {
        let state = Arc::new(TreeState {
            tree: HashMap::from([
                (
                    "/".to_string(),
                    vec![("a/".to_string(), true), ("c/".to_string(), true)],
                ),
                ("a/".to_string(), vec![("a/b/".to_string(), true)]),
                (
                    "a/b/".to_string(),
                    vec![("a/b/deep.txt".to_string(), false)],
                ),
                ("c/".to_string(), vec![("c/two.txt".to_string(), false)]),
            ]),
            fail_first_next_on: Some("a/b/".to_string()),
            ..Default::default()
        });

        let (files, errors, listed) = list_tree_with_one_fault(state).await;

        assert_eq!(
            errors, 1,
            "the injected fault must surface; listed {listed:?}"
        );
        assert_eq!(
            files,
            vec!["a/b/deep.txt".to_string(), "c/two.txt".to_string()],
            "the nested directory must be listed again, not skipped by the parent"
        );
        assert_eq!(
            listed.iter().filter(|path| path.as_str() == "a/b/").count(),
            2,
            "a/b/ must be requested again after the temporary error; listed {listed:?}"
        );
    }

    /// A permanent error must still end the listing rather than lose entries
    /// silently, so the restored `next_dir` cannot mask a real failure.
    #[tokio::test]
    async fn servicer_flat_lister_reports_a_directory_that_keeps_failing() {
        let state = Arc::new(TreeState {
            tree: tree_with_two_dirs(),
            fail_first_next_on: Some("a/".to_string()),
            ..Default::default()
        });
        let srv = Arc::new(MockService {
            capability: Capability::new().with_list(true),
            tree: Some(state.clone()),
        }) as Servicer;

        let mut lister = ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new());

        // Walk until the fault, then stop: a caller that does not retry must
        // see the error instead of a short, successful listing.
        let mut saw_error = false;
        for _ in 0..8 {
            if let Err(err) = oio::List::next(&mut lister).await {
                assert!(err.is_temporary());
                saw_error = true;
                break;
            }
        }
        assert!(
            saw_error,
            "the error must reach a caller that does not retry"
        );
    }

    /// A non-recursive listing can omit the self-entry of an empty directory.
    /// The flat lister must still yield that directory, in post-order.
    #[tokio::test]
    async fn servicer_flat_lister_yields_an_empty_subdirectory() -> Result<()> {
        let srv = Arc::new(MockService {
            capability: Capability::new().with_list(true),
            tree: Some(Arc::new(TreeState {
                tree: HashMap::from([(
                    "/".to_string(),
                    vec![
                        ("a/one.txt".to_string(), false),
                        ("empty/".to_string(), true),
                    ],
                )]),
                ..Default::default()
            })),
        }) as Servicer;
        let mut lister = ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new());

        let mut paths = Vec::new();
        while let Some(entry) = oio::List::next(&mut lister).await? {
            paths.push(entry.path().to_string());
        }

        assert_eq!(paths, ["a/one.txt", "empty/", "/"]);
        Ok(())
    }

    /// A non-recursive listing can emit a self-entry for an empty directory.
    /// The flat lister must still yield that directory exactly once, in
    /// post-order.
    #[tokio::test]
    async fn servicer_flat_lister_does_not_duplicate_empty_subdirectory_self_entry() -> Result<()> {
        let srv = Arc::new(MockService {
            capability: Capability::new().with_list(true),
            tree: Some(Arc::new(TreeState {
                tree: HashMap::from([
                    (
                        "/".to_string(),
                        vec![
                            ("a/one.txt".to_string(), false),
                            ("empty/".to_string(), true),
                        ],
                    ),
                    ("empty/".to_string(), vec![("empty/".to_string(), true)]),
                ]),
                ..Default::default()
            })),
        }) as Servicer;
        let mut lister = ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new());

        let mut paths = Vec::new();
        while let Some(entry) = oio::List::next(&mut lister).await? {
            paths.push(entry.path().to_string());
        }

        assert_eq!(paths, ["a/one.txt", "empty/", "/"]);
        Ok(())
    }

    /// An empty or missing top-level prefix must list as empty instead of
    /// yielding the prefix directory itself.
    #[tokio::test]
    async fn servicer_flat_lister_keeps_an_empty_top_level_prefix_empty() -> Result<()> {
        for prefix in ["missing/", "empty/"] {
            let srv = Arc::new(MockService {
                capability: Capability::new().with_list(true),
                tree: Some(Arc::new(TreeState {
                    tree: HashMap::from([("empty/".to_string(), vec![])]),
                    ..Default::default()
                })),
            }) as Servicer;
            let mut lister =
                ServicerFlatLister::new(OperationContext::new(), srv, prefix, OpList::new());

            assert!(
                oio::List::next(&mut lister).await?.is_none(),
                "the top-level prefix {prefix} must not be yielded"
            );
        }
        Ok(())
    }

    /// A caller-supplied path at or above the 64 KiB compact metadata block
    /// limit must not panic in `ServicerFlatLister::new` before reaching the
    /// underlying service.
    #[tokio::test]
    async fn servicer_flat_lister_handles_oversized_caller_path() -> Result<()> {
        let oversized_dir = format!("{}/", "a".repeat(u16::MAX as usize));
        let oversized_prefix = format!("{oversized_dir}child");

        // Empty listing for both an oversized directory and an oversized prefix
        // must complete cleanly without panicking.
        for path in [&oversized_dir, &oversized_prefix] {
            let state = Arc::new(TreeState::default());
            let srv = Arc::new(MockService {
                capability: Capability::new().with_list(true),
                tree: Some(state.clone()),
            }) as Servicer;
            let op =
                Operator::from_parts(OperationContext::new(), srv).layer(SimulateLayer::default());

            let entries = op.list_with(path).recursive(true).await?;
            assert!(entries.is_empty());
            assert_eq!(
                state
                    .listed
                    .lock()
                    .expect("mutex must not poison")
                    .as_slice(),
                std::slice::from_ref(&oversized_dir)
            );
        }

        // A backend error for the oversized directory must propagate cleanly.
        let state = Arc::new(TreeState {
            fail_first_list_on: Some(oversized_dir.clone()),
            ..Default::default()
        });
        let srv = Arc::new(MockService {
            capability: Capability::new().with_list(true),
            tree: Some(state),
        }) as Servicer;
        let mut lister =
            ServicerFlatLister::new(OperationContext::new(), srv, &oversized_dir, OpList::new());
        let err = oio::List::next(&mut lister)
            .await
            .expect_err("backend listing error must propagate");
        assert_eq!(err.kind(), ErrorKind::Unexpected);

        // Even if a backend returns entries under an oversized directory path,
        // materializing the top-level directory must return an error instead of
        // panicking.
        let state = Arc::new(TreeState {
            tree: HashMap::from([(
                oversized_dir.clone(),
                vec![("child.txt".to_string(), false)],
            )]),
            ..Default::default()
        });
        let srv = Arc::new(MockService {
            capability: Capability::new().with_list(true),
            tree: Some(state),
        }) as Servicer;
        let mut lister =
            ServicerFlatLister::new(OperationContext::new(), srv, &oversized_dir, OpList::new());
        let err = oio::List::next(&mut lister)
            .await
            .expect_err("oversized directory entry must fail cleanly");
        assert_eq!(err.kind(), ErrorKind::Unexpected);

        Ok(())
    }

    #[tokio::test]
    async fn native_recursive_delete_keeps_root_and_requires_list_only_for_root() -> Result<()> {
        let state = Arc::new(TreeState {
            tree: HashMap::from([(
                "/".to_owned(),
                vec![
                    ("/".to_owned(), true),
                    ("d".to_owned(), false),
                    ("d/".to_owned(), true),
                    ("d-foo".to_owned(), false),
                ],
            )]),
            ..Default::default()
        });
        let capability = Capability::new()
            .with_delete(true)
            .with_delete_with_recursive(true);
        let service = |capability| {
            Arc::new(MockService {
                capability,
                tree: Some(state.clone()),
            }) as Servicer
        };
        let op = Operator::from_parts(OperationContext::default(), service(capability));
        let err = op.delete_with("/").recursive(true).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        op.delete_with("named").recursive(true).await?;
        assert!(state.listed.lock().unwrap().is_empty());
        assert_eq!(*state.deleted.lock().unwrap(), ["named"]);

        let op = Operator::from_parts(
            OperationContext::default().with_executor(crate::test_executor()),
            service(capability.with_list(true)),
        )
        .layer(SimulateLayer::default().with_list_recursive(false));
        op.delete_with(".").recursive(true).await?;
        assert_eq!(*state.listed.lock().unwrap(), ["/"]);
        assert_eq!(
            *state.deleted.lock().unwrap(),
            ["named", "d", "d/", "d-foo"]
        );

        state.deleted.lock().unwrap().clear();
        // Consume the initial deleter so the root uses a fresh concurrent task.
        let mut deleter = op.deleter_with().concurrent(2).await?;
        deleter.delete("first").await?;
        deleter
            .delete((
                "/".to_owned(),
                options::DeleteOptions {
                    recursive: true,
                    ..Default::default()
                },
            ))
            .await?;
        deleter.close().await?;
        let mut deleted = state.deleted.lock().unwrap().clone();
        deleted.sort();
        assert_eq!(deleted, ["d", "d-foo", "d/", "first"]);
        Ok(())
    }

    #[tokio::test]
    async fn raw_recursive_root_delete_rejects_selectors_before_listing() -> Result<()> {
        let state = Arc::new(TreeState {
            tree: HashMap::from([("/".into(), vec![("top".into(), false)])]),
            ..Default::default()
        });
        for native in [false, true] {
            let srv = Arc::new(MockService {
                capability: Capability::new()
                    .with_list(true)
                    .with_delete(true)
                    .with_delete_with_recursive(native)
                    .with_delete_with_version(true)
                    .with_delete_with_if_match(true),
                tree: Some(state.clone()),
            });
            let op = Operator::from_parts(OperationContext::default(), srv)
                .layer(SimulateLayer::default());
            let mut deleter = op.service().delete(op.context())?;
            for opts in [
                options::DeleteOptions {
                    recursive: true,
                    version: Some("root-v".into()),
                    ..Default::default()
                },
                options::DeleteOptions {
                    recursive: true,
                    if_match: Some("root-tag".into()),
                    ..Default::default()
                },
            ] {
                let args = OpDelete::from_options(&op.info().capability(), opts)?;
                let err = deleter.delete("/", args).await.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Unsupported);
            }
            deleter.close().await?;
            assert!(state.listed.lock().unwrap().is_empty());
            assert!(state.deleted.lock().unwrap().is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn simulate_root_delete_removes_discovered_directories_once() -> Result<()> {
        for (direct, concurrent) in [(false, 1), (false, 2), (true, 1), (true, 2)] {
            let state = Arc::new(TreeState {
                tree: HashMap::from([
                    ("/".into(), {
                        let mut entries = vec![
                            ("empty/".into(), true),
                            ("empty".into(), false),
                            ("marker/".into(), true),
                            ("data/".into(), true),
                        ];
                        if direct {
                            entries.extend([
                                ("marker/file".into(), false),
                                ("marker/".into(), true),
                                ("data/empty/".into(), true),
                            ]);
                        }
                        entries
                    }),
                    (
                        "marker/".into(),
                        vec![("marker/".into(), true), ("marker/file".into(), false)],
                    ),
                    ("data/".into(), vec![("data/empty/".into(), true)]),
                ]),
                ..Default::default()
            });
            let srv = Arc::new(MockService {
                capability: Capability::new()
                    .with_list(true)
                    .with_list_with_recursive(direct)
                    .with_delete(true),
                tree: Some(state.clone()),
            });
            let op = Operator::from_parts(
                OperationContext::default().with_executor(crate::test_executor()),
                srv,
            )
            .layer(SimulateLayer::default());
            op.delete_with("missing/").recursive(true).await?;
            let mut deleter = op.deleter_with().concurrent(concurrent).await?;
            deleter
                .delete((
                    "/".to_owned(),
                    options::DeleteOptions {
                        recursive: true,
                        ..Default::default()
                    },
                ))
                .await?;
            deleter.close().await?;
            assert_eq!(
                *state.deleted.lock().unwrap(),
                [
                    "marker/file",
                    "marker/",
                    "empty/",
                    "empty",
                    "data/empty/",
                    "data/"
                ]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn simulate_root_delete_propagates_child_listing_failure() -> Result<()> {
        for direct in [false, true] {
            let state = Arc::new(TreeState {
                tree: HashMap::from([("/".into(), vec![("empty/".into(), true)])]),
                fail_first_next_on: Some(if direct { "/" } else { "empty/" }.into()),
                ..Default::default()
            });
            let srv = Arc::new(MockService {
                capability: Capability::new()
                    .with_list(true)
                    .with_list_with_recursive(direct)
                    .with_delete(true),
                tree: Some(state.clone()),
            });
            let op = Operator::from_parts(OperationContext::default(), srv)
                .layer(SimulateLayer::default());
            let err = op.delete_with("/").recursive(true).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(state.deleted.lock().unwrap().is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn simulate_root_delete_only_removes_explicit_object_markers() -> Result<()> {
        for (coexist, versioned, direct) in [
            (false, true, true),
            (true, false, true),
            (true, true, true),
            (false, true, false),
            (true, false, false),
            (true, true, false),
        ] {
            let state = Arc::new(TreeState {
                hints: Hints::new().with_file_and_dir_coexist(coexist),
                tree: HashMap::from([
                    (
                        "/".into(),
                        if direct {
                            vec![
                                ("implicit/file".into(), false),
                                ("explicit/".into(), true),
                                ("explicit/file".into(), false),
                            ]
                        } else {
                            vec![("implicit/".into(), true), ("explicit/".into(), true)]
                        },
                    ),
                    ("implicit/".into(), vec![("implicit/file".into(), false)]),
                    (
                        "explicit/".into(),
                        vec![("explicit/".into(), true), ("explicit/file".into(), false)],
                    ),
                ]),
                ..Default::default()
            });
            let srv = Arc::new(MockService {
                capability: Capability::new()
                    .with_list(true)
                    .with_list_with_recursive(direct)
                    .with_delete(true)
                    .with_delete_with_version(versioned),
                tree: Some(state.clone()),
            });
            let op = Operator::from_parts(OperationContext::default(), srv)
                .layer(SimulateLayer::default());
            op.delete_with("/").recursive(true).await?;
            assert_eq!(
                *state.deleted.lock().unwrap(),
                ["implicit/file", "explicit/file", "explicit/"]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn simulate_recursive_delete_only_submits_listed_targets() -> Result<()> {
        for (target, listed, expected) in [
            (
                "d",
                vec!["d", "d-foo", "d/", "d/a", "d0/a"],
                vec!["d/a", "d/", "d"],
            ),
            ("d/", vec!["d/", "d/a"], vec!["d/a", "d/"]),
            ("d", vec!["d/a", "d0/a"], vec!["d/a"]),
            ("d", vec!["dd/a"], vec![]),
            ("/", vec!["/", "d", "d/a", "d0/a"], vec!["d0/a", "d/a", "d"]),
        ] {
            let entries = listed
                .into_iter()
                .map(|key| (key.to_owned(), key.ends_with('/')))
                .collect();
            let state = Arc::new(TreeState {
                tree: HashMap::from([(target.to_owned(), entries)]),
                ..Default::default()
            });
            let srv = Arc::new(MockService {
                capability: Capability::new()
                    .with_list(true)
                    .with_list_with_recursive(true)
                    .with_delete(true),
                tree: Some(state.clone()),
            });
            let op = Operator::from_parts(OperationContext::default(), srv)
                .layer(SimulateLayer::default());
            op.delete_with(target).recursive(true).await?;
            assert_eq!(
                *state.deleted.lock().expect("mutex must not poison"),
                expected
            );
        }
        Ok(())
    }

    /// Simulated recursive delete must remove an empty subdirectory before it
    /// removes the parent directory.
    #[tokio::test]
    async fn simulate_recursive_delete_removes_empty_subdirectories() -> Result<()> {
        let state = Arc::new(TreeState {
            tree: HashMap::from([
                ("/".to_string(), vec![("data/".to_string(), true)]),
                (
                    "data/".to_string(),
                    vec![
                        ("data/empty/".to_string(), true),
                        ("data/file.txt".to_string(), false),
                        ("data/nested/".to_string(), true),
                    ],
                ),
                (
                    "data/nested/".to_string(),
                    vec![("data/nested/deep.txt".to_string(), false)],
                ),
            ]),
            ..Default::default()
        });
        let srv = Arc::new(MockService {
            capability: Capability::new()
                .with_list(true)
                .with_delete(true)
                .with_list_with_recursive(false),
            tree: Some(state.clone()),
        }) as Servicer;
        let op =
            Operator::from_parts(OperationContext::default(), srv).layer(SimulateLayer::default());

        op.delete_with("data/").recursive(true).await?;

        let deleted = state.deleted.lock().expect("mutex must not poison").clone();
        let index = |path: &str| {
            deleted
                .iter()
                .position(|deleted| deleted == path)
                .unwrap_or_else(|| panic!("{path} must be deleted; deleted {deleted:?}"))
        };
        assert!(index("data/empty/") < index("data/"));
        assert!(index("data/file.txt") < index("data/"));
        assert!(index("data/nested/deep.txt") < index("data/nested/"));
        assert!(index("data/nested/") < index("data/"));
        Ok(())
    }

    #[tokio::test]
    async fn simulate_reader_revalidates_suffix_when_object_size_changes() -> Result<()> {
        struct SizeChangingReader {
            contents: Arc<Mutex<std::collections::VecDeque<bytes::Bytes>>>,
            emit_metadata: bool,
        }

        impl oio::StreamRead for SizeChangingReader {
            async fn open(
                &self,
                range: BytesRange,
            ) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                let data = self
                    .contents
                    .lock()
                    .expect("mutex must not poison")
                    .pop_front()
                    .expect("unexpected open call");
                let content_range = range.to_content_range(data.len())?;
                let slice = data.slice(content_range);
                let rp = if self.emit_metadata {
                    RpRead::new(MetadataBuilder::file(data.len() as u64).build())
                } else {
                    RpRead::default()
                };
                Ok((
                    rp,
                    Box::new(Buffer::from(slice)) as Box<dyn oio::ReadStreamDyn>,
                ))
            }
        }

        #[derive(Debug)]
        struct SizeChangingService {
            stat_lens: Arc<Mutex<std::collections::VecDeque<u64>>>,
            contents: Arc<Mutex<std::collections::VecDeque<bytes::Bytes>>>,
            emit_metadata: bool,
        }

        impl SizeChangingService {
            fn servicer(
                stat_lens: impl Into<std::collections::VecDeque<u64>>,
                contents: impl Into<std::collections::VecDeque<bytes::Bytes>>,
            ) -> Servicer {
                Arc::new(Self {
                    stat_lens: Arc::new(Mutex::new(stat_lens.into())),
                    contents: Arc::new(Mutex::new(contents.into())),
                    emit_metadata: true,
                })
            }

            fn without_metadata(
                stat_lens: impl Into<std::collections::VecDeque<u64>>,
                contents: impl Into<std::collections::VecDeque<bytes::Bytes>>,
            ) -> Servicer {
                Arc::new(Self {
                    stat_lens: Arc::new(Mutex::new(stat_lens.into())),
                    contents: Arc::new(Mutex::new(contents.into())),
                    emit_metadata: false,
                })
            }
        }

        impl Service for SizeChangingService {
            type Reader = oio::StreamReader<SizeChangingReader>;
            type Writer = ();
            type Lister = ();
            type Deleter = ();
            type Copier = ();
            type Composer = ();

            fn info(&self) -> ServiceInfo {
                ServiceInfo::with_scheme("mock")
            }

            fn capability(&self) -> Capability {
                Capability::new()
                    .with_stat(true)
                    .with_read(true)
                    .with_read_with_suffix(false)
            }

            fn hints(&self) -> Hints {
                Hints::new()
            }

            async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
                let len = self
                    .stat_lens
                    .lock()
                    .expect("mutex must not poison")
                    .pop_front()
                    .expect("unexpected stat call");
                Ok(RpStat::new(MetadataBuilder::file(len).build()))
            }

            fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
                Ok(oio::StreamReader::new(SizeChangingReader {
                    contents: self.contents.clone(),
                    emit_metadata: self.emit_metadata,
                }))
            }

            async fn create_dir(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpCreateDir,
            ) -> Result<RpCreateDir> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            fn copy(
                &self,
                _: &OperationContext,
                _: &str,
                _: &str,
                _: OpCopy,
            ) -> Result<Self::Copier> {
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

            async fn presign(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpPresign,
            ) -> Result<RpPresign> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }
        }

        let ctx = OperationContext::new();

        // 1. Growth (8 -> 12) for open() and read(): re-resolves Suffix(4) from 4..8 to 8..12.
        let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
            [8],
            [
                bytes::Bytes::from_static(b"0123456789AB"),
                bytes::Bytes::from_static(b"0123456789AB"),
            ],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (rp, mut stream) = reader.open_dyn(BytesRange::suffix(4)).await?;
        assert_eq!(rp.metadata().unwrap().content_length(), 12);
        assert_eq!(stream.read_all_dyn().await?.to_bytes(), &b"89AB"[..]);

        let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
            [8],
            [
                bytes::Bytes::from_static(b"0123456789AB"),
                bytes::Bytes::from_static(b"0123456789AB"),
            ],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (rp, buf) = reader.read_dyn(BytesRange::suffix(4)).await?;
        assert_eq!(rp.metadata().unwrap().content_length(), 12);
        assert_eq!(buf.to_bytes(), &b"89AB"[..]);

        // 2. Repeated growth (8 -> 12 -> 16) fails with temporary Conflict + context on open() and read().
        for use_read in [false, true] {
            let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
                [8],
                [
                    bytes::Bytes::from_static(b"0123456789AB"),
                    bytes::Bytes::from_static(b"0123456789ABCDEF"),
                ],
            ));
            let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
            let err = if use_read {
                reader
                    .read_dyn(BytesRange::suffix(4))
                    .await
                    .expect_err("repeated size change must fail")
            } else {
                reader
                    .open_dyn(BytesRange::suffix(4))
                    .await
                    .err()
                    .expect("repeated size change must fail")
            };
            assert_eq!(err.kind(), ErrorKind::Conflict);
            assert!(err.is_temporary());
            let msg = err.to_string();
            assert!(msg.contains("at read"), "missing operation in {msg}");
            assert!(msg.contains("path: f"), "missing path in {msg}");
            assert!(
                msg.contains("expected_size: 12"),
                "missing expected_size in {msg}"
            );
            assert!(
                msg.contains("actual_size: 16"),
                "missing actual_size in {msg}"
            );
        }

        // 3. Shrink (12 -> 6) for open() and read(): triggers RangeNotSatisfied, re-stats to 6, returns 2..6.
        let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
            [12, 6],
            [
                bytes::Bytes::from_static(b"012345"),
                bytes::Bytes::from_static(b"012345"),
            ],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (rp, mut stream) = reader.open_dyn(BytesRange::suffix(4)).await?;
        assert_eq!(rp.metadata().unwrap().content_length(), 6);
        assert_eq!(stream.read_all_dyn().await?.to_bytes(), &b"2345"[..]);

        let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
            [12, 6],
            [
                bytes::Bytes::from_static(b"012345"),
                bytes::Bytes::from_static(b"012345"),
            ],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (rp, buf) = reader.read_dyn(BytesRange::suffix(4)).await?;
        assert_eq!(rp.metadata().unwrap().content_length(), 6);
        assert_eq!(buf.to_bytes(), &b"2345"[..]);

        // 4. suffix >= stat_len growth (stat=8, actual=12, Suffix(100)) returns full 12 bytes.
        let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
            [8],
            [
                bytes::Bytes::from_static(b"0123456789AB"),
                bytes::Bytes::from_static(b"0123456789AB"),
            ],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (rp, mut stream) = reader.open_dyn(BytesRange::suffix(100)).await?;
        assert_eq!(rp.metadata().unwrap().content_length(), 12);
        assert_eq!(
            stream.read_all_dyn().await?.to_bytes(),
            &b"0123456789AB"[..]
        );

        let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
            [8],
            [
                bytes::Bytes::from_static(b"0123456789AB"),
                bytes::Bytes::from_static(b"0123456789AB"),
            ],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (rp, buf) = reader.read_dyn(BytesRange::suffix(100)).await?;
        assert_eq!(rp.metadata().unwrap().content_length(), 12);
        assert_eq!(buf.to_bytes(), &b"0123456789AB"[..]);

        // 5. Suffix(0) and empty object succeed with empty payload.
        let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
            [8],
            [bytes::Bytes::from_static(b"01234567")],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (_, mut stream) = reader.open_dyn(BytesRange::suffix(0)).await?;
        assert!(stream.read_all_dyn().await?.is_empty());

        let sim = SimulateLayer::default()
            .apply_service(SizeChangingService::servicer([0], [bytes::Bytes::new()]));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (_, buf) = reader.read_dyn(BytesRange::suffix(4)).await?;
        assert!(buf.is_empty());

        // 6. RpRead::default() (no metadata, e.g. PositionReader/Fs) does not false-error.
        let sim = SimulateLayer::default().apply_service(SizeChangingService::without_metadata(
            [8],
            [bytes::Bytes::from_static(b"01234567")],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (rp, mut stream) = reader.open_dyn(BytesRange::suffix(4)).await?;
        assert!(rp.metadata().is_none());
        assert_eq!(stream.read_all_dyn().await?.to_bytes(), &b"4567"[..]);

        let sim = SimulateLayer::default().apply_service(SizeChangingService::without_metadata(
            [8],
            [bytes::Bytes::from_static(b"01234567")],
        ));
        let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
        let (rp, buf) = reader.read_dyn(BytesRange::suffix(4)).await?;
        assert!(rp.metadata().is_none());
        assert_eq!(buf.to_bytes(), &b"4567"[..]);

        // 7. RangeNotSatisfied with unchanged re-stat length passes through RangeNotSatisfied.
        for use_read in [false, true] {
            let sim = SimulateLayer::default().apply_service(SizeChangingService::servicer(
                [12, 12],
                [bytes::Bytes::from_static(b"012345")],
            ));
            let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
            let err = if use_read {
                reader
                    .read_dyn(BytesRange::suffix(4))
                    .await
                    .expect_err("unchanged re-stat length must pass through RangeNotSatisfied")
            } else {
                reader
                    .open_dyn(BytesRange::suffix(4))
                    .await
                    .err()
                    .expect("unchanged re-stat length must pass through RangeNotSatisfied")
            };
            assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        }

        Ok(())
    }

    #[tokio::test]
    async fn servicer_flat_lister_stops_polling_lister_after_not_found() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug, Clone)]
        enum PageStep {
            Entries(Vec<oio::Entry>, bool),
            Err(ErrorKind),
        }

        struct ScriptedPageList {
            steps: Arc<Mutex<std::collections::VecDeque<PageStep>>>,
            calls: Arc<AtomicUsize>,
        }

        impl oio::PageList for ScriptedPageList {
            async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
                let count = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                assert!(count <= 3, "lister was re-polled {count} times after error");

                let step = self
                    .steps
                    .lock()
                    .expect("mutex must not poison")
                    .pop_front()
                    .unwrap_or(PageStep::Err(ErrorKind::NotFound));
                match step {
                    PageStep::Entries(entries, done) => {
                        ctx.entries.extend(entries);
                        ctx.done = done;
                        Ok(())
                    }
                    PageStep::Err(kind) => {
                        // Leave `ctx.done = false`, matching real `PageList` implementations.
                        Err(Error::new(kind, "injected page error"))
                    }
                }
            }
        }

        #[derive(Debug)]
        struct PagedListService {
            pages: HashMap<String, (Vec<PageStep>, Arc<AtomicUsize>)>,
        }

        impl Service for PagedListService {
            type Reader = ();
            type Writer = ();
            type Lister = oio::PageLister<ScriptedPageList>;
            type Deleter = ();
            type Copier = ();
            type Composer = ();

            fn info(&self) -> ServiceInfo {
                ServiceInfo::with_scheme("mock")
            }

            fn capability(&self) -> Capability {
                Capability::new()
                    .with_list(true)
                    .with_list_with_recursive(false)
            }

            fn hints(&self) -> Hints {
                Hints::new()
            }

            fn list(&self, _: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
                let (steps, calls) = self
                    .pages
                    .get(path)
                    .cloned()
                    .unwrap_or_else(|| (vec![PageStep::Entries(vec![], true)], Arc::default()));
                Ok(oio::PageLister::new(ScriptedPageList {
                    steps: Arc::new(Mutex::new(steps.into())),
                    calls,
                }))
            }

            async fn create_dir(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpCreateDir,
            ) -> Result<RpCreateDir> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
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

            fn copy(
                &self,
                _: &OperationContext,
                _: &str,
                _: &str,
                _: OpCopy,
            ) -> Result<Self::Copier> {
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

            async fn presign(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpPresign,
            ) -> Result<RpPresign> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }
        }

        // 1. Discovered directory returns NotFound on its first async page.
        let sub_calls = Arc::new(AtomicUsize::new(0));
        let srv = Arc::new(PagedListService {
            pages: HashMap::from([
                (
                    "/".to_string(),
                    (
                        vec![PageStep::Entries(
                            vec![
                                oio::Entry::new("sub/", MetadataBuilder::dir().build()),
                                oio::Entry::new("b", MetadataBuilder::file(1).build()),
                            ],
                            true,
                        )],
                        Arc::default(),
                    ),
                ),
                (
                    "sub/".to_string(),
                    (vec![PageStep::Err(ErrorKind::NotFound)], sub_calls.clone()),
                ),
            ]),
        }) as Servicer;
        let op = Operator::from_parts(OperationContext::new(), srv).layer(SimulateLayer::default());
        let entries = op.list_with("/").recursive(true).await?;
        let paths: Vec<_> = entries.iter().map(Entry::path).collect();
        assert_eq!(paths, ["b", "/"]);
        assert_eq!(sub_calls.load(Ordering::SeqCst), 1);

        // 2. Active discovered directory yields page 1, then returns NotFound on page 2.
        let sub_calls = Arc::new(AtomicUsize::new(0));
        let srv = Arc::new(PagedListService {
            pages: HashMap::from([
                (
                    "/".to_string(),
                    (
                        vec![PageStep::Entries(
                            vec![
                                oio::Entry::new("sub/", MetadataBuilder::dir().build()),
                                oio::Entry::new("b", MetadataBuilder::file(1).build()),
                            ],
                            true,
                        )],
                        Arc::default(),
                    ),
                ),
                (
                    "sub/".to_string(),
                    (
                        vec![
                            PageStep::Entries(
                                vec![oio::Entry::new("sub/a", MetadataBuilder::file(1).build())],
                                false,
                            ),
                            PageStep::Err(ErrorKind::NotFound),
                        ],
                        sub_calls.clone(),
                    ),
                ),
            ]),
        }) as Servicer;
        let op = Operator::from_parts(OperationContext::new(), srv).layer(SimulateLayer::default());
        let entries = op.list_with("/").recursive(true).await?;
        let paths: Vec<_> = entries.iter().map(Entry::path).collect();
        assert_eq!(paths, ["sub/a", "b", "/"]);
        assert_eq!(sub_calls.load(Ordering::SeqCst), 2);

        // 3. Initial directory returns NotFound on its first async page.
        let missing_calls = Arc::new(AtomicUsize::new(0));
        let srv = Arc::new(PagedListService {
            pages: HashMap::from([(
                "missing/".to_string(),
                (
                    vec![PageStep::Err(ErrorKind::NotFound)],
                    missing_calls.clone(),
                ),
            )]),
        }) as Servicer;
        let op = Operator::from_parts(OperationContext::new(), srv).layer(SimulateLayer::default());
        let entries = op.list_with("missing/").recursive(true).await?;
        assert!(entries.is_empty());
        assert_eq!(missing_calls.load(Ordering::SeqCst), 1);

        Ok(())
    }

    #[tokio::test]
    async fn simulated_listing_distinguishes_permission_denials() -> Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug, Clone)]
        enum DirBehavior {
            SyncDenied,
            AsyncFirstDenied,
            AsyncSecondDenied(Vec<oio::Entry>),
            Entries(Vec<oio::Entry>),
        }

        struct ScriptedLister {
            steps: std::collections::VecDeque<Result<Option<oio::Entry>>>,
            calls: Arc<AtomicUsize>,
        }

        impl oio::List for ScriptedLister {
            async fn next(&mut self) -> Result<Option<oio::Entry>> {
                let count = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                assert!(count <= 4, "lister was polled {count} times");
                self.steps.pop_front().unwrap_or(Ok(None))
            }
        }

        #[derive(Debug)]
        struct PermissionService {
            dirs: HashMap<String, (DirBehavior, Arc<AtomicUsize>)>,
            deny: fn(&str) -> Error,
        }

        impl Service for PermissionService {
            type Reader = ();
            type Writer = ();
            type Lister = ScriptedLister;
            type Deleter = ();
            type Copier = ();
            type Composer = ();

            fn info(&self) -> ServiceInfo {
                ServiceInfo::with_scheme("mock")
            }

            fn capability(&self) -> Capability {
                Capability::new()
                    .with_list(true)
                    .with_list_with_recursive(false)
            }

            fn hints(&self) -> Hints {
                Hints::new()
            }

            fn list(&self, _: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
                let Some((behavior, calls)) = self.dirs.get(path).cloned() else {
                    return Ok(ScriptedLister {
                        steps: std::collections::VecDeque::new(),
                        calls: Arc::default(),
                    });
                };
                match behavior {
                    DirBehavior::SyncDenied => Err((self.deny)("sync permission denied")),
                    DirBehavior::AsyncFirstDenied => Ok(ScriptedLister {
                        steps: std::collections::VecDeque::from([Err((self.deny)(
                            "async permission denied on first poll",
                        ))]),
                        calls,
                    }),
                    DirBehavior::AsyncSecondDenied(entries) => {
                        let mut steps: std::collections::VecDeque<_> =
                            entries.into_iter().map(|e| Ok(Some(e))).collect();
                        steps.push_back(Err((self.deny)("async permission denied on second poll")));
                        Ok(ScriptedLister { steps, calls })
                    }
                    DirBehavior::Entries(entries) => Ok(ScriptedLister {
                        steps: entries.into_iter().map(|e| Ok(Some(e))).collect(),
                        calls,
                    }),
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

            async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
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

            fn copy(
                &self,
                _: &OperationContext,
                _: &str,
                _: &str,
                _: OpCopy,
            ) -> Result<Self::Copier> {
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

            async fn presign(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpPresign,
            ) -> Result<RpPresign> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }
        }

        fn storage_denied(message: &str) -> Error {
            Error::new(ErrorKind::PermissionDenied, message)
        }

        // A directory requested by the caller always reports PermissionDenied.
        for behavior in [
            DirBehavior::SyncDenied,
            DirBehavior::AsyncFirstDenied,
            DirBehavior::AsyncSecondDenied(vec![oio::Entry::new(
                "forbidden/first",
                MetadataBuilder::file(1).build(),
            )]),
        ] {
            let srv = Arc::new(PermissionService {
                dirs: HashMap::from([("forbidden/".to_string(), (behavior, Arc::default()))]),
                deny: storage_denied,
            }) as Servicer;
            let op =
                Operator::from_parts(OperationContext::new(), srv).layer(SimulateLayer::default());
            let err = op
                .list_with("forbidden/")
                .recursive(true)
                .await
                .expect_err("initial directory must propagate PermissionDenied");
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        }

        // Check all three failure points when the traversal discovers the directory.
        let cases = [
            (DirBehavior::SyncDenied, vec!["ok/file", "ok/", "/"], 0usize),
            (
                DirBehavior::AsyncFirstDenied,
                vec!["ok/file", "ok/", "/"],
                1usize,
            ),
            (
                DirBehavior::AsyncSecondDenied(vec![oio::Entry::new(
                    "forbidden/a",
                    MetadataBuilder::file(1).build(),
                )]),
                vec!["forbidden/a", "ok/file", "ok/", "/"],
                2usize,
            ),
        ];

        for (behavior, expected_paths, expected_polls) in cases {
            let operator = |deny| {
                let calls = Arc::new(AtomicUsize::new(0));
                let root = DirBehavior::Entries(vec![
                    oio::Entry::new("forbidden/", MetadataBuilder::dir().build()),
                    oio::Entry::new("ok/", MetadataBuilder::dir().build()),
                ]);
                let accessible = DirBehavior::Entries(vec![oio::Entry::new(
                    "ok/file",
                    MetadataBuilder::file(1).build(),
                )]);
                let dirs = HashMap::from([
                    ("/".to_string(), (root, Arc::default())),
                    ("forbidden/".to_string(), (behavior.clone(), calls.clone())),
                    ("ok/".to_string(), (accessible, Arc::default())),
                ]);
                let srv = Arc::new(PermissionService { dirs, deny }) as Servicer;
                let op = Operator::from_parts(OperationContext::new(), srv)
                    .layer(crate::layers::ErrorContextLayer)
                    .layer(SimulateLayer::default());
                (op, calls)
            };

            let (op, calls) = operator(storage_denied);
            let entries = op.list_with("/").recursive(true).await?;
            let paths: Vec<_> = entries.iter().map(Entry::path).collect();
            assert_eq!(paths, expected_paths);
            assert_eq!(calls.load(Ordering::SeqCst), expected_polls);

            let (op, calls) = operator(storage_denied);
            let entries = op.list_with("/").glob("**/file").await?;
            let paths: Vec<_> = entries.iter().map(Entry::path).collect();
            assert_eq!(paths, ["ok/file"]);
            assert_eq!(calls.load(Ordering::SeqCst), expected_polls);

            #[cfg(feature = "reqsign")]
            {
                let sign_denied = |message: &str| {
                    let source = reqsign_core::Error::permission_denied(message);
                    new_request_sign_error(anyhow::Error::new(source).context("credential refresh"))
                };
                for glob in [None, Some("**/file")] {
                    let (op, calls) = operator(sign_denied);
                    let list = op.list_with("/");
                    let result = match glob {
                        Some(pattern) => list.glob(pattern).await,
                        None => list.recursive(true).await,
                    };
                    let error =
                        result.expect_err("listing must propagate signer permission denial");
                    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
                    assert!(error.is_permanent(), "{error}");
                    assert!(error.to_string().contains("credential refresh"), "{error}");
                    assert_eq!(calls.load(Ordering::SeqCst), expected_polls);
                }
            }
        }

        Ok(())
    }

    #[derive(Debug)]
    struct SuffixReadService {
        capability: Capability,
        stat_versions: Mutex<Vec<Option<String>>>,
        read_factories: AtomicUsize,
        opened_ranges: Arc<Mutex<Vec<BytesRange>>>,
    }

    struct VersionedReader {
        data: bytes::Bytes,
        native_suffix: bool,
        opened_ranges: Arc<Mutex<Vec<BytesRange>>>,
    }

    impl oio::StreamRead for VersionedReader {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            self.opened_ranges.lock().unwrap().push(range);
            if range.is_suffix() && !self.native_suffix {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "native suffix unavailable",
                ));
            }
            let content_range = range.to_content_range(self.data.len())?;
            Ok((
                RpRead::default(),
                Box::new(Buffer::from(self.data.slice(content_range))),
            ))
        }
    }

    impl Service for SuffixReadService {
        type Reader = oio::StreamReader<VersionedReader>;
        type Writer = ();
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("suffix-test")
        }

        fn capability(&self) -> Capability {
            self.capability
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn stat(&self, _: &OperationContext, _: &str, args: OpStat) -> Result<RpStat> {
            self.stat_versions
                .lock()
                .unwrap()
                .push(args.version().map(str::to_owned));
            assert!(
                self.capability.stat(),
                "a no-stat service must never be queried for length"
            );
            let version = args
                .version()
                .filter(|_| self.capability.stat_with_version());
            Ok(RpStat::new(
                MetadataBuilder::file(versioned_contents(version).len() as u64).build(),
            ))
        }

        fn read(&self, _: &OperationContext, _: &str, args: OpRead) -> Result<Self::Reader> {
            self.read_factories.fetch_add(1, Ordering::Relaxed);
            Ok(oio::StreamReader::new(VersionedReader {
                data: bytes::Bytes::from_static(versioned_contents(args.version())),
                native_suffix: self.capability.read_with_suffix(),
                opened_ranges: self.opened_ranges.clone(),
            }))
        }

        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            ().create_dir(ctx, path, args).await
        }

        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<()> {
            ().write(ctx, path, args)
        }

        fn delete(&self, ctx: &OperationContext) -> Result<()> {
            ().delete(ctx)
        }

        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<()> {
            ().list(ctx, path, args)
        }

        fn copy(&self, ctx: &OperationContext, from: &str, to: &str, args: OpCopy) -> Result<()> {
            ().copy(ctx, from, to, args)
        }

        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            ().rename(ctx, from, to, args).await
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            Ok(RpPresign::new(PresignedRequest::new(
                http::Method::GET,
                "https://example.com/object".parse().unwrap(),
                http::HeaderMap::new(),
            )))
        }
    }

    fn versioned_contents(version: Option<&str>) -> &'static [u8] {
        match version {
            Some("v1") => b"0123456789",
            _ => b"ABCD",
        }
    }

    fn suffix_operator(
        capability: Capability,
        simulate: SimulateLayer,
    ) -> (Operator, Arc<SuffixReadService>) {
        let srv = Arc::new(SuffixReadService {
            capability,
            stat_versions: Mutex::default(),
            read_factories: AtomicUsize::default(),
            opened_ranges: Arc::default(),
        });
        let op = Operator::from_parts(OperationContext::new(), srv.clone())
            .layer(simulate)
            .layer(crate::layers::CompleteLayer);
        (op, srv)
    }

    async fn assert_suffix_read(
        op: &Operator,
        opts: options::ReadOptions,
        expected: std::result::Result<&[u8], ErrorKind>,
    ) -> Result<()> {
        let range = opts.range;
        let read = op.read_options("f", opts.clone()).await;
        let reader = op
            .reader_options(
                "f",
                options::ReaderOptions {
                    version: opts.version,
                    content_length_hint: opts.content_length_hint,
                    chunk: opts.chunk,
                    ..Default::default()
                },
            )
            .await?;
        let stream = reader.read(range).await;
        let future = match reader.into_futures_async_read(range).await {
            Ok(mut reader) => reader.read_to_end_buffer().await.map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    "failed to read suffix asynchronously",
                )
                .set_source(err)
            }),
            Err(error) => Err(error),
        };
        for (entry, result) in [
            ("Operator", read),
            ("BufferStream", stream),
            ("FuturesAsyncReader", future),
        ] {
            match expected {
                Ok(bytes) => assert_eq!(result?.to_bytes(), bytes, "{entry}"),
                Err(kind) => assert_eq!(result.expect_err(entry).kind(), kind, "{entry}"),
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_suffix_and_known_length_do_not_need_stat() -> Result<()> {
        for (native, hint) in [(true, None), (false, Some(10))] {
            let capability = Capability::new()
                .with_read(true)
                .with_read_with_version(true)
                .with_read_with_suffix(native);
            let (op, srv) = suffix_operator(
                capability,
                SimulateLayer::default().with_read_with_suffix(false),
            );
            for chunk in [None, Some(2)] {
                assert_suffix_read(
                    &op,
                    options::ReadOptions {
                        range: BytesRange::suffix(3),
                        version: Some("v1".into()),
                        content_length_hint: hint,
                        chunk,
                        ..Default::default()
                    },
                    Ok(b"789"),
                )
                .await?;
            }
            assert!(srv.stat_versions.lock().unwrap().is_empty());
            if native {
                assert!(
                    srv.opened_ranges
                        .lock()
                        .unwrap()
                        .iter()
                        .all(|range| *range == BytesRange::suffix(3))
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_suffix_reader_without_metadata_supports_relative_seeks() -> Result<()> {
        use futures::{AsyncReadExt, AsyncSeekExt};
        use std::io::SeekFrom;

        let (op, srv) = suffix_operator(
            Capability::new()
                .with_read(true)
                .with_read_with_suffix(true),
            SimulateLayer::default(),
        );
        let mut reader = op
            .reader_with("f")
            .chunk(2)
            .await?
            .into_futures_async_read(BytesRange::suffix(12))
            .await?;
        let mut byte = [0; 1];
        reader.read_exact(&mut byte).await.unwrap();
        assert_eq!(&byte, b"A");
        assert_eq!(reader.seek(SeekFrom::Current(1)).await.unwrap(), 2);
        reader.read_exact(&mut byte).await.unwrap();
        assert_eq!(&byte, b"C");
        assert_eq!(reader.seek(SeekFrom::End(-2)).await.unwrap(), 2);
        assert_eq!(reader.read_to_end_buffer().await.unwrap().to_bytes(), "CD");
        assert_eq!(reader.seek(SeekFrom::Start(0)).await.unwrap(), 0);
        assert_eq!(
            reader.read_to_end_buffer().await.unwrap().to_bytes(),
            "ABCD"
        );
        assert!(srv.stat_versions.lock().unwrap().is_empty());
        assert_eq!(
            *srv.opened_ranges.lock().unwrap(),
            [
                BytesRange::suffix(12),
                BytesRange::suffix(2),
                BytesRange::suffix(4)
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn disabled_suffix_read_fails_before_open_or_stat() -> Result<()> {
        let read = Capability::new().with_read(true);
        for (capability, simulate, override_suffix) in [
            (read, true, false),
            (read.with_stat(true), false, false),
            (read.with_stat(true), true, true),
        ] {
            let (mut op, srv) = suffix_operator(
                capability,
                SimulateLayer::default().with_read_with_suffix(simulate),
            );
            if override_suffix {
                op = op.layer(crate::layers::CapabilityOverrideLayer::from_overrides(
                    "read_with_suffix=false",
                )?);
            }
            assert_suffix_read(
                &op,
                options::ReadOptions {
                    range: BytesRange::suffix(3),
                    chunk: Some(2),
                    ..Default::default()
                },
                Err(ErrorKind::Unsupported),
            )
            .await?;
            assert_eq!(
                srv.read_factories.load(Ordering::Relaxed),
                1,
                "only the range-independent reader factory should run"
            );
            assert!(srv.stat_versions.lock().unwrap().is_empty());
            assert!(srv.opened_ranges.lock().unwrap().is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn simulated_suffix_requires_a_length_for_the_requested_version() -> Result<()> {
        for versioned_stat in [false, true] {
            let capability = Capability::new()
                .with_read(true)
                .with_read_with_version(true)
                .with_stat(true)
                .with_stat_with_version(versioned_stat);
            let (op, srv) = suffix_operator(capability, SimulateLayer::default());
            let options = options::ReadOptions {
                range: BytesRange::suffix(3),
                version: Some("v1".into()),
                chunk: Some(2),
                ..Default::default()
            };
            let expected = if versioned_stat {
                Ok(b"789".as_slice())
            } else {
                Err(ErrorKind::Unsupported)
            };
            assert_suffix_read(&op, options.clone(), expected).await?;
            let (ctx, service) = op.into_parts();
            let (range, args, _) = OpRead::from_options(&service.capability(), options)?;
            let reader = service.read(&ctx, "f", args)?;
            let result = reader.read_dyn(range).await;
            let stat_versions = srv.stat_versions.lock().unwrap();
            if versioned_stat {
                assert_eq!(result?.1.to_bytes(), "789");
                assert_eq!(
                    *stat_versions,
                    [
                        Some("v1".into()),
                        Some("v1".into()),
                        Some("v1".into()),
                        Some("v1".into())
                    ]
                );
            } else {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported);
                assert!(stat_versions.is_empty());
                assert!(srv.opened_ranges.lock().unwrap().is_empty());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn presigned_suffix_requires_native_suffix_support() -> Result<()> {
        let read = Capability::new()
            .with_read(true)
            .with_stat(true)
            .with_presign_read(true);
        let options = options::ReadOptions {
            range: BytesRange::suffix(3),
            ..Default::default()
        };
        for native in [false, true] {
            let (op, srv) =
                suffix_operator(read.with_read_with_suffix(native), SimulateLayer::default());
            assert!(op.info().capability().read_with_suffix());
            let result = op
                .presign_read_options("f", Duration::from_secs(60), options.clone())
                .await;
            if native {
                assert_eq!(result?.method(), http::Method::GET);
            } else {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported);
            }
            assert!(srv.stat_versions.lock().unwrap().is_empty());
            assert!(srv.opened_ranges.lock().unwrap().is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn simulate_delete_recursive_capability_and_version_handling() -> Result<()> {
        type DeletedRecords = Arc<Mutex<Vec<(String, OpDelete)>>>;

        struct VersionedListAndDelete {
            capability: Capability,
            entries: Vec<oio::Entry>,
            deleted: DeletedRecords,
        }

        struct VecLister(std::collections::VecDeque<oio::Entry>);

        impl oio::List for VecLister {
            async fn next(&mut self) -> Result<Option<oio::Entry>> {
                Ok(self.0.pop_front())
            }
        }

        struct RecordingDeleter {
            deleted: DeletedRecords,
        }

        impl oio::Delete for RecordingDeleter {
            async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
                self.deleted
                    .lock()
                    .expect("mutex must not poison")
                    .push((path.to_string(), args));
                Ok(())
            }

            async fn close(&mut self) -> Result<()> {
                Ok(())
            }
        }

        impl Debug for VersionedListAndDelete {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("VersionedListAndDelete").finish()
            }
        }

        impl Service for VersionedListAndDelete {
            type Reader = ();
            type Writer = ();
            type Lister = VecLister;
            type Deleter = RecordingDeleter;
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

            fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<Self::Lister> {
                Ok(VecLister(self.entries.clone().into()))
            }

            fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
                Ok(RecordingDeleter {
                    deleted: self.deleted.clone(),
                })
            }

            async fn create_dir(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpCreateDir,
            ) -> Result<RpCreateDir> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }

            fn copy(
                &self,
                _: &OperationContext,
                _: &str,
                _: &str,
                _: OpCopy,
            ) -> Result<Self::Copier> {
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

            async fn presign(
                &self,
                _: &OperationContext,
                _: &str,
                _: OpPresign,
            ) -> Result<RpPresign> {
                Err(Error::new(ErrorKind::Unsupported, "unsupported"))
            }
        }

        let mut meta = MetadataBuilder::file(4);
        meta.version("g1");
        let versioned_entry = oio::Entry::new("dir/a", meta.build());

        // 1. Disabling list_recursive on a non-recursive service must not advertise delete_with_recursive.
        let deleted = Arc::new(Mutex::new(Vec::new()));
        let srv = Arc::new(VersionedListAndDelete {
            capability: Capability::new()
                .with_list(true)
                .with_list_with_recursive(false)
                .with_delete(true)
                .with_delete_with_recursive(false),
            entries: vec![versioned_entry.clone()],
            deleted: deleted.clone(),
        }) as Servicer;
        let op = Operator::from_parts(OperationContext::new(), srv)
            .layer(SimulateLayer::default().with_list_recursive(false));
        assert!(!op.info().capability().delete_with_recursive());
        let err = op
            .delete_with("dir/")
            .recursive(true)
            .await
            .expect_err("recursive delete without recursive list must fail");
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert!(deleted.lock().expect("mutex must not poison").is_empty());

        // 2. Native list_with_recursive still allows simulated delete_with_recursive when list_recursive simulation is off.
        let srv = Arc::new(VersionedListAndDelete {
            capability: Capability::new()
                .with_list(true)
                .with_list_with_recursive(true)
                .with_delete(true)
                .with_delete_with_recursive(false),
            entries: vec![versioned_entry.clone()],
            deleted: Arc::default(),
        }) as Servicer;
        let op = Operator::from_parts(OperationContext::new(), srv)
            .layer(SimulateLayer::default().with_list_recursive(false));
        assert!(op.info().capability().delete_with_recursive());

        let deleted = Arc::new(Mutex::new(Vec::new()));
        let srv = Arc::new(VersionedListAndDelete {
            capability: Capability::new()
                .with_list(true)
                .with_list_with_recursive(true)
                .with_delete(true)
                .with_delete_with_recursive(false)
                .with_delete_with_version(true)
                .with_delete_with_if_match(true),
            entries: vec![versioned_entry],
            deleted: deleted.clone(),
        }) as Servicer;
        let op = Operator::from_parts(OperationContext::new(), srv).layer(SimulateLayer::default());
        op.delete_with("dir/").recursive(true).await?;
        op.delete_with("dir/")
            .recursive(true)
            .if_match("etag")
            .await?;
        op.delete_with("dir/")
            .recursive(true)
            .version("explicit-v")
            .if_match("etag")
            .await?;
        let entry = op.list("dir/").await?.pop().expect("listed entry");
        let mut deleter = op.deleter().await?;
        deleter.delete(entry).await?;
        deleter.close().await?;

        let native = Arc::new(VersionedListAndDelete {
            capability: Capability::new()
                .with_delete(true)
                .with_delete_with_recursive(true)
                .with_delete_with_version(true),
            entries: Vec::new(),
            deleted: deleted.clone(),
        }) as Servicer;
        let op =
            Operator::from_parts(OperationContext::new(), native).layer(SimulateLayer::default());
        op.delete_with("dir/")
            .recursive(true)
            .version("explicit-v")
            .await?;

        let deleted = deleted.lock().expect("mutex must not poison");
        let observed: Vec<_> = deleted
            .iter()
            .map(|(path, args)| {
                (
                    path.as_str(),
                    args.recursive(),
                    args.version(),
                    args.if_match(),
                )
            })
            .collect();
        assert_eq!(
            observed,
            [
                ("dir/a", false, None, None),
                ("dir/a", false, None, Some("etag")),
                ("dir/a", false, Some("explicit-v"), Some("etag")),
                ("dir/a", false, Some("g1"), None),
                ("dir/", true, Some("explicit-v"), None),
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn recursive_list_capability_and_check_match_simulation() -> Result<()> {
        struct FlatOnlyService;

        impl Debug for FlatOnlyService {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("FlatOnlyService").finish()
            }
        }

        struct VecLister(std::vec::IntoIter<oio::Entry>);

        impl oio::List for VecLister {
            async fn next(&mut self) -> Result<Option<oio::Entry>> {
                Ok(self.0.next())
            }
        }

        impl Service for FlatOnlyService {
            type Reader = ();
            type Writer = ();
            type Lister = VecLister;
            type Deleter = ();
            type Copier = ();
            type Composer = ();

            fn info(&self) -> ServiceInfo {
                ServiceInfo::with_scheme("flat-only")
            }

            fn capability(&self) -> Capability {
                Capability::new()
                    .with_list(true)
                    .with_list_with_recursive(false)
            }

            fn hints(&self) -> Hints {
                Hints::new()
            }

            async fn create_dir(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpCreateDir,
            ) -> Result<RpCreateDir> {
                Service::create_dir(&(), ctx, path, args).await
            }

            async fn stat(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpStat,
            ) -> Result<RpStat> {
                Service::stat(&(), ctx, path, args).await
            }

            fn read(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpRead,
            ) -> Result<Self::Reader> {
                Service::read(&(), ctx, path, args)
            }

            fn write(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpWrite,
            ) -> Result<Self::Writer> {
                Service::write(&(), ctx, path, args)
            }

            fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
                Service::delete(&(), ctx)
            }

            // Intentionally ignores OpList::recursive(), like services such as ftp/sftp.
            fn list(&self, _: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
                let entries = match path {
                    "dir/" => vec![
                        oio::Entry::new("dir/a.txt", MetadataBuilder::file(0).build()),
                        oio::Entry::new("dir/sub/", MetadataBuilder::dir().build()),
                    ],
                    "dir/sub/" => vec![oio::Entry::new(
                        "dir/sub/b.txt",
                        MetadataBuilder::file(0).build(),
                    )],
                    _ => Vec::new(),
                };
                Ok(VecLister(entries.into_iter()))
            }

            fn copy(
                &self,
                ctx: &OperationContext,
                from: &str,
                to: &str,
                args: OpCopy,
            ) -> Result<Self::Copier> {
                Service::copy(&(), ctx, from, to, args)
            }

            async fn rename(
                &self,
                ctx: &OperationContext,
                from: &str,
                to: &str,
                args: OpRename,
            ) -> Result<RpRename> {
                Service::rename(&(), ctx, from, to, args).await
            }

            async fn presign(
                &self,
                ctx: &OperationContext,
                path: &str,
                args: OpPresign,
            ) -> Result<RpPresign> {
                Service::presign(&(), ctx, path, args).await
            }
        }

        let srv = Arc::new(FlatOnlyService) as Servicer;

        // Without SimulateLayer, list_with_recursive is false and recursive listing fails
        // with Unsupported instead of silently returning only the first level.
        let unsimulated = Operator::from_parts(OperationContext::new(), srv.clone());
        assert!(!unsimulated.info().capability().list_with_recursive());
        let err = unsimulated
            .list_with("dir/")
            .recursive(true)
            .await
            .expect_err("recursive list without simulation must fail");
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        // With SimulateLayer::with_list_recursive(false), recursive listing also fails.
        let disabled = Operator::from_parts(OperationContext::new(), srv.clone())
            .layer(SimulateLayer::default().with_list_recursive(false));
        assert!(!disabled.info().capability().list_with_recursive());
        let err = disabled
            .list_with("dir/")
            .recursive(true)
            .await
            .expect_err("recursive list with disabled simulation must fail");
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        // With SimulateLayer enabled, list_with_recursive is advertised and both levels return.
        let simulated =
            Operator::from_parts(OperationContext::new(), srv).layer(SimulateLayer::default());
        assert!(simulated.info().capability().list_with_recursive());
        let mut paths: Vec<_> = simulated
            .list_with("dir/")
            .recursive(true)
            .await?
            .into_iter()
            .map(|e| e.path().to_owned())
            .collect();
        paths.sort();
        assert_eq!(paths, ["dir/", "dir/a.txt", "dir/sub/", "dir/sub/b.txt"]);

        for op in [&disabled, &simulated] {
            let entries = op.list("dir/s").await?;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].path(), "dir/sub/");
        }
        let entries = simulated.list_with("dir/s").recursive(true).await?;
        assert_eq!(
            entries.iter().map(Entry::path).collect::<Vec<_>>(),
            ["dir/sub/b.txt", "dir/sub/"]
        );

        Ok(())
    }
}
