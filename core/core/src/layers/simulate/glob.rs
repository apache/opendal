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

use std::collections::{HashSet, VecDeque};
#[cfg(not(target_arch = "wasm32"))]
use std::pin::pin;
use std::sync::Arc;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(not(target_arch = "wasm32"))]
use asyncband::semaphore::{OwnedSemaphorePermit, Semaphore};
#[cfg(not(target_arch = "wasm32"))]
use futures::FutureExt;
#[cfg(not(target_arch = "wasm32"))]
use futures::future::{Either, select};

use super::{SimulateService, is_directory_permission_denied};
use crate::raw::oio::{self, List};
use crate::raw::*;
use crate::*;

#[cfg(not(target_arch = "wasm32"))]
const LIST_CONCURRENCY: usize = 8;

pub(super) enum GlobLister {
    Guided(GuidedLister),
    Filtered(FilteredLister),
}

impl List for GlobLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        match self {
            Self::Guided(lister) => lister.next().await,
            Self::Filtered(lister) => lister.next().await,
        }
    }
}

pub(super) fn simulate_list(
    service: &SimulateService,
    ctx: &OperationContext,
    path: &str,
    mut args: OpList,
) -> Result<GlobLister> {
    let glob = args
        .glob()
        .expect("glob simulation requires a glob pattern");
    let pattern = Arc::new(GlobPattern::new(glob)?);
    args.clear_glob();
    let base = if path.ends_with('/') {
        path
    } else {
        get_parent(path)
    };
    let cap = service.srv.capability();

    if args.start_after().is_some() || args.versions() || args.deleted() {
        // A recursive service listing can return versions of directory markers
        // that a delimiter listing would fold into a common prefix.
        let recursive = pattern.spans_directories();
        if recursive && !cap.list_with_recursive() && !service.config.list_recursive {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "recursive listing is required to simulate glob with start_after, versions, or deleted",
            ));
        }
        let start_after = args.start_after().map(str::to_owned);
        let implied =
            (recursive && !args.versions() && !args.deleted()).then(ImpliedDirectories::default);
        args.set_recursive(recursive);
        let inner = service
            .simulate_list_without_glob(ctx, path, args)?
            .into_oio_lister();
        return Ok(GlobLister::Filtered(FilteredLister {
            ctx: ctx.clone(),
            srv: service.srv.clone(),
            inner,
            pattern,
            base: base.to_owned(),
            root: base.to_owned(),
            start_after,
            implied,
            pending: None,
        }));
    }

    let mut directory = if base == "/" {
        String::new()
    } else {
        base.to_owned()
    };
    let mut position = 0;
    for component in pattern.literal_directories() {
        directory.push_str(component);
        directory.push('/');
        position += 1;
    }
    if directory.is_empty() {
        directory.push('/');
    }
    let prefix = if path == "/" { "" } else { path };
    let can_match = position == 0 || directory.starts_with(prefix);

    // A recursive listing reads every key below `root`. It costs no more
    // requests than the walk only if the walk lists every directory too.
    if can_match && cap.list_with_recursive() && pattern.walks_whole_subtree(position) {
        args.set_recursive(true);
        let root = if directory.starts_with(prefix) {
            directory
        } else {
            path.to_owned()
        };
        return Ok(GlobLister::Filtered(FilteredLister {
            ctx: ctx.clone(),
            srv: service.srv.clone(),
            inner: service.srv.list(ctx, &root, args)?,
            pattern,
            base: base.to_owned(),
            root,
            start_after: None,
            implied: Some(ImpliedDirectories::default()),
            pending: None,
        }));
    }

    args.set_recursive(false);
    let directories = if can_match {
        vec![Directory::new(directory, vec![position], false, false)]
    } else {
        Vec::new()
    };
    Ok(GlobLister::Guided(GuidedLister {
        walk: Arc::new(Walk {
            ctx: ctx.clone(),
            inner: service.srv.clone(),
            pattern,
            args,
            base: base.to_owned(),
        }),
        prefix: prefix.to_owned(),
        directories,
        next_directory: None,
        pending_resolve: None,
        // The active directory has a reserved slot. Descent can always make
        // progress even while earlier levels have outstanding sibling reads.
        // On wasm32, background Tokio tasks would require a LocalSet.
        #[cfg(not(target_arch = "wasm32"))]
        prefetch_slots: Some(Arc::new(Semaphore::new(LIST_CONCURRENCY - 1))),
    }))
}

struct Walk {
    ctx: OperationContext,
    inner: Servicer,
    pattern: Arc<GlobPattern>,
    args: OpList,
    base: String,
}

impl Walk {
    fn list(&self, path: &str, recursive: bool) -> Result<oio::Lister> {
        let mut args = self.args.clone();
        args.set_recursive(recursive);
        let lister = self.inner.list(&self.ctx, path, args)?;
        if recursive {
            Ok(Box::new(FilteredLister {
                ctx: self.ctx.clone(),
                srv: self.inner.clone(),
                inner: lister,
                pattern: self.pattern.clone(),
                base: self.base.clone(),
                root: path.to_owned(),
                start_after: None,
                implied: Some(ImpliedDirectories::default()),
                pending: None,
            }))
        } else {
            Ok(lister)
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
type ListedEntry = (oio::Lister, Result<Option<oio::Entry>>);

#[derive(Default)]
enum Listing {
    #[default]
    Unopened,
    Open(oio::Lister),
    #[cfg(not(target_arch = "wasm32"))]
    Prefetched {
        task: Task<Result<Option<ListedEntry>>>,
        started: Arc<AtomicBool>,
    },
}

enum Step {
    Yield(oio::Entry),
    /// Resolve a symlink entry with `EntryMode::Unknown` (before
    /// `CompleteLayer`) that matches only if it is a directory, without
    /// descending into it.
    ResolveDir(oio::Entry),
    Descend {
        child: Directory,
        entry: Option<oio::Entry>,
    },
}

struct Directory {
    path: String,
    positions: Vec<usize>,
    /// Found while listing a parent rather than requested by the caller.
    discovered: bool,
    /// Filter one recursive listing instead of walking the directory.
    recursive: bool,
    listing: Listing,
    steps: VecDeque<Step>,
}

impl Directory {
    fn new(path: String, positions: Vec<usize>, discovered: bool, recursive: bool) -> Self {
        Self {
            path,
            positions,
            discovered,
            recursive,
            listing: Listing::Unopened,
            steps: VecDeque::new(),
        }
    }

    /// Open the listing and get its first entry. A paged lister buffers the
    /// rest of the page itself. Reading another entry here could start a second
    /// request and delay a match that is already available.
    #[cfg(not(target_arch = "wasm32"))]
    fn prefetch(&mut self, walk: &Arc<Walk>, permit: OwnedSemaphorePermit) -> Result<()> {
        let walk = walk.clone();
        let path = self.path.clone();
        let recursive = self.recursive;
        let started = Arc::new(AtomicBool::new(false));
        let task_started = started.clone();
        let executor = walk.ctx.executor().clone();
        let task = executor.execute(async move {
            let _permit = permit;
            if task_started.swap(true, Ordering::AcqRel) {
                return Ok(None);
            }
            let mut lister = walk.list(&path, recursive)?;
            let entry = {
                let mut next = pin!(lister.next());
                // The outer TimeoutLayer covers the foreground walk. Use the
                // executor's timer for I/O started before the caller needs it.
                match next.as_mut().now_or_never() {
                    Some(entry) => entry,
                    None => match walk.ctx.executor().timeout() {
                        Some(timeout) => match select(next, timeout).await {
                            Either::Left((entry, _)) => entry,
                            Either::Right(_) => {
                                Err(Error::new(ErrorKind::Unexpected, "list timeout")
                                    .with_context("path", &path)
                                    .set_temporary())
                            }
                        },
                        None => next.await,
                    },
                }
            };
            Ok(Some((lister, entry)))
        })?;
        self.listing = Listing::Prefetched { task, started };
        Ok(())
    }

    async fn next_entry(&mut self, walk: &Walk) -> Result<Option<oio::Entry>> {
        #[cfg(not(target_arch = "wasm32"))]
        if matches!(self.listing, Listing::Prefetched { .. }) {
            let Listing::Prefetched { task, started } = std::mem::take(&mut self.listing) else {
                unreachable!("directory has a prefetch task");
            };
            // If the executor has not polled the task, open the directory
            // here. Once we wait on it, cancellation drops the task so a
            // retry can reopen the directory from its first entry.
            if started.swap(true, Ordering::AcqRel) {
                let (lister, entry) = task.await??.expect("prefetch started the listing");
                self.listing = Listing::Open(lister);
                return entry;
            }
        }
        if matches!(self.listing, Listing::Unopened) {
            self.listing = Listing::Open(walk.list(&self.path, self.recursive)?);
        }
        let Listing::Open(lister) = &mut self.listing else {
            unreachable!("directory listing is open");
        };
        lister.next().await
    }

    fn step(&self, walk: &Walk, prefix: &str, entry: oio::Entry) -> Option<Step> {
        if self.recursive {
            return Some(Step::Yield(entry));
        }
        if !entry.path().starts_with(prefix) {
            return None;
        }
        let name = relative_child(entry.path(), &self.path)?.trim_end_matches('/');
        if name.contains('/') {
            return None;
        }
        let positions = walk.pattern.advance(&self.positions, name);
        let is_dir = entry.mode().is_dir();
        let matches = walk.pattern.accepts(&positions, is_dir);
        // All viable positions travel with the same child. Overlapping
        // recursive matches therefore visit and emit each entry only once.
        if is_dir && !entry.is_symlink() && walk.pattern.can_descend(&positions) {
            let recursive = walk.inner.capability().list_with_recursive()
                && positions
                    .iter()
                    .any(|&position| walk.pattern.walks_whole_subtree(position));
            let child = Self::new(entry.path().to_owned(), positions, true, recursive);
            return Some(Step::Descend {
                child,
                entry: matches.then_some(entry),
            });
        }
        if matches {
            return Some(Step::Yield(entry));
        }
        if can_resolve_unknown_dir(&walk.inner, &entry) && walk.pattern.accepts(&positions, true) {
            return Some(Step::ResolveDir(entry));
        }
        None
    }

    async fn next_step(&mut self, walk: &Walk, prefix: &str) -> Result<Option<Step>> {
        if let Some(step) = self.steps.pop_front() {
            return Ok(Some(step));
        }
        while let Some(entry) = self.next_entry(walk).await? {
            if let Some(step) = self.step(walk, prefix, entry) {
                return Ok(Some(step));
            }
        }
        Ok(None)
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn prefetch_siblings(
        &mut self,
        walk: &Arc<Walk>,
        prefix: &str,
        slots: &Arc<Semaphore>,
    ) -> Result<()> {
        // Descend without starting another parent request. Pausing such a
        // request would hold transport resources and escape foreground retries.
        // Stop buffering at any step that may yield or fail (including lazy
        // unknown-entry directory resolution) so siblings are not prefetched
        // ahead of a foreground yield or error.
        for _ in self.steps.len()..LIST_CONCURRENCY - 1 {
            if matches!(
                self.steps.back(),
                Some(Step::Yield(_) | Step::ResolveDir(_) | Step::Descend { entry: Some(_), .. })
            ) {
                break;
            }
            let Listing::Open(lister) = &mut self.listing else {
                break;
            };
            let Some(entry) = lister.next_buffered(oio::BufferedEntries) else {
                break;
            };
            self.steps.extend(self.step(walk, prefix, entry));
        }
        for step in &mut self.steps {
            let Step::Descend { child, entry: None } = step else {
                break;
            };
            if !matches!(child.listing, Listing::Unopened) {
                continue;
            }
            let Some(permit) = slots.clone().try_acquire_owned(1) else {
                break;
            };
            child.prefetch(walk, permit)?;
        }
        Ok(())
    }
}

pub(super) struct GuidedLister {
    walk: Arc<Walk>,
    prefix: String,
    directories: Vec<Directory>,
    // A matching directory must be yielded before starting its listing.
    next_directory: Option<Directory>,
    // A symlink entry waiting for `stat` to confirm whether it is a directory.
    // Kept until resolution finishes so retries and cancelled polls do not
    // consume the candidate.
    pending_resolve: Option<oio::Entry>,
    #[cfg(not(target_arch = "wasm32"))]
    prefetch_slots: Option<Arc<Semaphore>>,
}

impl List for GuidedLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        loop {
            if let Some(entry) = &self.pending_resolve {
                let is_dir = stat_unknown_dir(&self.walk.inner, &self.walk.ctx, entry).await?;
                let entry = self
                    .pending_resolve
                    .take()
                    .expect("pending resolve entry exists");
                if is_dir {
                    return Ok(Some(promote_to_dir(entry)));
                }
                continue;
            }
            let Some(directory) = self.directories.last_mut() else {
                return Ok(None);
            };
            if let Some(child) = self.next_directory.take() {
                #[cfg(not(target_arch = "wasm32"))]
                // Refill alongside a foreground request. A child with a
                // prefetch task is already part of an earlier group.
                if matches!(child.listing, Listing::Unopened)
                    && let Some(slots) = &self.prefetch_slots
                    && directory
                        .prefetch_siblings(&self.walk, &self.prefix, slots)
                        .is_err()
                {
                    // Without an executor, list each directory on entry.
                    self.prefetch_slots = None;
                }
                self.directories.push(child);
                continue;
            }
            match directory.next_step(&self.walk, &self.prefix).await {
                Ok(Some(Step::Yield(entry))) => return Ok(Some(entry)),
                Ok(Some(Step::ResolveDir(entry))) => {
                    self.pending_resolve = Some(entry);
                    continue;
                }
                Ok(Some(Step::Descend { child, entry })) => {
                    self.next_directory = Some(child);
                    if entry.is_some() {
                        return Ok(entry);
                    }
                    continue;
                }
                Ok(None) => {}
                Err(err)
                    if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {}
                // Like recursive listings, skip discovered directories that cannot
                // be read. The starting directory still reports the error.
                Err(err) if directory.discovered && is_directory_permission_denied(&err) => {
                    log::warn!("glob listing skipped directory {}: {err}", directory.path);
                }
                Err(err) => return Err(err),
            }
            self.directories.pop();
        }
    }
}

enum PendingEntry {
    /// A symlink entry waiting for `stat` to confirm whether it is a directory.
    /// Kept until resolution finishes so retries and cancelled polls do not
    /// consume the candidate.
    ResolveDir(oio::Entry),
    /// An already-resolved entry waiting while `take_next` emits implied
    /// parent directories.
    Ready(oio::Entry),
}

pub(super) struct FilteredLister {
    ctx: OperationContext,
    srv: Servicer,
    inner: oio::Lister,
    pattern: Arc<GlobPattern>,
    base: String,
    /// The listed path. As in the guided listing, a listed directory is not
    /// returned.
    root: String,
    start_after: Option<String>,
    implied: Option<ImpliedDirectories>,
    pending: Option<PendingEntry>,
}

/// Object stores return only keys. The guided listing also returns each
/// directory that exists only as a key prefix.
#[derive(Default)]
struct ImpliedDirectories {
    returned: HashSet<String>,
    /// A directory whose parents and itself are already checked.
    checked: String,
}

impl FilteredLister {
    fn already_returned_dir(&self, path: &str) -> bool {
        let Some(implied) = &self.implied else {
            return false;
        };
        if path.ends_with('/') {
            implied.returned.contains(path)
        } else {
            implied.returned.contains(&format!("{path}/"))
        }
    }

    fn should_resolve_unknown_dir(&self, entry: &oio::Entry) -> bool {
        can_resolve_unknown_dir(&self.srv, entry)
            && !accepts_path(&self.root, &self.base, &self.pattern, entry.path(), false)
            && accepts_path(&self.root, &self.base, &self.pattern, entry.path(), true)
            && !self.already_returned_dir(entry.path())
    }

    /// Return the next unchecked parent of `entry` that matches, else `entry` if
    /// it matches. After a parent, `entry` waits in `pending`.
    fn take_next(&mut self, entry: oio::Entry) -> Option<oio::Entry> {
        let root = self.root.as_str();
        let accepts =
            |path: &str, is_dir: bool| accepts_path(root, &self.base, &self.pattern, path, is_dir);
        let path = entry.path();
        let is_dir = entry.mode().is_dir();
        let Some(implied) = &mut self.implied else {
            return accepts(path, is_dir).then_some(entry);
        };

        let listed = if root == "/" { 0 } else { root.len() };
        let end = path.trim_end_matches('/').len();
        let start = shared_directory_len(&implied.checked, path).min(end);
        for (index, _) in path[start..end].match_indices('/') {
            let parent = &path[..=start + index];
            if parent.len() > listed
                && self
                    .start_after
                    .as_deref()
                    .is_none_or(|marker| parent > marker)
                && !implied.returned.contains(parent)
                && accepts(parent, true)
            {
                implied.returned.insert(parent.to_owned());
                implied.checked.clear();
                implied.checked.push_str(parent);
                let parent = oio::Entry::new(parent, MetadataBuilder::dir().build());
                self.pending = Some(PendingEntry::Ready(entry));
                return Some(parent);
            }
        }

        let directory_len = if is_dir {
            path.len()
        } else {
            path.rfind('/').map_or(0, |index| index + 1)
        };
        implied.checked.clear();
        implied.checked.push_str(&path[..directory_len]);
        if !accepts(path, is_dir) || (is_dir && !implied.returned.insert(path.to_owned())) {
            return None;
        }
        Some(entry)
    }
}

fn accepts_path(root: &str, base: &str, pattern: &GlobPattern, path: &str, is_dir: bool) -> bool {
    let is_root = path == root && root.ends_with('/');
    let is_root_dir = is_dir && root.strip_suffix('/') == Some(path);
    !(is_root || is_root_dir)
        && relative_child(path, base).is_some_and(|relative| pattern.matches(relative, is_dir))
}

/// Only symlink-flagged [`EntryMode::Unknown`] entries can resolve to
/// directories via `stat`; ordinary `Unknown` keys (such as values in `Memory`
/// or `MySQL` whose content length was omitted during `list`) are never
/// directories and must not incur per-entry `stat` requests.
fn can_resolve_unknown_dir(srv: &Servicer, entry: &oio::Entry) -> bool {
    if !entry.is_symlink() || entry.mode() != EntryMode::Unknown || entry.metadata().is_deleted() {
        return false;
    }
    let cap = srv.capability();
    cap.stat() && (entry.metadata().version().is_none() || cap.stat_with_version())
}

/// Platform OS error code for symlink resolution loops (`ELOOP` on Unix,
/// matching `libc::ELOOP` in `services/fs`, and `ERROR_CANT_RESOLVE_FILENAME`
/// on Windows) while `std::io::ErrorKind::FilesystemLoop` remains unstable on
/// our MSRV.
const SYMLINK_LOOP_OS_ERROR: Option<i32> = if cfg!(windows) {
    Some(1921)
} else if cfg!(any(target_os = "linux", target_os = "android")) {
    if cfg!(any(
        target_arch = "mips",
        target_arch = "mips32r6",
        target_arch = "mips64",
        target_arch = "mips64r6"
    )) {
        Some(90)
    } else if cfg!(any(target_arch = "sparc", target_arch = "sparc64")) {
        Some(62)
    } else {
        Some(40)
    }
} else if cfg!(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "tvos",
    target_os = "watchos",
    target_os = "visionos",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly",
)) {
    Some(62)
} else if cfg!(any(target_os = "solaris", target_os = "illumos")) {
    Some(90)
} else {
    None
};

/// Returns whether an underlying `std::io::Error` means a symlink cannot
/// resolve to a directory target (missing target, non-directory ancestor
/// component, or symlink loop).
fn is_unresolvable_symlink_io_error(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    ) || (SYMLINK_LOOP_OS_ERROR.is_some() && err.raw_os_error() == SYMLINK_LOOP_OS_ERROR)
}

/// Returns whether a `stat` error on a symlink entry means the link cannot
/// resolve to a directory (as opposed to a permission or transient I/O error).
fn is_unresolvable_symlink_stat_error(err: &Error) -> bool {
    if matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) {
        return true;
    }
    if err.kind() != ErrorKind::Unexpected {
        return false;
    }
    let mut source = std::error::Error::source(err);
    while let Some(current) = source {
        if let Some(io_err) = current.downcast_ref::<std::io::Error>()
            && is_unresolvable_symlink_io_error(io_err)
        {
            return true;
        }
        source = current.source();
    }
    false
}

/// Check whether a symlink listing entry with `EntryMode::Unknown` resolves to
/// a directory via `stat`.
///
/// Borrows `entry` across the `await` point so callers can retain the entry in
/// their own state until `stat` finishes, preserving it across temporary
/// errors and cancelled polls.
async fn stat_unknown_dir(
    srv: &Servicer,
    ctx: &OperationContext,
    entry: &oio::Entry,
) -> Result<bool> {
    let op = options::StatOptions {
        version: entry.metadata().version().map(str::to_owned),
        ..Default::default()
    }
    .into();
    match srv.stat(ctx, entry.path(), op).await {
        Ok(rp) => Ok(rp.into_metadata().is_dir()),
        // Keep unresolvable symlinks (dangling, non-directory ancestor, or
        // symlink loop) and concurrently removed targets unresolved so
        // non-matching entries are filtered out cleanly without failing the walk.
        Err(err) if is_unresolvable_symlink_stat_error(&err) => Ok(false),
        Err(err) => Err(err),
    }
}

/// Promote a resolved symlink listing entry to `EntryMode::DIR`, mirroring
/// `CompleteLayer::complete_unknown_entry_mode` by preserving the listing
/// metadata and promoting only the mode and trailing `/`.
fn promote_to_dir(entry: oio::Entry) -> oio::Entry {
    let is_symlink = entry.is_symlink();
    let (mut path, metadata) = entry.into_parts();
    let mut builder = metadata.into_builder();
    builder.set_dir();
    if !path.ends_with('/') {
        path.push('/');
    }
    oio::Entry::with(path, builder.build()).with_symlink(is_symlink)
}

/// Length of the longest shared prefix of `a` and `b` that ends with `/`.
fn shared_directory_len(a: &str, b: &str) -> usize {
    let shared = a.bytes().zip(b.bytes()).take_while(|(a, b)| a == b).count();
    a.as_bytes()[..shared]
        .iter()
        .rposition(|&byte| byte == b'/')
        .map_or(0, |index| index + 1)
}

impl List for FilteredLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        loop {
            let entry = match &self.pending {
                Some(PendingEntry::ResolveDir(entry)) => {
                    let is_dir = stat_unknown_dir(&self.srv, &self.ctx, entry).await?;
                    let Some(PendingEntry::ResolveDir(entry)) = self.pending.take() else {
                        unreachable!("pending resolve entry exists");
                    };
                    if is_dir { promote_to_dir(entry) } else { entry }
                }
                Some(PendingEntry::Ready(_)) => {
                    let Some(PendingEntry::Ready(entry)) = self.pending.take() else {
                        unreachable!("pending ready entry exists");
                    };
                    entry
                }
                None => match self.inner.next().await? {
                    Some(entry) => {
                        if self.should_resolve_unknown_dir(&entry) {
                            self.pending = Some(PendingEntry::ResolveDir(entry));
                            continue;
                        }
                        entry
                    }
                    None => return Ok(None),
                },
            };
            if let Some(entry) = self.take_next(entry) {
                return Ok(Some(entry));
            }
        }
    }
}

fn relative_child<'a>(path: &'a str, directory: &str) -> Option<&'a str> {
    let relative = if directory == "/" {
        path.trim_start_matches('/')
    } else {
        path.strip_prefix(directory)?
    };
    (!relative.is_empty()).then_some(relative)
}

#[cfg(test)]
mod tests;
