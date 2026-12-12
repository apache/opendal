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
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(not(target_arch = "wasm32"))]
use asyncband::semaphore::{OwnedSemaphorePermit, Semaphore};
use futures::future::{Either, select};

use super::{SimulateLayer, SimulateService, is_directory_permission_denied};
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
    srv: &Servicer,
    config: &SimulateLayer,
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
    let cap = srv.capability();

    if args.start_after().is_some() || args.versions() || args.deleted() {
        // A recursive service listing can return versions of directory markers
        // that a delimiter listing would fold into a common prefix.
        let recursive = pattern.spans_directories();
        if recursive && !cap.list_with_recursive() && !config.list_recursive {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "recursive listing is required to simulate glob with start_after, versions, or deleted",
            ));
        }
        let start_after = args.start_after().map(str::to_owned);
        let implied =
            (recursive && !args.versions() && !args.deleted()).then(ImpliedDirectories::default);
        args.set_recursive(recursive);
        let inner = SimulateService::simulate_list_without_glob(srv, config, ctx, path, args)?
            .into_oio_lister();
        return Ok(GlobLister::Filtered(FilteredLister {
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
    // A recursive listing of `root` reads every key below the start directory
    // that has the list prefix.
    let root = if directory.starts_with(prefix) {
        directory.clone()
    } else {
        path.to_owned()
    };

    // A recursive listing costs no more requests than the walk only if the
    // walk lists every directory too.
    if can_match && cap.list_with_recursive() && pattern.walks_whole_subtree(position) {
        args.set_recursive(true);
        return Ok(GlobLister::Filtered(FilteredLister {
            inner: srv.list(ctx, &root, args)?,
            pattern,
            base: base.to_owned(),
            root,
            start_after: None,
            implied: Some(ImpliedDirectories::default()),
            pending: None,
        }));
    }

    args.set_recursive(false);
    let walk = Arc::new(Walk {
        ctx: ctx.clone(),
        inner: srv.clone(),
        pattern,
        args,
        base: base.to_owned(),
        lists_key_prefixes: cap.list_with_recursive() && cap.list_with_start_after(),
        key_prefix_denied: Arc::default(),
    });
    let mut directories = Vec::new();
    if can_match {
        directories.push(Directory::new(
            directory.clone(),
            vec![position],
            false,
            false,
        ));
    }
    // The active directory has a reserved slot. Descent can always make
    // progress even while earlier levels have outstanding sibling reads.
    // On wasm32, background Tokio tasks would require a LocalSet.
    #[cfg(not(target_arch = "wasm32"))]
    let prefetch_slots = Arc::new(Semaphore::new(LIST_CONCURRENCY - 1));
    let walk_state = WalkState {
        directories,
        ..WalkState::default()
    };
    // If `root` is the start directory, the probe lists the key prefix of the
    // names that can match there. A list path that ends inside a name has no
    // key prefix to add.
    let probe_positions = if root == directory {
        vec![position]
    } else {
        vec![]
    };
    let probe = if can_match
        && cap.list_with_recursive()
        && cap.list_with_start_after()
        && walk.pattern.walks_many_directories(position)
    {
        Probe::start(
            &walk,
            &root,
            &probe_positions,
            #[cfg(not(target_arch = "wasm32"))]
            Some(&prefetch_slots),
        )
    } else {
        None
    };
    let phase = match probe {
        Some(probe) => Phase::Probe {
            probe: Some(probe),
            root,
            positions: probe_positions,
            walk: walk_state,
            returned: HashSet::new(),
        },
        None => Phase::Walk(walk_state),
    };
    Ok(GlobLister::Guided(GuidedLister {
        walk,
        prefix: prefix.to_owned(),
        phase,
        #[cfg(not(target_arch = "wasm32"))]
        prefetch_slots: Some(prefetch_slots),
    }))
}

struct Walk {
    ctx: OperationContext,
    inner: Servicer,
    pattern: Arc<GlobPattern>,
    args: OpList,
    base: String,
    /// The service lists the keys that start with a path that does not end with `/`.
    lists_key_prefixes: bool,
    /// An access policy denied a key prefix, so the walk lists whole directories.
    key_prefix_denied: Arc<AtomicBool>,
}

impl Walk {
    /// List `path` for the names that can match at `positions`. Send their key
    /// prefix if the service supports it.
    fn open(&self, path: &str, positions: &[usize], recursive: bool) -> Result<oio::Lister> {
        let mut args = self.args.clone();
        args.set_recursive(recursive);
        let listed = self.listed_path(path, positions);
        if listed == path {
            return self.inner.list(&self.ctx, path, args);
        }
        Ok(Box::new(KeyPrefixLister {
            lister: self.inner.list(&self.ctx, &listed, args.clone())?,
            fallback: Fallback::Ready(self.inner.clone(), self.ctx.clone(), path.to_owned(), args),
            denied: self.key_prefix_denied.clone(),
        }))
    }

    fn list(&self, path: &str, positions: &[usize], recursive: bool) -> Result<oio::Lister> {
        let lister = self.open(path, positions, recursive)?;
        if recursive {
            Ok(Box::new(FilteredLister {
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

    /// The key prefix that lists the children of directory `path` that can match at `positions`.
    fn listed_path(&self, path: &str, positions: &[usize]) -> String {
        let prefix = self.pattern.literal_prefix(positions);
        if prefix.is_empty()
            || !self.lists_key_prefixes
            || self.key_prefix_denied.load(Ordering::Acquire)
        {
            path.to_owned()
        } else if path == "/" {
            prefix
        } else {
            format!("{path}{prefix}")
        }
    }

    /// Whether the walk filters one recursive listing of a directory at `positions`.
    fn lists_recursively(&self, positions: &[usize]) -> bool {
        self.inner.capability().list_with_recursive()
            && positions
                .iter()
                .any(|&position| self.pattern.walks_whole_subtree(position))
    }
}

/// Lists a key prefix. If an access policy denies the prefix, lists the whole directory.
struct KeyPrefixLister {
    lister: oio::Lister,
    fallback: Fallback,
    denied: Arc<AtomicBool>,
}

enum Fallback {
    /// The directory to list if the first response denies the key prefix.
    Ready(Servicer, OperationContext, String, OpList),
    /// The directory replaced the key prefix, and its first response is pending.
    Listing,
    Done,
}

impl KeyPrefixLister {
    /// Return whether to send the request again, to the directory. `answered`
    /// is whether an `Ok` response comes from the service.
    fn redirects<T>(&mut self, response: &Result<T>, answered: bool) -> Result<bool> {
        let denied = matches!(response, Err(err) if is_directory_permission_denied(err));
        let answered = answered && response.is_ok();
        match std::mem::replace(&mut self.fallback, Fallback::Done) {
            Fallback::Ready(inner, ctx, path, args) if denied => {
                self.lister = inner.list(&ctx, &path, args)?;
                self.fallback = Fallback::Listing;
                return Ok(true);
            }
            // A policy that denies a key prefix but allows its directory denies all key prefixes.
            Fallback::Listing if answered => self.denied.store(true, Ordering::Release),
            Fallback::Listing if !denied => self.fallback = Fallback::Listing,
            ready @ Fallback::Ready(..) if !answered => self.fallback = ready,
            _ => {}
        }
        Ok(false)
    }
}

impl List for KeyPrefixLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        let response = self.lister.next().await;
        if !self.redirects(&response, true)? {
            return response;
        }
        let response = self.lister.next().await;
        self.redirects(&response, true)?;
        response
    }

    fn next_buffered(&mut self, buffered: oio::BufferedEntries) -> Option<oio::Entry> {
        let entry = self.lister.next_buffered(buffered);
        if entry.is_some() && matches!(self.fallback, Fallback::Ready(..)) {
            self.fallback = Fallback::Done;
        }
        entry
    }

    fn is_done(&self, buffered: oio::BufferedEntries) -> bool {
        self.lister.is_done(buffered)
    }

    /// A lister that does not track its pages answers without a request. A
    /// denial shows that the lister tracks pages, so the directory answers.
    async fn fetch_page(&mut self, _: oio::BufferedEntries) -> Result<()> {
        let response = self.lister.fetch_page(oio::BufferedEntries).await;
        if !self.redirects(&response, false)? {
            return response;
        }
        let response = self.lister.fetch_page(oio::BufferedEntries).await;
        self.redirects(&response, true)?;
        response
    }
}

/// The outer TimeoutLayer covers one call of the foreground walk. Use the
/// executor's timer for I/O that runs across calls or before a call needs it.
async fn within_io_timeout<T>(
    executor: &Executor,
    path: &str,
    io: impl Future<Output = Result<T>>,
) -> Result<T> {
    match executor.timeout() {
        Some(timeout) => match select(pin!(io), timeout).await {
            Either::Left((output, _)) => output,
            Either::Right(_) => Err(Error::new(ErrorKind::Unexpected, "list timeout")
                .with_context("path", path)
                .set_temporary()),
        },
        None => io.await,
    }
}

/// Return the entries of a listing that ends within its first page, in any
/// order. Listing order is not guaranteed, so a partial page cannot stand in for the walk.
async fn whole_page(lister: &mut oio::Lister) -> Result<Option<VecDeque<oio::Entry>>> {
    lister.fetch_page(oio::BufferedEntries).await?;
    let mut entries = VecDeque::new();
    while let Some(entry) = lister.next_buffered(oio::BufferedEntries) {
        // The walk skips keys with an empty name below the operator root.
        if entry.path().starts_with('/') {
            continue;
        }
        // The walk matches an empty name, as in `a//x`; the pattern filter does not.
        if entry.path().contains("//") {
            return Ok(None);
        }
        entries.push_back(entry);
    }
    Ok(lister.is_done(oio::BufferedEntries).then_some(entries))
}

struct BufferedPage(VecDeque<oio::Entry>);

impl List for BufferedPage {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        Ok(self.0.pop_front())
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
        let positions = self.positions.clone();
        let recursive = self.recursive;
        let started = Arc::new(AtomicBool::new(false));
        let task_started = started.clone();
        let executor = walk.ctx.executor().clone();
        let task = executor.execute(async move {
            let _permit = permit;
            if task_started.swap(true, Ordering::AcqRel) {
                return Ok(None);
            }
            let mut lister = walk.list(&path, &positions, recursive)?;
            let entry = within_io_timeout(walk.ctx.executor(), &path, lister.next()).await;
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
            self.listing = Listing::Open(walk.list(&self.path, &self.positions, self.recursive)?);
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
        if is_dir && walk.pattern.can_descend(&positions) {
            let recursive = walk.lists_recursively(&positions);
            let child = Self::new(entry.path().to_owned(), positions, true, recursive);
            return Some(Step::Descend {
                child,
                entry: matches.then_some(entry),
            });
        }
        matches.then_some(Step::Yield(entry))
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
        for _ in self.steps.len()..LIST_CONCURRENCY - 1 {
            if matches!(
                self.steps.back(),
                Some(Step::Yield(_) | Step::Descend { entry: Some(_), .. })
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
    phase: Phase,
    #[cfg(not(target_arch = "wasm32"))]
    prefetch_slots: Option<Arc<Semaphore>>,
}

enum Phase {
    /// One recursive request runs beside the walk. If its first page holds the
    /// whole listing and arrives before the walk ends, the page replaces the walk.
    Probe {
        /// `None` once the page is read and does not replace the walk.
        probe: Option<Probe>,
        root: String,
        positions: Vec<usize>,
        walk: WalkState,
        /// The paths that the walk returned while the page was pending.
        returned: HashSet<String>,
    },
    Page {
        page: Box<FilteredLister<BufferedPage>>,
        /// Paths that the walk returned already; the page skips them.
        returned: HashSet<String>,
    },
    Walk(WalkState),
}

struct ProbePage(BoxedStaticFuture<Result<Option<VecDeque<oio::Entry>>>>);

/// # Safety
///
/// ProbePage is only accessed by `&mut self`.
unsafe impl Sync for ProbePage {}

/// # Safety
///
/// On wasm targets, the future is local and only polled through `&mut self`.
#[cfg(target_arch = "wasm32")]
unsafe impl Send for ProbePage {}

struct Probe {
    /// Kept across calls, so that a call that returns a walk entry leaves the
    /// request in flight.
    page: ProbePage,
    /// The probe holds one of the walk's list slots.
    #[cfg(not(target_arch = "wasm32"))]
    _slot: Option<OwnedSemaphorePermit>,
}

impl Probe {
    /// Start one recursive listing of `root`.
    fn start(
        walk: &Arc<Walk>,
        root: &str,
        positions: &[usize],
        #[cfg(not(target_arch = "wasm32"))] slots: Option<&Arc<Semaphore>>,
    ) -> Option<Self> {
        let mut lister = walk.open(root, positions, true).ok()?;
        Some(Self {
            page: ProbePage(Box::pin(async move { whole_page(&mut lister).await })),
            #[cfg(not(target_arch = "wasm32"))]
            _slot: slots.and_then(|slots| slots.clone().try_acquire_owned(1)),
        })
    }
}

/// What ends the probe phase.
enum Race {
    Page(VecDeque<oio::Entry>),
    Walk(Result<Option<oio::Entry>>),
    /// A temporary probe error. A retry sends the probe again, and the walk
    /// returns its own error again.
    Retry {
        probe: Error,
        walk: Option<Error>,
    },
}

#[derive(Default)]
struct WalkState {
    directories: Vec<Directory>,
    // A matching directory must be yielded before starting its listing.
    next_directory: Option<Directory>,
    /// The walk skipped a directory that it cannot read.
    skipped: bool,
    /// A walk error that the glob did not return. The next step returns it.
    error: Option<Error>,
}

impl WalkState {
    async fn next(
        &mut self,
        walk: &Arc<Walk>,
        prefix: &str,
        #[cfg(not(target_arch = "wasm32"))] prefetch_slots: &mut Option<Arc<Semaphore>>,
    ) -> Result<Option<oio::Entry>> {
        if let Some(err) = self.error.take() {
            return Err(err);
        }
        loop {
            let Some(directory) = self.directories.last_mut() else {
                return Ok(None);
            };
            if let Some(child) = self.next_directory.take() {
                #[cfg(not(target_arch = "wasm32"))]
                // Refill alongside a foreground request. A child with a
                // prefetch task is already part of an earlier group.
                if matches!(child.listing, Listing::Unopened)
                    && let Some(slots) = prefetch_slots
                    && directory.prefetch_siblings(walk, prefix, slots).is_err()
                {
                    // Without an executor, list each directory on entry.
                    *prefetch_slots = None;
                }
                self.directories.push(child);
                continue;
            }
            match directory.next_step(walk, prefix).await {
                Ok(Some(Step::Yield(entry))) => return Ok(Some(entry)),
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
                    self.skipped = true;
                }
                Err(err) => return Err(err),
            }
            self.directories.pop();
        }
    }
}

impl GuidedLister {
    /// Return the next walk entry, or let a whole probe page replace the walk.
    async fn race_probe(&mut self) -> Result<Option<oio::Entry>> {
        let Phase::Probe {
            probe,
            root,
            positions,
            walk,
            returned,
        } = &mut self.phase
        else {
            unreachable!("the probe is running");
        };
        let race = {
            let mut step = pin!(async {
                let next = walk
                    .next(
                        &self.walk,
                        &self.prefix,
                        #[cfg(not(target_arch = "wasm32"))]
                        &mut self.prefetch_slots,
                    )
                    .await;
                (next, walk.skipped)
            });
            match probe {
                None => Race::Walk(step.await.0),
                Some(Probe { page, .. }) => {
                    let page = &mut page.0;
                    match select(page.as_mut(), step.as_mut()).await {
                        Either::Left((Ok(Some(entries)), _)) => Race::Page(entries),
                        Either::Left((Err(err), _)) if err.is_temporary() => Race::Retry {
                            probe: err,
                            walk: None,
                        },
                        // The walk sends other requests, such as delimiter listings that
                        // an access policy allows, and reports their errors.
                        Either::Left((page, _)) => {
                            if let Err(err) = page {
                                log::debug!("glob listing walks the directories: {err}");
                            }
                            // Free the probe and its list slot before the walk goes on.
                            *probe = None;
                            Race::Walk(step.await.0)
                        }
                        Either::Right(((Ok(Some(entry)), _), _)) => {
                            returned.insert(entry.path().to_owned());
                            return Ok(Some(entry));
                        }
                        // A whole page holds every match, also when the walk fails or
                        // skips a directory that it cannot read.
                        Either::Right(((last, skipped), _)) if skipped || last.is_err() => {
                            let executor = self.walk.ctx.executor();
                            match within_io_timeout(executor, root, page.as_mut()).await {
                                Ok(Some(entries)) => Race::Page(entries),
                                Ok(None) => Race::Walk(last),
                                Err(err) if err.is_temporary() => Race::Retry {
                                    probe: err,
                                    walk: last.err(),
                                },
                                Err(err) => {
                                    log::debug!("glob listing probe failed: {err}");
                                    Race::Walk(last)
                                }
                            }
                        }
                        Either::Right(((last, _), _)) => Race::Walk(last),
                    }
                }
            }
        };
        match race {
            Race::Retry {
                probe: err,
                walk: walk_error,
            } => {
                walk.error = walk_error;
                *probe = None;
                *probe = Probe::start(
                    &self.walk,
                    root,
                    positions,
                    #[cfg(not(target_arch = "wasm32"))]
                    self.prefetch_slots.as_ref(),
                );
                Err(err)
            }
            Race::Walk(next) => {
                self.phase = Phase::Walk(std::mem::take(walk));
                next
            }
            Race::Page(entries) => {
                let (root, returned) = (std::mem::take(root), std::mem::take(returned));
                self.phase = Phase::Page {
                    page: Box::new(FilteredLister {
                        inner: BufferedPage(entries),
                        pattern: self.walk.pattern.clone(),
                        base: self.walk.base.clone(),
                        root,
                        start_after: None,
                        implied: Some(ImpliedDirectories::default()),
                        pending: None,
                    }),
                    returned,
                };
                let Phase::Page { page, returned } = &mut self.phase else {
                    unreachable!("the page replaces the walk");
                };
                next_unreturned(page, returned).await
            }
        }
    }
}

async fn next_unreturned(
    page: &mut FilteredLister<BufferedPage>,
    returned: &mut HashSet<String>,
) -> Result<Option<oio::Entry>> {
    loop {
        match page.next().await? {
            Some(entry) if returned.remove(entry.path()) => {}
            entry => return Ok(entry),
        }
    }
}

impl List for GuidedLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        match &mut self.phase {
            Phase::Probe { .. } => self.race_probe().await,
            Phase::Page { page, returned } => next_unreturned(page, returned).await,
            Phase::Walk(walk) => {
                walk.next(
                    &self.walk,
                    &self.prefix,
                    #[cfg(not(target_arch = "wasm32"))]
                    &mut self.prefetch_slots,
                )
                .await
            }
        }
    }
}

pub(super) struct FilteredLister<L = oio::Lister> {
    inner: L,
    pattern: Arc<GlobPattern>,
    base: String,
    /// The listed path. As in the guided listing, a listed directory is not
    /// returned.
    root: String,
    start_after: Option<String>,
    implied: Option<ImpliedDirectories>,
    pending: Option<oio::Entry>,
}

/// Object stores return only keys. The guided listing also returns each
/// directory that exists only as a key prefix.
#[derive(Default)]
struct ImpliedDirectories {
    returned: HashSet<String>,
    /// A directory whose parents and itself are already checked.
    checked: String,
}

impl<L> FilteredLister<L> {
    /// Return the next unchecked parent of `entry` that matches, else `entry` if
    /// it matches. After a parent, `entry` waits in `pending`.
    fn take_next(&mut self, entry: oio::Entry) -> Option<oio::Entry> {
        let root = self.root.as_str();
        let accepts = |path: &str, is_dir: bool| {
            !(path == root && root.ends_with('/'))
                && relative_child(path, &self.base)
                    .is_some_and(|relative| self.pattern.matches(relative, is_dir))
        };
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
                self.pending = Some(entry);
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

/// Length of the longest shared prefix of `a` and `b` that ends with `/`.
fn shared_directory_len(a: &str, b: &str) -> usize {
    let shared = a.bytes().zip(b.bytes()).take_while(|(a, b)| a == b).count();
    a.as_bytes()[..shared]
        .iter()
        .rposition(|&byte| byte == b'/')
        .map_or(0, |index| index + 1)
}

impl<L: List> List for FilteredLister<L> {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        loop {
            let entry = match self.pending.take() {
                Some(entry) => entry,
                None => match self.inner.next().await? {
                    Some(entry) => entry,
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
