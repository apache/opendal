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

use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use super::*;
use std::fmt::Debug;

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
        let srv =
            CompleteLayer::new(Fallbacks::default().with_suffix_read(simulate)).apply_service(srv);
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
    let srv = CompleteLayer::new(Fallbacks::default()).apply_service(srv);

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
    for fallbacks in [Fallbacks::default(), Fallbacks::none()] {
        let op = Operator::assemble(srv.clone(), OperationContext::new(), fallbacks, vec![]);
        assert_eq!(op.stat("/").await?.mode(), EntryMode::DIR);
        assert_eq!(
            op.stat_with("/")
                .version("version")
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        if fallbacks.dir_stat() {
            assert_eq!(op.stat("parent/").await?.mode(), EntryMode::DIR);
        }
        assert_eq!(
            op.stat_with("parent/")
                .version("version")
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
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
    let op = Operator::assemble(
        srv,
        OperationContext::default(),
        Fallbacks::default(),
        vec![],
    );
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
        assert!(stream.next().await?.is_none());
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
    let op = Operator::assemble(
        srv,
        OperationContext::default(),
        Fallbacks::default(),
        vec![],
    );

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
    let (_, args, _) = OpRead::from_options(
        &Capability::default(),
        options::ReadOptions {
            content_length_hint: Some(42),
            ..Default::default()
        },
    )?;
    let reader = SuffixReader {
        ctx: OperationContext::new(),
        srv: Arc::new(MockService {
            capability: Capability::default(),
            ..Default::default()
        }),
        path: "test".to_string(),
        args,
        inner: Box::new(MockReader {
            observed_range: observed_range.clone(),
        }),
    };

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

    let mut lister =
        ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new()).unwrap();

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
    let mut lister =
        ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new()).unwrap();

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
    let mut lister =
        ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new()).unwrap();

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

    let mut lister =
        ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new()).unwrap();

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
    let mut lister = ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new())?;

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
    let mut lister = ServicerFlatLister::new(OperationContext::new(), srv, "/", OpList::new())?;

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
            ServicerFlatLister::new(OperationContext::new(), srv, prefix, OpList::new())?;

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
        let op = Operator::assemble(srv, OperationContext::new(), Fallbacks::default(), vec![]);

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
        ServicerFlatLister::new(OperationContext::new(), srv, &oversized_dir, OpList::new())?;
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
        ServicerFlatLister::new(OperationContext::new(), srv, &oversized_dir, OpList::new())?;
    let err = oio::List::next(&mut lister)
        .await
        .expect_err("oversized directory entry must fail cleanly");
    assert_eq!(err.kind(), ErrorKind::Unexpected);

    Ok(())
}

#[tokio::test]
async fn native_recursive_delete_forwards_root_without_listing() -> Result<()> {
    let state = Arc::new(TreeState::default());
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

    let op = Operator::assemble(
        service(capability.with_list(true)),
        OperationContext::default().with_executor(crate::test_executor()),
        Fallbacks::default().with_recursive_list(false),
        vec![],
    );
    op.delete_with(".").recursive(true).await?;
    assert!(state.listed.lock().unwrap().is_empty());
    assert_eq!(*state.deleted.lock().unwrap(), ["named", "/"]);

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
    assert_eq!(deleted, ["/", "first"]);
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
        let op = Operator::assemble(
            srv,
            OperationContext::default(),
            Fallbacks::default(),
            vec![],
        );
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
        let op = Operator::assemble(
            srv,
            OperationContext::default().with_executor(crate::test_executor()),
            Fallbacks::default(),
            vec![],
        );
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
        let op = Operator::assemble(
            srv,
            OperationContext::default(),
            Fallbacks::default(),
            vec![],
        );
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
        let op = Operator::assemble(
            srv,
            OperationContext::default(),
            Fallbacks::default(),
            vec![],
        );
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
        let op = Operator::assemble(
            srv,
            OperationContext::default(),
            Fallbacks::default(),
            vec![],
        );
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
    let op = Operator::assemble(
        srv,
        OperationContext::default(),
        Fallbacks::default(),
        vec![],
    );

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
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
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

    let ctx = OperationContext::new();
    let wrap = |srv| CompleteLayer::new(Fallbacks::default()).apply_service(srv);

    // 1. Growth (8 -> 12) for open() and read(): re-resolves Suffix(4) from 4..8 to 8..12.
    let sim = wrap(SizeChangingService::servicer(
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

    let sim = wrap(SizeChangingService::servicer(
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
        let sim = wrap(SizeChangingService::servicer(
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
    let sim = wrap(SizeChangingService::servicer(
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

    let sim = wrap(SizeChangingService::servicer(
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
    let sim = wrap(SizeChangingService::servicer(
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

    let sim = wrap(SizeChangingService::servicer(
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
    let sim = wrap(SizeChangingService::servicer(
        [8],
        [bytes::Bytes::from_static(b"01234567")],
    ));
    let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
    let (_, mut stream) = reader.open_dyn(BytesRange::suffix(0)).await?;
    assert!(stream.read_all_dyn().await?.is_empty());

    let sim = wrap(SizeChangingService::servicer([0], [bytes::Bytes::new()]));
    let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
    let (_, buf) = reader.read_dyn(BytesRange::suffix(4)).await?;
    assert!(buf.is_empty());

    // 6. RpRead::default() (no metadata, e.g. PositionReader/Fs) does not false-error.
    let sim = wrap(SizeChangingService::without_metadata(
        [8],
        [bytes::Bytes::from_static(b"01234567")],
    ));
    let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
    let (rp, mut stream) = reader.open_dyn(BytesRange::suffix(4)).await?;
    assert!(rp.metadata().is_none());
    assert_eq!(stream.read_all_dyn().await?.to_bytes(), &b"4567"[..]);

    let sim = wrap(SizeChangingService::without_metadata(
        [8],
        [bytes::Bytes::from_static(b"01234567")],
    ));
    let reader = sim.read_dyn(&ctx, "f", OpRead::new())?;
    let (rp, buf) = reader.read_dyn(BytesRange::suffix(4)).await?;
    assert!(rp.metadata().is_none());
    assert_eq!(buf.to_bytes(), &b"4567"[..]);

    // 7. RangeNotSatisfied with unchanged re-stat length passes through RangeNotSatisfied.
    for use_read in [false, true] {
        let sim = wrap(SizeChangingService::servicer(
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
    let op = Operator::assemble(srv, OperationContext::new(), Fallbacks::default(), vec![]);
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
    let op = Operator::assemble(srv, OperationContext::new(), Fallbacks::default(), vec![]);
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
    let op = Operator::assemble(srv, OperationContext::new(), Fallbacks::default(), vec![]);
    let entries = op.list_with("missing/").recursive(true).await?;
    assert!(entries.is_empty());
    assert_eq!(missing_calls.load(Ordering::SeqCst), 1);

    Ok(())
}

#[tokio::test]
async fn simulated_listing_and_deletion_distinguish_permission_denials() -> Result<()> {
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
        state: Arc<TreeState>,
        dirs: HashMap<String, (DirBehavior, Arc<AtomicUsize>)>,
        deny: fn(&str) -> Error,
    }

    impl Service for PermissionService {
        type Reader = ();
        type Writer = ();
        type Lister = ScriptedLister;
        type Deleter = MockDeleter;
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            ServiceInfo::with_scheme("mock")
        }

        fn capability(&self) -> Capability {
            Capability::new()
                .with_delete(true)
                .with_list(true)
                .with_list_with_recursive(false)
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        fn list(&self, _: &OperationContext, path: &str, _: OpList) -> Result<Self::Lister> {
            self.state.listed.lock().unwrap().push(path.to_owned());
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
            Ok(MockDeleter {
                state: self.state.clone(),
            })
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
            state: Arc::default(),
            dirs: HashMap::from([("forbidden/".to_string(), (behavior, Arc::default()))]),
            deny: storage_denied,
        }) as Servicer;
        let op = Operator::assemble(srv, OperationContext::new(), Fallbacks::default(), vec![]);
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
                "ok-other/a",
                MetadataBuilder::file(1).build(),
            )]),
            vec!["ok-other/a", "ok/file", "ok/", "/"],
            2usize,
        ),
    ];

    for (behavior, expected_paths, expected_polls) in cases {
        let operator = |deny, denied_first: bool| {
            let calls = Arc::new(AtomicUsize::new(0));
            let mut root = vec![
                oio::Entry::new("ok-other/", MetadataBuilder::dir().build()),
                oio::Entry::new("ok/", MetadataBuilder::dir().build()),
            ];
            if !denied_first {
                root.reverse();
            }
            let accessible = DirBehavior::Entries(vec![oio::Entry::new(
                "ok/file",
                MetadataBuilder::file(1).build(),
            )]);
            let dirs = HashMap::from([
                (
                    "/".to_string(),
                    (DirBehavior::Entries(root), Arc::default()),
                ),
                ("ok-other/".to_string(), (behavior.clone(), calls.clone())),
                ("ok/".to_string(), (accessible, Arc::default())),
            ]);
            let state = Arc::new(TreeState::default());
            let srv = Arc::new(PermissionService {
                dirs,
                deny,
                state: state.clone(),
            }) as Servicer;
            let op = Operator::assemble(srv, OperationContext::new(), Fallbacks::default(), vec![]);
            (op, calls, state)
        };

        for denied_first in [true, false] {
            let (op, _, state) = operator(storage_denied, denied_first);
            op.delete_with("ok").recursive(true).await?;
            assert_eq!(*state.listed.lock().unwrap(), ["/", "ok/"]);
            assert_eq!(*state.deleted.lock().unwrap(), ["ok/file", "ok/"]);
        }

        let (op, _, state) = operator(storage_denied, true);
        op.delete_with("missing").recursive(true).await?;
        assert_eq!(*state.listed.lock().unwrap(), ["/"]);
        assert!(state.deleted.lock().unwrap().is_empty());

        for target in ["ok-other", "/"] {
            let (op, _, state) = operator(storage_denied, false);
            let err = op.delete_with(target).recursive(true).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
            assert!(state.deleted.lock().unwrap().is_empty());
        }

        let (op, calls, _) = operator(storage_denied, true);
        let entries = op.list_with("/").recursive(true).await?;
        let paths: Vec<_> = entries.iter().map(Entry::path).collect();
        assert_eq!(paths, expected_paths);
        assert_eq!(calls.load(Ordering::SeqCst), expected_polls);

        let (op, calls, _) = operator(storage_denied, true);
        let entries = op.list_with("/").glob("**/file").await?;
        let paths: Vec<_> = entries.iter().map(Entry::path).collect();
        assert_eq!(paths, ["ok/file"]);
        assert_eq!(calls.load(Ordering::SeqCst), expected_polls);

        let sign_denied = |message: &str| {
            with_request_signing_failure(Error::new(ErrorKind::PermissionDenied, message))
                .with_operation("credential refresh")
        };
        for glob in [None, Some("**/file")] {
            let (op, calls, _) = operator(sign_denied, true);
            let list = op.list_with("/");
            let result = match glob {
                Some(pattern) => list.glob(pattern).await,
                None => list.recursive(true).await,
            };
            let error = result.expect_err("listing must propagate signer permission denial");
            assert_eq!(error.kind(), ErrorKind::PermissionDenied);
            assert!(error.is_request_signing_failure());
            assert!(error.is_permanent(), "{error}");
            assert!(error.to_string().contains("credential refresh"), "{error}");
            assert_eq!(calls.load(Ordering::SeqCst), expected_polls);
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
    fallbacks: Fallbacks,
) -> (Operator, Arc<SuffixReadService>) {
    let srv = Arc::new(SuffixReadService {
        capability,
        stat_versions: Mutex::default(),
        read_factories: AtomicUsize::default(),
        opened_ranges: Arc::default(),
    });
    let op = Operator::assemble(srv.clone(), OperationContext::new(), fallbacks, vec![]);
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
    #[cfg(feature = "futures")]
    let future = match reader.into_futures_async_read(range).await {
        Ok(mut reader) => reader.read_to_end_buffer().await.map_err(|err| {
            *err.into_inner()
                .expect("I/O error must wrap the read error")
                .downcast::<Error>()
                .expect("expected an OpenDAL error")
        }),
        Err(error) => {
            assert!(
                !op.info().capability().read_with_suffix(),
                "an advertised suffix must open lazily"
            );
            Err(error)
        }
    };
    for (entry, result) in [
        ("Operator", read),
        ("BufferStream", stream),
        #[cfg(feature = "futures")]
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
        let (op, srv) = suffix_operator(capability, Fallbacks::default().with_suffix_read(false));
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

#[cfg(feature = "futures")]
#[tokio::test]
async fn native_suffix_reader_without_metadata_supports_relative_seeks() -> Result<()> {
    use futures::{AsyncReadExt, AsyncSeekExt};
    use std::io::SeekFrom;

    let (op, srv) = suffix_operator(
        Capability::new()
            .with_read(true)
            .with_read_with_suffix(true),
        Fallbacks::default(),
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
        let (mut op, srv) =
            suffix_operator(capability, Fallbacks::default().with_suffix_read(simulate));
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
        let (op, srv) = suffix_operator(capability, Fallbacks::default());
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
                    #[cfg(feature = "futures")]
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
        let (op, srv) = suffix_operator(read.with_read_with_suffix(native), Fallbacks::default());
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
    let op = Operator::assemble(
        srv,
        OperationContext::new(),
        Fallbacks::default().with_recursive_list(false),
        vec![],
    );
    assert!(!op.info().capability().delete_with_recursive());
    let err = op
        .delete_with("dir/")
        .recursive(true)
        .await
        .expect_err("recursive delete without recursive list must fail");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(deleted.lock().expect("mutex must not poison").is_empty());

    // 2. Native list_with_recursive still allows simulated delete_with_recursive when recursive_list fallback is off.
    let srv = Arc::new(VersionedListAndDelete {
        capability: Capability::new()
            .with_list(true)
            .with_list_with_recursive(true)
            .with_delete(true)
            .with_delete_with_recursive(false),
        entries: vec![versioned_entry.clone()],
        deleted: Arc::default(),
    }) as Servicer;
    let op = Operator::assemble(
        srv,
        OperationContext::new(),
        Fallbacks::default().with_recursive_list(false),
        vec![],
    );
    assert!(op.info().capability().delete_with_recursive());

    // 3. Simulated recursive delete rejects versioned and conditional options with Unsupported.
    let deleted = Arc::new(Mutex::new(Vec::new()));
    let srv = Arc::new(VersionedListAndDelete {
        capability: Capability::new()
            .with_list(true)
            .with_list_with_recursive(true)
            .with_delete(true)
            .with_delete_with_recursive(false)
            .with_delete_with_version(true)
            .with_delete_with_if_match(true)
            .with_delete_with_if_none_match(true)
            .with_delete_with_if_version_match(true)
            .with_delete_with_if_version_not_match(true),
        entries: vec![versioned_entry],
        deleted: deleted.clone(),
    }) as Servicer;
    let op = Operator::assemble(srv, OperationContext::new(), Fallbacks::default(), vec![]);
    op.delete_with("dir/").recursive(true).await?;
    for opts in [
        options::DeleteOptions {
            recursive: true,
            version: Some("explicit-v".to_string()),
            ..Default::default()
        },
        options::DeleteOptions {
            recursive: true,
            if_match: Some("etag".to_string()),
            ..Default::default()
        },
        options::DeleteOptions {
            recursive: true,
            if_none_match: Some("etag".to_string()),
            ..Default::default()
        },
        options::DeleteOptions {
            recursive: true,
            if_version_match: Some("v1".to_string()),
            ..Default::default()
        },
        options::DeleteOptions {
            recursive: true,
            if_version_not_match: Some("v1".to_string()),
            ..Default::default()
        },
    ] {
        let err = op
            .delete_options("dir/", opts)
            .await
            .expect_err("simulated recursive delete with selector/condition must fail");
        assert_eq!(err.kind(), ErrorKind::Unsupported);
    }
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
    let op = Operator::assemble(
        native,
        OperationContext::new(),
        Fallbacks::default(),
        vec![],
    );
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

        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            Service::stat(&(), ctx, path, args).await
        }

        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            Service::read(&(), ctx, path, args)
        }

        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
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

    // Without fallbacks, list_with_recursive is false and recursive listing fails
    // with Unsupported instead of silently returning only the first level.
    let unsimulated = Operator::assemble(
        srv.clone(),
        OperationContext::new(),
        Fallbacks::none(),
        vec![],
    );
    assert!(!unsimulated.info().capability().list_with_recursive());
    let err = unsimulated
        .list_with("dir/")
        .recursive(true)
        .await
        .expect_err("recursive list without simulation must fail");
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    // With Fallbacks::with_recursive_list(false), recursive listing also fails.
    let disabled = Operator::assemble(
        srv.clone(),
        OperationContext::new(),
        Fallbacks::default().with_recursive_list(false),
        vec![],
    );
    assert!(!disabled.info().capability().list_with_recursive());
    let err = disabled
        .list_with("dir/")
        .recursive(true)
        .await
        .expect_err("recursive list with disabled simulation must fail");
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    // With recursive_list enabled, list_with_recursive is advertised and both levels return.
    let simulated = Operator::assemble(srv, OperationContext::new(), Fallbacks::default(), vec![]);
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

    for op in [&unsimulated, &disabled, &simulated] {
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
