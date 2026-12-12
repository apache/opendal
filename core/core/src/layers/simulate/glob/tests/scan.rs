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

use std::collections::BTreeSet;
use std::ops::Bound;
use std::time::Duration;

use futures::TryStreamExt;

use super::*;

/// One page request: the listed path, whether it is recursive, the start key,
/// and the page size.
type Request = (String, bool, Option<String>, Option<usize>);

/// Lists keys like the S3 service: in byte order, in pages of `limit` or 1,000
/// entries, and with one entry for each child directory when not recursive. A
/// page returns its directories before its files. The key `/` is the marker of
/// the operator root, which sorts before every other key.
#[derive(Debug)]
struct ObjectStore {
    /// Keys relative to the operator root. The root marker is the empty key.
    keys: Arc<BTreeSet<String>>,
    start_after: bool,
    reports_pages: bool,
    /// Empty pages that each recursive listing returns first.
    empty_pages: usize,
    /// The error for a request, given whether it is recursive.
    fail: Option<Fail>,
    /// Recursive pages list their keys in reverse order.
    reversed: bool,
    /// How often delimiter pages, then recursive pages, wait for other ready
    /// requests before they answer.
    yields: [usize; 2],
    requests: Arc<Mutex<Vec<Request>>>,
}

/// Return the error of a page request, from its listed path and whether it is
/// recursive.
type Fail = fn(&str, bool) -> Option<Error>;

impl ObjectStore {
    /// Return a service that lists after a key and one that cannot.
    fn pair(keys: impl IntoIterator<Item = String>) -> [Arc<Self>; 2] {
        let keys = keys
            .into_iter()
            .map(|key| if key == "/" { String::new() } else { key })
            .collect::<BTreeSet<_>>();
        let keys = Arc::new(keys);
        [true, false].map(|start_after| {
            Arc::new(Self {
                keys: keys.clone(),
                start_after,
                reports_pages: true,
                empty_pages: 0,
                fail: None,
                reversed: false,
                yields: [0; 2],
                requests: Arc::default(),
            })
        })
    }

    /// Return a service that lists after a key and fails requests with `fail`.
    fn failing(self: &Arc<Self>, fail: Fail) -> Arc<Self> {
        Arc::new(Self {
            keys: self.keys.clone(),
            start_after: true,
            reports_pages: true,
            empty_pages: 0,
            fail: Some(fail),
            reversed: false,
            yields: self.yields,
            requests: Arc::default(),
        })
    }

    /// Return a service whose pages wait for other ready requests before they
    /// answer: `delimiter` times for delimiter pages, `recursive` times for
    /// recursive pages.
    fn slowed(self: &Arc<Self>, delimiter: usize, recursive: usize) -> Arc<Self> {
        Arc::new(Self {
            keys: self.keys.clone(),
            start_after: self.start_after,
            reports_pages: self.reports_pages,
            empty_pages: self.empty_pages,
            fail: self.fail,
            reversed: self.reversed,
            yields: [delimiter, recursive],
            requests: Arc::default(),
        })
    }

    /// Like `Operator::new`, wrap the service listers in `ErrorContextLayer`.
    fn operator(self: &Arc<Self>) -> Operator {
        self.operator_with(OperationContext::default())
    }

    fn operator_with(self: &Arc<Self>, ctx: OperationContext) -> Operator {
        Operator::from_parts(ctx, self.clone())
            .layer(crate::layers::ErrorContextLayer)
            .layer(SimulateLayer::default())
    }

    fn take_requests(&self) -> Vec<Request> {
        std::mem::take(&mut self.requests.lock().unwrap())
    }
}

struct Pages {
    keys: Arc<BTreeSet<String>>,
    requests: Arc<Mutex<Vec<Request>>>,
    prefix: String,
    recursive: bool,
    start_after: Option<String>,
    limit: Option<usize>,
    empty_pages: usize,
    reversed: bool,
    yields: usize,
    fail: Option<Fail>,
}

impl oio::PageList for Pages {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        self.requests.lock().unwrap().push((
            self.prefix.clone(),
            self.recursive,
            self.start_after.clone(),
            self.limit,
        ));
        for _ in 0..self.yields {
            tokio::task::yield_now().await;
        }
        if let Some(error) = self
            .fail
            .and_then(|fail| fail(&self.prefix, self.recursive))
        {
            // A service can mark the last page before it fails.
            ctx.done = !self.recursive && !error.is_temporary();
            return Err(error);
        }
        let prefix = if self.prefix == "/" { "" } else { &self.prefix };
        // `Z<n>` counts the empty pages returned so far.
        let empty = match ctx.token.strip_prefix('Z') {
            Some(count) => count.parse().unwrap(),
            None if ctx.token.is_empty() => 0,
            None => usize::MAX,
        };
        if self.recursive && empty < self.empty_pages {
            ctx.token = format!("Z{}", empty + 1);
            return Ok(());
        }
        let after = self
            .start_after
            .as_deref()
            .map(|key| if key == "/" { "" } else { key });
        // The token holds the next lower bound: `I` includes the key, `E` excludes it.
        let mut lower = match (ctx.token.split_at_checked(1), after) {
            (Some(("I", key)), _) => Bound::Included(key.to_owned()),
            (Some(("E", key)), _) => Bound::Excluded(key.to_owned()),
            (_, Some(key)) if key >= prefix => Bound::Excluded(key.to_owned()),
            _ => Bound::Included(prefix.to_owned()),
        };
        let page = self.limit.unwrap_or(1000);
        let (mut directories, mut files) = (Vec::new(), Vec::new());
        let mut count = 0;
        let done = loop {
            let bound = match &lower {
                Bound::Included(key) => Bound::Included(key.as_str()),
                Bound::Excluded(key) => Bound::Excluded(key.as_str()),
                Bound::Unbounded => Bound::Unbounded,
            };
            let Some(key) = self
                .keys
                .range::<str, _>((bound, Bound::Unbounded))
                .next()
                .filter(|key| key.starts_with(prefix))
            else {
                break true;
            };
            if count == page {
                ctx.token = match &lower {
                    Bound::Included(key) => format!("I{key}"),
                    Bound::Excluded(key) => format!("E{key}"),
                    Bound::Unbounded => unreachable!("a page starts after a bound"),
                };
                break false;
            }
            count += 1;
            let child = key[prefix.len()..].find('/').filter(|_| !self.recursive);
            if let Some(index) = child {
                let directory = &key[..=prefix.len() + index];
                directories.push(oio::Entry::new(directory, MetadataBuilder::dir().build()));
                // `0` follows `/`, so this skips every key below the directory.
                lower = Bound::Included(format!("{}0", &directory[..directory.len() - 1]));
            } else {
                let (path, metadata) = match key.as_str() {
                    "" => ("/", MetadataBuilder::dir()),
                    key if key.ends_with('/') => (key, MetadataBuilder::dir()),
                    key => (key, MetadataBuilder::file(0)),
                };
                files.push(oio::Entry::new(path, metadata.build()));
                lower = Bound::Excluded(key.clone());
            }
        };
        if self.reversed {
            files.reverse();
        }
        ctx.done = done;
        ctx.entries.extend(directories);
        ctx.entries.extend(files);
        Ok(())
    }
}

impl Service for ObjectStore {
    type Reader = ();
    type Writer = ();
    type Lister = oio::Lister;
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("test")
    }

    fn capability(&self) -> Capability {
        Capability::new()
            .with_list(true)
            .with_list_with_recursive(true)
            .with_list_with_start_after(self.start_after)
    }

    fn hints(&self) -> Hints {
        Hints::new()
    }

    fn list(&self, _: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let pages = oio::PageLister::new(Pages {
            keys: self.keys.clone(),
            requests: self.requests.clone(),
            prefix: path.to_owned(),
            recursive: args.recursive(),
            start_after: args.start_after().map(str::to_owned),
            limit: args.limit(),
            empty_pages: self.empty_pages,
            reversed: self.reversed && args.recursive(),
            yields: self.yields[usize::from(args.recursive())],
            fail: self.fail,
        });
        if self.reports_pages {
            // The S3 service wraps its page listers like this.
            Ok(Box::new(ThreeWays::<_, (), ()>::One(
                TwoWays::<_, ()>::One(pages),
            )))
        } else {
            Ok(Box::new(HiddenPages(pages)))
        }
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        unreachable!()
    }

    async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
        unreachable!()
    }

    fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<Self::Reader> {
        unreachable!()
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<Self::Writer> {
        unreachable!()
    }

    fn delete(&self, _: &OperationContext) -> Result<Self::Deleter> {
        unreachable!()
    }

    fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<Self::Copier> {
        unreachable!()
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> Result<RpRename> {
        unreachable!()
    }

    async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
        unreachable!()
    }
}

struct Spawn;

impl Execute for Spawn {
    fn execute(&self, task: BoxedStaticFuture<()>) {
        tokio::spawn(task);
    }
}

/// Spawns tasks and counts them.
#[derive(Default)]
struct CountingSpawn(Arc<std::sync::atomic::AtomicUsize>);

impl Execute for CountingSpawn {
    fn execute(&self, task: BoxedStaticFuture<()>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tokio::spawn(task);
    }
}

/// Lists without reporting its pages, like a service lister that wraps pages.
struct HiddenPages(oio::PageLister<Pages>);

impl List for HiddenPages {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        self.0.next().await
    }
}

async fn paths(op: &Operator, path: &str, pattern: &str, limit: Option<usize>) -> Vec<String> {
    let mut list = op.list_with(path).glob(pattern);
    if let Some(limit) = limit {
        list = list.limit(limit);
    }
    list.await
        .unwrap()
        .iter()
        .map(|entry| entry.path().to_owned())
        .collect()
}

#[tokio::test]
async fn recursive_page_returns_the_walk_entries() {
    let mut keys = [
        "/",
        "-/x.jpg",
        "/a/x.jpg",
        "/x.jpg",
        "a-b/x.jpg",
        "a.jpg",
        "a/",
        "a/b/c",
        "a/b/x.jpg",
        "a/b/y/c",
        "a/c/x.jpg",
        "a/x.jpg",
        "a0/b/c",
        "a0/x/x.jpg",
        "b/b/b/c",
        "b/b/c",
        "b/x/",
        "b/x/x.jpg",
        "b/猫/x.jpg",
        "c/b/c",
    ]
    .map(String::from)
    .to_vec();
    keys.extend((0..40).map(|directory| format!("w/d{directory:02}/x.jpg")));
    let [scan, walk] = ObjectStore::pair(keys);
    let (mut whole, mut walked_after) = (0, 0);
    for (path, pattern) in [
        ("/", "*/*.jpg"),
        ("/", "*/*/*.jpg"),
        ("/", "*/b/**"),
        ("/", "a*/**/c"),
        ("/", "*/*/"),
        ("/", "{a,b}/*"),
        ("/", "*/*/c"),
        ("a", "*/*.jpg"),
        ("b/", "*/*"),
        ("/", "w/*/*.jpg"),
        ("w/d", "*/*"),
    ] {
        for limit in [Some(1), Some(2), Some(3), Some(10), None] {
            // The page keeps the service order. The walk returns each page's directories first.
            let mut expected = paths(&walk.operator(), path, pattern, limit).await;
            expected.sort_unstable();
            let walked = walk.take_requests();
            // A spawning executor lists ahead; an idle one leaves each listing to the walk.
            let executors = [
                Executor::with(Spawn),
                Executor::with(IdleExecutor(Mutex::default())),
            ];
            for executor in executors {
                let ctx = OperationContext::default().with_executor(executor);
                let mut background = paths(&scan.operator_with(ctx), path, pattern, limit).await;
                background.sort_unstable();
                assert_eq!(background, expected, "{path:?} {pattern:?} limit {limit:?}");
            }
            scan.take_requests();
            let mut got = paths(&scan.operator(), path, pattern, limit).await;
            got.sort_unstable();
            assert_eq!(got, expected, "{path:?} {pattern:?} limit {limit:?}");
            let requests = scan.take_requests();
            let (probe, rest) = requests.split_first().expect("the probe sends a request");
            assert!(probe.1 && probe.3 == limit, "one recursive request");
            // Either the page holds the whole listing, or the walk lists the same
            // directories, some by a key prefix, with no more requests.
            let same_request = |sent: &Request, walk: &Request| {
                (sent.1, &sent.2, sent.3) == (walk.1, &walk.2, walk.3)
                    && lists_below(&sent.0, &walk.0)
            };
            assert!(
                rest.is_empty()
                    || (rest.len() <= walked.len()
                        && rest
                            .iter()
                            .all(|sent| walked.iter().any(|walk| same_request(sent, walk)))
                        && walked
                            .iter()
                            .all(|walk| rest.iter().any(|sent| same_request(sent, walk)))),
                "{path:?} {pattern:?} limit {limit:?}"
            );
            if limit.is_none() {
                assert!(rest.is_empty(), "one page holds every key");
            }
            whole += usize::from(rest.is_empty());
            walked_after += usize::from(!rest.is_empty());
        }
    }
    assert!(whole > 0 && walked_after > 0);
}

/// Whether `listed` is `directory` or a key prefix of one name in it.
fn lists_below(listed: &str, directory: &str) -> bool {
    let directory = directory.trim_start_matches('/');
    listed
        .trim_start_matches('/')
        .strip_prefix(directory)
        .is_some_and(|name| !name.contains('/'))
}

/// `s/d000/` to `s/d199/` each hold `_meta.json` and `below_each` keys below
/// `x/`. `s/d150/x/` holds `below_one` more keys.
fn skewed(below_one: usize, below_each: usize) -> Vec<String> {
    let mut keys = Vec::new();
    for directory in 0..200 {
        keys.push(format!("s/d{directory:03}/_meta.json"));
        let others = below_each + if directory == 150 { below_one } else { 0 };
        keys.extend((0..others).map(|key| format!("s/d{directory:03}/x/{key:07}")));
    }
    keys
}

#[tokio::test]
async fn recursive_page_costs_at_most_one_request_more_than_the_walk() {
    let expected: Vec<_> = (0..200)
        .map(|directory| format!("s/d{directory:03}/_meta.json"))
        .collect();
    for (below_one, below_each, scan_requests) in [
        // One page holds the whole listing.
        (0, 0, 1),
        // The skewed tree from #9034: the first page is partial, so the walk runs.
        (1_000_000, 0, 202),
        (0, 999, 202),
    ] {
        let [scan, walk] = ObjectStore::pair(skewed(below_one, below_each));
        let case = format!("{below_one} keys below one, {below_each} below each");
        assert_eq!(
            paths(&walk.operator(), "/", "s/*/_meta.json", None).await,
            expected
        );
        assert_eq!(walk.take_requests().len(), 201, "walk, {case}");
        assert_eq!(
            paths(&scan.operator(), "/", "s/*/_meta.json", None).await,
            expected
        );
        assert_eq!(scan.take_requests().len(), scan_requests, "scan, {case}");
    }
    // A deep chain whose listing takes more than one page.
    let chain = "a/b/c/d/e/f/g/";
    let mut keys = vec![format!("{chain}x.jpg")];
    for child in ["h", "i", "j"] {
        keys.extend((0..1000).map(|key| format!("{chain}{child}/{key:04}")));
    }
    let [scan, walk] = ObjectStore::pair(keys);
    let pattern = "*/*/*/*/*/*/*/x.jpg";
    let expected = paths(&walk.operator(), "/", pattern, None).await;
    assert_eq!(expected, [format!("{chain}x.jpg")]);
    assert_eq!(walk.take_requests().len(), 8);
    assert_eq!(paths(&scan.operator(), "/", pattern, None).await, expected);
    assert_eq!(scan.take_requests().len(), 9);
}

#[tokio::test]
async fn services_that_do_not_report_pages_keep_the_walk() {
    let [scan, walk] = ObjectStore::pair(skewed(0, 0));
    let hidden = Arc::new(ObjectStore {
        keys: scan.keys.clone(),
        start_after: true,
        reports_pages: false,
        empty_pages: 0,
        fail: None,
        reversed: false,
        yields: [0; 2],
        requests: Arc::default(),
    });
    let expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    assert_eq!(
        paths(&hidden.operator(), "/", "s/*/_meta.json", None).await,
        expected
    );
    let mut walked = vec![("s/".to_owned(), false, None, None)];
    walked.extend((0..200).map(|directory| (format!("s/d{directory:03}/"), false, None, None)));
    assert_eq!(walk.take_requests(), walked);
    let mut listed = vec![("s/".to_owned(), false, None, None)];
    listed.extend(
        (0..200).map(|directory| (format!("s/d{directory:03}/_meta.json"), false, None, None)),
    );
    assert_eq!(hidden.take_requests(), listed);
}

#[tokio::test]
async fn walk_lists_the_literal_prefix_of_a_component() {
    let mut keys = vec![
        "logs/".to_owned(),
        "logs/a/x.json".to_owned(),
        "t/".to_owned(),
    ];
    keys.extend((0..10_000).map(|file| format!("wide/f{file:05}.parquet")));
    keys.extend((0..200).map(|part| format!("p/part={part}/f.parquet")));
    let [prefix, walk] = ObjectStore::pair(keys);
    let mut parts: Vec<_> = [1].into_iter().chain(10..20).chain(100..200).collect();
    parts.sort_by_key(|part| part.to_string());
    let cases = [
        (
            "logs/**",
            vec![
                "logs/".to_owned(),
                "logs/a/".to_owned(),
                "logs/a/x.json".to_owned(),
            ],
            vec![("logs".to_owned(), false), ("logs/".to_owned(), true)],
            2,
        ),
        (
            "wide/f0001*",
            (10..20)
                .map(|file| format!("wide/f000{file}.parquet"))
                .collect(),
            vec![("wide/f0001".to_owned(), false)],
            10,
        ),
        (
            "p/part=1*/*.parquet",
            parts
                .iter()
                .map(|part| format!("p/part={part}/f.parquet"))
                .collect(),
            vec![("p/part=1".to_owned(), true)],
            112,
        ),
    ];
    for (pattern, expected, prefix_requests, walk_requests) in cases {
        assert_eq!(
            paths(&prefix.operator(), "/", pattern, None).await,
            expected
        );
        let sent: Vec<_> = prefix
            .take_requests()
            .into_iter()
            .map(|request| (request.0, request.1))
            .collect();
        assert_eq!(sent, prefix_requests, "{pattern}");
        assert_eq!(paths(&walk.operator(), "/", pattern, None).await, expected);
        assert_eq!(walk.take_requests().len(), walk_requests, "{pattern}");
    }
}

#[tokio::test]
async fn an_empty_first_page_leads_to_the_walk() {
    let [_, walk] = ObjectStore::pair(["a/_meta.json".to_owned()]);
    let scan = Arc::new(ObjectStore {
        keys: walk.keys.clone(),
        start_after: true,
        reports_pages: true,
        empty_pages: 3,
        fail: None,
        reversed: false,
        yields: [0; 2],
        requests: Arc::default(),
    });
    let expected = paths(&walk.operator(), "/", "?/_meta.json", Some(1)).await;
    assert_eq!(expected, ["a/_meta.json"]);
    assert_eq!(walk.take_requests().len(), 2);
    assert_eq!(
        paths(&scan.operator(), "/", "?/_meta.json", Some(1)).await,
        expected
    );
    assert_eq!(scan.take_requests().len(), 3);
}

#[tokio::test]
async fn permanent_probe_errors_lead_to_the_walk() {
    let [scan, walk] = ObjectStore::pair(skewed(0, 0));
    let expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    let walk_requests = walk.take_requests().len();
    // An access policy that allows only delimiter listings.
    let failing = scan.failing(|_, recursive| {
        recursive.then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
    });
    assert_eq!(
        paths(&failing.operator(), "/", "s/*/_meta.json", None).await,
        expected
    );
    assert_eq!(failing.take_requests().len(), walk_requests + 1);
}

#[tokio::test]
async fn temporary_probe_errors_reach_the_caller() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    let failing = scan.failing(|_, recursive| {
        recursive.then(|| Error::new(ErrorKind::Unexpected, "slow down").set_temporary())
    });
    let err = failing
        .operator()
        .list_with("/")
        .glob("s/*/_meta.json")
        .await
        .unwrap_err();
    assert!(err.is_temporary());
}

#[tokio::test]
async fn a_retry_after_a_temporary_probe_error_sends_the_probe_again() {
    static PROBES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let [scan, walk] = ObjectStore::pair(skewed(0, 0));
    let mut expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    expected.sort_unstable();
    let walk_requests = walk.take_requests().len();
    let store = scan.failing(|_, recursive| {
        (recursive && PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0)
            .then(|| Error::new(ErrorKind::Unexpected, "slow down").set_temporary())
    });
    let failing: Servicer = store.clone();
    let ctx = OperationContext::default();
    let args = OpList::new().with_glob("s/*/_meta.json");
    let mut lister = simulate_list(&failing, &SimulateLayer::default(), &ctx, "/", args).unwrap();
    // Like `RetryLayer`, call `next` again after a temporary error.
    let mut got = Vec::new();
    loop {
        match lister.next().await {
            Ok(Some(entry)) => got.push(entry.path().to_owned()),
            Ok(None) => break,
            Err(err) => assert!(err.is_temporary(), "{err}"),
        }
    }
    got.sort_unstable();
    assert_eq!(got, expected);
    let requests = store.take_requests().len();
    assert!(
        requests < walk_requests,
        "{requests} requests, {walk_requests} for the walk"
    );
}

#[tokio::test]
async fn a_stalled_probe_page_does_not_delay_the_walk() {
    let [scan, walk] = ObjectStore::pair(skewed(0, 0));
    let mut expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    expected.sort_unstable();
    let stalled = scan.slowed(0, usize::MAX);
    let mut got = tokio::time::timeout(
        Duration::from_secs(10),
        paths(&stalled.operator(), "/", "s/*/_meta.json", None),
    )
    .await
    .expect("the walk ends without the probe page");
    got.sort_unstable();
    assert_eq!(got, expected);
}

#[tokio::test]
async fn a_whole_probe_page_after_walk_entries_replaces_the_walk() {
    let [scan, walk] = ObjectStore::pair(skewed(0, 0));
    let mut expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    expected.sort_unstable();
    let walked = walk.take_requests().len();
    let slow = scan.slowed(0, 3);
    let servicer: Servicer = slow.clone();
    let args = OpList::new().with_glob("s/*/_meta.json");
    let ctx = OperationContext::default();
    let mut lister = simulate_list(&servicer, &SimulateLayer::default(), &ctx, "/", args).unwrap();
    let mut got = Vec::new();
    while let Some(entry) = lister.next().await.unwrap() {
        got.push(entry.path().to_owned());
    }
    let requests = slow.take_requests();
    assert!(requests[0].1, "the probe starts with the walk");
    assert!(
        requests[1..].iter().any(|request| !request.1),
        "the walk returns entries before the page"
    );
    assert!(requests.len() < walked, "the page replaces the walk");
    got.sort_unstable();
    assert_eq!(got, expected, "each match once");
}

#[tokio::test]
async fn a_whole_probe_page_after_walk_requests_replaces_the_walk() {
    let [scan, walk] = ObjectStore::pair(skewed(0, 0));
    let expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    let slow = scan.slowed(2, 1);
    let mut got = paths(&slow.operator(), "/", "s/*/_meta.json", None).await;
    got.sort_unstable();
    let mut expected = expected;
    expected.sort_unstable();
    assert_eq!(got, expected);
    let requests = slow.take_requests();
    assert!(requests[0].1, "the probe starts with the walk");
    assert_eq!(requests.len(), 2, "the walk stops after its first request");
}

#[tokio::test]
async fn a_retry_after_a_cancelled_walk_keeps_every_match() {
    // `s/` holds two pages of keys. The first probe page does not replace the walk,
    // and a second probe page would look whole.
    let [scan, walk] = ObjectStore::pair(skewed(0, 5));
    let mut expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    expected.sort_unstable();
    let slow: Servicer = scan.slowed(1, 0);
    let args = OpList::new().with_glob("s/*/_meta.json");
    let ctx = OperationContext::default();
    let mut lister = simulate_list(&slow, &SimulateLayer::default(), &ctx, "/", args).unwrap();
    // Like a timeout, drop the first call while the walk waits for a page.
    assert!(lister.next().now_or_never().is_none());
    let mut got = Vec::new();
    while let Some(entry) = lister.next().await.unwrap() {
        got.push(entry.path().to_owned());
    }
    got.sort_unstable();
    assert_eq!(got, expected);
}

#[tokio::test]
async fn a_walk_that_skips_a_directory_waits_for_the_probe_page() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    // An access policy that denies the delimiter listings of `s/d000/`. The probe
    // page arrives after the walk ends.
    let failing = scan
        .failing(|prefix, recursive| {
            (!recursive && prefix.starts_with("s/d000/"))
                .then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
        })
        .slowed(0, 1000);
    let mut got = paths(&failing.operator(), "/", "s/*/_meta.json", None).await;
    got.sort_unstable();
    let expected: Vec<_> = (0..200)
        .map(|directory| format!("s/d{directory:03}/_meta.json"))
        .collect();
    assert_eq!(got, expected);
}

/// Spawns each task and limits background I/O to 200 ms.
struct SpawnWithTimeout;

impl Execute for SpawnWithTimeout {
    fn execute(&self, task: BoxedStaticFuture<()>) {
        tokio::spawn(task);
    }

    fn timeout(&self) -> Option<BoxedStaticFuture<()>> {
        Some(Box::pin(tokio::time::sleep(Duration::from_millis(200))))
    }
}

#[tokio::test]
async fn a_caller_pause_does_not_end_the_probe_page() {
    let [scan, walk] = ObjectStore::pair(skewed(0, 0));
    let expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    let walk_requests = walk.take_requests().len();
    let slow = scan.slowed(0, 3);
    let op = slow
        .operator_with(OperationContext::default().with_executor(Executor::with(SpawnWithTimeout)));
    let mut lister = op.lister_with("/").glob("s/*/_meta.json").await.unwrap();
    let mut got = vec![lister.try_next().await.unwrap().unwrap().path().to_owned()];
    tokio::time::sleep(Duration::from_millis(300)).await;
    while let Some(entry) = lister.try_next().await.unwrap() {
        got.push(entry.path().to_owned());
    }
    got.sort_unstable();
    assert_eq!(got, expected);
    let requests = slow.take_requests().len();
    assert!(
        requests < walk_requests,
        "{requests} requests, {walk_requests} for the walk"
    );
}

/// Returns the first error of a glob. Panics if the glob ends without one.
async fn glob_error(op: &Operator, pattern: &str) -> Error {
    let mut lister = op.lister_with("/").glob(pattern).await.unwrap();
    let mut entries = 0;
    loop {
        match lister.try_next().await {
            Ok(Some(_)) => entries += 1,
            Ok(None) => panic!("the glob ended without an error after {entries} entries"),
            Err(err) => return err,
        }
    }
}

#[tokio::test]
async fn a_temporary_probe_error_after_a_walk_skip_reaches_the_caller() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    // The walk skips `s/d000/` and ends before the probe fails.
    let failing = scan
        .failing(|prefix, recursive| {
            if recursive {
                Some(Error::new(ErrorKind::Unexpected, "slow down").set_temporary())
            } else {
                prefix
                    .starts_with("s/d000/")
                    .then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
            }
        })
        .slowed(0, 1000);
    let err = glob_error(&failing.operator(), "s/*/_meta.json").await;
    assert!(err.is_temporary(), "{err}");
}

#[tokio::test]
async fn a_retry_after_a_failed_walk_keeps_every_match() {
    static PROBES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let [scan, walk] = ObjectStore::pair(skewed(0, 0));
    let mut expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    expected.sort_unstable();
    // The walk fails before the probe, and the probe then fails once.
    let store = scan
        .failing(|prefix, recursive| {
            if recursive {
                (PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0)
                    .then(|| Error::new(ErrorKind::RateLimited, "slow down").set_temporary())
            } else {
                (prefix == "s/").then(|| Error::new(ErrorKind::Unexpected, "server error"))
            }
        })
        .slowed(0, 1);
    let failing: Servicer = store.clone();
    let ctx = OperationContext::default();
    let args = OpList::new().with_glob("s/*/_meta.json");
    let mut lister = simulate_list(&failing, &SimulateLayer::default(), &ctx, "/", args).unwrap();
    assert!(lister.next().await.unwrap_err().is_temporary());
    let mut got = Vec::new();
    while let Some(entry) = lister.next().await.unwrap() {
        got.push(entry.path().to_owned());
    }
    got.sort_unstable();
    assert_eq!(got, expected);
}

#[tokio::test]
async fn a_stalled_probe_page_ends_at_the_executor_timeout() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    // The walk skips `s/d000/` and then waits for a probe page that never arrives.
    let stalled = scan
        .failing(|prefix, recursive| {
            (!recursive && prefix.starts_with("s/d000/"))
                .then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
        })
        .slowed(0, usize::MAX);
    let op = stalled
        .operator_with(OperationContext::default().with_executor(Executor::with(SpawnWithTimeout)));
    let err = tokio::time::timeout(Duration::from_secs(10), glob_error(&op, "s/*/_meta.json"))
        .await
        .expect("the probe ends at the executor timeout");
    assert!(err.is_temporary(), "{err}");
}

#[tokio::test]
async fn walk_errors_before_the_probe_page_wait_for_the_page() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    // An access policy that allows only recursive listings.
    let failing = scan
        .failing(|_, recursive| {
            (!recursive).then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
        })
        .slowed(0, 1);
    let mut got = paths(&failing.operator(), "/", "s/*/_meta.json", None).await;
    got.sort_unstable();
    let expected: Vec<_> = (0..200)
        .map(|directory| format!("s/d{directory:03}/_meta.json"))
        .collect();
    assert_eq!(got, expected);
}

/// Keeps tasks, and the list slots they hold, but never runs them.
struct SharedIdle(Arc<Mutex<Vec<BoxedStaticFuture<()>>>>);

impl Execute for SharedIdle {
    fn execute(&self, task: BoxedStaticFuture<()>) {
        self.0.lock().unwrap().push(task);
    }
}

#[tokio::test]
async fn the_probe_holds_a_list_slot() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    let tasks = Arc::<Mutex<Vec<_>>>::default();
    let ctx = OperationContext::default().with_executor(Executor::with(SharedIdle(tasks.clone())));
    let mut lister = scan
        .slowed(0, 1)
        .operator_with(ctx)
        .lister_with("/")
        .glob("s/*/_meta.json")
        .await
        .unwrap();
    assert!(lister.try_next().await.unwrap().is_some());
    assert_eq!(tasks.lock().unwrap().len(), LIST_CONCURRENCY - 2);
}

#[tokio::test]
async fn denied_key_prefixes_list_the_directory() {
    let [_, walk] = ObjectStore::pair(skewed(0, 0));
    let expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    let walk_requests = walk.take_requests().len();
    // A policy that allows only `prefix` values that end with `/`.
    let failing = Arc::new(ObjectStore {
        keys: walk.keys.clone(),
        start_after: true,
        reports_pages: false,
        empty_pages: 0,
        fail: Some(|prefix, _| {
            (!prefix.ends_with('/')).then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
        }),
        reversed: false,
        yields: [0; 2],
        requests: Arc::default(),
    });
    assert_eq!(
        paths(&failing.operator(), "/", "s/*/_meta.json", None).await,
        expected
    );
    // After the first denial, the walk lists whole directories.
    let requests = failing.take_requests();
    let denied = requests
        .iter()
        .filter(|request| request.0.ends_with("_meta.json"));
    assert_eq!(denied.count(), 1);
    assert_eq!(requests.len(), walk_requests + 1);
}

#[tokio::test]
async fn a_denied_directory_keeps_key_prefixes() {
    let [_, walk] = ObjectStore::pair(skewed(0, 0));
    // A policy that denies `s/d000/` and each key prefix in it.
    let failing = Arc::new(ObjectStore {
        keys: walk.keys.clone(),
        start_after: true,
        reports_pages: false,
        empty_pages: 0,
        fail: Some(|prefix, _| {
            prefix
                .starts_with("s/d000/")
                .then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
        }),
        reversed: false,
        yields: [0; 2],
        requests: Arc::default(),
    });
    let expected: Vec<_> = (1..200)
        .map(|directory| format!("s/d{directory:03}/_meta.json"))
        .collect();
    assert_eq!(
        paths(&failing.operator(), "/", "s/*/_meta.json", None).await,
        expected
    );
    let mut directories: Vec<_> = failing
        .take_requests()
        .into_iter()
        .map(|request| request.0)
        .filter(|listed| listed.ends_with('/'))
        .collect();
    directories.sort_unstable();
    assert_eq!(directories, ["s/", "s/d000/"]);
}

/// Lists the key prefix `s/d000/_meta.json` through `lister`, and the directory
/// `s/d000/` through `directory`.
fn key_prefix_lister(lister: oio::Lister, directory: &Servicer) -> KeyPrefixLister {
    let ctx = OperationContext::default();
    KeyPrefixLister {
        lister,
        fallback: Fallback::Ready(directory.clone(), ctx, "s/d000/".to_owned(), OpList::new()),
        denied: Arc::default(),
    }
}

fn denies_key_prefixes(prefix: &str, _: bool) -> Option<Error> {
    (!prefix.ends_with('/')).then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
}

/// Answers with its responses in order, then with a denial. The entries at
/// the front are buffered.
struct Scripted(VecDeque<Result<Option<oio::Entry>>>);

impl oio::List for Scripted {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        self.0
            .pop_front()
            .unwrap_or_else(|| Err(Error::new(ErrorKind::PermissionDenied, "denied")))
    }

    fn next_buffered(&mut self, _: oio::BufferedEntries) -> Option<oio::Entry> {
        match self.0.front() {
            Some(Ok(Some(_))) => self.0.pop_front()?.ok().flatten(),
            _ => None,
        }
    }
}

#[tokio::test]
async fn a_returned_entry_ends_the_directory_fallback() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    let scan: Servicer = scan;
    for buffered in [true, false] {
        let entry = oio::Entry::new("s/d000/_meta.json", MetadataBuilder::file(0).build());
        let scripted = Scripted(VecDeque::from([Ok(Some(entry))]));
        let mut lister = key_prefix_lister(Box::new(scripted), &scan);
        if buffered {
            assert!(lister.next_buffered(oio::BufferedEntries).is_some());
        } else {
            assert!(lister.next().await.unwrap().is_some());
        }
        // Listing the directory now would return the entry again.
        let err = lister.next().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    }
}

#[tokio::test]
async fn an_error_before_the_first_entry_keeps_the_directory_fallback() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    let scan: Servicer = scan;
    let slow_down = Error::new(ErrorKind::Unexpected, "slow down").set_temporary();
    let mut lister = key_prefix_lister(Box::new(Scripted(VecDeque::from([Err(slow_down)]))), &scan);
    assert_eq!(
        lister.next().await.unwrap_err().kind(),
        ErrorKind::Unexpected
    );
    let entry = lister.next().await.unwrap().unwrap();
    assert_eq!(entry.path(), "s/d000/_meta.json");
    assert!(lister.denied.load(Ordering::Acquire));
}

#[tokio::test]
async fn a_directory_error_keeps_key_prefixes() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    let failing: Servicer = scan.failing(|prefix, recursive| {
        (prefix == "s/d000/")
            .then(|| Error::new(ErrorKind::Unexpected, "slow down").set_temporary())
            .or_else(|| denies_key_prefixes(prefix, recursive))
    });
    let ctx = OperationContext::default();
    let key_prefix = failing
        .list(&ctx, "s/d000/_meta.json", OpList::new())
        .unwrap();
    let mut lister = key_prefix_lister(key_prefix, &failing);
    assert_eq!(
        lister.next().await.unwrap_err().kind(),
        ErrorKind::Unexpected
    );
    assert!(!lister.denied.load(Ordering::Acquire));
}

#[tokio::test]
async fn a_cancelled_directory_fallback_still_stops_key_prefixes() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    // Each page waits for one poll before it answers.
    let failing: Servicer = scan.failing(denies_key_prefixes).slowed(1, 0);
    let ctx = OperationContext::default();
    let key_prefix = failing
        .list(&ctx, "s/d000/_meta.json", OpList::new())
        .unwrap();
    let mut lister = key_prefix_lister(key_prefix, &failing);
    {
        // Like a timeout, drop the call while the directory page is pending.
        let mut next = pin!(lister.next());
        assert!(next.as_mut().now_or_never().is_none());
        assert!(next.as_mut().now_or_never().is_none());
    }
    let entry = lister.next().await.unwrap().unwrap();
    assert_eq!(entry.path(), "s/d000/_meta.json");
    assert!(lister.denied.load(Ordering::Acquire));
}

#[tokio::test]
async fn a_page_fetch_without_a_request_keeps_the_directory_fallback() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    let hidden: Servicer = Arc::new(ObjectStore {
        keys: scan.keys.clone(),
        start_after: true,
        reports_pages: false,
        empty_pages: 0,
        fail: Some(denies_key_prefixes),
        reversed: false,
        yields: [0; 2],
        requests: Arc::default(),
    });
    let ctx = OperationContext::default();
    let key_prefix = hidden
        .list(&ctx, "s/d000/_meta.json", OpList::new())
        .unwrap();
    let mut lister = key_prefix_lister(key_prefix, &hidden);
    lister.fetch_page(oio::BufferedEntries).await.unwrap();
    let entry = lister.next().await.unwrap().unwrap();
    assert_eq!(entry.path(), "s/d000/_meta.json");
}

#[tokio::test]
async fn probes_below_a_name_prefix_list_no_key_prefix() {
    let [scan, walk] =
        ObjectStore::pair((0..20).map(|directory| format!("w/d{directory:02}/x.jpg")));
    let expected = paths(&walk.operator(), "w/d", "d0*/*.jpg", None).await;
    assert_eq!(expected.len(), 10);
    // The walk waits, so the probe page arrives first.
    let slow = scan.slowed(1000, 0);
    assert_eq!(
        paths(&slow.operator(), "w/d", "d0*/*.jpg", None).await,
        expected
    );
    assert_eq!(slow.take_requests()[0].0, "w/d");
}

#[tokio::test]
async fn walks_of_a_key_prefix_list_siblings_ahead() {
    let keys = (0..1_200).map(|directory| format!("p/1{directory:04}/f.parquet"));
    let [scan, walk] = ObjectStore::pair(keys);
    let expected = paths(&walk.operator(), "/", "p/1*/f.parquet", None).await;
    let executor = CountingSpawn::default();
    let spawned = executor.0.clone();
    let ctx = OperationContext::default().with_executor(Executor::with(executor));
    assert_eq!(
        paths(&scan.operator_with(ctx), "/", "p/1*/f.parquet", None).await,
        expected
    );
    assert!(spawned.load(std::sync::atomic::Ordering::Relaxed) > 0);
    assert!(
        scan.take_requests()
            .iter()
            .any(|request| request.0 == "p/1" && !request.1)
    );
}

#[tokio::test]
async fn denied_key_prefix_probes_list_the_directory() {
    let [scan, _] =
        ObjectStore::pair((0..200).map(|directory| format!("s/d{directory:03}/_meta.json")));
    // A policy that allows only `prefix` values that end with `/`.
    let failing = scan.failing(|prefix, _| {
        (!prefix.ends_with('/')).then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
    });
    let expected: Vec<_> = (100..200)
        .map(|directory| format!("s/d{directory:03}/_meta.json"))
        .collect();
    assert_eq!(
        paths(&failing.operator(), "/", "s/d1*/_meta.json", None).await,
        expected
    );
    let requests: Vec<_> = failing
        .take_requests()
        .into_iter()
        .map(|request| (request.0, request.1))
        .collect();
    assert_eq!(
        requests,
        [("s/d1".to_owned(), true), ("s/".to_owned(), true)]
    );
}

#[tokio::test]
async fn denied_key_prefix_probes_stop_key_prefixes() {
    let [scan, _] = ObjectStore::pair(skewed(0, 999));
    let failing = scan.failing(|prefix, _| {
        (!prefix.ends_with('/')).then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
    });
    let expected: Vec<_> = (100..200)
        .map(|directory| format!("s/d{directory:03}/_meta.json"))
        .collect();
    assert_eq!(
        paths(&failing.operator(), "/", "s/d1*/_meta.json", None).await,
        expected
    );
    let requests = failing.take_requests();
    let denied = requests.iter().filter(|request| !request.0.ends_with('/'));
    assert_eq!(denied.count(), 1, "{requests:?}");
}

#[tokio::test]
async fn unordered_listings_return_every_match() {
    let [scan, walk] =
        ObjectStore::pair(["a/x.jpg", "b/x.jpg", "c/x.jpg", "d/x.jpg"].map(String::from));
    let unordered = Arc::new(ObjectStore {
        keys: scan.keys.clone(),
        start_after: true,
        reports_pages: true,
        empty_pages: 0,
        fail: None,
        reversed: true,
        yields: [0; 2],
        requests: Arc::default(),
    });
    for limit in [Some(2), None] {
        let mut expected = paths(&walk.operator(), "/", "*/*.jpg", limit).await;
        expected.sort_unstable();
        let mut got = paths(&unordered.operator(), "/", "*/*.jpg", limit).await;
        got.sort_unstable();
        assert_eq!(got, expected, "limit {limit:?}");
    }
}

#[tokio::test]
async fn empty_names_match_like_the_walk() {
    let [scan, walk] = ObjectStore::pair(["a//x", "a/y", "b/z"].map(String::from));
    for (pattern, matches) in [
        ("{a,b}/*", ["a//", "a/y", "b/z"].as_slice()),
        ("*/*/", &["a//"]),
    ] {
        let expected = paths(&walk.operator(), "/", pattern, None).await;
        assert_eq!(expected, matches, "{pattern}");
        assert_eq!(paths(&scan.operator(), "/", pattern, None).await, expected);
    }
}
