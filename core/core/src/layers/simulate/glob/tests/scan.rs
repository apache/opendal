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
    requests: Arc<Mutex<Vec<Request>>>,
}

type Fail = fn(bool) -> Option<Error>;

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
        if let Some(error) = self.fail.and_then(|fail| fail(self.recursive)) {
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
            // Either the page holds the whole listing, or the walk runs unchanged.
            assert!(
                rest.is_empty() || rest == walked,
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
        requests: Arc::default(),
    });
    let expected = paths(&walk.operator(), "/", "s/*/_meta.json", None).await;
    assert_eq!(
        paths(&hidden.operator(), "/", "s/*/_meta.json", None).await,
        expected
    );
    assert_eq!(hidden.take_requests(), walk.take_requests());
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
    let failing = scan
        .failing(|recursive| recursive.then(|| Error::new(ErrorKind::PermissionDenied, "denied")));
    assert_eq!(
        paths(&failing.operator(), "/", "s/*/_meta.json", None).await,
        expected
    );
    assert_eq!(failing.take_requests().len(), walk_requests + 1);
}

#[tokio::test]
async fn temporary_probe_errors_reach_the_caller() {
    let [scan, _] = ObjectStore::pair(skewed(0, 0));
    let failing = scan.failing(|recursive| {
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
