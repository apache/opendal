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
    /// Empty pages that each recursive listing returns first.
    empty_pages: usize,
    /// The error for a request, given whether it is recursive.
    fail: Option<Fail>,
    /// Reverse the order of entries within each group in a page.
    reversed: bool,
    requests: Arc<Mutex<Vec<Request>>>,
}

type Fail = fn(bool) -> Option<Error>;

impl ObjectStore {
    fn new(keys: impl IntoIterator<Item = String>) -> Self {
        let keys = keys
            .into_iter()
            .map(|key| if key == "/" { String::new() } else { key })
            .collect::<BTreeSet<_>>();
        Self {
            keys: Arc::new(keys),
            empty_pages: 0,
            fail: None,
            reversed: false,
            requests: Arc::default(),
        }
    }

    fn operator(self: &Arc<Self>) -> Operator {
        Operator::from_parts(OperationContext::default(), self.clone())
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
            directories.reverse();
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
    type Lister = oio::PageLister<Pages>;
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
            .with_list_with_start_after(true)
    }

    fn hints(&self) -> Hints {
        Hints::new()
    }

    fn list(&self, _: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        Ok(oio::PageLister::new(Pages {
            keys: self.keys.clone(),
            requests: self.requests.clone(),
            prefix: path.to_owned(),
            recursive: args.recursive(),
            start_after: args.start_after().map(str::to_owned),
            limit: args.limit(),
            empty_pages: self.empty_pages,
            reversed: self.reversed,
            fail: self.fail,
        }))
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
async fn paged_walk_returns_all_matches_at_each_page_size() {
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
    let store = Arc::new(ObjectStore::new(keys));
    let op = store.operator();
    let wide_files: Vec<_> = (0..40).map(|i| format!("w/d{i:02}/x.jpg")).collect();
    let wide_dirs: Vec<_> = (0..40).map(|i| format!("w/d{i:02}/")).collect();
    let mut two_levels = vec![
        "a/b/", "a/c/", "a0/b/", "a0/x/", "b/b/", "b/x/", "b/猫/", "c/b/",
    ];
    two_levels.extend(wide_dirs.iter().map(String::as_str));
    let wide: Vec<_> = wide_files.iter().map(String::as_str).collect();
    let mut three_levels = vec![
        "a/b/x.jpg",
        "a/c/x.jpg",
        "a0/x/x.jpg",
        "b/x/x.jpg",
        "b/猫/x.jpg",
    ];
    three_levels.extend_from_slice(&wide);
    for (path, pattern, expected) in [
        ("/", "*/*.jpg", vec!["-/x.jpg", "a-b/x.jpg", "a/x.jpg"]),
        ("/", "*/*/*.jpg", three_levels),
        (
            "/",
            "*/b/**",
            vec![
                "a/b/",
                "a/b/c",
                "a/b/x.jpg",
                "a/b/y/",
                "a/b/y/c",
                "a0/b/",
                "a0/b/c",
                "b/b/",
                "b/b/b/",
                "b/b/b/c",
                "b/b/c",
                "c/b/",
                "c/b/c",
            ],
        ),
        ("/", "a*/**/c", vec!["a/b/c", "a/b/y/c", "a/c/", "a0/b/c"]),
        ("/", "*/*/", two_levels),
        (
            "/",
            "{a,b}/*",
            vec!["a/b/", "a/c/", "a/x.jpg", "b/b/", "b/x/", "b/猫/"],
        ),
        ("/", "*/*/c", vec!["a/b/c", "a0/b/c", "b/b/c", "c/b/c"]),
        ("a", "*/*.jpg", vec!["a-b/x.jpg", "a/x.jpg"]),
        (
            "b/",
            "*/*",
            vec!["b/b/b/", "b/b/c", "b/x/x.jpg", "b/猫/x.jpg"],
        ),
        ("/", "w/*/*.jpg", wide.clone()),
        ("w/d", "*/*", wide),
    ] {
        for limit in [Some(1), Some(2), Some(3), Some(10), None] {
            let mut got = paths(&op, path, pattern, limit).await;
            got.sort_unstable();
            assert_eq!(got, expected, "{path:?} {pattern:?} limit {limit:?}");
            assert!(
                store
                    .take_requests()
                    .iter()
                    .all(|request| request.3 == limit)
            );
        }
    }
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
async fn pruned_walk_skips_unrelated_subtrees() {
    let expected: Vec<_> = (0..200)
        .map(|directory| format!("s/d{directory:03}/_meta.json"))
        .collect();
    for (below_one, below_each) in [(0, 0), (1_000_000, 0), (0, 999)] {
        let store = Arc::new(ObjectStore::new(skewed(below_one, below_each)));
        assert_eq!(
            paths(&store.operator(), "/", "s/*/_meta.json", None).await,
            expected
        );
        let requests = store.take_requests();
        assert_eq!(requests.len(), 201);
        assert!(
            requests
                .iter()
                .all(|(path, recursive, _, _)| !recursive && !path.ends_with("/x/"))
        );
    }
    // A deep chain whose listing takes more than one page.
    let chain = "a/b/c/d/e/f/g/";
    let mut keys = vec![format!("{chain}x.jpg")];
    for child in ["h", "i", "j"] {
        keys.extend((0..1000).map(|key| format!("{chain}{child}/{key:04}")));
    }
    let store = Arc::new(ObjectStore::new(keys));
    let pattern = "*/*/*/*/*/*/*/x.jpg";
    assert_eq!(
        paths(&store.operator(), "/", pattern, None).await,
        [format!("{chain}x.jpg")]
    );
    assert_eq!(store.take_requests().len(), 8);
}

#[tokio::test]
async fn recursive_filter_skips_empty_pages() {
    let store = Arc::new(ObjectStore {
        empty_pages: 3,
        ..ObjectStore::new(["a/_meta.json".to_owned()])
    });
    assert_eq!(
        paths(&store.operator(), "/", "**/_meta.json", Some(1)).await,
        ["a/_meta.json"]
    );
    assert_eq!(store.take_requests().len(), 4);
}

#[tokio::test]
async fn pruned_walk_works_with_delimiter_only_access() {
    let store = Arc::new(ObjectStore {
        fail: Some(|recursive| {
            recursive.then(|| Error::new(ErrorKind::PermissionDenied, "denied"))
        }),
        ..ObjectStore::new(["a/_meta.json".to_owned()])
    });
    assert_eq!(
        paths(&store.operator(), "/", "?/_meta.json", Some(1)).await,
        ["a/_meta.json"]
    );
    assert_eq!(store.take_requests().len(), 2);
}

#[tokio::test]
async fn temporary_page_errors_reach_the_caller() {
    let store = Arc::new(ObjectStore {
        fail: Some(|_| Some(Error::new(ErrorKind::Unexpected, "slow down").set_temporary())),
        ..ObjectStore::new(["a/_meta.json".to_owned()])
    });
    for pattern in ["*/_meta.json", "**/_meta.json"] {
        let err = store
            .operator()
            .list_with("/")
            .glob(pattern)
            .await
            .unwrap_err();
        assert!(err.is_temporary());
    }
}

#[tokio::test]
async fn unordered_listings_return_every_match() {
    let expected = ["a/x.jpg", "b/x.jpg", "c/x.jpg", "d/x.jpg"];
    let store = Arc::new(ObjectStore {
        reversed: true,
        ..ObjectStore::new(expected.map(String::from))
    });
    for pattern in ["*/*.jpg", "**/*.jpg"] {
        for limit in [Some(2), None] {
            let mut got = paths(&store.operator(), "/", pattern, limit).await;
            got.sort_unstable();
            assert_eq!(got, expected, "{pattern} limit {limit:?}");
        }
    }
}

#[tokio::test]
async fn empty_names_match_like_the_walk() {
    let store = Arc::new(ObjectStore::new(["a//x", "a/y", "b/z"].map(String::from)));
    for (pattern, matches) in [
        ("{a,b}/*", ["a//", "a/y", "b/z"].as_slice()),
        ("*/*/", &["a//"]),
    ] {
        assert_eq!(
            paths(&store.operator(), "/", pattern, None).await,
            matches,
            "{pattern}"
        );
    }
}
