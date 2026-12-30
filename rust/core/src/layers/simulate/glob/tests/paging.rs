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

use std::pin::pin;
use std::task::{Context, Poll, Waker};

use neostream::TryStreamExt;
use tokio::sync::{mpsc, oneshot};

use super::*;

type Request = (String, oneshot::Sender<()>);

fn poll_once<F: Future>(future: F) -> Option<F::Output> {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

#[derive(Clone, Debug)]
pub(super) struct FixturePages {
    requests: mpsc::UnboundedSender<Request>,
    split: Option<(&'static str, usize)>,
    hold_children: bool,
}

struct Pages {
    fixture: FixturePages,
    path: String,
    entries: Vec<oio::Entry>,
}

impl FixturePages {
    pub(super) fn lister(&self, path: &str, entries: Vec<oio::Entry>) -> oio::Lister {
        Box::new(oio::PageLister::new(Pages {
            fixture: self.clone(),
            path: path.to_owned(),
            entries,
        }))
    }
}

impl oio::PageList for Pages {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        let split = self.fixture.split.filter(|(path, _)| *path == self.path);
        if let Some((_, count)) = split
            && ctx.token.is_empty()
        {
            ctx.entries.extend(self.entries[..count].iter().cloned());
            ctx.token = "page-two".into();
            return Ok(());
        }
        if split.is_some() || (self.fixture.hold_children && self.path != "/") {
            let (release, wait) = oneshot::channel();
            self.fixture
                .requests
                .send((self.path.clone(), release))
                .unwrap();
            wait.await.unwrap();
        }
        let offset = split.map_or(0, |(_, count)| count);
        ctx.entries.extend(self.entries[offset..].iter().cloned());
        ctx.done = true;
        Ok(())
    }
}

fn operator(
    paths: &[&str],
    split: Option<(&'static str, usize)>,
    hold_children: bool,
) -> (Operator, mpsc::UnboundedReceiver<Request>) {
    let (requests, receiver) = mpsc::unbounded_channel();
    let fixture = ListFixture {
        pages: Some(FixturePages {
            requests,
            split,
            hold_children,
        }),
        ..ListFixture::tree(paths)
    };
    let ctx = OperationContext::default().with_executor(Executor::with(NoBackgroundTasks));
    let op = Operator::from_parts(ctx, Arc::new(fixture)).layer(SimulateLayer::default());
    (op, receiver)
}

#[tokio::test]
async fn glob_descends_before_listing_siblings() -> Result<()> {
    let paths = ["a/", "b/", "a/1/", "a/2/", "a/1/file.jpg", "a/2/file.jpg"];
    let (op, mut requests) = operator(&paths, None, true);
    let mut list = pin!(op.list_with("/").glob("*/*/*.jpg").into_future());
    for expected in ["a/", "a/1/", "a/2/", "b/"] {
        assert!(poll_once(list.as_mut()).is_none());
        let (path, release) = requests.try_recv().unwrap();
        assert_eq!(path, expected);
        assert!(requests.try_recv().is_err());
        release.send(()).unwrap();
    }
    let entries = poll_once(list).unwrap()?;
    assert_eq!(
        entries.iter().map(Entry::path).collect::<Vec<_>>(),
        ["a/1/file.jpg", "a/2/file.jpg"]
    );
    Ok(())
}

#[tokio::test]
async fn glob_yields_first_match_before_requesting_next_page() -> Result<()> {
    for (paths, directory, pattern) in [
        (&["first.jpg", "second.jpg"][..], "/", "*.jpg"),
        (
            &["a/", "b/", "b/first.jpg", "b/second.jpg"][..],
            "b/",
            "*/*.jpg",
        ),
    ] {
        let (op, mut requests) = operator(paths, Some((directory, 1)), false);
        let mut lister = op.lister_with("/").glob(pattern).await?;
        let first = poll_once(lister.try_next()).expect("first match is ready")?;
        assert_eq!(first.unwrap().path(), paths[paths.len() - 2]);
        assert!(
            requests.try_recv().is_err(),
            "second page was requested before the first match"
        );

        let mut next = pin!(lister.try_next());
        assert!(poll_once(next.as_mut()).is_none());
        let (path, release) = requests.try_recv().unwrap();
        assert_eq!(path, directory);
        release.send(()).unwrap();
        assert_eq!(next.await?.unwrap().path(), paths[paths.len() - 1]);
    }
    Ok(())
}

#[tokio::test]
async fn glob_leaves_the_parent_page_unrequested_while_descending() -> Result<()> {
    for finish in [true, false] {
        let (op, mut requests) = operator(&["a/", "b/", "c/", "a/file.jpg"], Some(("/", 2)), true);
        let mut lister = op.lister_with("/").glob("*/*.jpg").await?;
        {
            let mut first = pin!(lister.try_next());
            assert!(poll_once(first.as_mut()).is_none());
            let (path, release) = requests.try_recv().unwrap();
            assert_eq!(path, "a/");
            release.send(()).unwrap();
            assert_eq!(poll_once(first).unwrap()?.unwrap().path(), "a/file.jpg");
        }
        assert!(requests.try_recv().is_err());
        if finish {
            let mut rest = pin!(lister.try_next());
            for expected in ["b/", "/", "c/"] {
                assert!(poll_once(rest.as_mut()).is_none());
                let (path, release) = requests.try_recv().unwrap();
                assert_eq!(path, expected);
                release.send(()).unwrap();
            }
            assert!(poll_once(rest).unwrap()?.is_none());
        } else {
            drop(lister);
            assert!(requests.try_recv().is_err());
        }
    }
    Ok(())
}
