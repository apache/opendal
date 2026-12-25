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

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use http::{Method, Request, Response};
use opendal_core::{Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Operator, Result};
use opendal_service_baidu_netdisk::BaiduNetdisk;
use serde_json::{Value, json};

const APP: &str = "/apps/MyApp/";
const ROOT: &str = "/apps/MyApp/data/";

#[derive(Clone)]
struct Netdisk(Arc<Mutex<BTreeSet<String>>>);

impl Netdisk {
    fn new(paths: impl IntoIterator<Item = String>) -> Self {
        Self(Arc::new(Mutex::new(paths.into_iter().collect())))
    }

    fn operator(&self, root: &str) -> Result<Operator> {
        let op = Operator::new(
            BaiduNetdisk::default()
                .root(root)
                .access_token("test-token"),
        )?;
        let ctx = op
            .base_context()
            .with_http_transport(HttpTransporter::new(self.clone()));
        Ok(op.with_context(ctx))
    }
}

fn metadata(path: &str) -> Value {
    json!({"fs_id": 1, "path": path.trim_end_matches('/'), "isdir": u8::from(path.ends_with('/'))})
}

impl HttpTransport for Netdisk {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        let query: HashMap<_, _> =
            form_urlencoded::parse(req.uri().query().unwrap().as_bytes()).collect();
        let mut paths = self.0.lock().unwrap();
        let response = match (req.method(), query["method"].as_ref()) {
            (&Method::GET, "meta") => {
                let list: Vec<_> = paths
                    .iter()
                    .filter(|path| path.trim_end_matches('/') == query["path"].as_ref())
                    .map(|path| metadata(path))
                    .collect();
                json!({"errno": 0, "list": list})
            }
            (&Method::GET, "list") => {
                let dir = format!("{}/", query["dir"]);
                assert!(paths.contains(&dir), "unexpected listing of {dir}");
                let start = query["start"].parse().unwrap();
                let limit = query["limit"].parse().unwrap();
                assert!((1..=1000).contains(&limit));
                let list: Vec<_> = paths
                    .iter()
                    .filter(|path| {
                        path.strip_prefix(&dir).is_some_and(|child| {
                            !child.is_empty() && !child.trim_end_matches('/').contains('/')
                        })
                    })
                    .skip(start)
                    .take(limit)
                    .map(|path| metadata(path))
                    .collect();
                json!({"errno": 0, "list": list})
            }
            (&Method::POST, "filemanager") if query["opera"] == "delete" => {
                let body = req.body().to_bytes();
                let form: HashMap<_, _> = form_urlencoded::parse(&body).collect();
                let targets: Vec<String> = serde_json::from_str(&form["filelist"]).unwrap();
                let info: Vec<_> = targets
                    .iter()
                    .map(|target| {
                        let directory = format!("{target}/");
                        let count = paths.len();
                        paths.retain(|path| path != target && !path.starts_with(&directory));
                        json!({"errno": if paths.len() < count { 0 } else { -9 }})
                    })
                    .collect();
                json!({"errno": 0, "info": info})
            }
            _ => panic!("unexpected Baidu Netdisk operation"),
        };
        let body = Buffer::from(response.to_string());
        let size = body.len() as u64;
        Ok(Response::new(HttpBody::new(
            futures::stream::iter([Ok(body)]),
            Some(size),
        )))
    }
}

#[test]
fn nonrecursive_delete_preserves_empty_and_populated_roots() -> Result<()> {
    block_on(async {
        let disk = Netdisk::new(
            [ROOT, "/apps/MyApp/data/file", "/apps/MyApp/empty/"]
                .into_iter()
                .map(str::to_owned),
        );
        let parent = disk.operator(APP)?;

        disk.operator(ROOT)?.delete("/").await?;
        disk.operator("/apps/MyApp/empty/")?.delete("/").await?;

        assert!(parent.stat("data/").await?.is_dir());
        assert!(parent.exists("data/file").await?);
        assert!(parent.stat("empty/").await?.is_dir());
        Ok(())
    })
}

#[test]
fn recursive_delete_clears_all_pages_and_preserves_the_root() -> Result<()> {
    block_on(async {
        let disk = Netdisk::new(
            [
                ROOT,
                "/apps/MyApp/data/dir/",
                "/apps/MyApp/data/dir/nested",
                "/apps/MyApp/data-sibling",
            ]
            .into_iter()
            .map(str::to_owned)
            .chain((0..1000).map(|i| format!("{ROOT}file-{i:04}"))),
        );
        let op = disk.operator(ROOT)?;
        let parent = disk.operator(APP)?;

        op.delete_with("/").recursive(true).await?;

        assert!(parent.stat("data/").await?.is_dir());
        let entries = parent.list("data/").await?;
        assert!(entries.iter().all(|entry| entry.path() == "data/"));
        assert!(!parent.exists("data/dir/nested").await?);
        assert!(parent.exists("data-sibling").await?);
        Ok(())
    })
}

#[test]
fn named_directory_delete_depends_on_recursion() -> Result<()> {
    block_on(async {
        let disk = Netdisk::new(
            [
                ROOT,
                "/apps/MyApp/data/dir/",
                "/apps/MyApp/data/dir/file",
                "/apps/MyApp/data/dir-sibling",
                "/apps/MyApp/data/empty/",
            ]
            .into_iter()
            .map(str::to_owned),
        );
        let op = disk.operator(ROOT)?;

        let err = op.delete("dir").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsADirectory);
        assert!(op.exists("dir/file").await?);
        op.delete_with("dir/").recursive(true).await?;
        assert!(!op.exists("dir/").await?);
        assert!(!op.exists("dir/file").await?);
        assert!(op.exists("dir-sibling").await?);
        op.delete("empty/").await?;
        assert!(!op.exists("empty/").await?);
        Ok(())
    })
}
