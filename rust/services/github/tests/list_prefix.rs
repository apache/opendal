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

use std::sync::atomic::{AtomicBool, Ordering};

use http::{Request, Response, StatusCode};
use opendal_core::raw::{OpList, Service, oio::List};
use opendal_core::*;
use opendal_service_github::Github;

struct Contents {
    fail_tree_once: AtomicBool,
}

impl HttpTransport for Contents {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        let body = match req.uri().path() {
            "/repos/apache/opendal/contents/root/src/" => {
                r#"{
                "type": "dir",
                "git_url": "https://api.github.com/repos/apache/opendal/git/trees/src",
                "entries": [
                    {"path":"root/src/lib.rs","type":"file","sha":"file","size":42},
                    {"path":"root/src/lib","type":"dir","sha":"lib","size":0,
                     "git_url":"https://api.github.com/repos/apache/opendal/git/trees/lib"},
                    {"path":"root/src/other","type":"dir","sha":"other","size":0},
                    {"path":"root/src/vendor","type":"file","sha":"revision","size":0}
                ]
            }"#
            }
            "/repos/apache/opendal/contents/root/src/lib.rs/" => {
                r#"{"type":"file","path":"root/src/lib.rs","sha":"file","size":42,
                    "git_url":"https://api.github.com/repos/apache/opendal/git/blobs/file"}"#
            }
            "/repos/apache/opendal/git/trees/src" => {
                assert_eq!(req.uri().query(), Some("recursive=true"));
                r#"{"tree":[
                    {"path":"lib.rs","type":"blob","sha":"file","size":42},
                    {"path":"lib","type":"tree","sha":"lib"},
                    {"path":"lib/mod.rs","type":"blob","sha":"child","size":7},
                    {"path":"other","type":"tree","sha":"other"},
                    {"path":"vendor","type":"commit","sha":"revision"}
                ]}"#
            }
            "/repos/apache/opendal/git/trees/lib" => {
                assert_eq!(req.uri().query(), Some("recursive=true"));
                if self.fail_tree_once.swap(false, Ordering::Relaxed) {
                    return Ok(Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(HttpBody::empty())
                        .unwrap());
                }
                r#"{"tree":[{"path":"mod.rs","type":"blob","sha":"child","size":7}]}"#
            }
            path => panic!("unexpected list request: {path}"),
        };
        Ok(Response::new(HttpBody::from_buffer(Buffer::from(body))))
    }
}

fn operator(fail_tree_once: bool) -> Result<Operator> {
    let contents = Contents {
        fail_tree_once: AtomicBool::new(fail_tree_once),
    };
    Ok(Operator::new(
        Github::default()
            .owner("apache")
            .repo("opendal")
            .root("root"),
    )?
    .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(contents))))
}

#[tokio::test]
async fn recursive_list_preserves_submodule_metadata() -> Result<()> {
    let op = operator(false)?;
    for recursive in [false, true] {
        let entries = op.list_with("src/").recursive(recursive).await?;
        let submodule = entries.iter().find(|e| e.path() == "src/vendor").unwrap();
        assert!(submodule.metadata().is_file());
        assert_eq!(submodule.metadata().content_length(), 0);
        assert_eq!(submodule.metadata().etag(), Some("revision"));
        assert!(entries.iter().any(|e| e.path() == "src/lib.rs"));
    }
    Ok(())
}

#[tokio::test]
async fn retry_after_tree_error_returns_the_complete_page() -> Result<()> {
    let (ctx, service) = operator(true)?.into_parts();
    let mut options = options::ListOptions::default();
    options.recursive = true;
    let args = OpList::from_options(&service.capability(), options)?;
    let mut lister = service.list(&ctx, "src/li", args)?;
    assert!(lister.next().await.unwrap_err().is_temporary());

    let mut paths = Vec::new();
    while let Some(entry) = lister.next().await? {
        paths.push(entry.path().to_string());
    }
    assert_eq!(paths, ["src/lib.rs", "src/lib/", "src/lib/mod.rs"]);
    Ok(())
}

#[tokio::test]
async fn listing_beneath_a_file_returns_no_entries() -> Result<()> {
    let op = operator(false)?;
    for recursive in [false, true] {
        assert!(
            op.list_with("src/lib.rs/sub")
                .recursive(recursive)
                .await?
                .is_empty()
        );
    }
    Ok(())
}

#[tokio::test]
async fn list_file_and_partial_prefix_under_root() -> Result<()> {
    let op = operator(false)?;

    for recursive in [false, true] {
        let files = op.list_with("src/lib.rs").recursive(recursive).await?;
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path(), "src/lib.rs");
        assert_eq!(files[0].metadata().content_length(), 42);
        assert_eq!(files[0].metadata().etag(), Some("file"));

        let entries = op.list_with("src/li").recursive(recursive).await?;
        let mut paths: Vec<_> = entries.iter().map(Entry::path).collect();
        paths.sort_unstable();
        let mut expected = vec!["src/lib.rs", "src/lib/"];
        if recursive {
            expected.push("src/lib/mod.rs");
        }
        assert_eq!(paths, expected);
        assert!(
            op.list_with("src/absent")
                .recursive(recursive)
                .await?
                .is_empty()
        );
    }
    Ok(())
}
