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

use std::sync::Arc;

use bytes::Buf;

use super::core::{ErrorContext, HfCore, PathInfo, parse_error};
use opendal_core::raw::*;
use opendal_core::*;

struct FileTree {
    files: Vec<PathInfo>,
    next_cursor: Option<String>,
}

/// Extract the cursor value from a Link header's "next" URL.
fn parse_next_cursor(link_str: &str) -> Option<String> {
    for link in link_str.split(',') {
        if link.contains("rel=\"next\"") || link.contains("rel='next'") {
            let (_, rest) = link.split_once('<')?;
            let (url, _) = rest.split_once('>')?;
            let (_, query) = url.split_once('?')?;
            if let Some(cursor) = query
                .split('&')
                .find_map(|p| p.strip_prefix("cursor="))
                .filter(|v| !v.is_empty())
            {
                return Some(cursor.to_string());
            }
        }
    }
    None
}

pub struct HfLister {
    core: Arc<HfCore>,
    ctx: OperationContext,
    /// The directory path to list via the tree API (always ends with `/` or is empty for root).
    list_path: String,
    /// The requested prefix relative to the repository, including any trailing `/`.
    prefix: String,
    recursive: bool,
}

impl HfLister {
    pub fn new(core: Arc<HfCore>, ctx: OperationContext, path: String, recursive: bool) -> Self {
        let prefix = build_absolute_path(&core.root, &path);
        let list_path = if path.ends_with('/') {
            path
        } else {
            // List the parent when the prefix ends within a path segment.
            match path.rfind('/') {
                Some(pos) => path[..=pos].to_string(),
                None => String::new(),
            }
        };
        Self {
            core,
            ctx,
            list_path,
            prefix,
            recursive,
        }
    }

    async fn file_tree(
        &self,
        path: &str,
        recursive: bool,
        cursor: Option<&str>,
    ) -> Result<FileTree> {
        let uri = self.core.repo.uri(&self.core.root, path);
        let url = uri.file_tree_url(&self.core.endpoint, recursive, cursor);

        let req = self
            .core
            .request(http::Method::GET, &url, Operation::List, "FileTree")?
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let resp = self.core.send(&self.ctx, req).await?;
        if !resp.status().is_success() {
            let (parts, _) = resp.into_parts();
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("FileTree")),
                parts,
            ));
        }
        let (parts, mut body) = resp.into_parts();
        let buffer = body.to_buffer().await?;
        let files: Vec<PathInfo> =
            serde_json::from_reader(buffer.reader()).map_err(new_json_deserialize_error)?;

        let next_cursor = parts
            .headers
            .get(http::header::LINK)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_next_cursor);

        Ok(FileTree { files, next_cursor })
    }
}

impl oio::PageList for HfLister {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        let cursor = if ctx.token.is_empty() {
            None
        } else {
            Some(ctx.token.as_str())
        };

        let response = match self
            .file_tree(&self.list_path, self.recursive, cursor)
            .await
        {
            Ok(r) => r,
            // HF returns 404 when a path doesn't exist; treat as empty listing.
            Err(e) if e.kind() == ErrorKind::NotFound => {
                ctx.done = true;
                return Ok(());
            }
            Err(e) => return Err(e),
        };

        match response.next_cursor {
            Some(next_cursor) if !next_cursor.is_empty() && next_cursor != ctx.token => {
                ctx.token = next_cursor;
            }
            _ => {
                ctx.done = true;
            }
        }

        for info in response.files {
            let path = if info.entry_mode().is_dir() {
                format!("{}/", info.path)
            } else {
                info.path.clone()
            };
            let repo_path = path.strip_prefix('/').unwrap_or(&path);
            // The tree URL omits the trailing slash, so HF can return the file at `path` for `path/`.
            if !repo_path.starts_with(&self.prefix) {
                continue;
            }

            let rel_path = build_relative_path(&self.core.root, repo_path);
            ctx.entries
                .push_back(oio::Entry::with(rel_path, info.metadata()?));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;

    use super::super::core::HfRepoType;
    use super::super::core::test_utils::create_test_core;
    use super::*;
    use opendal_core::raw::oio::PageList;

    #[test]
    fn test_parse_next_cursor() {
        let link =
            r#"<https://huggingface.co/api/models/org/model/tree/main?cursor=abc123>; rel="next""#;
        assert_eq!(parse_next_cursor(link), Some("abc123".to_string()));
    }

    #[test]
    fn test_parse_next_cursor_no_next() {
        let link =
            r#"<https://huggingface.co/api/models/org/model/tree/main?cursor=abc123>; rel="prev""#;
        assert_eq!(parse_next_cursor(link), None);
    }

    #[test]
    fn test_parse_next_cursor_ignores_empty_cursor() {
        let empty_only =
            r#"<https://huggingface.co/api/models/org/model/tree/main?cursor=>; rel="next""#;
        assert_eq!(parse_next_cursor(empty_only), None);

        let empty_with_other_params = r#"<https://huggingface.co/api/models/org/model/tree/main?expand=True&cursor=&limit=50>; rel="next""#;
        assert_eq!(parse_next_cursor(empty_with_other_params), None);

        let missing_query =
            r#"<https://huggingface.co/api/models/org/model/tree/main>; rel="next""#;
        assert_eq!(parse_next_cursor(missing_query), None);
    }

    #[tokio::test]
    async fn test_list_stops_on_empty_or_repeated_cursor() -> Result<()> {
        use std::sync::Mutex;
        use std::time::Duration;

        use super::super::core::test_utils::create_test_core_with;

        struct ScriptedPage {
            links: Vec<&'static str>,
            body: &'static str,
        }

        #[derive(Clone)]
        struct ScriptedListTransport {
            pages: Arc<Mutex<VecDeque<ScriptedPage>>>,
            requests: Arc<Mutex<Vec<String>>>,
        }

        impl HttpTransport for ScriptedListTransport {
            async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
                self.requests.lock().unwrap().push(req.uri().to_string());
                let page = self
                    .pages
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected extra list request");
                let mut builder = http::Response::builder().status(http::StatusCode::OK);
                for link in page.links {
                    builder = builder.header(http::header::LINK, link);
                }
                let data = bytes::Bytes::from_static(page.body.as_bytes());
                let size = data.len() as u64;
                Ok(builder
                    .header(http::header::CONTENT_LENGTH, size)
                    .body(HttpBody::new(
                        futures::stream::iter(vec![Ok(Buffer::from(data))]),
                        Some(size),
                    ))
                    .unwrap())
            }
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            // Case 1: empty `?cursor=` must terminate pagination on page 1.
            let transport = ScriptedListTransport {
                pages: Arc::new(Mutex::new(VecDeque::from([ScriptedPage {
                    links: vec![
                        r#"<https://huggingface.co/api/models/org/repo/tree/main?cursor=>; rel="next""#,
                    ],
                    body: r#"[{"type":"file","oid":"1","size":10,"path":"a.txt"}]"#,
                }]))),
                requests: Arc::new(Mutex::new(Vec::new())),
            };
            let (core, ctx, transport) = create_test_core_with(
                transport,
                HfRepoType::Model,
                "org/repo",
                "main",
                "https://huggingface.co",
            );
            let lister = HfLister::new(Arc::new(core), ctx, String::new(), false);
            let mut page_ctx = oio::PageContext {
                done: false,
                token: String::new(),
                entries: VecDeque::new(),
            };
            lister.next_page(&mut page_ctx).await?;
            assert!(page_ctx.done);
            assert_eq!(page_ctx.entries.len(), 1);
            assert_eq!(transport.requests.lock().unwrap().len(), 1);

            // Case 2: server repeating the same cursor must terminate pagination.
            let transport = ScriptedListTransport {
                pages: Arc::new(Mutex::new(VecDeque::from([
                    ScriptedPage {
                        links: vec![
                            r#"<https://huggingface.co/api/models/org/repo/tree/main?cursor=c1>; rel="next""#,
                        ],
                        body: r#"[{"type":"file","oid":"1","size":10,"path":"a.txt"}]"#,
                    },
                    ScriptedPage {
                        links: vec![
                            r#"<https://huggingface.co/api/models/org/repo/tree/main?cursor=c1>; rel="next""#,
                        ],
                        body: r#"[{"type":"file","oid":"2","size":20,"path":"b.txt"}]"#,
                    },
                ]))),
                requests: Arc::new(Mutex::new(Vec::new())),
            };
            let (core, ctx, transport) = create_test_core_with(
                transport,
                HfRepoType::Model,
                "org/repo",
                "main",
                "https://huggingface.co",
            );
            let lister = HfLister::new(Arc::new(core), ctx, String::new(), false);
            let mut page_ctx = oio::PageContext {
                done: false,
                token: String::new(),
                entries: VecDeque::new(),
            };
            lister.next_page(&mut page_ctx).await?;
            assert!(!page_ctx.done);
            assert_eq!(page_ctx.token, "c1");
            lister.next_page(&mut page_ctx).await?;
            assert!(page_ctx.done);
            assert_eq!(page_ctx.entries.len(), 2);
            assert_eq!(transport.requests.lock().unwrap().len(), 2);

            Ok(())
        })
        .await
        .expect("test timed out")
    }

    #[tokio::test]
    async fn test_bucket_directory_stat_and_list() -> Result<()> {
        use opendal_core::layers::SimulateLayer;

        struct BucketTree;

        impl HttpTransport for BucketTree {
            async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
                let (entries, next) = match req.uri().path() {
                    "/api/buckets/org/bucket/tree/fixture"
                    | "/api/buckets/org/bucket/tree/fixture/file" => {
                        (r#"[{"type":"file","size":4,"path":"fixture/file"}]"#, false)
                    }
                    "/api/buckets/org/bucket/tree/fixture/shared"
                        if req
                            .uri()
                            .query()
                            .is_some_and(|q| q.contains("cursor=children")) =>
                    {
                        (
                            r#"[{"type":"file","size":4,"path":"fixture/shared/child"}]"#,
                            false,
                        )
                    }
                    "/api/buckets/org/bucket/tree/fixture/shared" => (
                        r#"[{"type":"file","size":4,"path":"fixture/shared"}]"#,
                        true,
                    ),
                    path => panic!("unexpected request to {path}"),
                };
                let mut response = http::Response::builder();
                if next {
                    response = response.header(
                        http::header::LINK,
                        r#"<https://huggingface.test/api/buckets/org/bucket/tree/fixture/shared?cursor=children>; rel="next""#,
                    );
                }
                let size = entries.len() as u64;
                Ok(response
                    .header(http::header::CONTENT_LENGTH, size)
                    .body(HttpBody::new(
                        futures::stream::iter([Ok(Buffer::from(entries))]),
                        Some(size),
                    ))
                    .unwrap())
            }
        }

        let op = Operator::new(
            crate::Hf::default()
                .disable_config_load()
                .endpoint("https://huggingface.test")
                .repo_type("bucket")
                .repo_id("org/bucket")
                .root("fixture"),
        )?
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(BucketTree)))
        .layer(SimulateLayer::default());

        let err = op.stat("file/").await.expect_err("file has no children");
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert!(op.list("file/").await?.is_empty());

        let entries = op.list("file").await?;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path(), "file");
        assert_eq!(entries[0].metadata().mode(), EntryMode::FILE);

        assert_eq!(op.stat("shared/").await?.mode(), EntryMode::DIR);
        let children = op.list_with("shared/").recursive(true).await?;
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].path(), "shared/child");
        assert_eq!(children[0].metadata().mode(), EntryMode::FILE);

        Ok(())
    }

    #[tokio::test]
    async fn test_list_model_root() -> Result<()> {
        let (core, ctx, mock_client) = create_test_core(
            HfRepoType::Model,
            "test-user/test-repo",
            "main",
            "https://huggingface.co",
        );
        let lister = HfLister::new(Arc::new(core), ctx, String::new(), false);
        let mut page_ctx = oio::PageContext {
            done: false,
            token: String::new(),
            entries: VecDeque::new(),
        };

        lister.next_page(&mut page_ctx).await?;

        assert_eq!(
            mock_client.get_captured_url(),
            "https://huggingface.co/api/models/test-user/test-repo/tree/main?expand=True"
        );
        assert!(page_ctx.done);
        let entry = page_ctx.entries.pop_front().expect("entry must exist");
        assert_eq!(entry.path(), "test.txt");
        assert_eq!(entry.metadata().mode(), EntryMode::FILE);
        assert_eq!(entry.metadata().content_length(), 100);

        Ok(())
    }
}
