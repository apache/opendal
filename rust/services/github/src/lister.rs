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

use std::collections::VecDeque;
use std::sync::Arc;

use super::core::{GithubCore, ListResponse};
use opendal_core::raw::oio::Entry;
use opendal_core::raw::*;
use opendal_core::*;

pub struct GithubLister {
    core: Arc<GithubCore>,
    ctx: OperationContext,

    path: String,
    recursive: bool,
}

impl GithubLister {
    pub fn new(core: Arc<GithubCore>, ctx: OperationContext, path: &str, recursive: bool) -> Self {
        Self {
            core,
            ctx,

            path: path.to_string(),
            recursive,
        }
    }
}

impl oio::PageList for GithubLister {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        // A failed tree request must leave the page empty so a retry starts from scratch.
        let mut entries = std::mem::take(&mut ctx.entries);
        self.list_entries(&mut entries).await?;
        ctx.entries = entries;
        ctx.done = true;
        Ok(())
    }
}

impl GithubLister {
    async fn list_entries(&self, page: &mut VecDeque<Entry>) -> Result<()> {
        // The Contents API lists directories, not arbitrary string prefixes.
        let is_prefix = !self.path.ends_with('/');
        let dir = if is_prefix {
            get_parent(&self.path)
        } else {
            &self.path
        };
        let Some(ListResponse::Directory { git_url, entries }) =
            self.core.list(&self.ctx, dir).await?
        else {
            return Ok(());
        };

        if self.recursive && !is_prefix && entries.iter().any(|e| e.type_field == "dir") {
            return self.append_tree(page, dir, &git_url).await;
        }

        for entry in entries {
            let path = build_relative_path(&self.core.root, &entry.path);
            if is_prefix && !path.starts_with(&self.path) {
                continue;
            }
            if entry.type_field == "dir" {
                let path = format!("{path}/");
                page.push_back(Entry::new(&path, MetadataBuilder::dir().build()));
                if self.recursive {
                    let url = entry.git_url.as_deref().ok_or_else(|| {
                        Error::new(ErrorKind::Unexpected, "github directory has no git_url")
                    })?;
                    self.append_tree(page, &path, url).await?;
                }
            } else if !path.ends_with(".gitkeep") {
                let mut m = MetadataBuilder::file(entry.size);
                m.etag(entry.sha);
                page.push_back(Entry::new(&path, m.build()));
            }
        }
        Ok(())
    }

    async fn append_tree(&self, page: &mut VecDeque<Entry>, dir: &str, url: &str) -> Result<()> {
        let tree = self.core.list_with_recursive(&self.ctx, url).await?;
        for t in tree {
            let path = if dir == "/" {
                t.path
            } else {
                format!("{dir}{}", t.path)
            };
            let entry = if t.type_field == "tree" {
                let path = format!("{path}/");
                Entry::new(&path, MetadataBuilder::dir().build())
            } else {
                if path.ends_with(".gitkeep") {
                    continue;
                }
                let size = match t.size {
                    Some(size) => size,
                    // The Contents API reports submodules as zero-byte files.
                    None if t.type_field == "commit" => 0,
                    None => {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "github tree response does not contain blob size",
                        ));
                    }
                };
                let mut m = MetadataBuilder::file(size);
                m.etag(t.sha);
                Entry::new(&path, m.build())
            };
            page.push_back(entry);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use http::{Request, Response, StatusCode};
    use opendal_core::*;

    use crate::Github;

    struct MissingContents;

    impl HttpTransport for MissingContents {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(HttpBody::empty())
                .unwrap())
        }
    }

    #[tokio::test]
    async fn missing_path_without_trailing_slash_has_no_directory_entry() -> Result<()> {
        let op = Operator::new(Github::default().owner("apache").repo("opendal"))?.with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(MissingContents)),
        );

        assert!(op.list("missing").await?.is_empty());
        assert!(op.list_with("missing").recursive(true).await?.is_empty());
        Ok(())
    }
}
