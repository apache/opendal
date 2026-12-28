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

use http::StatusCode;

use super::core::AistoreCore;
use super::core::ENTRY_IS_DIR;
use super::core::ListObjectEntry;
use super::core::ListObjectsMsg;
use super::core::ListObjectsResponse;
use super::core::parse_error;
use opendal_core::raw::oio::Entry;
use opendal_core::raw::*;
use opendal_core::*;

pub struct AistoreLister {
    core: Arc<AistoreCore>,
    ctx: OperationContext,
    path: String,
    limit: Option<usize>,
    recursive: bool,
}

impl AistoreLister {
    pub(super) fn new(
        core: Arc<AistoreCore>,
        ctx: OperationContext,
        path: &str,
        limit: Option<usize>,
        recursive: bool,
    ) -> Self {
        Self {
            core,
            ctx,
            path: path.to_string(),
            limit: limit.map(|n| n.clamp(1, 1000)),
            recursive,
        }
    }
}

impl oio::PageList for AistoreLister {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        let (uuid, continuation_token) = decode_page_token(&ctx.token);

        // AIStore's non-recursive mode (`LsNoRecursion`) treats a non-empty prefix
        // without a trailing '/' as a folder name rather than a key prefix. When
        // listing a partial key prefix non-recursively, query its parent folder
        // and filter matching relative paths locally.
        let (query_path, filter_prefix) =
            if !self.recursive && !self.path.is_empty() && !self.path.ends_with('/') {
                (get_parent(&self.path), true)
            } else {
                (self.path.as_str(), false)
            };

        let abs_prefix = if query_path == "/" || query_path.is_empty() {
            build_absolute_path(&self.core.root, "")
        } else {
            build_absolute_path(&self.core.root, query_path)
        };

        let msg = ListObjectsMsg::new(
            abs_prefix,
            uuid,
            continuation_token,
            self.limit,
            self.recursive,
        );

        let resp = self.core.list_page(&self.ctx, &msg).await?;
        if !resp.status().is_success() {
            // When an object exists at `foo` and a caller lists or stats `foo/`,
            // AIStore's POSIX mountpath walker fails with 500 `cannot walk non-directory`.
            // Treat that as an absent directory (zero entries).
            if resp.status() == StatusCode::INTERNAL_SERVER_ERROR
                && query_path.ends_with('/')
                && String::from_utf8_lossy(&resp.body().to_bytes())
                    .contains("cannot walk non-directory")
            {
                ctx.done = true;
                ctx.token.clear();
                return Ok(());
            }
            return Err(parse_error(ServiceOperation("ListObjects"), resp));
        }

        let page: ListObjectsResponse = serde_json::from_slice(&resp.into_body().to_bytes())
            .map_err(new_json_deserialize_error)?;

        if page.continuation_token.is_empty() {
            ctx.done = true;
            ctx.token.clear();
        } else {
            ctx.token = encode_page_token(&page.uuid, &page.continuation_token);
        }

        for item in page.entries {
            let (mut rel_path, meta) = entry_into_parts(&self.core.root, item)?;
            if rel_path.is_empty() {
                rel_path = "/".to_string();
            }
            if filter_prefix && !rel_path.starts_with(&self.path) {
                continue;
            }
            ctx.entries.push_back(Entry::new(&rel_path, meta));
        }

        Ok(())
    }
}

fn entry_into_parts(root: &str, item: ListObjectEntry) -> Result<(String, Metadata)> {
    let is_dir = (item.flags & ENTRY_IS_DIR) != 0 || item.name.ends_with('/');
    let mut rel_path = build_relative_path(root, &item.name);

    let mut meta = if is_dir {
        if !rel_path.is_empty() && !rel_path.ends_with('/') {
            rel_path.push('/');
        }
        MetadataBuilder::dir()
    } else {
        MetadataBuilder::file(item.size)
    };

    if let Some(version) = item.version
        && !version.is_empty()
    {
        meta.version(version);
    }

    if let Some(atime) = item.atime
        && !atime.is_empty()
        && let Ok(ts) = atime.parse::<Timestamp>()
    {
        meta.last_modified(ts);
    }

    Ok((rel_path, meta.build()))
}

fn encode_page_token(uuid: &str, continuation_token: &str) -> String {
    format!("{uuid}\n{continuation_token}")
}

fn decode_page_token(token: &str) -> (String, String) {
    if token.is_empty() {
        return (String::new(), String::new());
    }
    match token.split_once('\n') {
        Some((uuid, cont)) => (uuid.to_string(), cont.to_string()),
        None => (String::new(), token.to_string()),
    }
}
