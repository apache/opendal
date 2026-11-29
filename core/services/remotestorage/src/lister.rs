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

use super::core::FolderItem;
use super::core::RemoteStorageCore;
use opendal_core::raw::oio::Entry;
use opendal_core::raw::*;
use opendal_core::*;

pub struct RemoteStorageLister {
    core: Arc<RemoteStorageCore>,
    ctx: OperationContext,
    path: String,
}

impl RemoteStorageLister {
    pub(super) fn new(core: Arc<RemoteStorageCore>, ctx: OperationContext, path: &str) -> Self {
        Self {
            core,
            ctx,
            path: path.to_string(),
        }
    }
}

impl oio::PageList for RemoteStorageLister {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        ctx.done = true;

        // Folder GETs enumerate one folder. Resolve a partial name in its parent.
        let folder = if self.path.ends_with('/') {
            self.path.as_str()
        } else {
            get_parent(&self.path)
        };
        let desc = self
            .core
            .list_folder(&self.ctx, Operation::List, folder)
            .await?;

        // An empty folder does not exist in remoteStorage.
        if desc.items.is_empty() {
            return Ok(());
        }

        if folder == self.path && folder != "/" {
            ctx.entries
                .push_back(Entry::new(folder, MetadataBuilder::dir().build()));
        }

        let prefix = if folder == "/" { "" } else { folder };
        for (name, item) in desc.items {
            let path = format!("{prefix}{name}");
            if folder != self.path && !path.starts_with(&self.path) {
                continue;
            }
            let meta = item_metadata(&path, item)?;
            ctx.entries.push_back(Entry::new(&path, meta));
        }

        Ok(())
    }
}

/// Build metadata from a folder description item.
fn item_metadata(path: &str, item: FolderItem) -> Result<Metadata> {
    let mut meta = if path.ends_with('/') {
        MetadataBuilder::dir()
    } else {
        let size = item.content_length.ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "remoteStorage folder description has no Content-Length for a document",
            )
            .with_context("path", path)
        })?;
        MetadataBuilder::file(size)
    };

    // Listings carry the bare ETag while response headers quote it. Quote it
    // so an ETag from a listing works in conditional requests like one from
    // stat.
    if let Some(etag) = item.etag {
        if etag.starts_with('"') {
            meta.etag(etag);
        } else {
            meta.etag(format!("\"{etag}\""));
        }
    }
    if let Some(v) = item.content_type {
        meta.content_type(v);
    }
    if let Some(v) = item.last_modified {
        meta.last_modified(Timestamp::parse_rfc2822(&v)?);
    }

    Ok(meta.build())
}
