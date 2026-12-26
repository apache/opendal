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
use http::{Response, StatusCode};
use serde::Deserialize;

use super::core::parse_error;
use super::core::{DropboxCore, ErrorContext};
use opendal_core::raw::*;
use opendal_core::*;

pub struct DropboxDeleter {
    core: Arc<DropboxCore>,
    ctx: OperationContext,
}

#[derive(Deserialize)]
#[serde(tag = ".tag", rename_all = "lowercase")]
enum DeleteTarget {
    File { rev: String },
    Folder,
}

// Missing fields must not count as an empty folder.
#[derive(Deserialize)]
struct FolderContents {
    entries: Vec<serde::de::IgnoredAny>,
    has_more: bool,
}

impl DropboxDeleter {
    pub fn new(core: Arc<DropboxCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }

    async fn delete(&self, path: &str, recursive: bool) -> Result<()> {
        if path == "/" && self.core.root == "/" {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "Dropbox cannot delete its root",
            ));
        }

        let checked = |op, resp: Response<Buffer>| {
            if resp.status() != StatusCode::OK {
                return Err(parse_error(ErrorContext::new(ServiceOperation(op)), resp));
            }
            Ok(resp.into_body())
        };

        // build_path strips the trailing slash, and delete_v2 always removes descendants.
        let mut parent_rev = None;
        if !recursive || path.ends_with('/') {
            let resp = self.core.dropbox_get_metadata(&self.ctx, path).await?;
            let target = serde_json::from_reader(checked("GetMetadata", resp)?.reader())
                .map_err(new_json_deserialize_error)?;
            match target {
                DeleteTarget::File { .. } if path.ends_with('/') => {
                    return Err(Error::new(
                        ErrorKind::NotADirectory,
                        "delete target is a file",
                    ));
                }
                // Bind the delete to this revision so it cannot remove a replacement folder.
                DeleteTarget::File { rev } => parent_rev = Some(rev),
                DeleteTarget::Folder if recursive => {}
                DeleteTarget::Folder => {
                    let resp = self
                        .core
                        .dropbox_list(&self.ctx, path, false, Some(1))
                        .await?;
                    let page: FolderContents =
                        serde_json::from_reader(checked("ListFolder", resp)?.reader())
                            .map_err(new_json_deserialize_error)?;
                    if !page.entries.is_empty() || page.has_more {
                        return Err(Error::new(ErrorKind::Conflict, "folder is not empty"));
                    }
                }
            }
        }

        let resp = self
            .core
            .dropbox_delete(&self.ctx, path, parent_rev)
            .await?;
        checked("DeleteFile", resp)?;
        Ok(())
    }
}

impl oio::OneShotDelete for DropboxDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        match self.delete(&path, args.recursive()).await {
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }
}
