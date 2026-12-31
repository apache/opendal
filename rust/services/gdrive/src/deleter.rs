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
use http::StatusCode;

use super::core::parse_error;
use super::core::*;
use opendal_core::raw::*;
use opendal_core::*;

pub struct GdriveDeleter {
    core: Arc<GdriveCore>,
    ctx: OperationContext,
}

impl GdriveDeleter {
    pub fn new(core: Arc<GdriveCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }

    async fn clear_root(&self) -> Result<()> {
        let root = build_absolute_path(&self.core.root, "/");
        // A cached folder ID may now refer to a directory outside the configured path.
        self.core.refresh_dir_path(&root).await;
        let Some(root_id) = self.core.resolve_path(&self.ctx, &root).await? else {
            return Ok(());
        };

        // Finish pagination before changing the result set. Drive allows duplicate
        // names, so trash each direct child by ID, including whole subdirectories.
        let mut children = Vec::new();
        let mut token = String::new();
        loop {
            let resp = self
                .core
                .gdrive_list(&self.ctx, &root_id, 1000, &token)
                .await?;
            if resp.status() != StatusCode::OK {
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("ListFiles")),
                    resp,
                ));
            }
            let page: GdriveFileList = serde_json::from_reader(resp.into_body().reader())
                .map_err(new_json_deserialize_error)?;
            if page.incomplete_search
                || page
                    .files
                    .iter()
                    .any(|file| file.id == root_id || !file.parents.contains(&root_id))
            {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "invalid or incomplete Google Drive root listing",
                ));
            }
            children.extend(page.files);
            let Some(next) = page.next_page_token else {
                break;
            };
            token = next;
        }

        for child in children {
            let resp = self.core.gdrive_trash(&self.ctx, &child.id).await?;
            if !matches!(resp.status(), StatusCode::OK | StatusCode::NOT_FOUND) {
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("TrashFile")),
                    resp,
                ));
            }
            let mode = if child.mime_type == "application/vnd.google-apps.folder" {
                EntryMode::DIR
            } else {
                EntryMode::FILE
            };
            self.core
                .record_recent_delete(&format!("{root}{}", child.name), mode)
                .await;
        }
        Ok(())
    }
}

impl oio::OneShotDelete for GdriveDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        if path == "/" {
            if args.recursive()
                && self.core.root != "/"
                && !args.is_conditional()
                && args.version().is_none()
            {
                return self.clear_root().await;
            }
            return Err(Error::new(
                ErrorKind::Unsupported,
                "deleting the configured root is unsupported",
            ));
        }
        let path = build_absolute_path(&self.core.root, &path);
        let mut file_id = match self.core.resolve_path(&self.ctx, &path).await? {
            Some(id) => id,
            None => match self
                .core
                .resolve_path_after_refresh(&self.ctx, &path)
                .await?
            {
                Some(id) => id,
                None => return Ok(()),
            },
        };

        let is_dir = if path.ends_with('/') {
            true
        } else {
            let mut resp = self.core.gdrive_stat_by_id(&self.ctx, &file_id).await?;
            if resp.status() == StatusCode::NOT_FOUND {
                file_id = match self
                    .core
                    .resolve_path_after_refresh(&self.ctx, &path)
                    .await?
                {
                    Some(id) => id,
                    None => return Ok(()),
                };
                resp = self.core.gdrive_stat_by_id(&self.ctx, &file_id).await?;
            }

            if resp.status() == StatusCode::NOT_FOUND {
                return Ok(());
            }
            if resp.status() != StatusCode::OK {
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("GetFile")),
                    resp,
                ));
            }

            let bs = resp.into_body().to_bytes();
            let file: GdriveFile =
                serde_json::from_slice(&bs).map_err(new_json_deserialize_error)?;
            file.mime_type == "application/vnd.google-apps.folder"
        };

        let mut resp = self.core.gdrive_trash(&self.ctx, &file_id).await?;
        if resp.status() == StatusCode::NOT_FOUND {
            if is_dir {
                self.core.refresh_dir_path(&path).await;
            } else {
                self.core.refresh_path(&path).await;
            }

            file_id = match self.core.resolve_path(&self.ctx, &path).await? {
                Some(id) => id,
                None => return Ok(()),
            };

            resp = self.core.gdrive_trash(&self.ctx, &file_id).await?;
        }

        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        if resp.status() != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("TrashFile")),
                resp,
            ));
        }

        if is_dir {
            self.core.invalidate_dir_id(&path).await;
            self.core.record_recent_delete(&path, EntryMode::DIR).await;
        } else {
            self.core.invalidate_file_id(&path).await;
            self.core.record_recent_delete(&path, EntryMode::FILE).await;
        }

        Ok(())
    }
}
