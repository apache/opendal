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

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use asyncband::mutex::Mutex;
use bytes::Buf;
use bytes::Bytes;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header;
use serde::Deserialize;
use serde_json::json;

use super::auth::GdriveAuth;
use super::path_index::GdrivePathIndex;
use opendal_core::raw::*;
use opendal_core::*;

pub struct GdriveCore {
    pub info: ServiceInfo,
    pub capability: Capability,

    pub root: String,
    /// The shared drive to operate on, or `None` for the user's My Drive.
    pub drive_id: Option<String>,

    pub(super) auth: Arc<GdriveAuth>,

    /// Service-local path index for resolving path -> file id mappings.
    pub path_index: GdrivePathIndex<GdrivePathQuery>,

    /// Keep a short-lived local view of recent mutations so list and stat
    /// operations stay read-after-write consistent within the current operator
    /// session.
    pub recent_entries: Mutex<GdriveRecentState>,
}

impl Debug for GdriveCore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GdriveCore")
            .field("root", &self.root)
            .field("drive_id", &self.drive_id)
            .finish()
    }
}

impl GdriveCore {
    pub async fn cache_file_id(&self, path: &str, file_id: &str) {
        self.path_index.upsert_file(path, file_id).await;
    }

    pub async fn cache_dir_id(&self, path: &str, file_id: &str) {
        self.path_index.upsert_dir(path, file_id).await;
    }

    pub async fn invalidate_file_id(&self, path: &str) {
        self.path_index.invalidate_file(path).await;
    }

    pub async fn invalidate_dir_id(&self, path: &str) {
        self.path_index.invalidate_dir(path).await;
    }

    pub async fn refresh_path(&self, path: &str) {
        self.path_index.refresh_path(path).await;
    }

    pub async fn refresh_dir_path(&self, path: &str) {
        self.invalidate_dir_id(path).await;
        self.refresh_path(path).await;
    }

    pub async fn resolve_path(&self, ctx: &OperationContext, path: &str) -> Result<Option<String>> {
        self.path_index.get(ctx, path).await
    }

    pub async fn resolve_path_after_refresh(
        &self,
        ctx: &OperationContext,
        path: &str,
    ) -> Result<Option<String>> {
        self.refresh_path(path).await;
        self.resolve_path(ctx, path).await
    }

    pub async fn ensure_dir(&self, ctx: &OperationContext, path: &str) -> Result<String> {
        self.path_index.ensure_dir(ctx, path).await
    }

    pub async fn trash_path_if_exists(&self, ctx: &OperationContext, path: &str) -> Result<()> {
        // The path cache stores IDs only, and a bare path can resolve to a folder.
        // Check the type of the exact entry we are about to trash, including on retry.
        let parent = get_parent(path);
        let name = get_basename(path);
        let query = &self.path_index.query;
        for refresh in [false, true] {
            if refresh {
                self.refresh_path(path).await;
            }
            let Some(parent_id) = self.resolve_path(ctx, parent).await? else {
                return Ok(());
            };
            let Some(target) = query.query_entry(ctx, &parent_id, name).await? else {
                continue;
            };
            // Drive allows duplicate names. The newest match can hide an older folder.
            if target.mime_type == "application/vnd.google-apps.folder"
                || query
                    .query_entry(ctx, &parent_id, &format!("{name}/"))
                    .await?
                    .is_some()
            {
                return Err(Error::new(
                    ErrorKind::IsADirectory,
                    "destination is a directory",
                ));
            }

            let resp = self.gdrive_trash(ctx, &target.id).await?;
            match resp.status() {
                StatusCode::OK => {
                    self.invalidate_dir_id(path).await;
                    return Ok(());
                }
                StatusCode::NOT_FOUND => continue,
                _ => {
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("TrashFile")),
                        resp,
                    ));
                }
            }
        }
        Ok(())
    }

    pub async fn record_recent_upsert(&self, path: &str, metadata: Metadata) {
        let mut recent_entries = self.recent_entries.lock().await;
        prune_recent_entries(&mut recent_entries);

        let mode = metadata.mode();
        let path = canonical_recent_path(path, mode);
        let expires_at = Timestamp::now() + Duration::from_secs(15);
        insert_recent_entry(
            &mut recent_entries.entries,
            &path,
            mode,
            GdriveRecentEntry {
                metadata: Some(metadata),
                expires_at,
            },
        );
        revive_recent_parent_dirs(&mut recent_entries, &path, expires_at);
    }

    pub async fn record_recent_delete(&self, path: &str, mode: EntryMode) {
        let mut recent_entries = self.recent_entries.lock().await;
        prune_recent_entries(&mut recent_entries);

        let path = canonical_recent_path(path, mode);
        let expires_at = Timestamp::now() + Duration::from_secs(15);
        insert_recent_entry(
            &mut recent_entries.entries,
            &path,
            mode,
            GdriveRecentEntry {
                metadata: None,
                expires_at,
            },
        );
        if mode.is_dir() {
            recent_entries.tombstones.insert(path, expires_at);
        }
    }

    pub async fn recent_entry_for_path(&self, path: &str) -> GdriveRecentPathState {
        let mut recent_entries = self.recent_entries.lock().await;
        prune_recent_entries(&mut recent_entries);

        let recent_entry = lookup_recent_entry(&recent_entries.entries, path);
        let tombstone = lookup_recent_tombstone(&recent_entries.tombstones, path);

        match (recent_entry, tombstone) {
            (Some(entry), Some(tombstone_expires_at))
                if tombstone_expires_at > entry.expires_at =>
            {
                GdriveRecentPathState::Deleted
            }
            (Some(entry), _) => match entry.metadata.clone() {
                Some(metadata) => GdriveRecentPathState::Present(Box::new(metadata)),
                None => GdriveRecentPathState::Deleted,
            },
            (None, Some(_)) => GdriveRecentPathState::Deleted,
            (None, None) => GdriveRecentPathState::Missing,
        }
    }

    pub async fn recent_entries_for_list(
        &self,
        scope_path: &str,
        recursive: bool,
    ) -> Vec<(String, Metadata)> {
        let mut recent_entries = self.recent_entries.lock().await;
        prune_recent_entries(&mut recent_entries);

        let mut entries = recent_entries
            .entries
            .iter()
            .filter_map(|(path, entry)| {
                let metadata = entry.metadata.clone()?;
                if metadata.mode().is_dir() && path != &normalize_dir_path(path) {
                    return None;
                }
                if let Some(tombstone_expires_at) =
                    lookup_recent_tombstone(&recent_entries.tombstones, path)
                    && tombstone_expires_at > entry.expires_at
                {
                    return None;
                }
                if recent_entry_in_scope(scope_path, path, metadata.mode(), recursive) {
                    Some((path.clone(), metadata))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        entries.sort_by(|left, right| left.0.cmp(&right.0));
        entries
    }

    pub async fn gdrive_stat_by_id(
        &self,
        ctx: &OperationContext,
        file_id: &str,
    ) -> Result<Response<Buffer>> {
        let req = Request::get(format!(
            "https://www.googleapis.com/drive/v3/files/{file_id}?fields=id,name,mimeType,size,modifiedTime,headRevisionId&supportsAllDrives=true"
        ))
        .extension(Operation::Stat)
        .extension(ServiceOperation("GetFile"))
        .body(Buffer::new())
        .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().send(req).await
    }

    fn revision_url(file_id: &str, revision_id: &str) -> String {
        let file_id = percent_encode_path(file_id).replace('/', "%2F");
        let revision_id = percent_encode_path(revision_id).replace('/', "%2F");
        format!("https://www.googleapis.com/drive/v3/files/{file_id}/revisions/{revision_id}")
    }

    pub async fn gdrive_stat_revision_by_id(
        &self,
        ctx: &OperationContext,
        file_id: &str,
        revision_id: &str,
    ) -> Result<Response<Buffer>> {
        let url = Self::revision_url(file_id, revision_id);
        let req = Request::get(format!("{url}?fields=id,size,mimeType,modifiedTime"))
            .extension(Operation::Stat)
            .extension(ServiceOperation("GetRevision"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().send(req).await
    }

    pub async fn gdrive_get(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        version: Option<&str>,
    ) -> Result<Response<HttpBody>> {
        let path = build_absolute_path(&self.root, path);
        match self.recent_entry_for_path(&path).await {
            GdriveRecentPathState::Deleted => {
                return Err(Error::new(
                    ErrorKind::NotFound,
                    format!("path not found: {path}"),
                ));
            }
            GdriveRecentPathState::Present(_) | GdriveRecentPathState::Missing => {}
        }
        let path_id = match self.resolve_path(ctx, &path).await? {
            Some(id) => id,
            None => match self.resolve_path_after_refresh(ctx, &path).await? {
                Some(id) => id,
                None => {
                    return Err(Error::new(
                        ErrorKind::NotFound,
                        format!("path not found: {path}"),
                    ));
                }
            },
        };

        let url = if let Some(revision_id) = version {
            format!("{}?alt=media", Self::revision_url(&path_id, revision_id))
        } else {
            format!(
                "https://www.googleapis.com/drive/v3/files/{path_id}?alt=media&supportsAllDrives=true"
            )
        };

        let req = Request::get(&url)
            .extension(Operation::Read)
            .extension(ServiceOperation("DownloadFile"))
            .header(header::RANGE, range.to_header())
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().fetch(req).await
    }

    pub async fn gdrive_list(
        &self,
        ctx: &OperationContext,
        file_id: &str,
        page_size: i32,
        next_page_token: &str,
    ) -> Result<Response<Buffer>> {
        let q = format!("'{file_id}' in parents and trashed = false");
        let url = "https://www.googleapis.com/drive/v3/files";
        let mut url = QueryPairsWriter::new(url);
        url = url.push("pageSize", &page_size.to_string());
        url = url.push("q", &percent_encode_path(&q));
        url = url.push(
            "fields",
            "nextPageToken,incompleteSearch,files(id,name,mimeType,size,modifiedTime,parents)",
        );
        if !next_page_token.is_empty() {
            url = url.push("pageToken", &percent_encode_path(next_page_token));
        };
        url = url.push("supportsAllDrives", "true");
        url = url.push("includeItemsFromAllDrives", "true");
        if let Some(drive_id) = &self.drive_id {
            url = url.push("corpora", "drive");
            url = url.push("driveId", &percent_encode_path(drive_id));
        }

        let req = Request::get(url.finish())
            .extension(Operation::List)
            .extension(ServiceOperation("ListFiles"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().send(req).await
    }

    /// List multiple directories in a single API call using OR query.
    /// This is much more efficient than listing directories one by one.
    /// Google Drive API supports up to ~50 parent IDs in a single query.
    pub async fn gdrive_list_batch(
        &self,
        ctx: &OperationContext,
        file_ids: &[String],
        page_size: i32,
        next_page_token: &str,
    ) -> Result<Response<Buffer>> {
        if file_ids.is_empty() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "file_ids cannot be empty",
            ));
        }

        // Build OR query: ('id1' in parents or 'id2' in parents or ...)
        let parents_query = file_ids
            .iter()
            .map(|id| format!("'{}' in parents", id))
            .collect::<Vec<_>>()
            .join(" or ");
        let q = format!("({}) and trashed = false", parents_query);

        let url = "https://www.googleapis.com/drive/v3/files";
        let mut url = QueryPairsWriter::new(url);
        url = url.push("pageSize", &page_size.to_string());
        url = url.push("q", &percent_encode_path(&q));
        // Include 'parents' field to know which directory each file belongs to
        url = url.push(
            "fields",
            "nextPageToken,files(id,name,mimeType,size,modifiedTime,parents)",
        );
        if !next_page_token.is_empty() {
            url = url.push("pageToken", &percent_encode_path(next_page_token));
        };
        url = url.push("supportsAllDrives", "true");
        url = url.push("includeItemsFromAllDrives", "true");
        if let Some(drive_id) = &self.drive_id {
            url = url.push("corpora", "drive");
            url = url.push("driveId", &percent_encode_path(drive_id));
        }

        let req = Request::get(url.finish())
            .extension(Operation::List)
            .extension(ServiceOperation("ListFiles"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().send(req).await
    }

    pub async fn build_rename_request(
        &self,
        ctx: &OperationContext,
        source: &str,
        target: &str,
    ) -> Result<Request<Buffer>> {
        // A cached ID can still refer to a file that has moved or been trashed.
        let source_file_id = self
            .resolve_path_after_refresh(ctx, source)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::NotFound,
                    format!("source path not found: {source}"),
                )
            })?;
        let source_parent = get_parent(source);
        let source_parent_id = match self.resolve_path(ctx, source_parent).await? {
            Some(id) => Some(id),
            None => self.resolve_path_after_refresh(ctx, source_parent).await?,
        };
        let Some(source_parent_id) = source_parent_id else {
            // The source lookup may have repopulated the index after a concurrent delete.
            self.path_index
                .invalidate_file_if_matches(source, &source_file_id)
                .await;
            return Err(Error::new(
                ErrorKind::NotFound,
                format!("source parent not found: {source_parent}"),
            ));
        };

        let target_parent_id = self.ensure_dir(ctx, get_parent(target)).await?;
        let target_file_name = get_basename(target);

        let metadata = &json!({
            "name": target_file_name,
            "removeParents": [source_parent_id],
            "addParents": [target_parent_id],
        });

        let url = format!(
            "https://www.googleapis.com/drive/v3/files/{source_file_id}?fields=id,name,mimeType,size,modifiedTime,parents&supportsAllDrives=true"
        );
        let req = Request::patch(url)
            .extension(Operation::Rename)
            .extension(ServiceOperation("MoveFile"))
            .body(Buffer::from(Bytes::from(metadata.to_string())))
            .map_err(new_request_build_error)?;

        self.auth.sign(ctx, req).await
    }

    pub async fn gdrive_trash(
        &self,
        ctx: &OperationContext,
        file_id: &str,
    ) -> Result<Response<Buffer>> {
        let url =
            format!("https://www.googleapis.com/drive/v3/files/{file_id}?supportsAllDrives=true");

        let body = serde_json::to_vec(&json!({
            "trashed": true
        }))
        .map_err(new_json_serialize_error)?;

        let req = Request::patch(&url)
            .extension(Operation::Delete)
            .extension(ServiceOperation("TrashFile"))
            .body(Buffer::from(Bytes::from(body)))
            .map_err(new_request_build_error)?;

        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().send(req).await
    }

    /// Create a file with the content.
    pub async fn gdrive_upload_simple_request(
        &self,
        ctx: &OperationContext,
        path: &str,
        size: u64,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let parent = self.ensure_dir(ctx, get_parent(path)).await?;

        let url = "https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&supportsAllDrives=true";

        let file_name = get_basename(path);

        let metadata = serde_json::to_vec(&json!({
            "name": file_name,
            "parents": [parent],
        }))
        .map_err(new_json_serialize_error)?;

        let req = Request::post(url)
            .header("X-Upload-Content-Length", size)
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadFile"));

        let multipart = Multipart::new()
            .part(
                FormDataPart::new("metadata")
                    .header(
                        header::CONTENT_TYPE,
                        "application/json; charset=UTF-8".parse().unwrap(),
                    )
                    .content(metadata),
            )
            .part(
                FormDataPart::new("file")
                    .header(
                        header::CONTENT_TYPE,
                        "application/octet-stream".parse().unwrap(),
                    )
                    .content(body),
            );

        let req = multipart.apply(req)?;

        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().send(req).await
    }

    /// Overwrite the file with the content.
    ///
    /// # Notes
    ///
    /// - The file id is required. Do not use this method to create a file.
    pub async fn gdrive_upload_overwrite_simple_request(
        &self,
        ctx: &OperationContext,
        file_id: &str,
        size: u64,
        body: Buffer,
    ) -> Result<Response<Buffer>> {
        let url = format!(
            "https://www.googleapis.com/upload/drive/v3/files/{file_id}?uploadType=media&supportsAllDrives=true"
        );

        let req = Request::patch(url)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .header(header::CONTENT_LENGTH, size)
            .header("X-Upload-Content-Length", size)
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadFile"))
            .body(body)
            .map_err(new_request_build_error)?;

        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().send(req).await
    }

    pub async fn gdrive_initiate_resumable_upload(
        &self,
        ctx: &OperationContext,
        path: &str,
        file_id: Option<&str>,
    ) -> Result<Response<Buffer>> {
        let (builder, metadata) = if let Some(file_id) = file_id {
            (
                Request::patch(format!(
                    "https://www.googleapis.com/upload/drive/v3/files/{file_id}?uploadType=resumable&supportsAllDrives=true"
                )),
                json!({}),
            )
        } else {
            let parent = self.ensure_dir(ctx, get_parent(path)).await?;
            (
                Request::post(
                    "https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable&supportsAllDrives=true",
                ),
                json!({"name": get_basename(path), "parents": [parent]}),
            )
        };
        let body = serde_json::to_vec(&metadata).map_err(new_json_serialize_error)?;
        let req = builder
            .header(header::CONTENT_TYPE, "application/json; charset=UTF-8")
            .header(header::CONTENT_LENGTH, body.len())
            .header("X-Upload-Content-Type", "application/octet-stream")
            .extension(Operation::Write)
            .extension(ServiceOperation("InitiateResumableUpload"))
            .body(Buffer::from(body))
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;
        ctx.http_transport().send(req).await
    }

    pub async fn gdrive_upload_resumable_chunk(
        &self,
        ctx: &OperationContext,
        session_uri: &str,
        offset: u64,
        body: Buffer,
        total: Option<u64>,
    ) -> Result<Response<Buffer>> {
        let mut range =
            BytesContentRange::default().with_range(offset, offset + body.len() as u64 - 1);
        if let Some(total) = total {
            range = range.with_size(total);
        }
        let req = Request::put(session_uri)
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .header(header::CONTENT_LENGTH, body.len())
            .header(header::CONTENT_RANGE, range.to_header()?)
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadResumableChunk"))
            .body(body)
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;
        ctx.http_transport().send(req).await
    }

    pub async fn gdrive_query_resumable_upload(
        &self,
        ctx: &OperationContext,
        session_uri: &str,
        total: Option<u64>,
    ) -> Result<Response<Buffer>> {
        let range = match total {
            Some(total) => format!("bytes */{total}"),
            None => "bytes */*".to_string(),
        };
        let req = Request::put(session_uri)
            .header(header::CONTENT_LENGTH, 0)
            .header(header::CONTENT_RANGE, range)
            .extension(Operation::Write)
            .extension(ServiceOperation("QueryResumableUpload"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;
        ctx.http_transport().send(req).await
    }

    pub async fn gdrive_cancel_resumable_upload(
        &self,
        ctx: &OperationContext,
        session_uri: &str,
    ) -> Result<Response<Buffer>> {
        let req = Request::delete(session_uri)
            .header(header::CONTENT_LENGTH, 0)
            .extension(Operation::Write)
            .extension(ServiceOperation("CancelResumableUpload"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;
        ctx.http_transport().send(req).await
    }

    pub async fn gdrive_copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
    ) -> Result<Response<Buffer>> {
        let from = build_absolute_path(&self.root, from);

        let from_file_id = match self.resolve_path(ctx, &from).await? {
            Some(id) => id,
            None => match self.resolve_path_after_refresh(ctx, &from).await? {
                Some(id) => id,
                None => {
                    return Err(Error::new(
                        ErrorKind::NotFound,
                        "the file to copy does not exist",
                    ));
                }
            },
        };

        let to_name = get_basename(to);
        let to_path = build_absolute_path(&self.root, to);
        let to_parent_id = self.ensure_dir(ctx, get_parent(&to_path)).await?;

        self.trash_path_if_exists(ctx, &to_path).await?;

        let url = format!(
            "https://www.googleapis.com/drive/v3/files/{from_file_id}/copy?fields=id,name,mimeType,size,modifiedTime,parents&supportsAllDrives=true"
        );

        let request_body = &json!({
            "name": to_name,
            "parents": [to_parent_id],
        });
        let body = Buffer::from(Bytes::from(request_body.to_string()));

        let req = Request::post(&url)
            .extension(Operation::Copy)
            .extension(ServiceOperation("CopyFile"))
            .body(body)
            .map_err(new_request_build_error)?;
        let req = self.auth.sign(ctx, req).await?;

        ctx.http_transport().send(req).await
    }
}

#[derive(Clone)]
pub struct GdriveRecentEntry {
    metadata: Option<Metadata>,
    expires_at: Timestamp,
}

#[derive(Default)]
pub struct GdriveRecentState {
    entries: HashMap<String, GdriveRecentEntry>,
    tombstones: HashMap<String, Timestamp>,
}

#[derive(Clone, Debug)]
pub enum GdriveRecentPathState {
    Missing,
    Deleted,
    Present(Box<Metadata>),
}

pub(crate) fn normalize_dir_path(path: &str) -> String {
    if path.is_empty() || path.ends_with('/') {
        path.to_string()
    } else {
        format!("{path}/")
    }
}

fn canonical_recent_path(path: &str, mode: EntryMode) -> String {
    if mode.is_dir() {
        normalize_dir_path(path)
    } else {
        path.to_string()
    }
}

fn prune_recent_entries(entries: &mut GdriveRecentState) {
    let now = Timestamp::now();
    entries.entries.retain(|_, entry| entry.expires_at > now);
    entries.tombstones.retain(|_, expires_at| *expires_at > now);
}

fn lookup_recent_entry<'a>(
    entries: &'a HashMap<String, GdriveRecentEntry>,
    path: &str,
) -> Option<&'a GdriveRecentEntry> {
    entries.get(path)
}

fn lookup_recent_tombstone(
    tombstones: &HashMap<String, Timestamp>,
    path: &str,
) -> Option<Timestamp> {
    let candidates = recent_path_candidates(path);
    tombstones
        .iter()
        .filter(|(tombstone, _)| {
            candidates
                .iter()
                .any(|candidate| path_under_tombstone(candidate, tombstone))
        })
        .map(|(_, expires_at)| *expires_at)
        .max()
}

fn revive_recent_parent_dirs(entries: &mut GdriveRecentState, path: &str, expires_at: Timestamp) {
    let mut parent = get_parent(path).to_string();

    while !parent.is_empty() && parent != "/" {
        if lookup_recent_tombstone(&entries.tombstones, &parent).is_some() {
            insert_recent_entry(
                &mut entries.entries,
                &parent,
                EntryMode::DIR,
                GdriveRecentEntry {
                    metadata: Some(MetadataBuilder::dir().build()),
                    expires_at,
                },
            );
        }

        parent = get_parent(&parent).to_string();
    }
}

fn insert_recent_entry(
    entries: &mut HashMap<String, GdriveRecentEntry>,
    path: &str,
    mode: EntryMode,
    entry: GdriveRecentEntry,
) {
    entries.insert(path.to_string(), entry.clone());

    if mode.is_dir() {
        let alias = path.trim_end_matches('/');
        if !alias.is_empty() {
            entries.insert(alias.to_string(), entry);
        }
    }
}

fn recent_path_candidates(path: &str) -> Vec<String> {
    let mut candidates = vec![path.to_string()];
    let dir_path = normalize_dir_path(path);
    if dir_path != path {
        candidates.push(dir_path);
    }
    candidates
}

fn path_under_tombstone(path: &str, tombstone: &str) -> bool {
    tombstone.is_empty() || path == tombstone || path.starts_with(tombstone)
}

fn recent_entry_in_scope(scope_path: &str, path: &str, mode: EntryMode, recursive: bool) -> bool {
    if recursive {
        if scope_path.is_empty() {
            return true;
        }

        if scope_path.ends_with('/') {
            return path.starts_with(scope_path) && path != scope_path;
        }

        return path == canonical_recent_path(scope_path, mode) || path.starts_with(scope_path);
    }

    let parent = get_parent(path);
    if scope_path.is_empty() {
        parent == "/"
    } else {
        parent == scope_path
    }
}

pub struct GdrivePathQuery {
    auth: Arc<GdriveAuth>,
    drive_id: Option<String>,
}

impl GdrivePathQuery {
    pub fn new(auth: Arc<GdriveAuth>, drive_id: Option<String>) -> Self {
        Self { auth, drive_id }
    }

    async fn query_entry(
        &self,
        ctx: &OperationContext,
        parent_id: &str,
        name: &str,
    ) -> Result<Option<GdriveFile>> {
        let mut queries = vec![
            // Make sure name has been replaced with escaped name.
            //
            // ref: <https://developers.google.com/drive/api/guides/ref-search-terms>
            format!(
                "name = '{}'",
                name.replace('\'', "\\'").trim_end_matches('/')
            ),
            format!("'{}' in parents", parent_id),
            "trashed = false".to_string(),
        ];
        if name.ends_with('/') {
            queries.push("mimeType = 'application/vnd.google-apps.folder'".to_string());
        }
        let query = queries.join(" and ");
        let order_by = "modifiedTime desc,createdTime desc";

        let mut url = format!(
            "https://www.googleapis.com/drive/v3/files?q={}&orderBy={}&pageSize=1&supportsAllDrives=true&includeItemsFromAllDrives=true",
            percent_encode_path(query.as_str()),
            percent_encode_path(order_by)
        );
        if let Some(drive_id) = &self.drive_id {
            url.push_str("&corpora=drive&driveId=");
            url.push_str(&percent_encode_path(drive_id));
        }

        let base_len = url.len();
        loop {
            let req = Request::get(&url)
                .extension(Operation::Stat)
                .extension(ServiceOperation("ListFiles"))
                .body(Buffer::new())
                .map_err(new_request_build_error)?;
            let req = self.auth.sign(ctx, req).await?;
            let resp = ctx.http_transport().send(req).await?;
            if resp.status() != StatusCode::OK {
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("ListFiles")),
                    resp,
                ));
            }

            let page: GdriveFileList = serde_json::from_reader(resp.into_body().reader())
                .map_err(new_json_deserialize_error)?;
            if let Some(file) = page.files.into_iter().next() {
                return Ok(Some(file));
            }
            // Drive can return an empty page before the end of the search.
            let Some(token) = page.next_page_token else {
                return Ok(None);
            };
            url.truncate(base_len);
            url.push_str("&pageToken=");
            url.push_str(&percent_encode_path(&token));
        }
    }
}

impl crate::path_index::GdrivePathQueryer for GdrivePathQuery {
    async fn root(&self, _: &OperationContext) -> Result<String> {
        // The id of a shared drive is also the id of its root folder.
        match &self.drive_id {
            Some(drive_id) => Ok(drive_id.clone()),
            None => Ok("root".to_string()),
        }
    }

    async fn query(
        &self,
        ctx: &OperationContext,
        parent_id: &str,
        name: &str,
    ) -> Result<Option<String>> {
        Ok(self
            .query_entry(ctx, parent_id, name)
            .await?
            .map(|file| file.id))
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        parent_id: &str,
        name: &str,
    ) -> Result<String> {
        let url = "https://www.googleapis.com/drive/v3/files?supportsAllDrives=true";

        let content = serde_json::to_vec(&json!({
            "name": name.trim_end_matches('/'),
            "mimeType": "application/vnd.google-apps.folder",
            // If the parent is not provided, the folder will be created in the root folder.
            "parents": [parent_id],
        }))
        .map_err(new_json_serialize_error)?;

        let req = Request::post(url)
            .extension(Operation::CreateDir)
            .extension(ServiceOperation("CreateFolder"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Buffer::from(Bytes::from(content)))
            .map_err(new_request_build_error)?;

        let req = self.auth.sign(ctx, req).await?;

        let resp = ctx.http_transport().send(req).await?;
        if !resp.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("CreateFolder")),
                resp,
            ));
        }

        let body = resp.into_body();
        let file: GdriveFile =
            serde_json::from_reader(body.reader()).map_err(new_json_deserialize_error)?;
        Ok(file.id)
    }
}

/// This is the file struct returned by the Google Drive API.
/// This is a complex struct, but we only add the fields we need.
/// refer to https://developers.google.com/drive/api/reference/rest/v3/files#File
#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct GdriveFile {
    pub mime_type: String,
    pub id: String,
    pub name: String,
    pub head_revision_id: Option<String>,
    pub size: Option<String>,
    // The modified time is not returned unless the `fields`
    // query parameter contains `modifiedTime`.
    // As we only need the modified time when we do `stat` operation,
    // if other operations(such as search) do not specify the `fields` query parameter,
    // try to access this field, it will be `None`.
    pub modified_time: Option<String>,
    // Parents are returned when using batch listing to identify which directory
    // a file belongs to. This is needed for the OR query optimization.
    #[serde(default)]
    pub parents: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct GdriveRevision {
    id: String,
    mime_type: String,
    size: Option<String>,
    modified_time: String,
}

impl GdriveRevision {
    pub(super) fn into_metadata(self) -> Result<Metadata> {
        let Some(size) = self.size else {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "version stat requires a Google Drive binary file revision",
            ));
        };
        let size = size.parse::<u64>().map_err(|e| {
            Error::new(ErrorKind::Unexpected, "parse revision content length").set_source(e)
        })?;
        let modified_time = self.modified_time.parse::<Timestamp>().map_err(|e| {
            Error::new(ErrorKind::Unexpected, "parse revision last modified time").set_source(e)
        })?;
        let mut metadata = MetadataBuilder::file(size);
        metadata
            .content_type(self.mime_type)
            .last_modified(modified_time)
            .version(self.id);
        Ok(metadata.build())
    }
}

/// refer to https://developers.google.com/drive/api/reference/rest/v3/files/list
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GdriveFileList {
    #[serde(default)]
    pub(crate) incomplete_search: bool,
    pub(crate) files: Vec<GdriveFile>,
    pub(crate) next_page_token: Option<String>,
}

pub(crate) fn metadata_from_gdrive_file(file: &GdriveFile) -> Result<Metadata> {
    let mut metadata =
        if file.mime_type.as_str() == "application/vnd.google-apps.folder" {
            MetadataBuilder::dir()
        } else if let Some(size) = &file.size {
            MetadataBuilder::file(size.parse::<u64>().map_err(|e| {
                Error::new(ErrorKind::Unexpected, "parse content length").set_source(e)
            })?)
        } else {
            MetadataBuilder::unknown()
        };
    metadata.content_type(file.mime_type.clone());
    if let Some(revision_id) = &file.head_revision_id {
        metadata.version(revision_id);
    }
    if let Some(modified_time) = &file.modified_time {
        metadata.last_modified(modified_time.parse::<Timestamp>().map_err(|e| {
            Error::new(ErrorKind::Unexpected, "parse last modified time").set_source(e)
        })?);
    }

    Ok(metadata.build())
}

#[derive(Default, Debug, Deserialize)]
struct GdriveError {
    error: GdriveInnerError,
}

#[derive(Default, Debug, Deserialize)]
struct GdriveInnerError {
    message: String,
}

/// Context needed to classify an error from this service.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ErrorContext {
    service_operation: ServiceOperation,
}

impl ErrorContext {
    pub(crate) const fn new(service_operation: ServiceOperation) -> Self {
        Self { service_operation }
    }
}

/// Parse an error response using its service request context.
pub(crate) fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();
    let bs = body.to_bytes();

    let (mut kind, mut retryable) = match parts.status {
        StatusCode::NOT_FOUND => (ErrorKind::NotFound, false),
        StatusCode::FORBIDDEN => (ErrorKind::PermissionDenied, false),
        StatusCode::RANGE_NOT_SATISFIABLE => (ErrorKind::RangeNotSatisfied, false),
        StatusCode::INTERNAL_SERVER_ERROR
        | StatusCode::BAD_GATEWAY
        | StatusCode::SERVICE_UNAVAILABLE
        | StatusCode::GATEWAY_TIMEOUT
        // Gdrive sometimes return METHOD_NOT_ALLOWED for our requests for abuse detection.
        | StatusCode::METHOD_NOT_ALLOWED => (ErrorKind::Unexpected, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let (message, gdrive_err) = serde_json::from_slice::<GdriveError>(bs.as_ref())
        .map(|gdrive_err| (format!("{gdrive_err:?}"), Some(gdrive_err)))
        .unwrap_or_else(|_| (String::from_utf8_lossy(&bs).into_owned(), None));

    if let Some(gdrive_err) = gdrive_err {
        (kind, retryable) =
            parse_gdrive_error_code(gdrive_err.error.message.as_str()).unwrap_or((kind, retryable));
    }

    let mut err = Error::new(kind, message);

    err = err.with_context("service_operation", ctx.service_operation.0);
    err = with_error_response_context(err, parts);

    if retryable {
        err = err.set_temporary();
    }

    err
}

pub fn parse_gdrive_error_code(message: &str) -> Option<(ErrorKind, bool)> {
    match message {
        // > Please reduce your request rate.
        //
        // It's Ok to retry since later on the request rate may get reduced.
        "User rate limit exceeded." => Some((ErrorKind::RateLimited, true)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_error_range_not_satisfiable() {
        let resp = Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .body(Buffer::from(
                r#"{"error":{"message":"Request range not satisfiable"}}"#,
            ))
            .unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("DownloadFile")), resp);
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(!err.is_temporary());
    }

    #[derive(Clone, Default)]
    struct RecordingTransport {
        uris: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl HttpTransport for RecordingTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.uris.lock().unwrap().push(req.uri().to_string());
            Err(Error::new(
                ErrorKind::Unexpected,
                "request recorded by test transport",
            ))
        }
    }

    #[tokio::test]
    async fn test_list_encodes_page_token() {
        let transport = RecordingTransport::default();
        let ctx =
            OperationContext::new().with_http_transport(HttpTransporter::new(transport.clone()));
        let core = mock_gdrive_core();

        let _ = core.gdrive_list(&ctx, "root", 100, "a&b").await;

        let uris = transport.uris.lock().unwrap();
        assert_eq!(uris.len(), 1);
        assert!(uris[0].contains("pageToken=a%26b"), "{}", uris[0]);
    }

    #[tokio::test]
    async fn test_overwrite_rejects_folder_hidden_by_newer_file() {
        struct DuplicateNames;

        impl HttpTransport for DuplicateNames {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                assert_eq!(req.method(), http::Method::GET);
                let query = percent_decode_path(req.uri().query().unwrap());
                assert!(query.contains("name = 'target'") && query.contains("'root' in parents"));
                let body = if query.contains("mimeType = 'application/vnd.google-apps.folder'") {
                    if query.contains("pageToken=") {
                        assert!(req.uri().query().unwrap().contains("pageToken=a%26b"));
                        r#"{"files":[{"id":"folder","name":"target","mimeType":"application/vnd.google-apps.folder"}]}"#
                    } else {
                        r#"{"files":[],"nextPageToken":"a&b"}"#
                    }
                } else {
                    r#"{"nextPageToken":"more","files":[{"id":"newer","name":"target","mimeType":"text/plain"}]}"#
                };
                Ok(Response::new(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    Some(body.len() as u64),
                )))
            }
        }

        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(DuplicateNames));
        let err = mock_gdrive_core()
            .trash_path_if_exists(&ctx, "target")
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::IsADirectory);
    }

    #[tokio::test]
    async fn test_overwrite_target_becomes_folder_after_trash_not_found() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct ReplacedTarget(Arc<AtomicBool>);

        impl HttpTransport for ReplacedTarget {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                let (status, body) = match *req.method() {
                    http::Method::GET if self.0.load(Ordering::Relaxed) => (
                        StatusCode::OK,
                        r#"{"files":[{"id":"folder","name":"target","mimeType":"application/vnd.google-apps.folder"}]}"#,
                    ),
                    http::Method::GET
                        if percent_decode_path(req.uri().query().unwrap())
                            .contains("mimeType = 'application/vnd.google-apps.folder'") =>
                    {
                        (StatusCode::OK, r#"{"files":[]}"#)
                    }
                    http::Method::GET => (
                        StatusCode::OK,
                        r#"{"files":[{"id":"old","name":"target","mimeType":"text/plain"}]}"#,
                    ),
                    http::Method::PATCH => {
                        assert_eq!(req.uri().path(), "/drive/v3/files/old");
                        assert!(!self.0.swap(true, Ordering::Relaxed));
                        (StatusCode::NOT_FOUND, "{}")
                    }
                    _ => panic!("unexpected method"),
                };
                Ok(Response::builder()
                    .status(status)
                    .body(HttpBody::new(
                        futures::stream::iter([Ok(Buffer::from(body))]),
                        Some(body.len() as u64),
                    ))
                    .unwrap())
            }
        }

        let attempted_trash = Arc::new(AtomicBool::new(false));
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(
            ReplacedTarget(attempted_trash.clone()),
        ));
        let err = mock_gdrive_core()
            .trash_path_if_exists(&ctx, "target")
            .await
            .unwrap_err();
        assert!(attempted_trash.load(Ordering::Relaxed));
        assert_eq!(err.kind(), ErrorKind::IsADirectory);
    }

    #[tokio::test]
    async fn test_rename_source_parent_disappears() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Lookup {
            core: Arc<GdriveCore>,
            requests: Arc<AtomicUsize>,
        }

        impl HttpTransport for Lookup {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                assert_eq!(
                    req.method(),
                    http::Method::GET,
                    "must not modify the target"
                );
                let query = req.uri().query().unwrap();
                let body = match self.requests.fetch_add(1, Ordering::Relaxed) {
                    0 => {
                        assert!(query.contains("container"));
                        r#"{"files":[{"id":"d","name":"container","mimeType":"application/vnd.google-apps.folder"}]}"#
                    }
                    1 => {
                        assert!(query.contains("source"));
                        // A concurrent delete invalidates the parent before the source lookup returns.
                        self.core.invalidate_dir_id("container/").await;
                        r#"{"files":[{"id":"f","name":"source","mimeType":"text/plain"}]}"#
                    }
                    _ => {
                        assert!(query.contains("container"));
                        r#"{"files":[]}"#
                    }
                };
                Ok(Response::new(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    Some(body.len() as u64),
                )))
            }
        }

        let core = Arc::new(mock_gdrive_core());
        core.cache_file_id("target", "existing").await;
        let requests = Arc::new(AtomicUsize::new(0));
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(Lookup {
            core: core.clone(),
            requests: requests.clone(),
        }));
        let backend = crate::backend::GdriveBackend { core: core.clone() };
        let err = backend
            .rename(&ctx, "container/source", "target", OpRename::new())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
        // The initial parent lookup and its refresh must both observe the deletion.
        assert_eq!(requests.load(Ordering::Relaxed), 4);

        let err = core
            .gdrive_copy(&ctx, "container/source", "target")
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
    }

    fn mock_gdrive_core() -> GdriveCore {
        let info = ServiceInfo::new("gdrive", "", "");
        let auth = Arc::new(GdriveAuth::new(
            Arc::new(reqsign_google::TokenCredentialProvider::new("test-token")),
            crate::auth::DEFAULT_SCOPE.to_string(),
        ));

        GdriveCore {
            info,
            capability: Capability::default(),
            root: "/".to_string(),
            drive_id: None,
            auth: auth.clone(),
            path_index: GdrivePathIndex::new(GdrivePathQuery::new(auth, None)),
            recent_entries: Mutex::new(GdriveRecentState::default()),
        }
    }

    #[tokio::test]
    async fn test_recent_entries_for_direct_list() {
        let core = mock_gdrive_core();

        core.record_recent_upsert("parent/file.txt", {
            let metadata = MetadataBuilder::file(5);
            metadata.build()
        })
        .await;
        core.record_recent_upsert("parent/dir/", MetadataBuilder::dir().build())
            .await;
        core.record_recent_upsert("parent/nested/file.txt", MetadataBuilder::file(0).build())
            .await;
        core.record_recent_delete("parent/deleted.txt", EntryMode::FILE)
            .await;

        let entries = core.recent_entries_for_list("parent/", false).await;
        let paths = entries
            .into_iter()
            .map(|(path, _)| path)
            .collect::<Vec<_>>();

        assert_eq!(
            paths,
            vec!["parent/dir/".to_string(), "parent/file.txt".to_string()]
        );
    }

    #[tokio::test]
    async fn test_path_index_eviction_preserves_recent_entries() {
        let info = ServiceInfo::new("gdrive", "", "");
        let auth = Arc::new(GdriveAuth::new(
            Arc::new(reqsign_google::TokenCredentialProvider::new("test-token")),
            crate::auth::DEFAULT_SCOPE.to_string(),
        ));
        let core = GdriveCore {
            info,
            capability: Capability::default(),
            root: "/".to_string(),
            drive_id: None,
            auth: auth.clone(),
            path_index: GdrivePathIndex::with_max_entries(GdrivePathQuery::new(auth, None), 2),
            recent_entries: Mutex::new(GdriveRecentState::default()),
        };

        core.cache_dir_id("parent/", "parent-id").await;
        core.record_recent_upsert("parent/", MetadataBuilder::dir().build())
            .await;
        core.cache_file_id("parent/file.txt", "file-id").await;
        core.record_recent_upsert("parent/file.txt", MetadataBuilder::file(5).build())
            .await;
        core.record_recent_delete("parent/deleted/", EntryMode::DIR)
            .await;

        // Evict all earlier entries from path_index.
        for i in 0..6 {
            core.cache_file_id(&format!("other/file-{i}"), &format!("other-id-{i}"))
                .await;
        }
        assert_eq!(core.path_index.len().await, 2);
        assert!(!core.path_index.contains_cached("parent/").await);
        assert!(!core.path_index.contains_cached("parent/file.txt").await);

        // recent_entries state (presence, dir alias, tombstones, and list injection)
        // must remain intact after path_index eviction.
        match core.recent_entry_for_path("parent/").await {
            GdriveRecentPathState::Present(meta) => assert_eq!(meta.mode(), EntryMode::DIR),
            other => panic!("expected Present for parent/, got {other:?}"),
        }
        match core.recent_entry_for_path("parent").await {
            GdriveRecentPathState::Present(meta) => assert_eq!(meta.mode(), EntryMode::DIR),
            other => panic!("expected Present for parent alias, got {other:?}"),
        }
        match core.recent_entry_for_path("parent/file.txt").await {
            GdriveRecentPathState::Present(meta) => assert_eq!(meta.content_length(), 5),
            other => panic!("expected Present for parent/file.txt, got {other:?}"),
        }
        match core.recent_entry_for_path("parent/deleted/child.txt").await {
            GdriveRecentPathState::Deleted => {}
            other => panic!("expected Deleted under tombstoned dir, got {other:?}"),
        }

        let direct = core
            .recent_entries_for_list("parent/", false)
            .await
            .into_iter()
            .map(|(path, _)| path)
            .collect::<Vec<_>>();
        assert_eq!(direct, vec!["parent/file.txt".to_string()]);

        let recursive = core
            .recent_entries_for_list("", true)
            .await
            .into_iter()
            .map(|(path, _)| path)
            .collect::<Vec<_>>();
        assert_eq!(
            recursive,
            vec!["parent/".to_string(), "parent/file.txt".to_string()]
        );
    }

    #[tokio::test]
    async fn test_recent_entries_for_recursive_prefix_list() {
        let core = mock_gdrive_core();

        core.record_recent_upsert("parent/file.txt", MetadataBuilder::file(0).build())
            .await;
        core.record_recent_upsert("parent/nested/file.txt", MetadataBuilder::file(0).build())
            .await;
        core.record_recent_upsert("prefix", MetadataBuilder::file(0).build())
            .await;
        core.record_recent_upsert("prefix-child", MetadataBuilder::file(0).build())
            .await;

        let parent_entries = core.recent_entries_for_list("parent/", true).await;
        let parent_paths = parent_entries
            .into_iter()
            .map(|(path, _)| path)
            .collect::<Vec<_>>();
        assert_eq!(
            parent_paths,
            vec![
                "parent/file.txt".to_string(),
                "parent/nested/file.txt".to_string()
            ]
        );

        let prefix_entries = core.recent_entries_for_list("prefix", true).await;
        let prefix_paths = prefix_entries
            .into_iter()
            .map(|(path, _)| path)
            .collect::<Vec<_>>();
        assert_eq!(
            prefix_paths,
            vec!["prefix".to_string(), "prefix-child".to_string()]
        );
    }

    #[tokio::test]
    async fn test_recent_entry_for_dir_alias() {
        let core = mock_gdrive_core();

        core.record_recent_upsert("parent/dir/", MetadataBuilder::dir().build())
            .await;

        match core.recent_entry_for_path("parent/dir").await {
            GdriveRecentPathState::Present(_) => {}
            other => panic!("unexpected state for dir alias: {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_recent_tombstone_hides_descendants_until_recreated() {
        let core = mock_gdrive_core();

        core.record_recent_upsert("parent/dir/stale.txt", {
            let metadata = MetadataBuilder::file(1);
            metadata.build()
        })
        .await;
        core.record_recent_delete("parent/dir/", EntryMode::DIR)
            .await;

        match core.recent_entry_for_path("parent/dir").await {
            GdriveRecentPathState::Deleted => {}
            other => panic!("unexpected state for deleted dir: {other:?}"),
        }

        match core.recent_entry_for_path("parent/dir/file.txt").await {
            GdriveRecentPathState::Deleted => {}
            other => panic!("unexpected state for deleted child: {other:?}"),
        }

        match core.recent_entry_for_path("parent/dir/stale.txt").await {
            GdriveRecentPathState::Deleted => {}
            other => panic!("unexpected state for stale child: {other:?}"),
        }

        core.record_recent_upsert("parent/dir/file.txt", {
            let metadata = MetadataBuilder::file(1);
            metadata.build()
        })
        .await;

        match core.recent_entry_for_path("parent/dir").await {
            GdriveRecentPathState::Present(_) => {}
            other => panic!("unexpected state for revived dir: {other:?}"),
        }

        match core.recent_entry_for_path("parent/dir/file.txt").await {
            GdriveRecentPathState::Present(_) => {}
            other => panic!("unexpected state for revived child: {other:?}"),
        }

        match core.recent_entry_for_path("parent/dir/stale.txt").await {
            GdriveRecentPathState::Deleted => {}
            other => panic!("unexpected state for stale sibling: {other:?}"),
        }

        let entries = core.recent_entries_for_list("parent/", true).await;
        let paths = entries
            .into_iter()
            .map(|(path, _)| path)
            .collect::<Vec<_>>();

        assert_eq!(
            paths,
            vec!["parent/dir/".to_string(), "parent/dir/file.txt".to_string()]
        );
    }
    fn gdrive_file(mime_type: &str, size: Option<&str>) -> GdriveFile {
        GdriveFile {
            mime_type: mime_type.to_string(),
            id: "file-id".to_string(),
            name: "name".to_string(),
            size: size.map(str::to_string),
            head_revision_id: None,
            modified_time: Some("2024-01-02T03:04:05.000Z".to_string()),
            parents: vec![],
        }
    }

    #[test]
    fn test_metadata_from_gdrive_file_without_size() {
        let file = gdrive_file("application/vnd.google-apps.document", None);
        let metadata = metadata_from_gdrive_file(&file).unwrap();

        assert_eq!(metadata.mode(), EntryMode::Unknown);
        assert_eq!(
            metadata.content_type(),
            Some("application/vnd.google-apps.document")
        );
        assert!(metadata.last_modified().is_some());
        assert_eq!(metadata.version(), None);
    }

    #[test]
    fn test_metadata_from_gdrive_file_with_revision() {
        let file = serde_json::from_str(
            r#"{"id":"file-id","name":"name","mimeType":"text/plain","size":"42","headRevisionId":"revision-id"}"#,
        )
        .unwrap();
        let metadata = metadata_from_gdrive_file(&file).unwrap();

        assert_eq!(metadata.mode(), EntryMode::FILE);
        assert_eq!(metadata.content_length(), 42);
        assert_eq!(metadata.content_type(), Some("text/plain"));
        assert_eq!(metadata.version(), Some("revision-id"));
    }

    #[test]
    fn test_metadata_from_gdrive_file_folder() {
        let file = gdrive_file("application/vnd.google-apps.folder", None);
        let metadata = metadata_from_gdrive_file(&file).unwrap();

        assert_eq!(metadata.mode(), EntryMode::DIR);
    }
}
