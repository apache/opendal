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

use super::core::parse_error;
use super::core::*;
use opendal_core::raw::*;
use opendal_core::*;

pub struct DropboxLister {
    core: Arc<DropboxCore>,
    ctx: OperationContext,
    path: String,
    recursive: bool,
    limit: Option<usize>,
}

impl DropboxLister {
    pub fn new(
        core: Arc<DropboxCore>,
        ctx: OperationContext,
        path: String,
        recursive: bool,
        limit: Option<usize>,
    ) -> Self {
        Self {
            core,
            ctx,
            path,
            recursive,
            limit,
        }
    }

    fn listed_dir_path(&self) -> String {
        let mut path = normalize_path(&self.path);
        if !path.ends_with('/') {
            path.push('/');
        }
        path
    }

    fn resolve_entry_path(
        &self,
        entry: &DropboxMetadataResponse,
        mode: EntryMode,
    ) -> Result<String> {
        let raw_path = if !entry.path_display.is_empty() {
            entry.path_display.as_str()
        } else if !entry.path_lower.is_empty() {
            entry.path_lower.as_str()
        } else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "dropbox list entry is missing path_display and path_lower",
            ));
        };

        let Some(rel) = strip_root_prefix(&self.core.root, raw_path) else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "dropbox list entry path is outside configured root",
            )
            .with_context("path", raw_path)
            .with_context("root", &self.core.root));
        };

        let rel = rel.trim_start_matches('/');
        let mut path = if rel.is_empty() {
            if mode == EntryMode::DIR {
                "/".to_string()
            } else {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "dropbox list entry path resolves to root for non-directory",
                )
                .with_context("path", raw_path)
                .with_context("root", &self.core.root));
            }
        } else {
            rel.to_string()
        };

        if mode == EntryMode::DIR {
            if !path.ends_with('/') {
                path.push('/');
            }
        } else if path.ends_with('/') {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "dropbox non-directory entry path ends with '/'",
            )
            .with_context("path", raw_path));
        }

        Ok(path)
    }
}

fn is_same_path_case_insensitive(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    if a.is_ascii() && b.is_ascii() {
        return a.eq_ignore_ascii_case(b);
    }
    a.to_lowercase() == b.to_lowercase()
}

fn strip_root_prefix<'a>(root: &str, path: &'a str) -> Option<&'a str> {
    if !path.starts_with('/') {
        return None;
    }
    if root == "/" {
        return Some(&path[1..]);
    }
    if let Some(rest) = path.strip_prefix(root) {
        return Some(rest);
    }

    // Dropbox paths are case-insensitive, so `path_display` may differ in casing
    // from the configured `root`. Match root segments case-insensitively while
    // preserving the original casing of the relative suffix.
    let mut remaining = &path[1..];
    for root_seg in root.trim_matches('/').split('/') {
        let (seg, rest) = match remaining.split_once('/') {
            Some((seg, rest)) => (seg, Some(rest)),
            None => (remaining, None),
        };
        if !is_same_path_case_insensitive(seg, root_seg) {
            return None;
        }
        remaining = rest.unwrap_or("");
    }

    Some(remaining)
}

impl oio::PageList for DropboxLister {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        // The token is set when obtaining entries and returning `has_more` flag.
        // When the token exists, we should retrieve more entries using the Dropbox continue API.
        // Refer: https://www.dropbox.com/developers/documentation/http/documentation#files-list_folder-continue
        let response = if !ctx.token.is_empty() {
            self.core
                .dropbox_list_continue(&self.ctx, &ctx.token)
                .await?
        } else {
            self.core
                .dropbox_list(&self.ctx, &self.path, self.recursive, self.limit)
                .await?
        };

        let status_code = response.status();

        if !status_code.is_success() {
            let error = parse_error(
                ErrorContext::new(if ctx.token.is_empty() {
                    ServiceOperation("ListFolder")
                } else {
                    ServiceOperation("ListFolderContinue")
                }),
                response,
            );

            let result = match error.kind() {
                ErrorKind::NotFound => Ok(()),
                _ => Err(error),
            };

            ctx.done = true;
            return result;
        }

        let bytes = response.into_body();
        let decoded_response: DropboxListResponse =
            serde_json::from_reader(bytes.reader()).map_err(new_json_deserialize_error)?;

        if decoded_response.has_more
            && (decoded_response.cursor.is_empty() || decoded_response.cursor == ctx.token)
        {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "dropbox list response set has_more without a new cursor",
            ));
        }

        let dir_path = self.listed_dir_path();
        let is_first_page = ctx.token.is_empty();
        let mut entries =
            Vec::with_capacity(decoded_response.entries.len() + usize::from(is_first_page));

        if is_first_page {
            entries.push(oio::Entry::with(
                dir_path.clone(),
                MetadataBuilder::dir().build(),
            ));
        }

        for entry in decoded_response.entries {
            let entry_mode = match entry.tag.as_str() {
                "file" => EntryMode::FILE,
                "folder" => EntryMode::DIR,
                _ => EntryMode::Unknown,
            };

            let path = self.resolve_entry_path(&entry, entry_mode)?;
            if entry_mode == EntryMode::DIR && is_same_path_case_insensitive(&path, &dir_path) {
                continue;
            }

            let mut meta = match entry_mode {
                EntryMode::FILE => entry
                    .size
                    .map_or_else(MetadataBuilder::unknown, MetadataBuilder::file),
                EntryMode::DIR => MetadataBuilder::dir(),
                EntryMode::Unknown => MetadataBuilder::unknown(),
            };

            // Keep `version` unset on listed entries: Dropbox does not support
            // `delete_with_version`, and `IntoDeleteInput` for `Entry` forwards
            // `Metadata::version` into `DeleteOptions::version`.
            if entry_mode == EntryMode::FILE {
                let date_utc_last_modified = parse_timestamp(&entry.client_modified)?;
                meta.last_modified(date_utc_last_modified);
                if let Some(content_hash) = entry.content_hash.filter(|v| !v.is_empty()) {
                    meta.etag(&content_hash);
                }
            }

            entries.push(oio::Entry::with(path, meta.build()));
        }

        ctx.entries.extend(entries);

        if decoded_response.has_more {
            ctx.token = decoded_response.cursor;
            ctx.done = false;
        } else {
            ctx.done = true;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use http::header::CONTENT_LENGTH;
    use http::{Request, Response, StatusCode};
    use opendal_core::*;

    use crate::Dropbox;

    type RecordedRequests = Arc<Mutex<Vec<(String, String)>>>;

    struct ScriptedListTransport {
        responses: Arc<Mutex<VecDeque<(StatusCode, String)>>>,
        requests: RecordedRequests,
    }

    impl ScriptedListTransport {
        fn new(responses: Vec<(StatusCode, impl Into<String>)>) -> (Self, RecordedRequests) {
            let requests = RecordedRequests::default();
            let transport = Self {
                responses: Arc::new(Mutex::new(
                    responses
                        .into_iter()
                        .map(|(status, body)| (status, body.into()))
                        .collect(),
                )),
                requests: requests.clone(),
            };
            (transport, requests)
        }
    }

    impl HttpTransport for ScriptedListTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let uri_path = req.uri().path().to_string();
            let body_text = String::from_utf8(req.body().to_bytes().to_vec()).unwrap();
            self.requests.lock().unwrap().push((uri_path, body_text));

            let (status, body) = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected extra Dropbox list request");

            Ok(Response::builder()
                .status(status)
                .header(CONTENT_LENGTH, body.len())
                .body(HttpBody::from_buffer(Buffer::from(body)))
                .unwrap())
        }
    }

    fn operator_with_responses(
        root: &str,
        responses: Vec<(StatusCode, &str)>,
    ) -> Result<(Operator, RecordedRequests)> {
        let (transport, requests) = ScriptedListTransport::new(responses);
        let op = Operator::new(Dropbox::default().root(root).access_token("test-token"))?
            .with_context(
                OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
            );
        Ok((op, requests))
    }

    #[tokio::test]
    async fn test_list_keeps_directory_prefix_and_lists_itself() -> Result<()> {
        let body = r#"{
            "entries": [
                {".tag": "folder", "name": "sub", "path_display": "/dir/sub"},
                {".tag": "file", "name": "a.txt", "path_display": "/dir/a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 3, "rev": "0123456789abcdef", "content_hash": "hash-a"},
                {".tag": "file", "name": "nested.txt", "path_display": "/dir/sub/nested.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 4}
            ],
            "cursor": "cur",
            "has_more": false
        }"#;
        let (op, requests) = operator_with_responses(
            "/",
            vec![
                (StatusCode::OK, body),
                (StatusCode::OK, r#"{"metadata":{".tag":"file"}}"#),
            ],
        )?;

        let entries = op.list_with("dir/").recursive(true).await?;
        let file_a = entries
            .iter()
            .find(|e| e.path() == "dir/a.txt")
            .expect("dir/a.txt entry must exist")
            .clone();
        assert_eq!(file_a.metadata().version(), None);
        assert_eq!(file_a.metadata().etag(), Some("hash-a"));

        op.delete_iter([file_a]).await?;

        let mut actual: Vec<(String, EntryMode, u64)> = entries
            .into_iter()
            .map(|e| {
                (
                    e.path().to_string(),
                    e.metadata().mode(),
                    e.metadata().content_length(),
                )
            })
            .collect();
        actual.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            actual,
            vec![
                ("dir/".to_string(), EntryMode::DIR, 0),
                ("dir/a.txt".to_string(), EntryMode::FILE, 3),
                ("dir/sub/".to_string(), EntryMode::DIR, 0),
                ("dir/sub/nested.txt".to_string(), EntryMode::FILE, 4),
            ]
        );

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].0, "/2/files/list_folder");
        let req_json: serde_json::Value = serde_json::from_str(&requests[0].1).unwrap();
        assert_eq!(req_json["path"], "/dir");
        assert_eq!(req_json["recursive"], true);
        assert_eq!(requests[1].0, "/2/files/delete_v2");
        let del_json: serde_json::Value = serde_json::from_str(&requests[1].1).unwrap();
        assert_eq!(del_json, serde_json::json!({ "path": "/dir/a.txt" }));
        Ok(())
    }

    #[tokio::test]
    async fn test_list_strips_configured_root_case_insensitively() -> Result<()> {
        let body = r#"{
            "entries": [
                {".tag": "file", "name": "a.txt", "path_display": "/data/dir/a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 3},
                {".tag": "folder", "name": "Sub", "path_display": "/Data/dir/Sub"},
                {".tag": "file", "name": "fallback.txt", "path_lower": "/data/dir/fallback.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 5}
            ],
            "cursor": "cur",
            "has_more": false
        }"#;
        let (op, _) = operator_with_responses("/data/", vec![(StatusCode::OK, body)])?;

        let mut paths: Vec<String> = op
            .list("dir/")
            .await?
            .into_iter()
            .map(|e| e.path().to_string())
            .collect();
        paths.sort();

        assert_eq!(
            paths,
            vec![
                "dir/".to_string(),
                "dir/Sub/".to_string(),
                "dir/a.txt".to_string(),
                "dir/fallback.txt".to_string(),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_list_deduplicates_self_directory_on_recursive_listing() -> Result<()> {
        // Dropbox `list_folder` with `recursive: true` returns the target folder itself
        // as the first entry for non-root paths.
        let dir_body = r#"{
            "entries": [
                {".tag": "folder", "name": "Dir", "path_display": "/Dir"},
                {".tag": "file", "name": "a.txt", "path_display": "/dir/a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 2}
            ],
            "cursor": "cur",
            "has_more": false
        }"#;
        let (op, _) = operator_with_responses("/", vec![(StatusCode::OK, dir_body)])?;
        let mut paths: Vec<String> = op
            .list_with("dir/")
            .recursive(true)
            .await?
            .into_iter()
            .map(|e| e.path().to_string())
            .collect();
        paths.sort();
        assert_eq!(paths, vec!["dir/".to_string(), "dir/a.txt".to_string()]);

        let root_body = r#"{
            "entries": [
                {".tag": "folder", "name": "data", "path_display": "/data"},
                {".tag": "file", "name": "a.txt", "path_display": "/data/a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 2}
            ],
            "cursor": "cur",
            "has_more": false
        }"#;
        let (op, _) = operator_with_responses("/data/", vec![(StatusCode::OK, root_body)])?;
        let mut paths: Vec<String> = op
            .list_with("/")
            .recursive(true)
            .await?
            .into_iter()
            .map(|e| e.path().to_string())
            .collect();
        paths.sort();
        assert_eq!(paths, vec!["/".to_string(), "a.txt".to_string()]);
        Ok(())
    }

    #[tokio::test]
    async fn test_list_empty_and_missing_dir() -> Result<()> {
        let empty_body = r#"{"entries": [], "cursor": "cur", "has_more": false}"#;
        let (op, _) = operator_with_responses("/", vec![(StatusCode::OK, empty_body)])?;
        let entries = op.list("dir/").await?;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path(), "dir/");
        assert_eq!(entries[0].metadata().mode(), EntryMode::DIR);

        let not_found_body = r#"{"error_summary": "path/not_found/."}"#;
        let (op, _) = operator_with_responses("/", vec![(StatusCode::CONFLICT, not_found_body)])?;
        let entries = op.list("missing/").await?;
        assert!(entries.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_list_pagination_lists_directory_once() -> Result<()> {
        let page1 = r#"{
            "entries": [
                {".tag": "file", "name": "a.txt", "path_display": "/dir/a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 1}
            ],
            "cursor": "cur-1",
            "has_more": true
        }"#;
        let page2 = r#"{
            "entries": [
                {".tag": "folder", "name": "sub", "path_display": "/dir/sub"},
                {".tag": "file", "name": "b.txt", "path_display": "/dir/sub/b.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 2}
            ],
            "cursor": "cur-2",
            "has_more": false
        }"#;
        let (op, requests) =
            operator_with_responses("/", vec![(StatusCode::OK, page1), (StatusCode::OK, page2)])?;

        let mut paths: Vec<String> = op
            .list_with("dir/")
            .recursive(true)
            .await?
            .into_iter()
            .map(|e| e.path().to_string())
            .collect();
        paths.sort();

        assert_eq!(
            paths,
            vec![
                "dir/".to_string(),
                "dir/a.txt".to_string(),
                "dir/sub/".to_string(),
                "dir/sub/b.txt".to_string(),
            ]
        );

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].0, "/2/files/list_folder");
        assert_eq!(requests[1].0, "/2/files/list_folder/continue");
        let cont_json: serde_json::Value = serde_json::from_str(&requests[1].1).unwrap();
        assert_eq!(cont_json["cursor"], "cur-1");
        Ok(())
    }

    #[tokio::test]
    async fn test_list_root_and_no_trailing_slash() -> Result<()> {
        let root_body = r#"{
            "entries": [
                {".tag": "file", "name": "a.txt", "path_display": "/a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 1},
                {".tag": "folder", "name": "sub", "path_display": "/sub"}
            ],
            "cursor": "cur",
            "has_more": false
        }"#;
        let (op, requests) = operator_with_responses("/", vec![(StatusCode::OK, root_body)])?;
        let mut paths: Vec<String> = op
            .list("")
            .await?
            .into_iter()
            .map(|e| e.path().to_string())
            .collect();
        paths.sort();
        assert_eq!(
            paths,
            vec!["/".to_string(), "a.txt".to_string(), "sub/".to_string()]
        );
        let req_json: serde_json::Value =
            serde_json::from_str(&requests.lock().unwrap()[0].1).unwrap();
        assert_eq!(req_json["path"], "");

        let dir_body = r#"{
            "entries": [
                {".tag": "file", "name": "a.txt", "path_display": "/dir/a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 1}
            ],
            "cursor": "cur",
            "has_more": false
        }"#;
        let (op, _) = operator_with_responses("/", vec![(StatusCode::OK, dir_body)])?;
        let mut paths: Vec<String> = op
            .list_with("dir")
            .recursive(true)
            .await?
            .into_iter()
            .map(|e| e.path().to_string())
            .collect();
        paths.sort();
        assert_eq!(paths, vec!["dir/".to_string(), "dir/a.txt".to_string()]);
        Ok(())
    }

    #[tokio::test]
    async fn test_list_rejects_invalid_entry_paths_and_stalled_cursor() -> Result<()> {
        // Sibling path outside configured root must error instead of panicking.
        let outside_root = r#"{
            "entries": [
                {".tag": "file", "name": "a.txt", "path_display": "/data2/a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 1}
            ],
            "cursor": "cur",
            "has_more": false
        }"#;
        let (op, _) = operator_with_responses("/data/", vec![(StatusCode::OK, outside_root)])?;
        let err = op.list("").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);

        // Missing both path_display and path_lower must error.
        let missing_path = r#"{
            "entries": [
                {".tag": "file", "name": "a.txt", "client_modified": "2020-01-01T00:00:00Z", "size": 1}
            ],
            "cursor": "cur",
            "has_more": false
        }"#;
        let (op, _) = operator_with_responses("/", vec![(StatusCode::OK, missing_path)])?;
        let err = op.list("dir/").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);

        // has_more with empty cursor must error instead of looping indefinitely.
        let stalled_cursor = r#"{
            "entries": [],
            "cursor": "",
            "has_more": true
        }"#;
        let (op, _) = operator_with_responses("/", vec![(StatusCode::OK, stalled_cursor)])?;
        let err = op.list("dir/").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        Ok(())
    }
}
