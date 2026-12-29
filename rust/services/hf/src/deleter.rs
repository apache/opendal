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

use std::collections::HashSet;
use std::sync::Arc;

use super::core::{BucketOperation, DeletedFile, DeletedFolder, HfCore, MixedCommitPayload};
use opendal_core::raw::oio::BatchDeleteResult;
use opendal_core::raw::*;
use opendal_core::*;

pub struct HfDeleter {
    core: Arc<HfCore>,
    ctx: OperationContext,
}

impl HfDeleter {
    pub fn new(core: Arc<HfCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }

    async fn delete_paths(&self, mut paths: Vec<String>) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }

        if self.core.repo.is_bucket() {
            let ops = paths
                .into_iter()
                .map(|path| BucketOperation::DeleteFile { path })
                .collect();
            return match self.core.commit_bucket(&self.ctx, ops).await {
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
                result => result,
            };
        }

        let mut payload = MixedCommitPayload::default();
        if paths.len() > 1 {
            // The Hub rejects the entire commit if any path is missing. Pin both
            // the lookup and the commit to one snapshot of the target branch.
            let mut snapshot = self.core.repo.clone();
            snapshot.revision = Some(self.core.git_head(&self.ctx).await?);
            let url = snapshot.paths_info_url(&self.core.endpoint);
            let form = paths
                .iter()
                .map(|path| format!("paths={}", percent_encode_path(path.trim_end_matches('/'))))
                .collect::<Vec<_>>()
                .join("&");
            let entries = self.core.query_paths_info(&self.ctx, &url, form).await?;
            let present: HashSet<_> = entries.into_iter().map(|entry| entry.path).collect();
            paths.retain(|path| present.contains(path.trim_end_matches('/')));
            if paths.is_empty() {
                return Ok(());
            }
            payload.parent_commit = snapshot.revision;
        }

        for path in paths {
            if path.ends_with('/') {
                payload.deleted_folders.push(DeletedFolder { path });
            } else {
                payload.deleted_files.push(DeletedFile { path });
            }
        }
        self.core.commit_git(&self.ctx, payload).await
    }
}

impl oio::BatchDelete for HfDeleter {
    async fn delete_once(&self, path: String, _: OpDelete) -> Result<()> {
        let repo_path = self.core.repo_path(&path);
        self.delete_paths(vec![repo_path]).await
    }

    async fn delete_batch(&self, batch: Vec<(String, OpDelete)>) -> Result<BatchDeleteResult> {
        let paths: Vec<String> = batch
            .iter()
            .map(|(path, _)| self.core.repo_path(path))
            .collect();

        self.delete_paths(paths).await?;
        Ok(BatchDeleteResult {
            succeeded: batch,
            failed: vec![],
        })
    }
}

#[cfg(test)]
mod tests {
    use http::{Method, Request, Response};
    use serde_json::{Value, json};
    use std::sync::Mutex;

    use super::super::core::HfRepoType;
    use super::super::core::test_utils::{create_test_core, create_test_core_with};
    use super::*;
    use opendal_core::raw::oio::BatchDelete;

    const HEAD: &str = "0123456789abcdef0123456789abcdef01234567";

    #[derive(Clone)]
    struct DeleteTransport {
        entries: &'static str,
        commit_error: Option<&'static str>,
        requests: Arc<Mutex<Vec<String>>>,
    }

    impl HttpTransport for DeleteTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let mut requests = self.requests.lock().unwrap();
            requests.push(String::from_utf8(req.body().to_bytes().to_vec()).unwrap());
            let mut response = Response::builder();
            let body = match req.uri().path().rsplit_once('/').unwrap() {
                ("/api/datasets/org/repo/revision", "main") => {
                    assert_eq!(req.method(), Method::GET);
                    json!({"sha": HEAD}).to_string()
                }
                ("/api/datasets/org/repo/paths-info", HEAD) => self.entries.to_string(),
                ("/api/datasets/org/repo/commit", "main") => {
                    match self.commit_error {
                        Some("Conflict") => {
                            response = response.status(412).header(
                                "x-error-message",
                                "The branch was updated since you opened this page.",
                            );
                        }
                        Some(code) => response = response.status(404).header("x-error-code", code),
                        None => {}
                    }
                    "{}".to_string()
                }
                _ => panic!("unexpected request to {}", req.uri()),
            };
            Ok(response
                .body(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    None,
                ))
                .unwrap())
        }
    }

    fn git_deleter(
        root: &str,
        entries: &'static str,
        commit_error: Option<&'static str>,
    ) -> (HfDeleter, DeleteTransport) {
        let (mut core, ctx, transport) = create_test_core_with(
            DeleteTransport {
                entries,
                commit_error,
                requests: Default::default(),
            },
            HfRepoType::Dataset,
            "org/repo",
            "main",
            "https://huggingface.co",
        );
        core.root = root.to_string();
        core.token = Some("test-token".to_string());
        (HfDeleter::new(Arc::new(core), ctx), transport)
    }

    #[tokio::test]
    async fn test_git_delete_separates_files_and_folders() -> Result<()> {
        let (deleter, transport) = git_deleter(
            "/",
            r#"[{"type":"directory","path":"dir"},{"type":"file","path":"dir/a"},
                {"type":"directory","path":"dir/b"},{"type":"file","path":"dir/b/c"}]"#,
            None,
        );
        let batch = vec![
            ("dir/".to_string(), OpDelete::default()),
            ("dir/a".to_string(), OpDelete::default()),
            ("dir/b/".to_string(), OpDelete::default()),
            ("dir/b/c".to_string(), OpDelete::default()),
        ];

        deleter.delete_batch(batch).await?;

        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        let body: Value = serde_json::from_str(&requests[2]).unwrap();
        assert_eq!(body["parentCommit"], HEAD);
        let folders: Vec<&str> = body["deletedFolders"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["path"].as_str().unwrap())
            .collect();
        assert!(folders.contains(&"dir/"));
        assert!(folders.contains(&"dir/b/"));

        let files: Vec<&str> = body["deletedFiles"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["path"].as_str().unwrap())
            .collect();
        assert!(files.contains(&"dir/a"));
        assert!(files.contains(&"dir/b/c"));

        Ok(())
    }

    #[tokio::test]
    async fn test_git_batch_delete_missing_paths() {
        let existing = r#"[{"type":"file","path":"root/a + b.txt"}]"#;
        for (entries, code, expected) in [
            (existing, None, None),
            ("[]", None, None),
            (existing, Some("EntryNotFound"), Some(ErrorKind::NotFound)),
            (existing, Some("Conflict"), Some(ErrorKind::Conflict)),
        ] {
            let (deleter, transport) = git_deleter("/root/", entries, code);
            let batch = vec![
                ("a + b.txt".to_string(), OpDelete::default()),
                ("missing/".to_string(), OpDelete::default()),
            ];
            match deleter.delete_batch(batch.clone()).await {
                Ok(result) => {
                    assert_eq!(expected, None);
                    assert_eq!(result.succeeded, batch);
                    assert!(result.failed.is_empty());
                }
                Err(err) => {
                    assert_eq!(Some(err.kind()), expected);
                    assert!(!err.is_temporary());
                }
            }
            let requests = transport.requests.lock().unwrap();
            assert_eq!(requests.len(), if entries == "[]" { 2 } else { 3 });
            assert_eq!(requests[1], "paths=root/a%20%2B%20b.txt&paths=root/missing");
            if requests.len() == 3 {
                let commit: Value = serde_json::from_str(&requests[2]).unwrap();
                assert_eq!(commit["parentCommit"], HEAD);
                assert_eq!(commit["deletedFiles"], json!([{"path":"root/a + b.txt"}]));
                assert!(commit.get("deletedFolders").is_none());
            }
        }
    }

    #[tokio::test]
    async fn test_bucket_batch_delete_skips_git_lookup() -> Result<()> {
        let (mut core, ctx, transport) = create_test_core(
            HfRepoType::Bucket,
            "org/repo",
            "main",
            "https://huggingface.co",
        );
        core.token = Some("test-token".to_string());
        let deleter = HfDeleter::new(Arc::new(core), ctx);
        deleter
            .delete_batch(vec![
                ("a".to_string(), OpDelete::default()),
                ("b".to_string(), OpDelete::default()),
            ])
            .await?;
        assert_eq!(transport.request_count(), 1);
        assert!(
            transport
                .get_captured_url()
                .ends_with("/api/buckets/org/repo/batch")
        );
        let body = transport.get_captured_body();
        let entries: Vec<Value> = body
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            entries,
            [
                json!({"type":"deleteFile","path":"a"}),
                json!({"type":"deleteFile","path":"b"})
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_git_single_delete_only_ignores_missing_entries() {
        for code in ["EntryNotFound", "RevisionNotFound", "RepoNotFound"] {
            let (deleter, transport) = git_deleter("/", "[]", Some(code));
            let result = deleter
                .delete_once("a.txt".to_string(), OpDelete::default())
                .await;
            if code == "EntryNotFound" {
                result.unwrap();
            } else {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
            }
            let requests = transport.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            let commit: Value = serde_json::from_str(&requests[0]).unwrap();
            assert!(commit.get("parentCommit").is_none());
        }
    }
}
