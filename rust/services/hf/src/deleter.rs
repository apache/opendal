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

use super::core::{BucketOperation, DeletedFile, DeletedFolder, HfCore};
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

    async fn delete_paths(&self, paths: Vec<String>) -> Result<()> {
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

        let mut deleted_files = Vec::new();
        let mut deleted_folders = Vec::new();
        for path in paths {
            if path.ends_with('/') {
                deleted_folders.push(DeletedFolder { path });
            } else {
                deleted_files.push(DeletedFile { path });
            }
        }
        self.core
            .commit_git(&self.ctx, vec![], vec![], deleted_files, deleted_folders)
            .await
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
    use serde_json::Value;

    use super::super::core::HfRepoType;
    use super::super::core::test_utils::{create_test_core, create_test_core_with};
    use super::*;
    use opendal_core::raw::oio::BatchDelete;

    #[tokio::test]
    async fn test_git_delete_separates_files_and_folders() -> Result<()> {
        let (mut core, ctx, mock_client) = create_test_core(
            HfRepoType::Dataset,
            "test-org/test-dataset",
            "main",
            "https://huggingface.co",
        );
        core.token = Some("test-token".to_string());

        let deleter = HfDeleter::new(Arc::new(core), ctx);
        let batch = vec![
            ("dir/".to_string(), OpDelete::default()),
            ("dir/a".to_string(), OpDelete::default()),
            ("dir/b/".to_string(), OpDelete::default()),
            ("dir/b/c".to_string(), OpDelete::default()),
        ];

        deleter.delete_batch(batch).await?;

        assert_eq!(mock_client.request_count(), 1);
        let body: Value = serde_json::from_str(&mock_client.get_captured_body())
            .expect("commit payload must be valid json");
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

    #[derive(Clone)]
    struct DeleteTransport {
        code: &'static str,
        entries: &'static str,
        retry_status: u16,
        requests: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl HttpTransport for DeleteTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
            let mut requests = self.requests.lock().unwrap();
            requests.push(String::from_utf8(req.body().to_bytes().to_vec()).unwrap());
            let (status, body) = match requests.len() {
                1 => (404, "{}"),
                2 => {
                    assert!(req.uri().path().ends_with("/paths-info/main"));
                    assert_eq!(requests[1], "paths=root/a.txt&paths=root/missing");
                    (200, self.entries)
                }
                3 => {
                    assert!(req.uri().path().ends_with("/commit/main"));
                    (self.retry_status, "{}")
                }
                _ => panic!("unexpected retry"),
            };
            let mut response = http::Response::builder().status(status);
            if status == 404 {
                response = response.header("x-error-code", self.code);
            }
            Ok(response
                .body(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    Some(body.len() as u64),
                ))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn test_git_batch_delete_missing_paths() {
        let existing = r#"[{"type":"file","path":"root/a.txt"}]"#;
        let unchanged =
            r#"[{"type":"file","path":"root/a.txt"},{"type":"directory","path":"root/missing"}]"#;
        for (code, entries, status, expected, count) in [
            ("EntryNotFound", existing, 200, None, 3),
            ("EntryNotFound", "[]", 200, None, 2),
            ("EntryNotFound", existing, 404, Some(ErrorKind::NotFound), 3),
            (
                "EntryNotFound",
                unchanged,
                200,
                Some(ErrorKind::NotFound),
                2,
            ),
            ("RevisionNotFound", "[]", 200, Some(ErrorKind::NotFound), 1),
        ] {
            let (mut core, ctx, transport) = create_test_core_with(
                DeleteTransport {
                    code,
                    entries,
                    retry_status: status,
                    requests: Default::default(),
                },
                HfRepoType::Dataset,
                "test-org/test-dataset",
                "main",
                "https://huggingface.co",
            );
            core.root = "/root/".to_string();
            core.token = Some("test-token".to_string());
            let deleter = HfDeleter::new(Arc::new(core), ctx);
            let batch = vec![
                ("a.txt".to_string(), OpDelete::default()),
                ("missing/".to_string(), OpDelete::default()),
            ];
            let result = deleter.delete_batch(batch.clone()).await;
            assert_eq!(result.as_ref().err().map(Error::kind), expected);
            if let Ok(result) = result {
                assert_eq!(result.succeeded, batch);
                assert!(result.failed.is_empty());
            }
            let requests = transport.requests.lock().unwrap();
            assert_eq!(requests.len(), count);
            if count == 3 {
                let retry: Value = serde_json::from_str(&requests[2]).unwrap();
                assert_eq!(
                    retry["deletedFiles"],
                    serde_json::json!([{"path":"root/a.txt"}])
                );
                assert!(retry.get("deletedFolders").is_none());
            }
        }
    }
}
