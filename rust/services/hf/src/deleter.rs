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
            match self.core.commit_bucket(&self.ctx, ops).await {
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
                result => result,
            }
        } else {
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
    use super::super::core::test_utils::create_test_core;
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

    struct GitDelete {
        code: &'static str,
        requests: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl HttpTransport for GitDelete {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
            assert_eq!(req.method(), http::Method::POST);
            assert!(req.uri().path().ends_with("/commit/main"));
            let body: Value = serde_json::from_slice(&req.body().to_bytes()).unwrap();
            let files = body["deletedFiles"].as_array().unwrap();
            assert_eq!(files.len(), 1);
            let path = files[0]["path"].as_str().unwrap();
            self.requests.lock().unwrap().push(path.to_string());
            let mut response = http::Response::builder();
            if path == "root/missing.txt" {
                response = response.status(404);
                if !self.code.is_empty() {
                    response = response.header("x-error-code", self.code);
                }
            }
            Ok(response
                .body(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from("{}"))]),
                    None,
                ))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn test_git_delete_iter_isolates_missing_paths() -> Result<()> {
        for repo_type in ["model", "dataset", "space"] {
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let transport = GitDelete {
                code: "EntryNotFound",
                requests: requests.clone(),
            };
            let op = delete_operator(repo_type, transport)?;
            assert_eq!(op.info().capability().delete_max_size(), None);
            op.delete_iter(["missing.txt", "existing.txt"]).await?;
            assert_eq!(
                *requests.lock().unwrap(),
                ["root/missing.txt", "root/existing.txt"]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_git_delete_propagates_non_entry_not_found() -> Result<()> {
        for code in ["RevisionNotFound", "RepoNotFound", ""] {
            let op = delete_operator(
                "dataset",
                GitDelete {
                    code,
                    requests: Default::default(),
                },
            )?;
            let err = op.delete("missing.txt").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotFound);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_bucket_delete_iter_keeps_native_batch() -> Result<()> {
        let transport = super::super::core::test_utils::MockHttpTransport::new();
        let op = delete_operator("bucket", transport.clone())?;
        assert_eq!(op.info().capability().delete_max_size(), Some(100));
        op.delete_iter(["a", "b"]).await?;
        assert_eq!(transport.request_count(), 1);
        assert!(
            transport
                .get_captured_url()
                .ends_with("/api/buckets/org/repo/batch")
        );
        let mut paths: Vec<_> = transport
            .get_captured_body()
            .lines()
            .map(|line| {
                let entry: Value = serde_json::from_str(line).unwrap();
                assert_eq!(entry["type"], "deleteFile");
                entry["path"].as_str().unwrap().to_owned()
            })
            .collect();
        paths.sort();
        assert_eq!(paths, ["root/a", "root/b"]);
        Ok(())
    }

    fn delete_operator(repo_type: &str, transport: impl HttpTransport) -> Result<Operator> {
        let builder = crate::Hf::default()
            .repo_type(repo_type)
            .repo_id("org/repo")
            .root("root")
            .token("test-token")
            .disable_config_load();
        Ok(Operator::new(builder)?.with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
        ))
    }
}
