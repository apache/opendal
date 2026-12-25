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

use super::core::{ErrorContext, IpmfsCore};
use super::core::{parse_error, parse_rm_error};
use super::lister::IpfsLsResponse;
use opendal_core::raw::*;
use opendal_core::*;

pub struct IpmfsDeleter {
    core: Arc<IpmfsCore>,
    ctx: OperationContext,
}

impl IpmfsDeleter {
    pub fn new(core: Arc<IpmfsCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }

    async fn rm(&self, path: &str, recursive: bool) -> Result<()> {
        let resp = self.core.ipmfs_rm(&self.ctx, path, recursive).await?;
        let error_ctx = ErrorContext::new(ServiceOperation("FilesRm"));

        match resp.status() {
            StatusCode::OK => parse_rm_error(error_ctx, resp).map_or(Ok(()), Err),
            _ => Err(parse_error(error_ctx, resp)),
        }
    }

    /// Remove everything in the root, but keep the root itself.
    async fn clear_root(&self) -> Result<()> {
        let resp = self.core.ipmfs_ls(&self.ctx, "/").await?;
        if resp.status() != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("FilesLs")),
                resp,
            ));
        }

        let body: IpfsLsResponse = serde_json::from_reader(resp.into_body().reader())
            .map_err(new_json_deserialize_error)?;
        for entry in body.entries.unwrap_or_default() {
            match self.rm(&entry.name, true).await {
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                result => result?,
            }
        }
        Ok(())
    }
}

impl oio::OneShotDelete for IpmfsDeleter {
    /// Kubo only removes a directory with `recursive=true`, which also removes
    /// its children. It has no request that removes only an empty directory, so
    /// a delete without `recursive` returns `IsADirectory` for any directory.
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        let result = match (path.as_str(), args.recursive()) {
            ("/", true) => self.clear_root().await,
            // The root always exists, so it is never removed.
            ("/", false) => Ok(()),
            (path, recursive) => self.rm(path, recursive).await,
        };

        match result {
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use futures::stream;
    use http::{Request, Response};

    use super::*;
    use crate::backend::IpmfsBuilder;

    struct StaticRmTransport {
        status: StatusCode,
        body: &'static str,
    }

    impl HttpTransport for StaticRmTransport {
        async fn fetch(&self, _req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let body = Buffer::from(self.body);
            let len = body.len() as u64;
            Ok(Response::builder()
                .status(self.status)
                .body(HttpBody::new(stream::iter([Ok(body)]), Some(len)))
                .unwrap())
        }
    }

    fn operator_with_rm_response(status: StatusCode, body: &'static str) -> Result<Operator> {
        Ok(
            Operator::new(IpmfsBuilder::default().endpoint("http://127.0.0.1:5001"))?.with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(StaticRmTransport { status, body })),
            ),
        )
    }

    #[tokio::test]
    async fn test_delete_missing_path_is_idempotent() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let op = operator_with_rm_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                r#"{"Message":"file does not exist","Code":0,"Type":"error"}"#,
            )?;
            op.delete("missing.txt").await?;
            Ok(())
        })
        .await
        .expect("test timed out")
    }

    #[tokio::test]
    async fn test_delete_ok_succeeds() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let op = operator_with_rm_response(StatusCode::OK, "")?;
            op.delete("present.txt").await?;
            Ok(())
        })
        .await
        .expect("test timed out")
    }

    #[tokio::test]
    async fn test_delete_other_errors_propagate() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let op = operator_with_rm_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                r#"{"Message":"cannot remove directory","Code":0,"Type":"error"}"#,
            )?;
            let err = op.delete("dir").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(!err.is_temporary());

            let op_unavailable =
                operator_with_rm_response(StatusCode::SERVICE_UNAVAILABLE, "unavailable")?;
            let err = op_unavailable.delete("file.txt").await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(err.is_temporary());
            Ok(())
        })
        .await
        .expect("test timed out")
    }

    /// Replays the `files/rm` and `files/ls` responses of Kubo 0.43.2 for one directory.
    struct DirTransport {
        ls_body: &'static str,
        urls: Arc<Mutex<Vec<String>>>,
    }

    impl HttpTransport for DirTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let uri = req.uri().to_string();
            let body = if uri.contains("/files/ls?") {
                self.ls_body
            } else if uri.ends_with("&recursive=true") {
                ""
            } else {
                "\"/dir/: path is a directory, use -r to remove directories\"\n"
            };
            self.urls.lock().expect("mutex poisoned").push(uri);

            let body = Buffer::from(body);
            let len = body.len() as u64;
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(HttpBody::new(stream::iter([Ok(body)]), Some(len)))
                .unwrap())
        }
    }

    async fn delete_dir(
        path: &str,
        recursive: bool,
        ls_body: &'static str,
    ) -> Result<(Result<()>, Vec<String>)> {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let op = Operator::new(IpmfsBuilder::default().endpoint("http://127.0.0.1:5001"))?
            .with_context(
                OperationContext::new().with_http_transport(HttpTransporter::new(DirTransport {
                    ls_body,
                    urls: urls.clone(),
                })),
            );

        let result = op.delete_with(path).recursive(recursive).await;
        let urls = urls.lock().expect("mutex poisoned").clone();
        Ok((result, urls))
    }

    #[tokio::test]
    async fn test_delete_dir_never_requests_recursive_removal() -> Result<()> {
        let (result, urls) = delete_dir("dir/", false, r#"{"Entries":null}"#).await?;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::IsADirectory);
        assert_eq!(urls, ["http://127.0.0.1:5001/api/v0/files/rm?arg=/dir/"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_recursive_delete_removes_dir_in_one_request() -> Result<()> {
        let (result, urls) = delete_dir("dir/", true, r#"{"Entries":null}"#).await?;
        result?;
        assert_eq!(
            urls,
            ["http://127.0.0.1:5001/api/v0/files/rm?arg=/dir/&recursive=true"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_delete_root_keeps_root() -> Result<()> {
        let ls_body = r#"{"Entries":[{"Name":"a","Type":1,"Size":0,"Hash":"Qm"}]}"#;

        let (result, urls) = delete_dir("/", false, ls_body).await?;
        result?;
        assert!(urls.is_empty());

        let (result, urls) = delete_dir("/", true, ls_body).await?;
        result?;
        assert_eq!(
            urls,
            [
                "http://127.0.0.1:5001/api/v0/files/ls?arg=/&long=true",
                "http://127.0.0.1:5001/api/v0/files/rm?arg=/a&recursive=true",
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_delete_reads_error_from_ok_response() -> Result<()> {
        let op = operator_with_rm_response(StatusCode::OK, "\"/a.txt: file does not exist\"\n")?;
        op.delete("a.txt").await?;

        let op = operator_with_rm_response(StatusCode::OK, "\"/a.txt: context canceled\"\n")?;
        let err = op.delete("a.txt").await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("/a.txt: context canceled"));
        Ok(())
    }
}
