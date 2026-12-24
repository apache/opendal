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

    async fn is_empty_dir(&self, path: &str) -> Result<bool> {
        let resp = self.core.ipmfs_ls(&self.ctx, path).await?;

        match resp.status() {
            StatusCode::OK => {
                let body: IpfsLsResponse = serde_json::from_reader(resp.into_body().reader())
                    .map_err(new_json_deserialize_error)?;
                Ok(body.entries.unwrap_or_default().is_empty())
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("FilesLs")),
                resp,
            )),
        }
    }

    /// Remove an empty directory.
    ///
    /// Kubo only removes directories with `recursive=true`, which also removes
    /// their children, so check for children first.
    async fn rm_empty_dir(&self, path: &str) -> Result<()> {
        if !self.is_empty_dir(path).await? {
            return Err(Error::new(
                ErrorKind::IsADirectory,
                "cannot delete a non-empty directory without recursive=true",
            ));
        }
        self.rm(path, true).await
    }
}

impl oio::OneShotDelete for IpmfsDeleter {
    async fn delete_once(&self, path: String, _: OpDelete) -> Result<()> {
        // The root always exists, so it is never removed.
        if path == "/" {
            return Ok(());
        }

        let result = match self.rm(&path, false).await {
            Err(err) if err.kind() == ErrorKind::IsADirectory => self.rm_empty_dir(&path).await,
            result => result,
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

    async fn delete_dir(path: &str, ls_body: &'static str) -> Result<(Result<()>, Vec<String>)> {
        let urls = Arc::new(Mutex::new(Vec::new()));
        let op = Operator::new(IpmfsBuilder::default().endpoint("http://127.0.0.1:5001"))?
            .with_context(
                OperationContext::new().with_http_transport(HttpTransporter::new(DirTransport {
                    ls_body,
                    urls: urls.clone(),
                })),
            );

        let result = op.delete(path).await;
        let urls = urls.lock().expect("mutex poisoned").clone();
        Ok((result, urls))
    }

    #[tokio::test]
    async fn test_delete_empty_dir_removes_it() -> Result<()> {
        let (result, urls) = delete_dir("dir/", r#"{"Entries":null}"#).await?;
        result?;
        assert_eq!(
            urls,
            [
                "http://127.0.0.1:5001/api/v0/files/rm?arg=/dir/",
                "http://127.0.0.1:5001/api/v0/files/ls?arg=/dir/&long=true",
                "http://127.0.0.1:5001/api/v0/files/rm?arg=/dir/&recursive=true",
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_delete_non_empty_dir_fails_and_keeps_children() -> Result<()> {
        let (result, urls) = delete_dir(
            "dir/",
            r#"{"Entries":[{"Name":"a.txt","Type":0,"Size":1,"Hash":"Qm"}]}"#,
        )
        .await?;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::IsADirectory);
        assert!(urls.iter().all(|url| !url.contains("recursive=true")));
        Ok(())
    }

    #[tokio::test]
    async fn test_delete_root_sends_no_request() -> Result<()> {
        let (result, urls) = delete_dir("/", r#"{"Entries":null}"#).await?;
        result?;
        assert!(urls.is_empty());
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
