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

use bytes::Buf;
use http::StatusCode;

use super::core::parse_error;
use super::core::*;
use opendal_core::raw::oio::BatchDeleteResult;
use opendal_core::raw::*;
use opendal_core::*;

pub struct OssDeleter {
    core: Arc<OssCore>,
    ctx: OperationContext,
}

impl OssDeleter {
    pub fn new(core: Arc<OssCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }
}

impl oio::BatchDelete for OssDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        let error_ctx = ErrorContext::new(ServiceOperation("DeleteObject"));
        let resp = self.core.oss_delete_object(&self.ctx, &path, &args).await?;

        let status = resp.status();

        match status {
            StatusCode::NO_CONTENT => Ok(()),
            // Parse 404 responses first so non-object 404 errors such as NoSuchBucket still surface.
            StatusCode::NOT_FOUND => {
                let err = parse_error(error_ctx, resp);
                if err.kind() == ErrorKind::NotFound {
                    Ok(())
                } else {
                    Err(err)
                }
            }
            _ => Err(parse_error(error_ctx, resp)),
        }
    }

    async fn delete_batch(&self, batch: Vec<(String, OpDelete)>) -> Result<BatchDeleteResult> {
        let resp = self.core.oss_delete_objects(&self.ctx, &batch).await?;

        let status = resp.status();

        if status != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("DeleteMultipleObjects")),
                resp,
            ));
        }

        let bs = resp.into_body();

        let result: DeleteObjectsResult = quick_xml::de::from_reader(bs.reader())
            .map_err(|e| Error::new(ErrorKind::Unexpected, "deserialize xml").set_source(e))?;

        if result.deleted.is_empty() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "oss delete this key failed for reason we don't know",
            ));
        }

        // OSS reports only successful deletions. Unmatched requests failed.
        let mut deleted = HashSet::with_capacity(result.deleted.len().min(batch.len()));
        for entry in &result.deleted {
            let rel = if entry.key.starts_with('/') {
                entry.key.strip_prefix(&self.core.root)
            } else {
                entry.key.strip_prefix(&self.core.root[1..])
            };
            let Some(rel) = rel else {
                continue;
            };
            let path = if rel.is_empty() { "/" } else { rel };
            deleted.insert((path, entry.version_id.as_deref()));
        }

        let mut batched_result = BatchDeleteResult {
            succeeded: Vec::with_capacity(deleted.len().min(batch.len())),
            failed: Vec::with_capacity(batch.len().saturating_sub(deleted.len())),
        };
        for (path, op) in batch {
            if deleted.contains(&(path.as_str(), op.version())) {
                batched_result.succeeded.push((path, op));
            } else {
                batched_result.failed.push((
                    path,
                    op,
                    Error::new(
                        ErrorKind::Unexpected,
                        "oss delete this key failed for reason we don't know",
                    ),
                ));
            }
        }

        Ok(batched_result)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::Mutex;

    use bytes::Bytes;
    use http::Request;
    use http::Response;
    use http::StatusCode;
    use opendal_core::*;

    use crate::backend::OssBuilder;

    #[derive(Clone)]
    struct ScriptedDeleteTransport {
        responses: Arc<Mutex<VecDeque<(StatusCode, &'static str)>>>,
        bodies: Arc<Mutex<Vec<String>>>,
    }

    impl ScriptedDeleteTransport {
        fn new(responses: Vec<(StatusCode, &'static str)>) -> Self {
            Self {
                responses: Arc::new(Mutex::new(responses.into())),
                bodies: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    impl HttpTransport for ScriptedDeleteTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let req_body = String::from_utf8_lossy(&req.into_body().to_bytes()).into_owned();
            self.bodies.lock().unwrap().push(req_body);

            let (status, body) = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected extra delete request");
            let buf = Buffer::from(Bytes::from_static(body.as_bytes()));
            Ok(Response::builder()
                .status(status)
                .body(HttpBody::from_buffer(buf))
                .expect("mock response must build"))
        }
    }

    fn operator_with_responses(
        root: &str,
        responses: Vec<(StatusCode, &'static str)>,
    ) -> (Operator, Arc<Mutex<Vec<String>>>) {
        let transport = ScriptedDeleteTransport::new(responses);
        let bodies = transport.bodies.clone();
        let op = Operator::new(
            OssBuilder::default()
                .bucket("example")
                .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
                .root(root)
                .skip_signature()
                .disable_config_load(),
        )
        .expect("OSS operator must build")
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(transport)));
        (op, bodies)
    }

    #[tokio::test]
    async fn delete_once_surfaces_no_such_bucket_and_ignores_missing_object() {
        let no_such_bucket = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>NoSuchBucket</Code>
  <Message>The specified bucket does not exist.</Message>
</Error>"#;
        let no_such_key = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>NoSuchKey</Code>
  <Message>The specified key does not exist.</Message>
</Error>"#;

        let (op, _) = operator_with_responses(
            "/",
            vec![
                (StatusCode::NOT_FOUND, no_such_bucket),
                (StatusCode::NOT_FOUND, no_such_key),
                (StatusCode::NOT_FOUND, ""),
                (StatusCode::NO_CONTENT, ""),
            ],
        );

        let err = op
            .delete("a.txt")
            .await
            .expect_err("404 NoSuchBucket must not be swallowed");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(!err.is_temporary());

        op.delete("a.txt")
            .await
            .expect("404 NoSuchKey should succeed");
        op.delete("a.txt").await.expect("empty 404 should succeed");
        op.delete("a.txt")
            .await
            .expect("204 No Content should succeed");
    }

    #[tokio::test]
    async fn delete_batch_requires_a_match_for_each_version() {
        let response = r#"<DeleteResult>
  <Deleted><Key>/prefix/a.txt</Key><VersionId>v1</VersionId></Deleted>
  <Deleted><Key>prefix/a.txt</Key><VersionId>v3</VersionId></Deleted>
</DeleteResult>"#;
        let (op, _) = operator_with_responses("/prefix/", vec![(StatusCode::OK, response)]);
        let mut deleter = op.deleter().await.unwrap();
        for version in ["v1", "v2"] {
            let mut options = options::DeleteOptions::default();
            options.version = Some(version.to_owned());
            deleter.delete(("a.txt".to_owned(), options)).await.unwrap();
        }
        let err = deleter.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("v2"));
    }

    #[tokio::test]
    async fn delete_batch_handles_root_under_non_root_prefix_and_unmatched_entries() {
        let response = r#"<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult>
  <Deleted><Key>prefix/</Key></Deleted>
  <Deleted><Key>prefix/a.txt</Key></Deleted>
  <Deleted><Key>other/unrelated.txt</Key></Deleted>
</DeleteResult>"#;

        let (op, bodies) = operator_with_responses("/prefix/", vec![(StatusCode::OK, response)]);

        let mut deleter = op.deleter().await.unwrap();
        deleter.delete("/").await.unwrap();
        deleter.delete("a.txt").await.unwrap();
        deleter
            .close()
            .await
            .expect("batch delete with root under non-root prefix must succeed");

        let recorded = bodies.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert!(recorded[0].contains("<Key>prefix/</Key>"));
        assert!(recorded[0].contains("<Key>prefix/a.txt</Key>"));
    }
}
