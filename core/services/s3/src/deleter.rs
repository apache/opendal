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

use crate::core::parse_error;
use crate::core::parse_s3_error_code;
use crate::core::*;
use opendal_core::raw::oio::BatchDeleteResult;
use opendal_core::raw::*;
use opendal_core::*;

pub struct S3Deleter {
    core: Arc<S3Core>,
    ctx: OperationContext,
}

impl S3Deleter {
    pub fn new(core: Arc<S3Core>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }
}

impl oio::BatchDelete for S3Deleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        // This would delete the bucket, do not perform
        if self.core.root == "/" && path == "/" {
            return Ok(());
        }

        let error_ctx = ErrorContext::new(ServiceOperation("DeleteObject"))
            .with_caller_condition(args.is_conditional());
        let resp = self.core.s3_delete_object(&self.ctx, &path, &args).await?;

        let status = resp.status();

        match status {
            StatusCode::NO_CONTENT => Ok(()),
            // Allow 404 when deleting a non-existing object.
            // This is not a standard behavior, only some s3 alike service like GCS XML API do this.
            // ref: <https://cloud.google.com/storage/docs/xml-api/delete-object>
            // Parse the response first so non-object 404 errors such as NoSuchBucket still surface.
            StatusCode::NOT_FOUND => {
                let err = parse_error(error_ctx, resp);
                if err.kind() != ErrorKind::NotFound {
                    Err(err)
                } else if args.if_match().is_some() {
                    Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "delete precondition requires a live target",
                    )
                    .set_source(err))
                } else {
                    Ok(())
                }
            }
            _ => Err(parse_error(error_ctx, resp)),
        }
    }

    async fn delete_batch(&self, mut batch: Vec<(String, OpDelete)>) -> Result<BatchDeleteResult> {
        // DeleteObjects errors identify only the key and version. Keep one entry per
        // identity in the native batch and send the remaining entries individually.
        // The bucket root has no object key, and some services reject an empty key,
        // so leave it to `delete_once`, which skips it.
        let excluded = {
            let mut seen = HashSet::with_capacity(batch.len());
            batch
                .iter()
                .enumerate()
                .filter_map(|(index, (path, op))| {
                    let is_bucket_root = self.core.root == "/" && path == "/";
                    (is_bucket_root || !seen.insert((path.as_str(), op.version()))).then_some(index)
                })
                .collect::<Vec<_>>()
        };
        let mut individual = Vec::with_capacity(excluded.len());
        for index in excluded.into_iter().rev() {
            individual.push(batch.swap_remove(index));
        }

        let mut result = if batch.len() <= 1 {
            individual.append(&mut batch);
            BatchDeleteResult::default()
        } else {
            self.delete_distinct_batch(batch).await?
        };

        for (path, op) in individual {
            // Retain the native batch's progress even if this request fails.
            match self.delete_once(path.clone(), op.clone()).await {
                Ok(()) => result.succeeded.push((path, op)),
                Err(err) => result.failed.push((path, op, err)),
            }
        }
        Ok(result)
    }
}

impl S3Deleter {
    async fn delete_distinct_batch(
        &self,
        batch: Vec<(String, OpDelete)>,
    ) -> Result<BatchDeleteResult> {
        let resp = self.core.s3_delete_objects(&self.ctx, &batch).await?;

        let status = resp.status();
        if status != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("DeleteObjects")),
                resp,
            ));
        }

        let bs = resp.into_body();

        let result: DeleteObjectsResult =
            quick_xml::de::from_reader(bs.reader()).map_err(new_xml_deserialize_error)?;

        let mut errors = result.error;
        let mut batched_result = BatchDeleteResult {
            // `errors.len()` is server-controlled and may exceed `batch.len()`; use
            // `saturating_sub` (mirroring services/tos) to avoid an unsigned underflow
            // that wraps to a huge `with_capacity` (release: abort).
            succeeded: Vec::with_capacity(batch.len().saturating_sub(errors.len())),
            failed: Vec::with_capacity(errors.len()),
        };
        for (path, op) in batch {
            let abs_path = build_absolute_path(&self.core.root, &path);
            // Assume errors are rare, so lookup and erase is acceptable.
            if let Some(idx) = errors
                .iter()
                .position(|e| e.key == abs_path && e.version_id.as_deref() == op.version())
            {
                let error = errors.swap_remove(idx);
                let conditional = op.if_match().is_some();
                batched_result.failed.push((
                    path,
                    op,
                    parse_delete_objects_result_error(error, conditional),
                ));
            } else {
                batched_result.succeeded.push((path, op));
            }
        }

        Ok(batched_result)
    }
}

fn parse_delete_objects_result_error(err: DeleteObjectsResultError, conditional: bool) -> Error {
    let error_ctx =
        ErrorContext::new(ServiceOperation("DeleteObjects")).with_caller_condition(conditional);
    let (kind, retryable) =
        parse_s3_error_code(error_ctx, err.code.as_str()).unwrap_or((ErrorKind::Unexpected, false));
    let kind = if conditional && kind == ErrorKind::NotFound {
        ErrorKind::ConditionNotMatch
    } else {
        kind
    };
    let mut err: Error = Error::new(kind, format!("{err:?}"));
    if retryable {
        err = err.set_temporary();
    }
    err
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::Ordering;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::mpsc::{self, Sender};
    use std::task::{Context, Poll};

    use bytes::Bytes;
    use futures::channel::oneshot;
    use futures::task::noop_waker_ref;
    use http::HeaderValue;
    use http::Method;
    use http::Request;
    use http::Response;
    use http::StatusCode;
    use http::header::IF_MATCH;
    use opendal_core::raw::BoxedStaticFuture;
    use opendal_core::*;

    use crate::backend::S3Builder;

    const NO_SUCH_BUCKET_XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>NoSuchBucket</Code>
  <Message>The specified bucket does not exist</Message>
  <BucketName>missing-bucket</BucketName>
</Error>"#;

    const NO_SUCH_KEY_XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>NoSuchKey</Code>
  <Message>The specified key does not exist.</Message>
  <Key>missing-key</Key>
</Error>"#;

    #[derive(Clone)]
    struct StaticDeleteTransport {
        status: StatusCode,
        body: &'static str,
        requests: Arc<AtomicUsize>,
    }

    impl StaticDeleteTransport {
        fn new(status: StatusCode, body: &'static str) -> Self {
            Self {
                status,
                body,
                requests: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl HttpTransport for StaticDeleteTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            assert_eq!(req.method(), Method::DELETE);
            self.requests.fetch_add(1, Ordering::Relaxed);

            let body = Buffer::from(Bytes::from_static(self.body.as_bytes()));
            let size = body.len() as u64;
            Ok(Response::builder()
                .status(self.status)
                .body(HttpBody::new(
                    futures::stream::iter(vec![Ok(body)]),
                    Some(size),
                ))
                .expect("mock response must build"))
        }
    }

    fn operator_with_response(
        status: StatusCode,
        body: &'static str,
    ) -> (Operator, Arc<AtomicUsize>) {
        let transport = StaticDeleteTransport::new(status, body);
        let requests = transport.requests.clone();
        (operator_with_transport(transport), requests)
    }

    fn operator_with_transport(transport: impl HttpTransport) -> Operator {
        Operator::new(
            S3Builder::default()
                .bucket("missing-bucket")
                .region("us-east-1")
                .skip_signature()
                .disable_config_load()
                .disable_ec2_metadata(),
        )
        .expect("S3 operator must build")
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(transport)))
    }

    #[tokio::test]
    async fn delete_once_surfaces_no_such_bucket_as_config_invalid() {
        let (op, requests) = operator_with_response(StatusCode::NOT_FOUND, NO_SUCH_BUCKET_XML);

        let err = op
            .delete("object")
            .await
            .expect_err("NoSuchBucket must not be masked as Ok");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(!err.is_temporary());

        let err = op
            .delete_with("object")
            .if_match("\"etag\"")
            .await
            .expect_err("NoSuchBucket must not be masked as ConditionNotMatch");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(!err.is_temporary());

        assert_eq!(requests.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn delete_once_handles_not_found_object_bodies() {
        for body in [NO_SUCH_KEY_XML, "", "<html>404 Not Found</html>"] {
            let (op, requests) = operator_with_response(StatusCode::NOT_FOUND, body);

            op.delete("missing")
                .await
                .expect("unconditional 404 for missing object should succeed");

            let err = op
                .delete_with("missing")
                .if_match("\"etag\"")
                .await
                .expect_err("conditional 404 for missing object must fail");
            assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
            assert!(!err.is_temporary());
            assert!(err.source().is_some());

            assert_eq!(requests.load(Ordering::Relaxed), 2);
        }
    }

    #[derive(Default)]
    struct SplitDeleteTransport {
        failed_condition: Arc<Mutex<Option<HeaderValue>>>,
    }

    impl HttpTransport for SplitDeleteTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let (status, body) = match *req.method() {
                Method::POST => {
                    assert!(self.failed_condition.lock().unwrap().is_none());
                    let body = req.body().to_bytes();
                    let xml = std::str::from_utf8(&body).unwrap();
                    assert_eq!(xml.matches("<Key>shared</Key>").count(), 1);
                    assert_eq!(xml.matches("<Key>other</Key>").count(), 1);
                    (StatusCode::OK, "<DeleteResult/>")
                }
                Method::DELETE => {
                    assert_eq!(req.uri().path(), "/missing-bucket/shared");
                    assert_eq!(req.uri().query(), Some("versionId=v1"));
                    let condition = req.headers()[IF_MATCH].clone();
                    let mut failed_condition = self.failed_condition.lock().unwrap();
                    if let Some(previous) = failed_condition.take() {
                        assert_eq!(condition, previous);
                        (StatusCode::NO_CONTENT, "")
                    } else {
                        *failed_condition = Some(condition);
                        return Err(Error::new(ErrorKind::PermissionDenied, "failed request"));
                    }
                }
                _ => panic!("unexpected delete request: {req:?}"),
            };
            let size = body.len() as u64;
            Ok(Response::builder()
                .status(status)
                .body(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    Some(size),
                ))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn delete_batch_retries_only_the_failed_request_after_a_collision() {
        let transport = SplitDeleteTransport::default();
        let failed_condition = transport.failed_condition.clone();
        let op = operator_with_transport(transport);
        let mut deleter = op.deleter().await.unwrap();
        for (path, etag) in [("shared", "\"a\""), ("shared", "\"b\""), ("other", "\"a\"")] {
            deleter
                .delete((
                    path.to_string(),
                    options::DeleteOptions {
                        version: Some("v1".to_string()),
                        if_match: Some(etag.to_string()),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
        }

        let err = deleter.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert!(failed_condition.lock().unwrap().is_some());
        deleter.close().await.unwrap();
        assert!(failed_condition.lock().unwrap().is_none());
    }

    #[derive(Clone, Default)]
    struct BatchExecutor {
        tasks: Arc<Mutex<Vec<BoxedStaticFuture<()>>>>,
        reject_next: Arc<AtomicBool>,
    }

    impl Execute for BatchExecutor {
        fn execute(&self, task: BoxedStaticFuture<()>) {
            self.tasks.lock().unwrap().push(task);
        }

        fn try_execute(&self, task: BoxedStaticFuture<()>) -> Result<()> {
            if self.reject_next.swap(false, Ordering::Relaxed) {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "executor rejected submission",
                ));
            }
            self.execute(task);
            Ok(())
        }
    }

    impl BatchExecutor {
        fn advance(&self, cx: &mut Context<'_>) {
            self.tasks
                .lock()
                .unwrap()
                .retain_mut(|task| task.as_mut().poll(cx).is_pending());
        }
    }

    type BatchRequest = (String, oneshot::Sender<()>);

    struct GatedBatchTransport(Sender<BatchRequest>);

    impl HttpTransport for GatedBatchTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            assert_eq!(req.method(), Method::POST);
            assert_eq!(req.uri().query(), Some("delete"));
            let (release, wait) = oneshot::channel();
            let xml = String::from_utf8(req.into_body().to_vec()).unwrap();
            self.0.send((xml, release)).unwrap();
            wait.await.unwrap();
            let body = "<DeleteResult/>";
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    Some(body.len() as u64),
                ))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn concurrent_deleter_overlaps_a_full_batch_and_close_tail() -> Result<()> {
        let (requests, recorded) = mpsc::channel();
        let executor = BatchExecutor::default();
        let op = operator_with_transport(GatedBatchTransport(requests));
        let context = op.context().with_executor(Executor::with(executor.clone()));
        let op = op.with_context(context);
        let mut deleter = op.deleter_with().concurrent(4).await?;
        let mut cx = Context::from_waker(noop_waker_ref());

        deleter
            .delete_iter((0..1_200).map(|index| format!("key-{index:04}")))
            .await?;
        executor.advance(&mut cx);
        let (full, release_full) = recorded.try_recv().unwrap();
        assert!(recorded.try_recv().is_err());
        let mut close = pin!(deleter.close());
        assert!(close.as_mut().poll(&mut cx).is_pending());
        executor.advance(&mut cx);
        let (tail, release_tail) = recorded.try_recv().unwrap();
        assert!(recorded.try_recv().is_err());

        for ((xml, release), range) in [(full, release_full), (tail, release_tail)]
            .into_iter()
            .zip([0..1_000, 1_000..1_200])
        {
            assert_eq!(xml.matches("<Key>").count(), range.len());
            for index in range {
                assert!(xml.contains(&format!("<Key>key-{index:04}</Key>")));
            }
            release.send(()).unwrap();
        }
        executor.advance(&mut cx);
        let Poll::Ready(result) = close.as_mut().poll(&mut cx) else {
            panic!("close must finish when both batches succeed");
        };
        result
    }

    #[tokio::test]
    async fn rejected_full_batch_keeps_only_previously_accepted_entries() -> Result<()> {
        let (requests, recorded) = mpsc::channel();
        let executor = BatchExecutor::default();
        let op = operator_with_transport(GatedBatchTransport(requests));
        let context = op.context().with_executor(Executor::with(executor.clone()));
        let op = op.with_context(context);
        let mut deleter = op.deleter_with().concurrent(2).await?;
        let mut cx = Context::from_waker(noop_waker_ref());
        deleter
            .delete_iter((0..999).map(|index| format!("key-{index:04}")))
            .await?;

        executor.reject_next.store(true, Ordering::Relaxed);
        let error = deleter.delete("unaccepted").await.unwrap_err();
        assert_eq!(error.message(), "executor rejected submission");
        executor.advance(&mut cx);
        assert!(recorded.try_recv().is_err());

        executor.reject_next.store(true, Ordering::Relaxed);
        {
            let mut close = pin!(deleter.close());
            let Poll::Ready(Err(error)) = close.as_mut().poll(&mut cx) else {
                panic!("tail submission must be rejected");
            };
            assert_eq!(error.message(), "executor rejected submission");
        }
        executor.advance(&mut cx);
        assert!(recorded.try_recv().is_err());

        let mut close = pin!(deleter.close());
        assert!(close.as_mut().poll(&mut cx).is_pending());
        executor.advance(&mut cx);
        let (xml, release) = recorded.try_recv().unwrap();
        assert_eq!(xml.matches("<Key>").count(), 999);
        assert!(!xml.contains("<Key>unaccepted</Key>"));
        for index in 0..999 {
            assert!(xml.contains(&format!("<Key>key-{index:04}</Key>")));
        }
        assert!(recorded.try_recv().is_err());
        release.send(()).unwrap();
        executor.advance(&mut cx);
        assert!(matches!(close.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        Ok(())
    }

    #[derive(Clone, Default)]
    struct RecordingTransport(Arc<Mutex<Vec<String>>>);

    impl HttpTransport for RecordingTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let xml = String::from_utf8(req.body().to_vec()).unwrap();
            let xml = xml.replace("<Key/>", "<Key></Key>");
            let mut keys: Vec<_> = xml
                .split("<Key>")
                .skip(1)
                .map(|rest| rest.split("</Key>").next().unwrap())
                .collect();
            keys.sort_unstable();
            self.0
                .lock()
                .unwrap()
                .push(format!("{} {} {keys:?}", req.method(), req.uri().path()));

            let (status, body) = match *req.method() {
                Method::DELETE => (StatusCode::NO_CONTENT, ""),
                _ => (
                    StatusCode::OK,
                    "<DeleteResult><Error><Key>gone</Key><Code>NoSuchBucket</Code>\
                     <Message>gone</Message></Error></DeleteResult>",
                ),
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

    #[tokio::test]
    async fn delete_batch_skips_bucket_root() -> Result<()> {
        let transport = RecordingTransport::default();
        let requests = || std::mem::take(&mut *transport.0.lock().unwrap());
        let operator = |root: &str| -> Result<Operator> {
            let builder = S3Builder::default()
                .bucket("bucket")
                .root(root)
                .region("us-east-1")
                .skip_signature()
                .disable_config_load()
                .disable_ec2_metadata();
            let ctx = OperationContext::new()
                .with_http_transport(HttpTransporter::new(transport.clone()));
            Ok(Operator::new(builder)?.with_context(ctx))
        };
        let op = operator("/")?;

        op.delete_iter(["/", "a", "b"]).await?;
        assert_eq!(requests(), [r#"POST /bucket/ ["a", "b"]"#]);

        // One entry is left, so it does not need a batch request.
        op.delete_iter(["/", "a"]).await?;
        assert_eq!(requests(), ["DELETE /bucket/a []"]);

        // Nothing is left to send.
        let root_version = |version: &str| {
            let options = options::DeleteOptions {
                version: Some(version.to_string()),
                ..Default::default()
            };
            ("/".to_string(), options)
        };
        op.delete_iter([root_version("v1"), root_version("v2")])
            .await?;
        assert!(requests().is_empty());

        // Other entries keep their own result.
        let err = op.delete_iter(["/", "a", "gone"]).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert_eq!(requests(), [r#"POST /bucket/ ["a", "gone"]"#]);

        // Under a prefix, the root is an ordinary object and can be deleted.
        operator("/prefix/")?.delete_iter(["/", "a"]).await?;
        assert_eq!(requests(), [r#"POST /bucket/ ["prefix/", "prefix/a"]"#]);
        Ok(())
    }

    #[tokio::test]
    async fn delete_once_succeeds_on_no_content() {
        let (op, requests) = operator_with_response(StatusCode::NO_CONTENT, "");

        op.delete("object")
            .await
            .expect("204 delete should succeed");
        op.delete_with("object")
            .if_match("\"etag\"")
            .await
            .expect("conditional 204 delete should succeed");

        assert_eq!(requests.load(Ordering::Relaxed), 2);
    }
}
