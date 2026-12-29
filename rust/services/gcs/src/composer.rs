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

use super::core::ErrorContext;
use super::core::GcsComposeSource;
use super::core::GcsCore;
use super::core::parse_error;
use super::deleter::GcsDeleter;
use opendal_core::raw::oio::BatchDelete;
use opendal_core::raw::*;
use opendal_core::*;

const GCS_COMPOSE_MAX_SOURCES: usize = 32;

pub struct GcsComposer {
    core: Arc<GcsCore>,
    ctx: OperationContext,
    to: String,
    args: OpCompose,
    buffered: Vec<GcsComposeSource>,
    tasks: ConcurrentTasks<GcsComposeTask, Result<GcsComposeSource>>,
    input_count: usize,
    intermediates: Vec<GcsComposeSource>,
    metadata: Option<Metadata>,
    errored: bool,
}

impl GcsComposer {
    pub fn new(core: Arc<GcsCore>, ctx: OperationContext, to: &str, args: OpCompose) -> Self {
        // Return RPC errors as data so ConcurrentTasks neither retries a request nor
        // cancels siblings. Disable prefetch to observe results before admitting more work.
        let tasks = ConcurrentTasks::new(
            ctx.executor().clone(),
            args.concurrent().max(1),
            0,
            |task: GcsComposeTask| {
                Box::pin(async move {
                    let result = task.run().await;
                    (task, Ok(result))
                })
            },
        );
        Self {
            core,
            ctx,
            to: to.to_string(),
            args,
            buffered: Vec::with_capacity(GCS_COMPOSE_MAX_SOURCES + 1),
            tasks,
            input_count: 0,
            intermediates: Vec::new(),
            metadata: None,
            errored: false,
        }
    }

    async fn submit(&mut self, sources: Vec<GcsComposeSource>) -> Result<()> {
        if !self.tasks.has_remaining() {
            self.collect_one().await?;
        }
        self.tasks
            .execute(GcsComposeTask {
                core: self.core.clone(),
                ctx: self.ctx.clone(),
                sources,
            })
            .await?;
        // Sequential execution completes inline, including any failure.
        if self.tasks.has_result() {
            self.collect_one().await?;
        }
        Ok(())
    }

    async fn collect_one(&mut self) -> Result<bool> {
        let Some(output) = self.tasks.next().await else {
            return Ok(false);
        };
        self.intermediates.push(output??);
        Ok(true)
    }

    async fn finish_level(&mut self, start: usize) -> Result<Vec<GcsComposeSource>> {
        while self.collect_one().await? {}
        Ok(self.intermediates[start..].to_vec())
    }

    async fn reduce_level(
        &mut self,
        sources: Vec<GcsComposeSource>,
    ) -> Result<Vec<GcsComposeSource>> {
        let start = self.intermediates.len();
        let mut carried = None;
        for chunk in sources.chunks(GCS_COMPOSE_MAX_SOURCES) {
            if chunk.len() == 1 {
                carried = Some(chunk[0].clone());
            } else {
                self.submit(chunk.to_vec()).await?;
            }
        }
        let mut outputs = self.finish_level(start).await?;
        outputs.extend(carried);
        Ok(outputs)
    }

    async fn compose_final(&self, sources: &[GcsComposeSource]) -> Result<Metadata> {
        let resp = self
            .core
            .gcs_compose_object(&self.ctx, sources, &self.to, &self.args)
            .await?;
        if !resp.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("ComposeObject"))
                    .with_caller_condition(self.args.is_conditional()),
                resp,
            ));
        }
        GcsCore::build_metadata_from_object_response(&self.to, resp.into_body())
    }

    async fn cleanup_intermediates_best_effort(&mut self) {
        let deleter = GcsDeleter::new(self.core.clone(), self.ctx.clone());
        let limit = self.core.capability.delete_max_size().unwrap_or(1) as usize;
        // BatchDeleter resubmits temporary failures on close. Try each generation once.
        for chunk in self.intermediates.chunks_mut(limit.max(1)) {
            let mut batch = Vec::with_capacity(chunk.len());
            for source in chunk {
                let Some(version) = source.version.take() else {
                    continue;
                };
                let mut options = options::DeleteOptions::default();
                options.if_version_match = Some(version);
                match OpDelete::from_options(&self.core.capability, options) {
                    Ok(args) => batch.push((std::mem::take(&mut source.path), args)),
                    Err(err) => log::debug!("failed to prepare GCS compose cleanup: {err}"),
                }
            }
            let result = match batch.len() {
                0 => continue,
                1 => {
                    let (path, args) = batch.pop().unwrap();
                    deleter.delete_once(path, args).await
                }
                _ => deleter.delete_batch(batch).await.and_then(|result| {
                    match result.failed.into_iter().next() {
                        Some((_, _, err)) => Err(err),
                        None => Ok(()),
                    }
                }),
            };
            if let Err(err) = result {
                log::debug!("failed to clean GCS compose intermediate objects: {err}");
            }
        }
        self.intermediates.clear();
    }

    async fn abort(&mut self) {
        self.errored = true;
        // Only a successful response identifies a generation safe to delete.
        while let Some(Ok(result)) = self.tasks.next().await {
            if let Ok(output) = result {
                self.intermediates.push(output);
            }
        }
        self.cleanup_intermediates_best_effort().await;
    }

    async fn close_inner(&mut self) -> Result<Metadata> {
        if self.input_count == 0 {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "compose requires at least one source object",
            ));
        }

        let mut sources = self.finish_level(0).await?;
        sources.append(&mut self.buffered);

        while sources.len() > GCS_COMPOSE_MAX_SOURCES {
            sources = self.reduce_level(sources).await?;
        }

        self.compose_final(&sources).await
    }
}

impl oio::Compose for GcsComposer {
    async fn compose(&mut self, path: &str, args: OpRead) -> Result<()> {
        if self.errored {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS composer has already failed",
            ));
        }
        if self.metadata.is_some() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS composer is already closed",
            ));
        }
        if path == self.to {
            return Err(Error::new(
                ErrorKind::IsSameFile,
                "source and destination paths are same",
            ));
        }
        if args.if_match().is_some()
            || args.if_none_match().is_some()
            || args.if_version_not_match().is_some()
        {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "GCS compose supports source generation conditions only",
            ));
        }

        self.buffered.push(GcsComposeSource {
            path: path.to_string(),
            version: args.version().map(str::to_string),
            if_version_match: args.if_version_match().map(str::to_string),
        });
        self.input_count += 1;

        if self.buffered.len() > GCS_COMPOSE_MAX_SOURCES {
            let remaining = self.buffered.split_off(GCS_COMPOSE_MAX_SOURCES);
            let sources = std::mem::replace(&mut self.buffered, remaining);
            if let Err(err) = self.submit(sources).await {
                self.abort().await;
                return Err(err);
            }
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        if self.errored {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS composer has already failed and can't be closed",
            ));
        }
        if let Some(metadata) = self.metadata.clone() {
            return Ok(metadata);
        }

        match self.close_inner().await {
            Ok(metadata) => {
                self.cleanup_intermediates_best_effort().await;
                self.metadata = Some(metadata.clone());
                Ok(metadata)
            }
            Err(err) => {
                self.abort().await;
                Err(err)
            }
        }
    }
}

struct GcsComposeTask {
    core: Arc<GcsCore>,
    ctx: OperationContext,
    sources: Vec<GcsComposeSource>,
}

impl GcsComposeTask {
    async fn run(&self) -> Result<GcsComposeSource> {
        let to = format!("__opendal/compose/{}", uuid::Uuid::new_v4());
        let mut options = options::ComposeOptions::default();
        options.if_not_exists = true;
        options.content_type = Some("application/octet-stream".to_string());
        let args = OpCompose::from_options(&self.core.capability, options)?;
        let resp = self
            .core
            .gcs_compose_object(&self.ctx, &self.sources, &to, &args)
            .await?;
        if !resp.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("ComposeObject"))
                    .with_caller_condition(args.is_conditional())
                    .with_internal_condition(true),
                resp,
            ));
        }
        let metadata = GcsCore::build_metadata_from_object_response(&to, resp.into_body())?;
        let version = metadata.version().ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "GCS compose response is missing object generation",
            )
        })?;
        Ok(GcsComposeSource {
            path: to,
            version: Some(version.to_string()),
            if_version_match: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use asyncband::latch::Latch;
    use asyncband::mutex::Mutex;
    use futures::stream;
    use http::Method;
    use http::Response;

    use reqsign_core::ProvideCredentialChain;
    use reqsign_google::RequestSigner;
    use reqsign_google::TokenCredentialProvider;

    use super::*;
    use opendal_core::raw::oio::Compose;

    struct ComposeTransport {
        started: Latch,
        active: AtomicUsize,
        max_active: AtomicUsize,
        generation: AtomicUsize,
        requests: Mutex<Vec<serde_json::Value>>,
    }

    impl ComposeTransport {
        fn new() -> Self {
            Self {
                started: Latch::new(2),
                active: AtomicUsize::new(0),
                max_active: AtomicUsize::new(0),
                generation: AtomicUsize::new(1),
                requests: Mutex::new(Vec::new()),
            }
        }

        fn response(status: http::StatusCode, body: Buffer) -> Result<Response<HttpBody>> {
            let size = body.len() as u64;
            Response::builder()
                .status(status)
                .body(HttpBody::new(stream::iter([Ok(body)]), Some(size)))
                .map_err(new_request_build_error)
        }
    }

    #[derive(Clone)]
    struct SharedComposeTransport(Arc<ComposeTransport>);

    struct TokioTestExecutor;

    impl Execute for TokioTestExecutor {
        fn execute(&self, future: BoxedStaticFuture<()>) {
            tokio::spawn(future);
        }
    }

    impl HttpTransport for SharedComposeTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<Response<HttpBody>> {
            if req.method() == Method::DELETE {
                return ComposeTransport::response(http::StatusCode::NO_CONTENT, Buffer::new());
            }

            let value: serde_json::Value = serde_json::from_slice(&req.body().to_bytes())
                .expect("compose request body must be valid JSON");
            self.0.requests.lock().await.push(value.clone());

            if req.uri().path().contains("__opendal%2Fcompose%2F") {
                let active = self.0.active.fetch_add(1, Ordering::SeqCst) + 1;
                self.0.max_active.fetch_max(active, Ordering::SeqCst);
                self.0.started.count_down();
                self.0.started.wait().await;
                self.0.active.fetch_sub(1, Ordering::SeqCst);
            }

            let generation = self.0.generation.fetch_add(1, Ordering::SeqCst);
            let metadata = value
                .get("destination")
                .and_then(|destination| destination.get("metadata"))
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            let body = Buffer::from(
                serde_json::to_vec(&serde_json::json!({
                    "size": "1",
                    "generation": generation.to_string(),
                    "metadata": metadata,
                }))
                .expect("response JSON must serialize"),
            );
            ComposeTransport::response(http::StatusCode::OK, body)
        }
    }

    struct LostReplyTransport {
        fail_at: usize,
        conflict: bool,
        attempts: AtomicUsize,
        failed: Latch,
        deleted: Mutex<Vec<String>>,
    }

    #[derive(Clone)]
    struct SharedLostReplyTransport(Arc<LostReplyTransport>);

    impl HttpTransport for SharedLostReplyTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<Response<HttpBody>> {
            if req.method() == Method::DELETE {
                let mut deleted = self.0.deleted.lock().await;
                deleted.push(req.uri().to_string());
                // Cleanup failures must not replace the compose error or skip later deletes.
                if deleted.len() == 1 {
                    return ComposeTransport::response(http::StatusCode::FORBIDDEN, Buffer::new());
                }
                return ComposeTransport::response(http::StatusCode::NO_CONTENT, Buffer::new());
            }
            assert_eq!(req.method(), Method::POST);
            assert!(req.uri().path().contains("__opendal%2Fcompose%2F"));
            assert_eq!(req.uri().query(), Some("ifGenerationMatch=0"));
            let index = self.0.attempts.fetch_add(1, Ordering::SeqCst);
            if index == self.0.fail_at {
                self.0.failed.count_down();
                if self.0.conflict {
                    return ComposeTransport::response(
                        http::StatusCode::PRECONDITION_FAILED,
                        Buffer::from(
                            r#"{"error":{"code":412,"message":"condition failed","errors":[{"reason":"conditionNotMet"}]}}"#,
                        ),
                    );
                }
                return Err(
                    Error::new(ErrorKind::Unexpected, "lost compose response").set_temporary()
                );
            }
            if index > self.0.fail_at {
                self.0.failed.wait().await;
                tokio::task::yield_now().await;
            }
            ComposeTransport::response(
                http::StatusCode::OK,
                Buffer::from(format!(r#"{{"size":"32","generation":"{}"}}"#, index + 1)),
            )
        }
    }

    fn test_core() -> Arc<GcsCore> {
        Arc::new(GcsCore {
            info: ServiceInfo::new("gcs", "/", "test-bucket"),
            capability: Capability::new()
                .with_compose(true)
                .with_compose_with_if_not_exists(true)
                .with_compose_with_user_metadata(true)
                .with_delete(true)
                .with_delete_max_size(Some(1))
                .with_delete_with_if_version_match(true),
            endpoint: "https://storage.googleapis.com".to_string(),
            bucket: "test-bucket".to_string(),
            root: "/".to_string(),
            sign_ctx: opendal_core::raw::reqsign_context(),
            credential_provider: Arc::new(
                ProvideCredentialChain::new().push(TokenCredentialProvider::new("test-token")),
            ),
            request_signer: Arc::new(RequestSigner::new("storage")),
            signers: HttpTransportCache::new(),
            user_project: None,
            predefined_acl: None,
            default_storage_class: None,
            skip_signature: true,
        })
    }

    #[tokio::test]
    async fn test_compose_builds_concurrent_ordered_tree() {
        let transport = Arc::new(ComposeTransport::new());
        let ctx = OperationContext::default().with_http_transport(HttpTransporter::new(
            SharedComposeTransport(transport.clone()),
        ));
        let ctx = ctx.with_executor(Executor::with(TokioTestExecutor));
        let core = test_core();
        let cap = core.capability;
        let mut composer = GcsComposer::new(
            core,
            ctx,
            "target",
            OpCompose::from_options(&cap, {
                let mut options = options::ComposeOptions::default();
                options.concurrent = 2;
                options
            })
            .unwrap(),
        );

        for index in 0..65 {
            composer
                .compose(&format!("source-{index:02}"), OpRead::new())
                .await
                .expect("source must be accepted");
        }
        tokio::time::timeout(Duration::from_secs(5), composer.close())
            .await
            .expect("compose tasks must make concurrent progress")
            .expect("composition must succeed");

        assert_eq!(transport.max_active.load(Ordering::SeqCst), 2);
        let requests = transport.requests.lock().await;
        assert_eq!(requests.len(), 3);

        let source_lists: Vec<&Vec<serde_json::Value>> = requests
            .iter()
            .map(|request| request["sourceObjects"].as_array().unwrap())
            .collect();
        assert_eq!(
            source_lists
                .iter()
                .filter(|sources| sources.len() == 32)
                .count(),
            2
        );
        let final_sources = source_lists
            .iter()
            .find(|sources| sources.len() == 3)
            .expect("final composition must contain the reduced source sequence");
        assert!(
            final_sources[0]["name"]
                .as_str()
                .unwrap()
                .starts_with("__opendal/compose/")
        );
        assert!(
            final_sources[1]["name"]
                .as_str()
                .unwrap()
                .starts_with("__opendal/compose/")
        );
        assert_eq!(final_sources[2]["name"], "source-64");
    }

    #[tokio::test]
    async fn test_compose_drains_siblings_without_recovering_failed_requests() {
        // 97 inputs force backpressure before a third request. With 1057 inputs,
        // the second level has two siblings after 33 successful intermediates.
        for (count, concurrent, fail_at, attempts, conflict) in [
            (33, 1, 0, 1, false),
            (65, 2, 0, 2, false),
            (97, 2, 0, 2, true),
            (1057, 2, 33, 35, false),
        ] {
            let transport = Arc::new(LostReplyTransport {
                fail_at,
                conflict,
                attempts: AtomicUsize::new(0),
                failed: Latch::new(1),
                deleted: Mutex::new(Vec::new()),
            });
            let ctx = OperationContext::default()
                .with_http_transport(HttpTransporter::new(SharedLostReplyTransport(
                    transport.clone(),
                )))
                .with_executor(Executor::with(TokioTestExecutor));
            let core = test_core();
            let mut options = options::ComposeOptions::default();
            options.concurrent = concurrent;
            let args = OpCompose::from_options(&core.capability, options).unwrap();
            let mut composer = GcsComposer::new(core, ctx, "target", args);
            let err = tokio::time::timeout(Duration::from_secs(5), async {
                for index in 0..count {
                    composer
                        .compose(&format!("source-{index}"), OpRead::new())
                        .await?;
                }
                composer.close().await
            })
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(err.is_temporary(), !conflict);
            assert_eq!(
                err.kind(),
                if conflict {
                    ErrorKind::Conflict
                } else {
                    ErrorKind::Unexpected
                }
            );
            assert!(composer.close().await.is_err());
            assert!(composer.compose("extra", OpRead::new()).await.is_err());
            assert_eq!(transport.attempts.load(Ordering::SeqCst), attempts);
            let deleted = transport.deleted.lock().await;
            assert_eq!(deleted.len(), attempts - 1);
            for generation in (1..=attempts).filter(|&i| i != fail_at + 1) {
                assert!(
                    deleted
                        .iter()
                        .any(|uri| uri.ends_with(&format!("?ifGenerationMatch={generation}")))
                );
            }
        }
    }

    #[tokio::test]
    async fn test_compose_hides_request_limit_across_tree_levels() {
        let transport = Arc::new(ComposeTransport::new());
        let ctx = OperationContext::default().with_http_transport(HttpTransporter::new(
            SharedComposeTransport(transport.clone()),
        ));
        let ctx = ctx.with_executor(Executor::with(TokioTestExecutor));
        let core = test_core();
        let cap = core.capability;
        let mut composer = GcsComposer::new(
            core,
            ctx,
            "target",
            OpCompose::from_options(&cap, {
                let mut options = options::ComposeOptions::default();
                options.concurrent = 4;
                options
            })
            .unwrap(),
        );

        for index in 0..1025 {
            composer
                .compose(&format!("source-{index:04}"), OpRead::new())
                .await
                .expect("source must be accepted");
        }
        composer.close().await.expect("composition must succeed");

        let requests = transport.requests.lock().await;
        assert_eq!(requests.len(), 34);
        let source_lists: Vec<&Vec<serde_json::Value>> = requests
            .iter()
            .map(|request| request["sourceObjects"].as_array().unwrap())
            .collect();
        assert!(
            source_lists
                .iter()
                .all(|sources| !sources.is_empty() && sources.len() <= GCS_COMPOSE_MAX_SOURCES)
        );
        assert_eq!(
            source_lists
                .iter()
                .filter(|sources| sources.len() == 32)
                .count(),
            33
        );
        let final_sources = source_lists
            .iter()
            .find(|sources| sources.len() == 2)
            .expect("final composition must contain the reduced source sequence");
        assert!(
            final_sources[0]["name"]
                .as_str()
                .unwrap()
                .starts_with("__opendal/compose/")
        );
        assert_eq!(final_sources[1]["name"], "source-1024");
    }

    struct FailingComposeTransport {
        fail_after_intermediates: usize,
        fail_final_status: Option<http::StatusCode>,
        intermediate_status: http::StatusCode,
        generation: AtomicUsize,
        intermediate_attempts: AtomicUsize,
        created_intermediates: Mutex<Vec<(String, String)>>,
        deleted_uris: Mutex<Vec<String>>,
    }

    #[derive(Clone)]
    struct SharedFailingComposeTransport(Arc<FailingComposeTransport>);

    impl HttpTransport for SharedFailingComposeTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<Response<HttpBody>> {
            if req.method() == Method::DELETE {
                self.0.deleted_uris.lock().await.push(req.uri().to_string());
                return ComposeTransport::response(http::StatusCode::NO_CONTENT, Buffer::new());
            }

            if req.uri().path().contains("__opendal%2Fcompose%2F") {
                let created = self.0.created_intermediates.lock().await.len();
                if created >= self.0.fail_after_intermediates {
                    self.0.intermediate_attempts.fetch_add(1, Ordering::SeqCst);
                    return ComposeTransport::response(
                        self.0.intermediate_status,
                        Buffer::from(
                            r#"{"error":{"code":503,"message":"temporarily unavailable"}}"#,
                        ),
                    );
                }

                let generation = self.0.generation.fetch_add(1, Ordering::SeqCst).to_string();
                let path = req.uri().path().to_string();
                self.0
                    .created_intermediates
                    .lock()
                    .await
                    .push((path, generation.clone()));
                let body = Buffer::from(
                    serde_json::to_vec(&serde_json::json!({
                        "size": "32",
                        "generation": generation,
                    }))
                    .unwrap(),
                );
                return ComposeTransport::response(http::StatusCode::OK, body);
            }

            if let Some(status) = self.0.fail_final_status {
                let body = if status == http::StatusCode::PRECONDITION_FAILED {
                    Buffer::from(
                        r#"{"error":{"code":412,"message":"condition failed","errors":[{"reason":"conditionNotMet"}]}}"#,
                    )
                } else {
                    Buffer::from(r#"{"error":{"code":503,"message":"final compose failed"}}"#)
                };
                return ComposeTransport::response(status, body);
            }

            let body = Buffer::from(
                serde_json::to_vec(&serde_json::json!({
                    "size": "33",
                    "generation": "99",
                }))
                .unwrap(),
            );
            ComposeTransport::response(http::StatusCode::OK, body)
        }
    }

    #[tokio::test]
    async fn test_compose_bounds_persistent_temporary_errors_sequential() {
        let transport = Arc::new(FailingComposeTransport {
            fail_after_intermediates: 1,
            fail_final_status: None,
            intermediate_status: http::StatusCode::SERVICE_UNAVAILABLE,
            generation: AtomicUsize::new(1),
            intermediate_attempts: AtomicUsize::new(0),
            created_intermediates: Mutex::new(Vec::new()),
            deleted_uris: Mutex::new(Vec::new()),
        });
        let ctx = OperationContext::default().with_http_transport(HttpTransporter::new(
            SharedFailingComposeTransport(transport.clone()),
        ));
        let mut composer = GcsComposer::new(test_core(), ctx, "target", OpCompose::new());

        for index in 0..64 {
            composer
                .compose(&format!("source-{index:02}"), OpRead::new())
                .await
                .expect("first 64 sources must be accepted");
        }
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            composer.compose("source-64", OpRead::new()),
        )
        .await
        .expect("compose must not spin forever on persistent 503")
        .expect_err("persistent 503 must return an error");

        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        assert_eq!(transport.intermediate_attempts.load(Ordering::SeqCst), 1);
        // The first intermediate created before the failing chunk must be cleaned up.
        let deleted = transport.deleted_uris.lock().await;
        assert_eq!(deleted.len(), 1);
        assert!(deleted[0].contains("ifGenerationMatch=1"));
    }

    #[tokio::test]
    async fn test_compose_bounds_persistent_temporary_errors_concurrent() {
        let transport = Arc::new(FailingComposeTransport {
            fail_after_intermediates: 0,
            fail_final_status: None,
            intermediate_status: http::StatusCode::SERVICE_UNAVAILABLE,
            generation: AtomicUsize::new(1),
            intermediate_attempts: AtomicUsize::new(0),
            created_intermediates: Mutex::new(Vec::new()),
            deleted_uris: Mutex::new(Vec::new()),
        });
        let ctx = OperationContext::default()
            .with_http_transport(HttpTransporter::new(SharedFailingComposeTransport(
                transport.clone(),
            )))
            .with_executor(Executor::with(TokioTestExecutor));
        let core = test_core();
        let cap = core.capability;
        let mut composer = GcsComposer::new(
            core,
            ctx,
            "target",
            OpCompose::from_options(&cap, {
                let mut options = options::ComposeOptions::default();
                options.concurrent = 2;
                options
            })
            .unwrap(),
        );

        for index in 0..33 {
            composer
                .compose(&format!("source-{index:02}"), OpRead::new())
                .await
                .expect("sources must queue");
        }
        let err = tokio::time::timeout(Duration::from_secs(5), composer.close())
            .await
            .expect("close must not spin forever on persistent 503")
            .expect_err("persistent 503 must fail close");

        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        assert_eq!(transport.intermediate_attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_compose_cleans_up_intermediates_when_final_compose_fails() {
        let transport = Arc::new(FailingComposeTransport {
            fail_after_intermediates: usize::MAX,
            fail_final_status: Some(http::StatusCode::PRECONDITION_FAILED),
            intermediate_status: http::StatusCode::OK,
            generation: AtomicUsize::new(10),
            intermediate_attempts: AtomicUsize::new(0),
            created_intermediates: Mutex::new(Vec::new()),
            deleted_uris: Mutex::new(Vec::new()),
        });
        let ctx = OperationContext::default().with_http_transport(HttpTransporter::new(
            SharedFailingComposeTransport(transport.clone()),
        ));
        let core = test_core();
        let cap = core.capability;
        let mut composer = GcsComposer::new(
            core,
            ctx,
            "target",
            OpCompose::from_options(&cap, {
                let mut options = options::ComposeOptions::default();
                options.if_not_exists = true;
                options
            })
            .unwrap(),
        );

        for index in 0..65 {
            composer
                .compose(&format!("source-{index:02}"), OpRead::new())
                .await
                .expect("sources must be accepted");
        }
        let err = composer
            .close()
            .await
            .expect_err("412 on final compose must fail");

        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        let created = transport.created_intermediates.lock().await;
        let deleted = transport.deleted_uris.lock().await;
        assert_eq!(created.len(), 2);
        assert_eq!(deleted.len(), 2);
        assert!(
            deleted
                .iter()
                .any(|uri| uri.contains("ifGenerationMatch=10"))
        );
        assert!(
            deleted
                .iter()
                .any(|uri| uri.contains("ifGenerationMatch=11"))
        );
    }
}
