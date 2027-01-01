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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use http::StatusCode;
use uuid::Uuid;

use super::core::AzblobCore;
use super::core::ErrorContext;
use super::core::constants::AZBLOB_COPY_MAX_BLOCK_SIZE;
use super::core::constants::AZBLOB_COPY_MIN_BLOCK_SIZE;
use super::core::constants::X_MS_VERSION_ID;
use super::core::parse_block_id;
use super::core::parse_error;
use super::writer::AzblobWriter;
use opendal_core::raw::oio::BlockCopy;
use opendal_core::raw::*;
use opendal_core::*;

pub type AzblobCopiers = TwoWays<oio::OneShotCopier, oio::BlockCopier<AzblobCopier>>;

pub fn new_azblob_copier(
    core: Arc<AzblobCore>,
    ctx: &OperationContext,
    from: &str,
    to: &str,
    args: OpCopy,
) -> Result<AzblobCopiers> {
    let chunk = args.chunk();
    let source_content_length_hint = args.source_content_length_hint();
    let concurrent = args.concurrent();
    let copier = AzblobCopier {
        core,
        ctx: ctx.clone(),
        from: from.to_string(),
        to: to.to_string(),
        args,
    };

    let Some(chunk) = chunk else {
        let state = Arc::new((copier, AtomicBool::new(false)));
        return Ok(TwoWays::One(oio::OneShotCopier::new_with(move || {
            let state = state.clone();
            async move {
                let (copier, consumed) = &*state;
                // Canceled polls resume the same future. Allow a new future only
                // after a temporary HEAD failure, never after Copy Blob starts.
                if consumed.swap(true, Ordering::Relaxed) {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "one-shot copier has already been consumed",
                    )
                    .set_persistent());
                }
                let source_size = match source_content_length_hint {
                    Some(size) => size,
                    None => match copier.source_metadata().await {
                        Ok(meta) => meta.content_length(),
                        Err(err) if err.is_temporary() => {
                            consumed.store(false, Ordering::Relaxed);
                            return Err(err);
                        }
                        Err(err) => return Err(err.set_persistent()),
                    },
                };
                let mut metadata = copier
                    .copy_once()
                    .await
                    .map_err(Error::set_persistent)?
                    .into_builder();
                metadata.set_file(source_size);
                Ok(metadata.build())
            }
        })));
    };

    let block_size = chunk.clamp(AZBLOB_COPY_MIN_BLOCK_SIZE, AZBLOB_COPY_MAX_BLOCK_SIZE) as u64;

    Ok(TwoWays::Two(oio::BlockCopier::new(
        ctx.executor().clone(),
        copier,
        source_content_length_hint,
        block_size.saturating_sub(1),
        block_size,
        concurrent,
    )))
}

pub struct AzblobCopier {
    core: Arc<AzblobCore>,
    ctx: OperationContext,
    from: String,
    to: String,
    args: OpCopy,
}

impl oio::BlockCopy for AzblobCopier {
    fn new_block_id(&self) -> String {
        Uuid::new_v4().to_string()
    }

    async fn source_metadata(&self) -> Result<Metadata> {
        let mut options = options::StatOptions::default();
        options.version = self.args.source_version().map(str::to_owned);
        let args = OpStat::from_options(&self.core.capability, options)?;

        let resp = self
            .core
            .azblob_get_blob_properties(&self.ctx, &self.from, &args)
            .await?;

        match resp.status() {
            StatusCode::OK => {
                let headers = resp.headers();
                let mut meta = parse_into_metadata(&self.from, headers)?.into_builder();
                if let Some(version_id) = parse_header_to_str(headers, X_MS_VERSION_ID)? {
                    meta.version(version_id);
                }
                Ok(meta.build())
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetBlobProperties")),
                resp,
            )),
        }
    }

    async fn copy_once(&self) -> Result<Metadata> {
        let resp = self
            .core
            .azblob_copy_blob(&self.ctx, &self.from, &self.to, self.args.clone())
            .await?;

        match resp.status() {
            StatusCode::ACCEPTED => AzblobWriter::parse_metadata(resp.headers()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("CopyBlob"))
                    .with_caller_condition(self.args.is_conditional())
                    .with_if_not_exists(self.args.if_not_exists()),
                resp,
            )),
        }
    }

    async fn copy_block(&self, block_id: &str, range: BytesRange) -> Result<()> {
        let resp = self
            .core
            .azblob_put_block_from_url(
                &self.ctx,
                &self.from,
                &self.to,
                self.args.source_version(),
                parse_block_id(block_id)?,
                range,
            )
            .await?;

        match resp.status() {
            StatusCode::CREATED | StatusCode::OK => Ok(()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("PutBlockFromUrl")),
                resp,
            )),
        }
    }

    async fn complete_block(&self, blocks: &[(String, u64)]) -> Result<Metadata> {
        let resp = self
            .core
            .azblob_complete_copy_block_list(&self.ctx, &self.to, blocks, &self.args)
            .await?;

        let meta = AzblobWriter::parse_metadata(resp.headers())?;
        match resp.status() {
            StatusCode::CREATED | StatusCode::OK => Ok(meta),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("PutBlockList"))
                    .with_caller_condition(self.args.is_conditional())
                    .with_if_not_exists(self.args.if_not_exists()),
                resp,
            )),
        }
    }

    async fn abort_block(&self, _blocks: &[(String, u64)]) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Method;
    use opendal_core::raw::oio::Copy;
    use opendal_executor_tokio::TokioExecutor;
    use opendal_layer_retry::RetryLayer;
    use std::sync::Mutex;
    use std::time::Duration;

    #[derive(Default, Clone)]
    struct CopyTransport(Arc<Mutex<Vec<Method>>>);

    impl HttpTransport for CopyTransport {
        async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
            let attempt = {
                let mut requests = self.0.lock().unwrap();
                requests.push(req.method().clone());
                requests.len()
            };
            match *req.method() {
                Method::HEAD if attempt == 1 && req.uri().path().ends_with("/retry") => {
                    Err(Error::new(ErrorKind::Unexpected, "lost HEAD").set_temporary())
                }
                Method::HEAD => Ok(http::Response::builder()
                    .header("content-length", 42)
                    .body(HttpBody::empty())
                    .unwrap()),
                Method::PUT if req.uri().path().ends_with("/lost") => {
                    tokio::task::yield_now().await;
                    Err(Error::new(ErrorKind::Unexpected, "lost PUT").set_temporary())
                }
                Method::PUT => {
                    assert_eq!(req.headers()["if-none-match"], "*");
                    Ok(http::Response::builder()
                        .status(StatusCode::ACCEPTED)
                        .body(HttpBody::empty())
                        .unwrap())
                }
                _ => panic!("unexpected request"),
            }
        }
    }

    fn operator(transport: CopyTransport) -> Operator {
        Operator::new(
            crate::Azblob::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .skip_signature(),
        )
        .unwrap()
        .with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(transport))
                .with_executor(Executor::with(TokioExecutor::default())),
        )
        .layer(
            RetryLayer::new()
                .with_min_delay(Duration::from_millis(1))
                .with_max_times(1),
        )
    }

    #[tokio::test]
    async fn retry_source_metadata_before_conditional_copy() -> Result<()> {
        let transport = CopyTransport::default();
        let meta = operator(transport.clone())
            .copy_with("retry", "dst")
            .if_not_exists(true)
            .await?;
        assert_eq!(meta.content_length(), 42);
        assert_eq!(
            *transport.0.lock().unwrap(),
            [Method::HEAD, Method::HEAD, Method::PUT]
        );
        Ok(())
    }

    #[tokio::test]
    async fn never_replay_copy_after_cancellation_or_response_loss() -> Result<()> {
        for (hint, expected) in [
            (None, vec![Method::HEAD, Method::PUT]),
            (Some(42), vec![Method::PUT]),
        ] {
            let transport = CopyTransport::default();
            let op = operator(transport.clone());
            let mut options = options::CopyOptions::default();
            options.source_content_length_hint = hint;
            let args = OpCopy::from_options(&op.info().capability(), options)?;
            let mut copier = op.service().copy_dyn(op.context(), "src", "lost", args)?;
            {
                let mut next = std::pin::pin!(copier.next());
                assert!(
                    next.as_mut()
                        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                        .is_pending()
                );
            }
            assert_eq!(*transport.0.lock().unwrap(), expected);
            let err = copier.close().await.unwrap_err();
            assert!(err.is_persistent());
            assert!(err.to_string().contains("lost PUT"));
            assert!(copier.next().await.is_err());
            assert_eq!(*transport.0.lock().unwrap(), expected);
        }
        Ok(())
    }
}
