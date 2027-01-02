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

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use http::Request;
use http::Response;
use http::StatusCode;
use uuid::Uuid;

use super::core::AzblobCore;
use super::core::ErrorContext;
use super::core::constants::AZBLOB_WRITE_MAX_BLOCK_SIZE;
use super::core::constants::AZBLOB_WRITE_MAX_BLOCKS;
use super::core::constants::X_MS_VERSION_ID;
use super::core::parse_block_id;
use super::core::parse_error;
use super::core::parse_error_with_code;
use super::core::persist_if_temporary;
use opendal_core::raw::*;
use opendal_core::*;

const X_MS_BLOB_TYPE: &str = "x-ms-blob-type";

pub type AzblobWriters = TwoWays<oio::BlockWriter<AzblobWriter>, oio::AppendWriter<AzblobWriter>>;

pub struct AzblobWriter {
    core: Arc<AzblobCore>,
    ctx: OperationContext,

    op: OpWrite,
    path: String,
    conditions_checked: AtomicBool,
    source_used: AtomicBool,
    commit_attempted: Arc<AtomicBool>,
}

impl AzblobWriter {
    pub fn new(core: Arc<AzblobCore>, ctx: OperationContext, op: OpWrite, path: String) -> Self {
        AzblobWriter {
            core,
            ctx,
            op,
            path,
            conditions_checked: AtomicBool::new(false),
            source_used: AtomicBool::new(false),
            commit_attempted: Arc::new(AtomicBool::new(false)),
        }
    }

    // skip extracting `content-md5` here, as it pertains to the content of the request rather than
    // the content of the block itself for the `append` and `complete put block list` operations.
    pub(crate) fn parse_metadata(headers: &http::HeaderMap) -> Result<Metadata> {
        let mut metadata = MetadataBuilder::unknown();

        if let Some(last_modified) = parse_last_modified(headers)? {
            metadata.last_modified(last_modified);
        }
        let etag = parse_etag(headers)?;
        if let Some(etag) = etag {
            metadata.etag(etag);
        }
        let version_id = parse_header_to_str(headers, X_MS_VERSION_ID)?;
        if let Some(version_id) = version_id {
            metadata.version(version_id);
        }

        Ok(metadata.build())
    }

    fn error_context(&self, service_operation: ServiceOperation) -> ErrorContext {
        ErrorContext::new(service_operation)
            .with_caller_condition(self.op.is_conditional())
            .with_if_not_exists(self.op.if_not_exists())
    }

    fn finish_put_blob(&self, resp: Response<Buffer>, request_crc64: bool) -> Result<Metadata> {
        let status = resp.status();

        let mut meta = AzblobWriter::parse_metadata(resp.headers())?.into_builder();
        let md5 = parse_content_md5(resp.headers())?;
        if let Some(md5) = md5 {
            meta.content_md5(md5);
        }
        match status {
            StatusCode::CREATED | StatusCode::OK => Ok(meta.build()),
            _ => Err(parse_error(
                self.error_context(ServiceOperation("PutBlob"))
                    .with_request_crc64(request_crc64),
                resp,
            )),
        }
    }

    fn finish_put_block(&self, resp: Response<Buffer>, request_crc64: bool) -> Result<()> {
        match resp.status() {
            StatusCode::CREATED | StatusCode::OK => Ok(()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("PutBlock")).with_request_crc64(request_crc64),
                resp,
            )),
        }
    }

    // Explicit pre-commit rejections (`RateLimited`, or `400 Crc64Mismatch` on a
    // checksummed `PutBlob`) prove Azure did not commit the blob, so clear
    // `commit_attempted` and keep them temporary for `RetryLayer`. Ambiguous
    // server or gateway errors keep `commit_attempted` set and become persistent.
    fn finish_commit_error(&self, err: Error, allow_crc64_retry: bool) -> Error {
        let confirmed_not_committed = err.is_temporary()
            && (err.kind() == ErrorKind::RateLimited
                || (allow_crc64_retry && err.kind() == ErrorKind::ChecksumMismatch));
        if confirmed_not_committed {
            self.commit_attempted.store(false, Ordering::Relaxed);
            err
        } else {
            persist_if_temporary(err)
        }
    }

    async fn write_empty_source(&self) -> Result<Metadata> {
        if self.op.checksum().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "azblob reader input does not support write checksums",
            ));
        }
        if self.commit_attempted.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "azblob commit outcome is unknown; refusing to replay PutBlob",
            )
            .set_persistent());
        }
        let req =
            self.core
                .azblob_put_blob_request(&self.path, Some(0), &self.op, Buffer::new())?;
        let transport = HttpTransporter::new(PutTransport {
            inner: self.ctx.http_transport().clone(),
            commit_attempted: self.commit_attempted.clone(),
        });
        match self
            .core
            .send_source_with_transport(&transport, &self.ctx, req, Arc::new(()), 0..0)
            .await
        {
            Ok(resp) => self
                .finish_put_blob(resp, false)
                .map_err(|err| self.finish_commit_error(err, false)),
            Err(err) => {
                if self.commit_attempted.load(Ordering::Relaxed) {
                    Err(persist_if_temporary(err))
                } else {
                    Err(err)
                }
            }
        }
    }
}

// Track when a committing PutBlob is handed to the transport so a lost response,
// failed body read, gateway error, or canceled close cannot replay PutBlob over a newer blob.
struct PutTransport {
    inner: HttpTransporter,
    commit_attempted: Arc<AtomicBool>,
}

impl HttpTransport for PutTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        self.inner.fetch(req).await
    }

    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        if self.commit_attempted.swap(true, Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "azblob commit outcome is unknown; refusing to replay PutBlob",
            )
            .set_persistent());
        }
        match self.inner.fetch_stream(req).await {
            Ok(resp) => {
                // 307/308 did not commit the blob, so send_write_source may follow the redirect.
                if matches!(
                    resp.status(),
                    StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT
                ) {
                    self.commit_attempted.store(false, Ordering::Relaxed);
                }
                Ok(resp)
            }
            Err(err) => {
                if err.kind() == ErrorKind::Unsupported {
                    // Non-streaming transports reject fetch_stream locally without sending a request.
                    self.commit_attempted.store(false, Ordering::Relaxed);
                    return Err(err);
                }
                Err(persist_if_temporary(err))
            }
        }
    }
}

impl oio::AppendWrite for AzblobWriter {
    async fn offset(&self) -> Result<u64> {
        let resp = self
            .core
            .azblob_get_blob_properties(&self.ctx, &self.path, &OpStat::default())
            .await?;

        let status = resp.status();

        match status {
            StatusCode::OK => {
                if self.op.if_not_exists() {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "the blob already exists",
                    ));
                }
                let headers = resp.headers();
                let blob_type = headers.get(X_MS_BLOB_TYPE).and_then(|v| v.to_str().ok());
                if blob_type != Some("AppendBlob") {
                    return Err(Error::new(
                        ErrorKind::Conflict,
                        "the blob is not an appendable blob.",
                    ));
                }

                Ok(parse_content_length(headers)?.unwrap_or_default())
            }
            StatusCode::NOT_FOUND => {
                let (err, code) = parse_error_with_code(
                    ErrorContext::new(ServiceOperation("GetBlobProperties")),
                    resp,
                );
                if err.kind() != ErrorKind::NotFound || code.as_deref() == Some("ContainerNotFound")
                {
                    return Err(err);
                }
                if self.op.if_match().is_some() {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "write precondition requires a live target",
                    )
                    .set_source(err));
                }

                let resp = self
                    .core
                    .azblob_init_appendable_blob(&self.ctx, &self.path, &self.op)
                    .await?;

                let status = resp.status();
                match status {
                    StatusCode::CREATED => {
                        self.conditions_checked.store(true, Ordering::Relaxed);
                    }
                    _ => {
                        return Err(parse_error(
                            self.error_context(ServiceOperation("PutBlob"))
                                .with_append_blob_initialization(true),
                            resp,
                        ));
                    }
                }
                Ok(0)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetBlobProperties")),
                resp,
            )),
        }
    }

    async fn append(&self, offset: u64, size: u64, body: Buffer) -> Result<Metadata> {
        let include_conditions = !self.conditions_checked.load(Ordering::Relaxed);

        // Azure rejects `Append Block` with an empty body, and an empty append
        // changes nothing, so read the blob properties instead of appending.
        if size == 0 {
            let stat_args = if include_conditions {
                let mut options = options::StatOptions::default();
                options.if_match = self.op.if_match().map(str::to_owned);
                options.if_none_match = self.op.if_none_match().map(str::to_owned);
                OpStat::from_options(&self.core.capability, options)?
            } else {
                OpStat::default()
            };
            let error_ctx = if include_conditions {
                self.error_context(ServiceOperation("GetBlobProperties"))
            } else {
                ErrorContext::new(ServiceOperation("GetBlobProperties"))
            };

            let resp = self
                .core
                .azblob_get_blob_properties(&self.ctx, &self.path, &stat_args)
                .await?;

            let meta = AzblobWriter::parse_metadata(resp.headers())?;
            let status = resp.status();
            return match status {
                StatusCode::OK => {
                    self.conditions_checked.store(true, Ordering::Relaxed);
                    Ok(meta)
                }
                _ => {
                    let (err, code) = parse_error_with_code(error_ctx, resp);
                    if include_conditions
                        && self.op.if_match().is_some()
                        && err.kind() == ErrorKind::NotFound
                        && code.as_deref() != Some("ContainerNotFound")
                    {
                        Err(Error::new(
                            ErrorKind::ConditionNotMatch,
                            "write precondition requires a live target",
                        )
                        .set_source(err))
                    } else {
                        Err(err)
                    }
                }
            };
        }

        let resp = self
            .core
            .azblob_append_blob(
                &self.ctx,
                &self.path,
                offset,
                size,
                &self.op,
                include_conditions,
                body,
            )
            .await?;

        let meta = AzblobWriter::parse_metadata(resp.headers())?;
        let status = resp.status();
        match status {
            StatusCode::CREATED => {
                self.conditions_checked.store(true, Ordering::Relaxed);
                Ok(meta)
            }
            _ => {
                let error_ctx = if include_conditions {
                    self.error_context(ServiceOperation("AppendBlock"))
                } else {
                    ErrorContext::new(ServiceOperation("AppendBlock"))
                };
                let (err, code) = parse_error_with_code(
                    error_ctx.with_request_crc64(self.op.checksum().is_some()),
                    resp,
                );
                if include_conditions
                    && self.op.if_match().is_some()
                    && err.kind() == ErrorKind::NotFound
                    && code.as_deref() != Some("ContainerNotFound")
                {
                    Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        "write precondition requires a live target",
                    )
                    .set_source(err))
                } else {
                    Err(err)
                }
            }
        }
    }
}

impl oio::BlockWrite for AzblobWriter {
    fn new_block_id(&self) -> String {
        Uuid::new_v4().to_string()
    }

    fn validate_block_id(&self, block_id: &str) -> Result<()> {
        parse_block_id(block_id)?;
        Ok(())
    }

    fn can_resume(&self) -> bool {
        self.core.capability.write_with_resume_token()
            && self.op.source().is_none()
            && !self.source_used.load(Ordering::Relaxed)
    }

    fn can_write_source(&self) -> bool {
        self.op.checksum().is_none() && self.op.resume_token().is_none()
    }

    async fn write_once(&self, size: u64, body: Buffer) -> Result<Metadata> {
        let request_crc64 = self.op.checksum().is_some();
        let resp = self
            .core
            .azblob_put_blob_guarded(
                &self.ctx,
                &self.path,
                Some(size),
                &self.op,
                body,
                &self.commit_attempted,
            )
            .await?;

        self.finish_put_blob(resp, request_crc64)
            .map_err(|err| self.finish_commit_error(err, request_crc64))
    }

    async fn write_block(&self, block_id: &str, size: u64, body: Buffer) -> Result<()> {
        let resp = self
            .core
            .azblob_put_block(
                &self.ctx,
                &self.path,
                parse_block_id(block_id)?,
                Some(size),
                &self.op,
                body,
            )
            .await?;

        self.finish_put_block(resp, self.op.checksum().is_some())
    }

    async fn write_block_source(
        &self,
        block_id: &str,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        if self.op.checksum().is_some() || self.op.resume_token().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "azblob reader input does not support resume_token or write checksums",
            ));
        }
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;
        if size > AZBLOB_WRITE_MAX_BLOCK_SIZE {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "azblob block size exceeds 4000 MiB, set a smaller chunk size",
            ));
        }
        let block_id = parse_block_id(block_id)?;
        self.source_used.store(true, Ordering::Relaxed);
        if size == 0 {
            // Azure Blob Storage rejects zero-length Put Block requests.
            return Ok(());
        }
        let resp = self
            .core
            .azblob_put_block_source(&self.ctx, &self.path, block_id, &self.op, reader, range)
            .await?;

        self.finish_put_block(resp, false)
    }

    async fn complete_block(&self, blocks: &[(String, u64)]) -> Result<Metadata> {
        let non_empty: Cow<'_, [(String, u64)]> = if blocks.iter().any(|(_, size)| *size == 0) {
            for (id, _) in blocks {
                parse_block_id(id)?;
            }
            Cow::Owned(
                blocks
                    .iter()
                    .filter(|(_, size)| *size > 0)
                    .cloned()
                    .collect(),
            )
        } else {
            Cow::Borrowed(blocks)
        };
        if non_empty.len() as u64 > AZBLOB_WRITE_MAX_BLOCKS {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "azblob upload exceeds 50000 blocks, increase the chunk size",
            ));
        }
        if non_empty.is_empty() && self.op.resume_token().is_none() {
            return if self.source_used.load(Ordering::Relaxed) || self.op.source().is_some() {
                self.write_empty_source().await
            } else {
                self.write_once(0, Buffer::new()).await
            };
        }
        let resp = self
            .core
            .azblob_complete_put_block_list_guarded(
                &self.ctx,
                &self.path,
                &non_empty,
                &self.op,
                &self.commit_attempted,
            )
            .await?;

        let meta = AzblobWriter::parse_metadata(resp.headers())?;
        let status = resp.status();
        match status {
            StatusCode::CREATED | StatusCode::OK => Ok(meta),
            _ => Err(self.finish_commit_error(
                parse_error(self.error_context(ServiceOperation("PutBlockList")), resp),
                false,
            )),
        }
    }

    async fn abort_block(&self, _blocks: &[(String, u64)]) -> Result<()> {
        // refer to https://learn.microsoft.com/en-us/rest/api/storageservices/put-block-list?tabs=microsoft-entra-id
        // Any uncommitted blocks are garbage collected if there are no successful calls to Put Block or Put Block List on the blob within a week.
        // If Put Blob is called on the blob, any uncommitted blocks are garbage collected.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    use base64::Engine;
    use base64::prelude::BASE64_STANDARD;
    use bytes::Bytes;
    use http::HeaderMap;
    use http::Method;
    use http::Request;
    use http::Response;
    use http::StatusCode;
    use http::header::IF_MATCH;
    use http::header::IF_NONE_MATCH;
    use opendal_core::raw::OpWrite;
    use opendal_core::raw::RpRead;
    use opendal_core::raw::Service;
    use opendal_core::raw::oio;
    use opendal_core::raw::percent_decode_path;
    use opendal_core::*;
    use opendal_executor_tokio::TokioExecutor;
    use opendal_layer_retry::RetryLayer;
    use reqsign_azure_storage::Credential;
    use reqsign_core::Context;
    use reqsign_core::ProvideCredential;
    use reqsign_core::ProvideCredentialChain;

    use super::AzblobWriter;
    use crate::backend::AzblobBuilder;
    use crate::core::constants::AZBLOB_WRITE_MAX_BLOCK_SIZE;
    use crate::core::constants::AZBLOB_WRITE_MAX_BLOCKS;
    use crate::core::constants::X_MS_BLOB_CONDITION_APPENDPOS;
    use crate::core::constants::X_MS_BLOB_TYPE;
    use crate::core::constants::X_MS_CONTENT_CRC64;
    use crate::core::constants::X_MS_VERSION_ID;

    #[derive(Clone)]
    struct RecordedRequest {
        method: Method,
        uri: String,
        headers: HeaderMap,
        body: Bytes,
        response_status: StatusCode,
    }

    #[derive(Clone)]
    struct ScriptedTransport {
        responses: Arc<Mutex<VecDeque<Response<Bytes>>>>,
        requests: Arc<Mutex<Vec<RecordedRequest>>>,
    }

    impl ScriptedTransport {
        fn new(responses: Vec<Response<Bytes>>) -> Self {
            Self {
                responses: Arc::new(Mutex::new(VecDeque::from(responses))),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    impl HttpTransport for ScriptedTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let resp = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected HTTP request");
            self.requests.lock().unwrap().push(RecordedRequest {
                method: req.method().clone(),
                uri: req.uri().to_string(),
                headers: req.headers().clone(),
                body: req.body().to_bytes(),
                response_status: resp.status(),
            });

            Ok(resp.map(|body| HttpBody::from_buffer(Buffer::from(body))))
        }
    }

    fn test_operator(transport: ScriptedTransport) -> Operator {
        Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .skip_signature(),
        )
        .expect("azblob operator must build")
        .with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(transport))
                .with_executor(Executor::with(TokioExecutor::default())),
        )
    }

    fn retry_once() -> RetryLayer {
        RetryLayer::new()
            .with_min_delay(Duration::from_millis(1))
            .with_max_times(1)
    }

    #[tokio::test]
    async fn resume_commits_only_saved_blocks_and_replayed_suffix() -> Result<()> {
        let transport = ScriptedTransport::new(
            (0..4)
                .map(|_| created().body(Bytes::new()).unwrap())
                .chain([Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .header("x-ms-error-code", "InvalidBlockList")
                    .body(Bytes::new())
                    .unwrap()])
                .collect(),
        );
        let requests = transport.requests.clone();
        let op = test_operator(transport);
        let mut writer = op.writer("blob").await?;
        writer.write("abc").await?;
        assert!(writer.resume_token()?.is_none());
        writer.write("de").await?;
        let token = writer.resume_token()?.unwrap();
        assert_eq!(token.offset(), 3);
        writer.write("fg").await?;
        drop(writer);

        for blocks in [
            serde_json::json!([]),
            serde_json::json!([["not-a-uuid", 3]]),
        ] {
            let mut bad: serde_json::Value = serde_json::to_value(&token).unwrap();
            bad["state"]["Block"]["blocks"] = blocks;
            let bad: WriteResumeToken = serde_json::from_value(bad).unwrap();
            assert_eq!(
                op.writer_with("blob")
                    .resume_token(bad)
                    .await
                    .unwrap_err()
                    .kind(),
                ErrorKind::ConfigInvalid
            );
        }
        let token: WriteResumeToken =
            serde_json::from_slice(&serde_json::to_vec(&token).unwrap()).unwrap();
        let mut writer = op
            .writer_with("blob")
            .resume_token(token.clone())
            .if_not_exists(true)
            .await?;
        let source = Bytes::from_static(b"abcdefg");
        writer
            .write(source.slice(token.offset() as usize..))
            .await?;
        assert_eq!(writer.close().await?.content_length(), 7);
        assert!(writer.resume_token()?.is_none());

        let mut stale = op.writer_with("blob").resume_token(token.clone()).await?;
        let err = stale.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        let block_id = |request: &RecordedRequest| {
            percent_decode_path(request.uri.split_once("?comp=block&blockid=").unwrap().1)
                .to_string()
        };
        let first = block_id(&requests[0]);
        let orphan = block_id(&requests[1]);
        let last = block_id(&requests[2]);
        assert!(!format!("{token:?}").contains(&first));
        assert_ne!(last, orphan);
        assert_eq!(
            [&requests[0].body[..], &requests[2].body[..]].concat(),
            source
        );
        // Latest would allow an already committed block to replace the full blob.
        assert_eq!(
            std::str::from_utf8(&requests[4].body).unwrap(),
            format!("<BlockList><Uncommitted>{first}</Uncommitted></BlockList>")
        );
        let commit = &requests[3];
        assert_eq!(commit.headers[IF_NONE_MATCH], "*");
        assert_eq!(
            std::str::from_utf8(&commit.body).unwrap(),
            format!(
                "<BlockList><Uncommitted>{first}</Uncommitted><Uncommitted>{last}</Uncommitted></BlockList>"
            )
        );
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_blocks_advance_checkpoint_before_abort() -> Result<()> {
        let transport = ScriptedTransport::new(
            (0..3)
                .map(|_| created().body(Bytes::new()).unwrap())
                .collect(),
        );
        let op = test_operator(transport);
        let mut writer = op.writer_with("blob").concurrent(2).await?;
        for data in ["abc", "de", "f", "pending"] {
            writer.write(data).await?;
        }
        // Scheduling the third block requires collecting at least the first.
        assert!(matches!(
            writer.resume_token()?.unwrap().offset(),
            3 | 5 | 6
        ));
        writer.abort().await?;
        assert!(writer.resume_token()?.is_none());
        Ok(())
    }

    fn crc64_mismatch() -> Response<Bytes> {
        Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Bytes::from_static(
                b"<Error><Code>Crc64Mismatch</Code></Error>",
            ))
            .unwrap()
    }

    fn created() -> http::response::Builder {
        Response::builder().status(StatusCode::CREATED)
    }

    #[derive(Debug)]
    struct UnexpectedCredentialRequest;

    impl ProvideCredential for UnexpectedCredentialRequest {
        type Credential = Credential;

        async fn provide_credential(
            &self,
            _: &Context,
        ) -> reqsign_core::Result<Option<Credential>> {
            panic!("rejected checksum intent must not attempt signing");
        }
    }

    #[tokio::test]
    async fn checksum_intent_rejection_precedes_signing_and_transport() {
        let transport = ScriptedTransport::new(vec![]);
        let op = Operator::new(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://account1.blob.core.windows.net")
                .account_key(&BASE64_STANDARD.encode([42; 64]))
                .credential_provider(
                    ProvideCredentialChain::new().push(UnexpectedCredentialRequest),
                ),
        )
        .unwrap()
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(transport)));
        assert!(op.info().capability().write_with_checksum());
        assert!(op.info().capability().presign_write());

        let algorithm = WriteChecksum::Algo(ChecksumAlgo::Crc64Nvme);
        let expected = WriteChecksum::Expected(Checksum::new(ChecksumAlgo::Crc64Nvme, [0; 8]));
        for checksum in [algorithm.clone(), expected.clone()] {
            let result = op.writer_with("file").checksum(checksum).await;
            assert_eq!(result.err().unwrap().kind(), ErrorKind::Unsupported);
        }
        for checksum in [WriteChecksum::Any, WriteChecksum::Fast, algorithm, expected] {
            let err = op
                .presign_write_options("file", Duration::from_secs(60), {
                    let mut options = options::WriteOptions::default();
                    options.checksum = Some(checksum);
                    options
                })
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);
        }
    }

    #[tokio::test]
    async fn put_blob_checksums_cover_segmented_and_empty_payloads_only_on_request() {
        let vector_crc = BASE64_STANDARD.encode(0xae8b_1486_0a79_9888_u64.to_le_bytes());
        let transport = ScriptedTransport::new(vec![
            created()
                .header(X_MS_CONTENT_CRC64, &vector_crc)
                .header("content-md5", "provider-md5")
                .body(Bytes::new())
                .unwrap(),
            crc64_mismatch(),
            created()
                .header(X_MS_CONTENT_CRC64, &vector_crc)
                .header("etag", "\"new\"")
                .header(X_MS_VERSION_ID, "version")
                .body(Bytes::new())
                .unwrap(),
            created().body(Bytes::new()).unwrap(),
        ]);
        let requests = transport.requests.clone();
        let op = test_operator(transport).layer(retry_once());

        let meta = op.write("file", "123456789").await.unwrap();
        assert_eq!(meta.content_md5(), Some("provider-md5"));
        assert!(meta.checksum().is_none());

        let body = Buffer::from(vec![
            Bytes::from_static(b"1234"),
            Bytes::from_static(b"56789"),
        ]);
        let meta = op
            .write_with("file", body)
            .checksum(WriteChecksum::Any)
            .if_match("\"old\"")
            .await
            .unwrap();
        assert_eq!(meta.etag(), Some("\"new\""));
        assert_eq!(meta.version(), Some("version"));
        assert!(meta.checksum().is_none());

        let meta = op
            .write_with("empty", Buffer::new())
            .checksum(WriteChecksum::Fast)
            .await
            .unwrap();
        assert!(meta.checksum().is_none());

        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 4);
        assert!(!recorded[0].headers.contains_key(X_MS_CONTENT_CRC64));
        for request in &recorded[1..3] {
            assert_eq!(request.headers[X_MS_CONTENT_CRC64], vector_crc);
            assert_eq!(request.headers[IF_MATCH], "\"old\"");
            assert_eq!(&request.body[..], b"123456789");
        }
        assert_eq!(recorded[3].headers[X_MS_CONTENT_CRC64], "AAAAAAAAAAA=");
        assert!(recorded[3].body.is_empty());
    }

    #[tokio::test]
    async fn staged_checksum_retry_keeps_block_id_and_excludes_commit_xml() {
        let vector_crc = BASE64_STANDARD.encode(0xae8b_1486_0a79_9888_u64.to_le_bytes());
        for commit in [
            created()
                .header(X_MS_CONTENT_CRC64, "AAAAAAAAAAA=")
                .body(Bytes::new())
                .unwrap(),
            crc64_mismatch(),
        ] {
            let commit_status = commit.status();
            let transport = ScriptedTransport::new(vec![
                crc64_mismatch(),
                created().body(Bytes::new()).unwrap(),
                created().body(Bytes::new()).unwrap(),
                commit,
            ]);
            let requests = transport.requests.clone();
            let op = test_operator(transport).layer(retry_once());
            let mut writer = op
                .writer_with("blocks")
                .concurrent(2)
                .checksum(WriteChecksum::Fast)
                .if_not_exists(true)
                .await
                .unwrap();
            writer.write("123456789").await.unwrap();
            writer.write("a").await.unwrap();
            let result = writer.close().await;
            if commit_status == StatusCode::CREATED {
                assert!(result.unwrap().checksum().is_none());
            } else {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Unexpected);
                assert!(!err.is_temporary());
                writer.abort().await.unwrap();
            }

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 4);
            let blocks = &recorded[..3];
            let failed = blocks
                .iter()
                .find(|req| req.response_status == StatusCode::BAD_REQUEST)
                .unwrap();
            let matches: Vec<_> = blocks.iter().filter(|req| req.uri == failed.uri).collect();
            assert_eq!(matches.len(), 2);
            assert_eq!(matches[0].body, matches[1].body);
            let block_ids: Vec<_> = [b"123456789".as_slice(), b"a".as_slice()]
                .into_iter()
                .zip([vector_crc.as_str(), "PPzLtEWEL4w="])
                .map(|(data, crc)| {
                    let mut requests = blocks.iter().filter(|req| req.body == data);
                    let request = requests.next().unwrap();
                    for req in std::iter::once(request).chain(requests) {
                        assert_eq!(req.uri, request.uri);
                        assert_eq!(req.headers[X_MS_CONTENT_CRC64], crc);
                    }
                    percent_decode_path(request.uri.split_once("?comp=block&blockid=").unwrap().1)
                })
                .collect();
            assert_ne!(block_ids[0], block_ids[1]);
            let commit = &recorded[3];
            assert!(commit.uri.ends_with("?comp=blocklist"));
            assert!(!commit.headers.contains_key(X_MS_CONTENT_CRC64));
            assert_eq!(commit.headers[IF_NONE_MATCH], "*");
            let xml = std::str::from_utf8(&commit.body).unwrap();
            assert!(xml.find(&block_ids[0]).unwrap() < xml.find(&block_ids[1]).unwrap());
        }
    }

    #[tokio::test]
    async fn append_checksum_retry_keeps_committed_prefix_and_offset() {
        let vector_crc = BASE64_STANDARD.encode(0xae8b_1486_0a79_9888_u64.to_le_bytes());
        for (outcome, expected_error) in [
            (created().body(Bytes::new()).unwrap(), None),
            (
                crc64_mismatch(),
                Some((
                    ErrorKind::ChecksumMismatch,
                    Error::is_persistent as fn(&Error) -> bool,
                )),
            ),
            (
                Response::builder()
                    .status(StatusCode::PRECONDITION_FAILED)
                    .header("x-ms-error-code", "AppendPositionConditionNotMet")
                    .body(Bytes::new())
                    .unwrap(),
                Some((ErrorKind::Conflict, Error::is_permanent)),
            ),
        ] {
            let transport = ScriptedTransport::new(vec![
                Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header("x-ms-error-code", "BlobNotFound")
                    .body(Bytes::new())
                    .unwrap(),
                created().body(Bytes::new()).unwrap(),
                created().body(Bytes::new()).unwrap(),
                crc64_mismatch(),
                outcome,
            ]);
            let requests = transport.requests.clone();
            let op = test_operator(transport).layer(retry_once());
            let mut writer = op
                .writer_with("append")
                .append(true)
                .if_not_exists(true)
                .checksum(WriteChecksum::Any)
                .await
                .unwrap();
            writer.write("a").await.unwrap();
            let result = writer.write("123456789").await;
            if let Some((kind, check_status)) = expected_error {
                let err = result.unwrap_err();
                assert_eq!(err.kind(), kind);
                assert!(check_status(&err), "{err}");
                writer.abort().await.unwrap();
            } else {
                result.unwrap();
                let meta = writer.close().await.unwrap();
                assert_eq!(meta.content_length(), 10);
                assert!(meta.checksum().is_none());
            }

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 5);
            assert_eq!(recorded[0].method, Method::HEAD);
            assert_eq!(recorded[1].headers[X_MS_BLOB_TYPE], "AppendBlob");
            assert_eq!(recorded[1].headers[IF_NONE_MATCH], "*");
            for request in &recorded[..2] {
                assert!(!request.headers.contains_key(X_MS_CONTENT_CRC64));
            }
            assert_eq!(recorded[2].headers[X_MS_BLOB_CONDITION_APPENDPOS], "0");
            assert_eq!(&recorded[2].body[..], b"a");
            assert_eq!(
                recorded[2].headers.get(X_MS_CONTENT_CRC64),
                Some(&http::HeaderValue::from_static("PPzLtEWEL4w=")),
                "the first nonempty Append Block must carry the CRC64 of its body"
            );
            for request in &recorded[3..] {
                assert!(request.uri.ends_with("?comp=appendblock"));
                assert_eq!(request.headers[X_MS_BLOB_CONDITION_APPENDPOS], "1");
                assert_eq!(request.headers[X_MS_CONTENT_CRC64], vector_crc);
                assert_eq!(&request.body[..], b"123456789");
            }
        }
    }

    #[tokio::test]
    async fn unconditional_append_skips_blob_initialization_when_container_is_missing() {
        let transport = ScriptedTransport::new(vec![
            Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header("x-ms-error-code", "ContainerNotFound")
                .body(Bytes::new())
                .unwrap(),
        ]);
        let requests = transport.requests.clone();
        let op = test_operator(transport);

        let err = op
            .write_with("missing.log", "hello")
            .append(true)
            .await
            .expect_err("append to a missing container must fail");
        assert_eq!(err.kind(), ErrorKind::NotFound);

        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].method, Method::HEAD);
    }

    #[tokio::test]
    async fn append_with_if_match_distinguishes_missing_blob_from_missing_container() {
        for (code, expected) in [
            ("BlobNotFound", ErrorKind::ConditionNotMatch),
            ("ContainerNotFound", ErrorKind::NotFound),
        ] {
            // The target can disappear after the initial offset check.
            for (body, methods) in [
                ("hello", vec![Method::HEAD]),
                ("hello", vec![Method::HEAD, Method::PUT]),
                ("", vec![Method::HEAD, Method::HEAD]),
            ] {
                let mut responses = Vec::new();
                if methods.len() == 2 {
                    responses.push(
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("x-ms-blob-type", "AppendBlob")
                            .header("content-length", "3")
                            .body(Bytes::new())
                            .unwrap(),
                    );
                }
                responses.push(
                    Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .header("x-ms-error-code", code)
                        .body(Bytes::new())
                        .unwrap(),
                );
                let transport = ScriptedTransport::new(responses);
                let requests = transport.requests.clone();
                let op = test_operator(transport);

                let err = op
                    .write_with("missing.log", body)
                    .append(true)
                    .if_match("\"etag-1\"")
                    .await
                    .expect_err("append with if_match must fail");
                assert_eq!(err.kind(), expected, "{code} after {methods:?}");
                let recorded = requests.lock().unwrap();
                assert!(recorded.iter().map(|r| &r.method).eq(&methods));
            }
        }
    }

    #[tokio::test]
    async fn append_sends_conditions_only_on_first_chunk_and_checks_empty_append() {
        let transport = ScriptedTransport::new(vec![
            Response::builder()
                .status(StatusCode::OK)
                .header("x-ms-blob-type", "AppendBlob")
                .header("content-length", "3")
                .header("etag", "\"etag-1\"")
                .body(Bytes::new())
                .unwrap(),
            Response::builder()
                .status(StatusCode::CREATED)
                .header("etag", "\"etag-2\"")
                .body(Bytes::new())
                .unwrap(),
            Response::builder()
                .status(StatusCode::CREATED)
                .header("etag", "\"etag-3\"")
                .body(Bytes::new())
                .unwrap(),
        ]);
        let requests = transport.requests.clone();
        let op = test_operator(transport);

        let mut writer = op
            .writer_with("existing.log")
            .append(true)
            .if_match("\"etag-1\"")
            .await
            .unwrap();
        writer.write("hello").await.unwrap();
        writer.write("world").await.unwrap();
        writer.close().await.unwrap();

        {
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 3);
            assert_eq!(recorded[0].method, Method::HEAD);
            assert_eq!(recorded[1].method, Method::PUT);
            assert!(recorded[1].uri.contains("comp=appendblock"));
            assert_eq!(
                recorded[1].headers.get(IF_MATCH).map(|v| v.as_bytes()),
                Some(b"\"etag-1\"".as_slice())
            );
            assert_eq!(recorded[2].method, Method::PUT);
            assert!(recorded[2].uri.contains("comp=appendblock"));
            assert!(recorded[2].headers.get(IF_MATCH).is_none());
        }

        // Empty append against an existing blob must still evaluate if_match.
        let empty_transport = ScriptedTransport::new(vec![
            Response::builder()
                .status(StatusCode::OK)
                .header("x-ms-blob-type", "AppendBlob")
                .header("content-length", "3")
                .header("etag", "\"etag-1\"")
                .body(Bytes::new())
                .unwrap(),
            Response::builder()
                .status(StatusCode::PRECONDITION_FAILED)
                .header("x-ms-error-code", "ConditionNotMet")
                .body(Bytes::new())
                .unwrap(),
        ]);
        let empty_requests = empty_transport.requests.clone();
        let op = test_operator(empty_transport);

        let err = op
            .write_with("existing.log", "")
            .append(true)
            .checksum(WriteChecksum::Fast)
            .if_match("\"wrong-etag\"")
            .await
            .expect_err("empty append with wrong if_match must fail");
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

        let recorded = empty_requests.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        for request in recorded.iter() {
            assert_eq!(request.method, Method::HEAD);
            assert!(!request.headers.contains_key(X_MS_CONTENT_CRC64));
        }
        assert_eq!(
            recorded[1].headers.get(IF_MATCH).map(|v| v.as_bytes()),
            Some(b"\"wrong-etag\"".as_slice())
        );
    }

    #[tokio::test]
    async fn append_init_carries_user_metadata_and_does_not_repeat_if_not_exists_on_append_block() {
        let transport = ScriptedTransport::new(vec![
            Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header("x-ms-error-code", "BlobNotFound")
                .body(Bytes::new())
                .unwrap(),
            Response::builder()
                .status(StatusCode::CREATED)
                .header("etag", "\"etag-0\"")
                .body(Bytes::new())
                .unwrap(),
            Response::builder()
                .status(StatusCode::CREATED)
                .header("etag", "\"etag-1\"")
                .body(Bytes::new())
                .unwrap(),
        ]);
        let requests = transport.requests.clone();
        let op = test_operator(transport);

        op.write_with("new.log", "hello")
            .append(true)
            .if_not_exists(true)
            .user_metadata([("env".to_string(), "prod".to_string())])
            .await
            .expect("conditional append creation must succeed");

        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert_eq!(recorded[0].method, Method::HEAD);
        assert_eq!(recorded[1].method, Method::PUT);
        assert_eq!(
            recorded[1].headers.get(IF_NONE_MATCH).map(|v| v.as_bytes()),
            Some(b"*".as_slice())
        );
        assert_eq!(
            recorded[1]
                .headers
                .get("x-ms-meta-env")
                .map(|v| v.as_bytes()),
            Some(b"prod".as_slice())
        );
        assert_eq!(recorded[2].method, Method::PUT);
        assert!(recorded[2].uri.contains("comp=appendblock"));
        assert!(recorded[2].headers.get(IF_NONE_MATCH).is_none());
    }

    #[derive(Clone)]
    struct RecordedStreamRequest {
        streamed: bool,
        method: Method,
        uri: String,
        headers: HeaderMap,
        body: Bytes,
    }

    enum StreamReply {
        Response(Response<Bytes>),
        /// Return a 2xx header and then fail while reading the response body.
        BrokenBody(StatusCode),
        /// Fail with a temporary transport error before response headers arrive.
        LostHeaders,
        /// Yield once so a caller can drop the in-flight future, then fail before headers arrive.
        PendingThenLost,
    }

    struct FailingBodyStream;

    impl HttpBodyStream for FailingBodyStream {
        fn poll_next(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<Buffer>>> {
            std::task::Poll::Ready(Some(Err(Error::new(
                ErrorKind::Unexpected,
                "response body interrupted",
            )
            .set_temporary())))
        }
    }

    #[derive(Clone)]
    struct StreamTransport {
        responses: Arc<Mutex<VecDeque<StreamReply>>>,
        requests: Arc<Mutex<Vec<RecordedStreamRequest>>>,
    }

    impl StreamTransport {
        fn new(responses: Vec<StreamReply>) -> Self {
            Self {
                responses: Arc::new(Mutex::new(VecDeque::from(responses))),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    impl HttpTransport for StreamTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            if req.uri().host() == Some("login.example.invalid") {
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .body(HttpBody::from_buffer(Buffer::from(
                        r#"{"access_token":"dummy-bearer","expires_in":3600}"#,
                    )))
                    .unwrap());
            }
            assert!(
                !req.uri().to_string().contains("comp=block&"),
                "PutBlock for streamed input must use fetch_stream"
            );
            self.requests.lock().unwrap().push(RecordedStreamRequest {
                streamed: false,
                method: req.method().clone(),
                uri: req.uri().to_string(),
                headers: req.headers().clone(),
                body: req.body().to_bytes(),
            });
            let reply = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected buffered HTTP request");
            match reply {
                StreamReply::Response(resp) => {
                    Ok(resp.map(|body| HttpBody::from_buffer(Buffer::from(body))))
                }
                StreamReply::BrokenBody(status) => Ok(Response::builder()
                    .status(status)
                    .body(HttpBody::new(FailingBodyStream, None))
                    .unwrap()),
                StreamReply::LostHeaders => Err(Error::new(
                    ErrorKind::Unexpected,
                    "connection dropped before response headers",
                )
                .set_temporary()),
                StreamReply::PendingThenLost => {
                    tokio::task::yield_now().await;
                    Err(Error::new(
                        ErrorKind::Unexpected,
                        "connection dropped before response headers",
                    )
                    .set_temporary())
                }
            }
        }

        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let (parts, mut body) = req.into_parts();
            let content = body.to_buffer().await?.to_bytes();
            self.requests.lock().unwrap().push(RecordedStreamRequest {
                streamed: true,
                method: parts.method.clone(),
                uri: parts.uri.to_string(),
                headers: parts.headers.clone(),
                body: content,
            });
            let reply = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected streamed HTTP request");
            match reply {
                StreamReply::Response(resp) => {
                    Ok(resp.map(|body| HttpBody::from_buffer(Buffer::from(body))))
                }
                StreamReply::BrokenBody(status) => Ok(Response::builder()
                    .status(status)
                    .body(HttpBody::new(FailingBodyStream, None))
                    .unwrap()),
                StreamReply::LostHeaders => Err(Error::new(
                    ErrorKind::Unexpected,
                    "connection dropped before response headers",
                )
                .set_temporary()),
                StreamReply::PendingThenLost => {
                    tokio::task::yield_now().await;
                    Err(Error::new(
                        ErrorKind::Unexpected,
                        "connection dropped before response headers",
                    )
                    .set_temporary())
                }
            }
        }
    }

    fn stream_operator(builder: AzblobBuilder, transport: StreamTransport) -> Operator {
        Operator::new(builder)
            .expect("azblob operator must build")
            .with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(transport))
                    .with_executor(Executor::with(TokioExecutor::default())),
            )
    }

    fn default_stream_builder() -> AzblobBuilder {
        AzblobBuilder::default()
            .container("test")
            .endpoint("https://myaccount.blob.core.windows.net")
            .skip_signature()
    }

    async fn memory_source(content: &'static str, chunk: usize) -> Result<Reader> {
        let op = Operator::new(services::Memory::default())?;
        op.write("input", content).await?;
        op.reader_with("input").chunk(chunk).await
    }

    struct SliceSource(&'static [u8]);

    impl oio::Read for SliceSource {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let start = range.offset() as usize;
            let len = range.size().unwrap_or(0) as usize;
            let end = (start + len).min(self.0.len());
            let slice = if start <= self.0.len() {
                &self.0[start..end]
            } else {
                &[]
            };
            Ok((
                RpRead::default(),
                Box::new(HttpBody::from_buffer(Buffer::from(slice.to_vec()))),
            ))
        }

        async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
            panic!("streamed upload must call open")
        }
    }

    #[tokio::test]
    async fn write_source_streams_single_and_multi_blocks_with_metadata_and_conditions()
    -> Result<()> {
        for (chunk, concurrent, expected_blocks) in [
            (None, 1, vec!["123456789"]),
            (Some(4), 1, vec!["1234", "5678", "9"]),
            (Some(4), 3, vec!["1234", "5678", "9"]),
        ] {
            let mut replies: Vec<StreamReply> = (0..expected_blocks.len())
                .map(|_| StreamReply::Response(created().body(Bytes::new()).unwrap()))
                .collect();
            replies.push(StreamReply::Response(
                created()
                    .header("etag", "\"committed-etag\"")
                    .header(X_MS_VERSION_ID, "ver-1")
                    .body(Bytes::new())
                    .unwrap(),
            ));
            let transport = StreamTransport::new(replies);
            let requests = transport.requests.clone();
            let op = stream_operator(default_stream_builder(), transport);
            let reader = memory_source("0123456789", 2).await?;

            let mut write = op
                .write_with("dir/out.bin", (reader, 1..10))
                .concurrent(concurrent)
                .content_type("application/octet-stream")
                .content_disposition("attachment; filename=\"out.bin\"")
                .content_encoding("gzip")
                .content_language("en-US")
                .cache_control("max-age=60")
                .user_metadata([("env".to_string(), "prod".to_string())])
                .if_match("\"prev-etag\"")
                .if_none_match("\"other-etag\"");
            if let Some(chunk) = chunk {
                write = write.chunk(chunk);
            }
            let meta = write.await?;
            assert_eq!(meta.content_length(), 9);
            assert_eq!(meta.etag(), Some("\"committed-etag\""));
            assert_eq!(meta.version(), Some("ver-1"));

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), expected_blocks.len() + 1);
            let block_reqs = &recorded[..expected_blocks.len()];
            let mut staged_by_id = std::collections::HashMap::new();
            for req in block_reqs {
                assert!(req.streamed, "PutBlock must use fetch_stream");
                assert_eq!(req.method, Method::PUT);
                assert_eq!(req.headers["x-ms-version"], "2022-11-02");
                assert_eq!(
                    req.headers[http::header::CONTENT_LENGTH],
                    req.body.len().to_string()
                );
                assert_eq!(
                    req.headers[http::header::CONTENT_TYPE],
                    "application/octet-stream"
                );
                assert_eq!(req.headers["x-ms-blob-cache-control"], "max-age=60");
                assert!(!req.headers.contains_key(X_MS_CONTENT_CRC64));
                let encoded_id = req.uri.split_once("?comp=block&blockid=").unwrap().1;
                let b64_id = percent_decode_path(encoded_id);
                staged_by_id.insert(b64_id, String::from_utf8(req.body.to_vec()).unwrap());
            }

            let commit = &recorded[expected_blocks.len()];
            assert!(!commit.streamed, "PutBlockList is buffered XML");
            assert!(commit.uri.ends_with("/test/dir/out.bin?comp=blocklist"));
            assert_eq!(commit.headers["x-ms-version"], "2022-11-02");
            assert_eq!(
                commit.headers["x-ms-blob-content-type"],
                "application/octet-stream"
            );
            assert_eq!(
                commit.headers["x-ms-blob-content-disposition"],
                "attachment; filename=\"out.bin\""
            );
            assert_eq!(commit.headers["x-ms-blob-content-encoding"], "gzip");
            assert_eq!(commit.headers["x-ms-blob-content-language"], "en-US");
            assert_eq!(commit.headers["x-ms-blob-cache-control"], "max-age=60");
            assert_eq!(commit.headers["x-ms-meta-env"], "prod");
            assert_eq!(commit.headers[IF_MATCH], "\"prev-etag\"");
            assert_eq!(commit.headers[IF_NONE_MATCH], "\"other-etag\"");
            let xml = std::str::from_utf8(&commit.body).unwrap();
            let parsed: crate::core::PutBlockListRequest = quick_xml::de::from_str(xml).unwrap();
            let committed_bodies: Vec<&str> = parsed
                .latest
                .iter()
                .map(|id| staged_by_id[id].as_str())
                .collect();
            assert_eq!(committed_bodies, expected_blocks);
        }
        Ok(())
    }

    #[tokio::test]
    async fn write_source_empty_range_uses_single_streamed_put_blob_and_respects_commit_safety()
    -> Result<()> {
        // 307 redirect on empty PutBlob did not commit, so it follows to the redirect target.
        let transport = StreamTransport::new(vec![
            StreamReply::Response(
                Response::builder()
                    .status(StatusCode::TEMPORARY_REDIRECT)
                    .header(http::header::LOCATION, "/test/empty-redirected.bin")
                    .body(Bytes::new())
                    .unwrap(),
            ),
            StreamReply::Response(
                created()
                    .header("etag", "\"empty-etag\"")
                    .header(X_MS_VERSION_ID, "ver-0")
                    .body(Bytes::new())
                    .unwrap(),
            ),
        ]);
        let requests = transport.requests.clone();
        let op = stream_operator(default_stream_builder(), transport).layer(retry_once());
        let reader = memory_source("0123456789", 2).await?;

        let meta = op
            .write_with("empty.bin", (reader.clone(), 5..5))
            .content_type("text/plain")
            .content_language("fr")
            .user_metadata([("k".to_string(), "v".to_string())])
            .if_match("\"prev\"")
            .if_none_match("\"other\"")
            .await?;
        assert_eq!(meta.content_length(), 0);
        assert_eq!(meta.etag(), Some("\"empty-etag\""));
        assert_eq!(meta.version(), Some("ver-0"));

        {
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert!(recorded[0].uri.ends_with("/test/empty.bin"));
            assert!(recorded[1].uri.ends_with("/test/empty-redirected.bin"));
            for req in recorded.iter() {
                assert!(req.streamed, "empty PutBlob must use fetch_stream");
                assert_eq!(req.method, Method::PUT);
                assert!(!req.uri.contains("comp="));
                assert_eq!(req.headers[X_MS_BLOB_TYPE], "BlockBlob");
                assert_eq!(req.headers[http::header::CONTENT_LENGTH], "0");
                assert_eq!(req.headers["x-ms-version"], "2022-11-02");
                assert_eq!(req.headers[http::header::CONTENT_TYPE], "text/plain");
                assert_eq!(req.headers["x-ms-blob-content-language"], "fr");
                assert_eq!(req.headers["x-ms-meta-k"], "v");
                assert_eq!(req.headers[IF_MATCH], "\"prev\"");
                assert_eq!(req.headers[IF_NONE_MATCH], "\"other\"");
                assert!(req.body.is_empty());
            }
        }

        // Empty PutBlob must not be replayed on lost headers, 201 broken body, or gateway 503.
        for (label, replies, expected_reqs) in [
            ("lost headers", vec![StreamReply::LostHeaders], 1),
            (
                "307 then lost headers",
                vec![
                    StreamReply::Response(
                        Response::builder()
                            .status(StatusCode::TEMPORARY_REDIRECT)
                            .header(http::header::LOCATION, "/test/empty-hop2.bin")
                            .body(Bytes::new())
                            .unwrap(),
                    ),
                    StreamReply::LostHeaders,
                ],
                2,
            ),
            (
                "201 broken body",
                vec![StreamReply::BrokenBody(StatusCode::CREATED)],
                1,
            ),
            (
                "503 gateway error",
                vec![StreamReply::Response(
                    Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Bytes::new())
                        .unwrap(),
                )],
                1,
            ),
        ] {
            let transport = StreamTransport::new(replies);
            let requests = transport.requests.clone();
            let op = stream_operator(default_stream_builder(), transport).layer(retry_once());
            let err = op
                .write_with("empty-fail.bin", (reader.clone(), 0..0))
                .if_not_exists(true)
                .await
                .unwrap_err();
            assert!(err.is_persistent(), "{label}: {err}");
            assert_eq!(requests.lock().unwrap().len(), expected_reqs, "{label}");
        }

        // PutBlockList must not be replayed on lost headers, 201 broken body, or 503/504 errors.
        for (label, commit_reply) in [
            ("lost headers", StreamReply::LostHeaders),
            (
                "201 broken body",
                StreamReply::BrokenBody(StatusCode::CREATED),
            ),
            (
                "503 gateway error",
                StreamReply::Response(
                    Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Bytes::new())
                        .unwrap(),
                ),
            ),
            (
                "504 gateway timeout",
                StreamReply::Response(
                    Response::builder()
                        .status(StatusCode::GATEWAY_TIMEOUT)
                        .body(Bytes::new())
                        .unwrap(),
                ),
            ),
        ] {
            let commit_transport = StreamTransport::new(vec![
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                commit_reply,
            ]);
            let commit_requests = commit_transport.requests.clone();
            let commit_op =
                stream_operator(default_stream_builder(), commit_transport).layer(retry_once());
            let err = commit_op
                .write_with("commit-fail.bin", (reader.clone(), 0..4))
                .if_not_exists(true)
                .await
                .unwrap_err();
            assert!(err.is_persistent(), "{label}: {err}");
            let recorded = commit_requests.lock().unwrap();
            assert_eq!(
                recorded.len(),
                2,
                "PutBlockList must not be replayed on {label}"
            );
            assert!(recorded[1].uri.ends_with("?comp=blocklist"));
        }

        // Buffered write_once (PutBlob) also refuses replay after lost headers before 201.
        let buffered_transport = StreamTransport::new(vec![StreamReply::LostHeaders]);
        let buffered_requests = buffered_transport.requests.clone();
        let buffered_op =
            stream_operator(default_stream_builder(), buffered_transport).layer(retry_once());
        let err = buffered_op
            .write_with("buffered-lost.bin", "hello")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert!(err.is_persistent(), "{err}");
        assert_eq!(buffered_requests.lock().unwrap().len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn commits_retry_explicit_rate_limit_but_still_guard_subsequent_lost_headers()
    -> Result<()> {
        let rate_limited = || {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .header("x-ms-error-code", "ServerBusy")
                .body(Bytes::new())
                .unwrap()
        };
        let reader = memory_source("0123456789", 2).await?;

        // 1. Ordinary buffered PutBlob retries a fully received HTTP 429 response.
        {
            let transport =
                ScriptedTransport::new(vec![rate_limited(), created().body(Bytes::new()).unwrap()]);
            let requests = transport.requests.clone();
            let op = test_operator(transport).layer(retry_once());

            op.write("file", "data").await?;
            assert_eq!(requests.lock().unwrap().len(), 2);
        }

        // 2. Empty streamed PutBlob retries HTTP 429 and commits on the second attempt.
        {
            let transport = StreamTransport::new(vec![
                StreamReply::Response(rate_limited()),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
            ]);
            let requests = transport.requests.clone();
            let op = stream_operator(default_stream_builder(), transport).layer(retry_once());

            op.write_with("empty-429.bin", (reader.clone(), 0..0))
                .if_not_exists(true)
                .await?;
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert!(recorded.iter().all(|req| req.streamed));
        }

        // 3. PutBlockList retries HTTP 429 without re-staging the already uploaded block.
        {
            let transport = StreamTransport::new(vec![
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                StreamReply::Response(rate_limited()),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
            ]);
            let requests = transport.requests.clone();
            let op = stream_operator(default_stream_builder(), transport).layer(retry_once());

            op.write_with("blocklist-429.bin", (reader.clone(), 0..4))
                .if_not_exists(true)
                .await?;
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 3);
            assert!(recorded[0].uri.contains("?comp=block&blockid="));
            assert!(recorded[1].uri.ends_with("?comp=blocklist"));
            assert!(recorded[2].uri.ends_with("?comp=blocklist"));
        }

        // 4. After retrying HTTP 429, a lost response on the next attempt still stops persistently.
        let retry_twice = || {
            RetryLayer::new()
                .with_min_delay(Duration::from_millis(1))
                .with_max_times(2)
        };
        for (path, range, replies, expected_reqs) in [
            (
                "empty-429-then-lost.bin",
                0..0,
                vec![
                    StreamReply::Response(rate_limited()),
                    StreamReply::LostHeaders,
                ],
                2,
            ),
            (
                "blocklist-429-then-lost.bin",
                0..4,
                vec![
                    StreamReply::Response(created().body(Bytes::new()).unwrap()),
                    StreamReply::Response(rate_limited()),
                    StreamReply::LostHeaders,
                ],
                3,
            ),
        ] {
            let transport = StreamTransport::new(replies);
            let requests = transport.requests.clone();
            let op = stream_operator(default_stream_builder(), transport).layer(retry_twice());
            let err = op
                .write_with(path, (reader.clone(), range))
                .if_not_exists(true)
                .await
                .unwrap_err();
            assert!(err.is_persistent(), "{path}: {err}");
            assert_eq!(requests.lock().unwrap().len(), expected_reqs, "{path}");
        }

        Ok(())
    }

    #[tokio::test]
    async fn write_source_commit_is_not_replayed_after_cancellation_and_allows_signing_retry()
    -> Result<()> {
        use std::future::Future;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context as TaskContext, Waker};

        let reader = memory_source("0123456789", 2).await?;
        let source: Arc<dyn oio::ReadDyn> = Arc::new(SliceSource(b"0123456789"));

        // 1. Canceled close() mid-PutBlockList must refuse a subsequent close() without replaying.
        {
            let transport = StreamTransport::new(vec![
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                StreamReply::PendingThenLost,
            ]);
            let requests = transport.requests.clone();
            let op = stream_operator(default_stream_builder(), transport);
            let backend = default_stream_builder().build_backend()?;
            let mut options = options::WriteOptions::default();
            options.if_not_exists = true;
            let (args, _) = OpWrite::from_options(&backend.capability(), options)?;
            let mut writer = backend.write(op.context(), "cancel-list.bin", args)?;
            oio::Write::write_source(&mut writer, source.clone(), 0..4).await?;
            {
                let mut closing = std::pin::pin!(oio::Write::close(&mut writer));
                assert!(
                    closing
                        .as_mut()
                        .poll(&mut TaskContext::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            let err = oio::Write::close(&mut writer).await.unwrap_err();
            assert!(err.is_persistent(), "{err}");
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert!(recorded[1].uri.ends_with("?comp=blocklist"));
        }

        // 2. Canceled close() mid-empty-PutBlob must refuse a subsequent close() without replaying.
        {
            let transport = StreamTransport::new(vec![StreamReply::PendingThenLost]);
            let requests = transport.requests.clone();
            let op = stream_operator(default_stream_builder(), transport);
            let backend = default_stream_builder().build_backend()?;
            let mut options = options::WriteOptions::default();
            options.if_not_exists = true;
            let (args, _) = OpWrite::from_options(&backend.capability(), options)?;
            let mut writer = backend.write(op.context(), "cancel-empty.bin", args)?;
            oio::Write::write_source(&mut writer, source, 0..0).await?;
            {
                let mut closing = std::pin::pin!(oio::Write::close(&mut writer));
                assert!(
                    closing
                        .as_mut()
                        .poll(&mut TaskContext::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            let err = oio::Write::close(&mut writer).await.unwrap_err();
            assert!(err.is_persistent(), "{err}");
            assert_eq!(requests.lock().unwrap().len(), 1);
        }

        // 3. Transient signing failure before sending PutBlockList or empty PutBlob still retries safely.
        #[derive(Debug)]
        struct FailOnceCreds {
            calls: Arc<AtomicUsize>,
        }

        impl ProvideCredential for FailOnceCreds {
            type Credential = Credential;

            async fn provide_credential(
                &self,
                _: &Context,
            ) -> reqsign_core::Result<Option<Self::Credential>> {
                let attempt = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
                if attempt == 1 {
                    return Err(
                        reqsign_core::Error::unexpected("transient credential error")
                            .set_retryable(true),
                    );
                }
                Ok(Some(Credential::BearerToken {
                    token: format!("tok-{attempt}"),
                    expires_in: None,
                }))
            }
        }

        // Empty PutBlob: transient signing error on attempt 1 retries and commits once.
        {
            let calls = Arc::new(AtomicUsize::new(0));
            let transport = StreamTransport::new(vec![StreamReply::Response(
                created().body(Bytes::new()).unwrap(),
            )]);
            let requests = transport.requests.clone();
            let builder = AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .credential_provider(FailOnceCreds {
                    calls: calls.clone(),
                });
            let op = stream_operator(builder, transport).layer(retry_once());
            op.write_with("sign-retry-empty.bin", (reader.clone(), 0..0))
                .if_not_exists(true)
                .await?;
            assert_eq!(requests.lock().unwrap().len(), 1);
            assert_eq!(calls.load(Ordering::Relaxed), 2);
        }

        // PutBlockList: transient signing error on attempt 1 retries close() and commits once.
        {
            let seed_op = test_operator(ScriptedTransport::new(vec![
                created().body(Bytes::new()).unwrap(),
            ]));
            let mut seed_writer = seed_op.writer("sign-retry-blocklist.bin").await?;
            seed_writer.write("abcd").await?;
            seed_writer.write("e").await?;
            let token = seed_writer.resume_token()?.unwrap();

            let calls = Arc::new(AtomicUsize::new(0));
            let transport = StreamTransport::new(vec![StreamReply::Response(
                created().body(Bytes::new()).unwrap(),
            )]);
            let requests = transport.requests.clone();
            let builder = AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .credential_provider(FailOnceCreds {
                    calls: calls.clone(),
                });
            let op = stream_operator(builder, transport).layer(retry_once());
            let mut writer = op
                .writer_with("sign-retry-blocklist.bin")
                .resume_token(token)
                .if_not_exists(true)
                .await?;
            writer.close().await?;
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert!(recorded[0].uri.ends_with("?comp=blocklist"));
            assert_eq!(calls.load(Ordering::Relaxed), 2);
        }

        Ok(())
    }

    #[tokio::test]
    async fn write_source_retry_replays_failed_block_under_same_block_id() -> Result<()> {
        for (concurrent, failure) in [
            (
                1,
                StreamReply::Response(
                    Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Bytes::new())
                        .unwrap(),
                ),
            ),
            (3, StreamReply::LostHeaders),
        ] {
            let transport = StreamTransport::new(vec![
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                failure,
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
            ]);
            let requests = transport.requests.clone();
            let op = stream_operator(default_stream_builder(), transport).layer(retry_once());
            let reader = memory_source("0123456789", 2).await?;

            op.write_with("retry.bin", (reader, 1..10))
                .chunk(4)
                .concurrent(concurrent)
                .await?;

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 5, "concurrent={concurrent}");
            let block_reqs = &recorded[..4];
            let failed_uri = &block_reqs[1].uri;
            let retried: Vec<_> = block_reqs
                .iter()
                .filter(|req| &req.uri == failed_uri)
                .collect();
            assert_eq!(
                retried.len(),
                2,
                "failed block must be retried under the same block ID (concurrent={concurrent})"
            );
            assert_eq!(retried[0].body, retried[1].body);
            let commit = &recorded[4];
            assert!(commit.uri.ends_with("?comp=blocklist"));
            let mut staged_by_id = std::collections::HashMap::new();
            for req in block_reqs {
                let encoded_id = req.uri.split_once("?comp=block&blockid=").unwrap().1;
                let b64_id = percent_decode_path(encoded_id);
                staged_by_id.insert(b64_id, String::from_utf8(req.body.to_vec()).unwrap());
            }
            let xml = std::str::from_utf8(&commit.body).unwrap();
            let parsed: crate::core::PutBlockListRequest = quick_xml::de::from_str(xml).unwrap();
            let committed: Vec<&str> = parsed
                .latest
                .iter()
                .map(|id| staged_by_id[id].as_str())
                .collect();
            assert_eq!(committed, vec!["1234", "5678", "9"]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn write_source_redirects_resign_same_origin_and_drop_credentials_cross_origin()
    -> Result<()> {
        let key = BASE64_STANDARD.encode([7u8; 32]);
        let shared_key_builder = || {
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .account_name("myaccount")
                .account_key(&key)
        };

        // 1. Same-origin 307/308 redirects re-sign with fresh SharedKey signature and replay range.
        for status in [
            StatusCode::TEMPORARY_REDIRECT,
            StatusCode::PERMANENT_REDIRECT,
        ] {
            let transport = StreamTransport::new(vec![
                StreamReply::Response(
                    Response::builder()
                        .status(status)
                        .header(
                            http::header::LOCATION,
                            "/test/relocated.bin?comp=block&blockid=redirected",
                        )
                        .body(Bytes::new())
                        .unwrap(),
                ),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
            ]);
            let requests = transport.requests.clone();
            let op = stream_operator(shared_key_builder(), transport);
            let reader = memory_source("abcdef", 2).await?;
            op.write("orig.bin", (reader, 1..5)).await?;

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 3);
            assert!(recorded[0].uri.contains("/test/orig.bin?comp=block"));
            assert!(
                recorded[1]
                    .uri
                    .ends_with("/test/relocated.bin?comp=block&blockid=redirected")
            );
            assert_eq!(recorded[0].body, Bytes::from_static(b"bcde"));
            assert_eq!(recorded[1].body, Bytes::from_static(b"bcde"));
            let auth0 = recorded[0].headers[http::header::AUTHORIZATION]
                .to_str()
                .unwrap();
            let auth1 = recorded[1].headers[http::header::AUTHORIZATION]
                .to_str()
                .unwrap();
            assert!(auth0.starts_with("SharedKey myaccount:"));
            assert!(auth1.starts_with("SharedKey myaccount:"));
            assert_ne!(
                auth0, auth1,
                "same-origin redirect must recompute SharedKey signature for new URI"
            );
            assert_eq!(recorded[0].headers["x-ms-version"], "2022-11-02");
            assert_eq!(recorded[1].headers["x-ms-version"], "2022-11-02");
        }

        // 2. Cross-origin redirect drops SharedKey Authorization and keeps credentials off even if redirected back.
        let transport = StreamTransport::new(vec![
            StreamReply::Response(
                Response::builder()
                    .status(StatusCode::TEMPORARY_REDIRECT)
                    .header(http::header::LOCATION, "https://other.example/upload")
                    .body(Bytes::new())
                    .unwrap(),
            ),
            StreamReply::Response(
                Response::builder()
                    .status(StatusCode::PERMANENT_REDIRECT)
                    .header(
                        http::header::LOCATION,
                        "https://myaccount.blob.core.windows.net/test/back",
                    )
                    .body(Bytes::new())
                    .unwrap(),
            ),
            StreamReply::Response(created().body(Bytes::new()).unwrap()),
            StreamReply::Response(created().body(Bytes::new()).unwrap()),
        ]);
        let requests = transport.requests.clone();
        let op = stream_operator(shared_key_builder(), transport);
        let reader = memory_source("abcdef", 2).await?;
        op.write("cross.bin", (reader.clone(), 0..4)).await?;

        {
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 4);
            assert!(
                recorded[0]
                    .headers
                    .contains_key(http::header::AUTHORIZATION)
            );
            assert!(
                !recorded[1]
                    .headers
                    .contains_key(http::header::AUTHORIZATION)
            );
            assert!(
                !recorded[2]
                    .headers
                    .contains_key(http::header::AUTHORIZATION)
            );
            assert_eq!(recorded[1].uri, "https://other.example/upload");
            assert_eq!(recorded[1].body, Bytes::from_static(b"abcd"));
            assert_eq!(recorded[2].body, Bytes::from_static(b"abcd"));
        }

        // 3. SAS token redirects: same-origin clean Location appends SAS once,
        // same-origin pre-signed Location does not duplicate SAS, and cross-origin omits SAS.
        for (location, expect_sas_count) in [
            ("/test/clean.bin?comp=block&blockid=x", 1usize),
            (
                "/test/presigned.bin?comp=block&blockid=x&sv=2022-11-02&sig=redirected",
                1usize,
            ),
            ("https://other.example/sas-upload", 0usize),
        ] {
            let sas_transport = StreamTransport::new(vec![
                StreamReply::Response(
                    Response::builder()
                        .status(StatusCode::TEMPORARY_REDIRECT)
                        .header(http::header::LOCATION, location)
                        .body(Bytes::new())
                        .unwrap(),
                ),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
            ]);
            let sas_requests = sas_transport.requests.clone();
            let sas_op = stream_operator(
                AzblobBuilder::default()
                    .container("test")
                    .endpoint("https://myaccount.blob.core.windows.net")
                    .sas_token("sv=2022-11-02&sig=secret"),
                sas_transport,
            );
            sas_op.write("sas.bin", (reader.clone(), 0..3)).await?;
            let sas_recorded = sas_requests.lock().unwrap();
            assert!(sas_recorded[0].uri.contains("sig=secret"));
            assert_eq!(
                sas_recorded[1].uri.matches("sig=").count(),
                expect_sas_count,
                "location={location}, uri={}",
                sas_recorded[1].uri
            );
            if location.contains("sig=redirected") {
                assert!(sas_recorded[1].uri.contains("sig=redirected"));
                assert!(!sas_recorded[1].uri.contains("sig=secret"));
            }
        }

        // 4. Bearer token is retained on same-origin redirect and dropped on cross-origin redirect.
        let bearer_transport = StreamTransport::new(vec![
            StreamReply::Response(
                Response::builder()
                    .status(StatusCode::TEMPORARY_REDIRECT)
                    .header(
                        http::header::LOCATION,
                        "/test/bearer-same.bin?comp=block&blockid=x",
                    )
                    .body(Bytes::new())
                    .unwrap(),
            ),
            StreamReply::Response(
                Response::builder()
                    .status(StatusCode::PERMANENT_REDIRECT)
                    .header(http::header::LOCATION, "https://other.example/bearer-cross")
                    .body(Bytes::new())
                    .unwrap(),
            ),
            StreamReply::Response(created().body(Bytes::new()).unwrap()),
            StreamReply::Response(created().body(Bytes::new()).unwrap()),
        ]);
        let bearer_requests = bearer_transport.requests.clone();
        let bearer_op = stream_operator(
            AzblobBuilder::default()
                .container("test")
                .endpoint("https://myaccount.blob.core.windows.net")
                .tenant_id("dummy-tenant")
                .client_id("dummy-client")
                .client_secret("dummy-secret")
                .authority_host("https://login.example.invalid"),
            bearer_transport,
        );
        bearer_op.write("bearer.bin", (reader, 0..3)).await?;
        let bearer_recorded = bearer_requests.lock().unwrap();
        assert_eq!(bearer_recorded.len(), 4);
        assert_eq!(
            bearer_recorded[0].headers[http::header::AUTHORIZATION],
            "Bearer dummy-bearer"
        );
        assert_eq!(
            bearer_recorded[1].headers[http::header::AUTHORIZATION],
            "Bearer dummy-bearer"
        );
        assert!(
            !bearer_recorded[2]
                .headers
                .contains_key(http::header::AUTHORIZATION)
        );
        assert_eq!(
            bearer_recorded[3].headers[http::header::AUTHORIZATION],
            "Bearer dummy-bearer"
        );
        Ok(())
    }

    #[tokio::test]
    async fn write_source_rejects_cross_origin_redirect_with_sensitive_sse_headers() -> Result<()> {
        let sse_builder = || {
            default_stream_builder()
                .encryption_key(&BASE64_STANDARD.encode([9u8; 32]))
                .encryption_key_sha256(&BASE64_STANDARD.encode([10u8; 32]))
                .encryption_algorithm("AES256")
        };
        let reader = memory_source("abcdef", 2).await?;

        // Non-empty and empty ranges must both reject cross-origin redirect with SSE headers.
        for range in [0..4, 2..2] {
            let transport = StreamTransport::new(vec![StreamReply::Response(
                Response::builder()
                    .status(StatusCode::TEMPORARY_REDIRECT)
                    .header(http::header::LOCATION, "https://other.example/leak")
                    .body(Bytes::new())
                    .unwrap(),
            )]);
            let requests = transport.requests.clone();
            let op = stream_operator(sse_builder(), transport);
            let err = op
                .write("secret.bin", (reader.clone(), range))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);
            let recorded = requests.lock().unwrap();
            assert_eq!(
                recorded.len(),
                1,
                "must not send second hop to other origin"
            );
            assert!(recorded[0].headers.contains_key("x-ms-encryption-key"));
        }

        // Same-origin redirect with SSE headers succeeds and retains them.
        let transport = StreamTransport::new(vec![
            StreamReply::Response(
                Response::builder()
                    .status(StatusCode::TEMPORARY_REDIRECT)
                    .header(
                        http::header::LOCATION,
                        "https://myaccount.blob.core.windows.net/test/same-origin?comp=block&blockid=x",
                    )
                    .body(Bytes::new())
                    .unwrap(),
            ),
            StreamReply::Response(created().body(Bytes::new()).unwrap()),
            StreamReply::Response(created().body(Bytes::new()).unwrap()),
        ]);
        let requests = transport.requests.clone();
        let op = stream_operator(sse_builder(), transport);
        op.write("secret-same.bin", (reader, 0..4)).await?;
        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert!(recorded[1].headers.contains_key("x-ms-encryption-key"));
        assert!(recorded[2].headers.contains_key("x-ms-encryption-key"));
        Ok(())
    }

    #[tokio::test]
    async fn write_source_mid_stream_failure_never_commits_block_list() -> Result<()> {
        struct ShortStreamSource;

        impl oio::Read for ShortStreamSource {
            async fn open(
                &self,
                range: BytesRange,
            ) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                let bytes = if range.offset() == 0 {
                    b"012345".to_vec()
                } else {
                    // Yield only 2 bytes for a 6-byte block, then hit EOF early.
                    b"67".to_vec()
                };
                Ok((
                    RpRead::default(),
                    Box::new(HttpBody::from_buffer(Buffer::from(bytes))),
                ))
            }

            async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
                panic!("streamed upload must call open")
            }
        }

        // 1. Source whose range exceeds its length fails with RangeNotSatisfied before PutBlockList.
        let transport = StreamTransport::new(vec![StreamReply::Response(
            created().body(Bytes::new()).unwrap(),
        )]);
        let requests = transport.requests.clone();
        let op = stream_operator(default_stream_builder(), transport);
        let reader = memory_source("0123456789", 2).await?;

        let err = op
            .write_with("oob.bin", (reader, 0..12))
            .chunk(6)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
        assert!(err.is_permanent());
        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|req| req.uri.contains("comp=blocklist")),
            "PutBlockList must not be sent after source failure"
        );

        // 2. Source that yields fewer bytes than the declared block range fails mid-stream before PutBlockList.
        let transport = StreamTransport::new(vec![StreamReply::Response(
            created().body(Bytes::new()).unwrap(),
        )]);
        let requests = transport.requests.clone();
        let op = stream_operator(default_stream_builder(), transport);
        let backend = default_stream_builder().build_backend()?;
        let mut writer = backend.write(op.context(), "short.bin", OpWrite::default())?;
        let short_source: Arc<dyn oio::ReadDyn> = Arc::new(ShortStreamSource);
        oio::Write::write_source(&mut writer, short_source.clone(), 0..6).await?;
        let err = oio::Write::write_source(&mut writer, short_source, 6..12)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        assert!(
            oio::Write::close(&mut writer).await.is_err(),
            "closing after a failed inline block must fail"
        );
        oio::Write::abort(&mut writer).await?;
        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert!(
            !recorded
                .iter()
                .any(|req| req.uri.contains("comp=blocklist")),
            "PutBlockList must not be sent after mid-stream early EOF"
        );
        Ok(())
    }

    #[tokio::test]
    async fn write_source_rejects_unsupported_options_limits_and_non_streaming_transport()
    -> Result<()> {
        let reader = memory_source("0123456789", 2).await?;

        // Non-streaming transport (ScriptedTransport does not implement fetch_stream) fails with Unsupported.
        for range in [0..4, 0..0] {
            let op = test_operator(ScriptedTransport::new(vec![]));
            let err = op
                .write("no-stream.bin", (reader.clone(), range))
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);
        }

        let transport = StreamTransport::new(vec![]);
        let requests = transport.requests.clone();
        let op = stream_operator(default_stream_builder(), transport);

        // append and checksum fail before any HTTP request.
        assert_eq!(
            op.write_with("a.bin", (reader.clone(), 0..4))
                .append(true)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            op.write_with("a.bin", (reader.clone(), 0..4))
                .checksum(WriteChecksum::Any)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );

        // Block count > 50,000 fails before I/O.
        assert_eq!(
            op.write_with("too-many.bin", (reader.clone(), 0..50_001))
                .chunk(1)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::ConfigInvalid
        );

        // Single block > 4,000 MiB (without chunk or with chunk > 4,000 MiB) fails before I/O.
        assert_eq!(
            op.write_with(
                "too-large.bin",
                (reader.clone(), 0..(AZBLOB_WRITE_MAX_BLOCK_SIZE + 1))
            )
            .await
            .unwrap_err()
            .kind(),
            ErrorKind::ConfigInvalid
        );
        if let Ok(oversized_chunk) = usize::try_from(AZBLOB_WRITE_MAX_BLOCK_SIZE + 1) {
            assert_eq!(
                op.write_with(
                    "too-large-chunk.bin",
                    (reader.clone(), 0..(AZBLOB_WRITE_MAX_BLOCK_SIZE + 1))
                )
                .chunk(oversized_chunk)
                .await
                .unwrap_err()
                .kind(),
                ErrorKind::ConfigInvalid
            );

            // An explicit chunk > 4,000 MiB is allowed when total range size <= 4,000 MiB.
            let small_transport = StreamTransport::new(vec![
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
                StreamReply::Response(created().body(Bytes::new()).unwrap()),
            ]);
            let small_op = stream_operator(default_stream_builder(), small_transport);
            small_op
                .write_with("small-big-chunk.bin", (reader.clone(), 0..4))
                .chunk(oversized_chunk)
                .await?;
        }

        // Direct BlockWriter with checksum or resume_token rejects write_source before scheduling.
        let backend = default_stream_builder().build_backend()?;
        let source: Arc<dyn oio::ReadDyn> = Arc::new(SliceSource(b"0123456789"));
        let mut checksum_opts = options::WriteOptions::default();
        checksum_opts.checksum = Some(WriteChecksum::Fast);
        let (checksum_args, _) = OpWrite::from_options(&backend.capability(), checksum_opts)?;
        let mut writer = backend.write(op.context(), "raw-crc", checksum_args)?;
        assert_eq!(
            oio::Write::write_source(&mut writer, source.clone(), 0..4)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );

        let token_op = test_operator(ScriptedTransport::new(vec![
            created().body(Bytes::new()).unwrap(),
        ]));
        let mut token_writer = token_op.writer("seed").await?;
        token_writer.write("abcd").await?;
        token_writer.write("e").await?;
        let token = token_writer.resume_token()?.unwrap();
        let mut resume_opts = options::WriteOptions::default();
        resume_opts.resume_token = Some(token);
        let (resume_args, _) = OpWrite::from_options(&backend.capability(), resume_opts)?;
        let mut writer = backend.write(op.context(), "raw-resume", resume_args)?;
        assert_eq!(
            oio::Write::write_source(&mut writer, source.clone(), 0..4)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );

        // Direct write_source with a block exceeding 4,000 MiB returns ConfigInvalid before I/O.
        let mut writer = backend.write(op.context(), "raw-big", OpWrite::default())?;
        assert_eq!(
            oio::Write::write_source(&mut writer, source, 0..(AZBLOB_WRITE_MAX_BLOCK_SIZE + 1))
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::ConfigInvalid
        );

        assert!(requests.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn direct_write_source_filters_zero_length_blocks_and_validates_block_ids() -> Result<()>
    {
        let transport = StreamTransport::new(vec![
            StreamReply::Response(created().body(Bytes::new()).unwrap()),
            StreamReply::Response(created().body(Bytes::new()).unwrap()),
        ]);
        let requests = transport.requests.clone();
        let op = stream_operator(default_stream_builder(), transport);
        let backend = default_stream_builder().build_backend()?;
        let source: Arc<dyn oio::ReadDyn> = Arc::new(SliceSource(b"abcdef"));

        let mut writer = backend.write(op.context(), "mixed.bin", OpWrite::default())?;
        oio::Write::write_source(&mut writer, source.clone(), 1..5).await?;
        assert_eq!(
            oio::Write::resume_token(&writer).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        oio::Write::write_source(&mut writer, source.clone(), 5..5).await?;
        assert_eq!(
            oio::Write::resume_token(&writer).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        oio::Write::close(&mut writer).await?;

        {
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert!(recorded[0].streamed);
            assert_eq!(recorded[0].body, Bytes::from_static(b"bcde"));
            let xml = std::str::from_utf8(&recorded[1].body).unwrap();
            let parsed: crate::core::PutBlockListRequest = quick_xml::de::from_str(xml).unwrap();
            assert_eq!(parsed.latest.len(), 1);
        }

        // Empty-only write_source must also refuse resume_token instead of emitting a zero-byte checkpoint.
        let mut empty_writer = backend.write(op.context(), "empty-raw.bin", OpWrite::default())?;
        oio::Write::write_source(&mut empty_writer, source, 0..0).await?;
        assert_eq!(
            oio::Write::resume_token(&empty_writer).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        oio::Write::abort(&mut empty_writer).await?;

        // Invalid block ID on a zero-size block must still fail with ConfigInvalid.
        let raw_writer = AzblobWriter::new(
            backend.core.clone(),
            op.context().clone(),
            OpWrite::default(),
            "bad.bin".to_string(),
        );
        let err = oio::BlockWrite::complete_block(&raw_writer, &[("not-a-uuid".to_string(), 0)])
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        // Committing more than 50,000 non-empty blocks must fail before sending PutBlockList.
        let too_many: Vec<(String, u64)> = (0..=AZBLOB_WRITE_MAX_BLOCKS)
            .map(|_| (oio::BlockWrite::new_block_id(&raw_writer), 1))
            .collect();
        let err = oio::BlockWrite::complete_block(&raw_writer, &too_many)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        Ok(())
    }
}
