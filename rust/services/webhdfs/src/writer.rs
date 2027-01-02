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

use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Buf;
use http::{Response, StatusCode};
use uuid::Uuid;

use super::core::parse_error;
use super::core::{ErrorContext, WebhdfsCore, is_connection_refused, is_refused};
use crate::message::{BooleanResp, FileStatusWrapper};
use opendal_core::raw::oio;
use opendal_core::raw::*;
use opendal_core::*;

pub type WebhdfsWriters = TwoWays<
    WebhdfsBlockWriter,
    TwoWays<oio::AppendWriter<WebhdfsWriter>, oio::OneShotWriter<WebhdfsWriter>>,
>;

/// The error of an upload that may still change its file after the writer gave up on it.
///
/// A DataNode can handle a `CREATE` after a later one for the same path has finished, and
/// then replaces the complete file. So the writer rejects every write and close after such
/// an error, and concurrent blocks check for it before they send their data.
#[derive(Clone, Default)]
struct FailedUpload(Arc<OnceLock<Arc<Error>>>);

impl FailedUpload {
    fn check(&self) -> Result<()> {
        match self.0.get() {
            Some(err) => Err(upload_failed(err.clone())),
            None => Ok(()),
        }
    }

    /// Keep the first error and return it.
    fn set(&self, err: Error) -> Error {
        upload_failed(self.0.get_or_init(|| Arc::new(err)).clone())
    }
}

/// Marks the upload as failed if its future is dropped before the outcome is known.
struct PendingUpload<'a>(Option<&'a FailedUpload>);

impl Drop for PendingUpload<'_> {
    fn drop(&mut self) {
        if let Some(failed) = self.0 {
            failed.set(Error::new(
                ErrorKind::Unexpected,
                "the upload was canceled or timed out",
            ));
        }
    }
}

fn upload_failed(err: Arc<Error>) -> Error {
    Error::new(
        err.kind(),
        "an upload failed and may still change the file, so this writer does not send it again",
    )
    .set_source(err)
}

/// Notes when the transport starts to read the data of a source.
///
/// Before that, no server can have received any of it.
struct UploadSource<T> {
    inner: T,
    started: Arc<AtomicBool>,
}

impl oio::Read for UploadSource<Arc<dyn oio::ReadDyn>> {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (rp, inner) = self.inner.open(range).await?;
        let started = self.started.clone();
        Ok((rp, Box::new(UploadSource { inner, started })))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        self.started.store(true, Ordering::Relaxed);
        self.inner.read(range).await
    }
}

impl oio::ReadStream for UploadSource<Box<dyn oio::ReadStreamDyn>> {
    async fn read(&mut self) -> Result<Buffer> {
        self.started.store(true, Ordering::Relaxed);
        self.inner.read().await
    }
}

/// A [`oio::BlockWriter`] that stops for good once an upload has failed.
pub struct WebhdfsBlockWriter {
    inner: oio::BlockWriter<WebhdfsWriter>,
    failed_upload: FailedUpload,
}

impl WebhdfsBlockWriter {
    pub fn new(executor: Executor, writer: WebhdfsWriter, concurrent: usize) -> Self {
        Self {
            failed_upload: writer.failed_upload.clone(),
            inner: oio::BlockWriter::new(executor, writer, concurrent),
        }
    }

    /// A failed upload outranks any other result, such as the error of another block.
    fn finish<T>(&self, result: Result<T>) -> Result<T> {
        self.failed_upload.check().and(result)
    }
}

impl oio::Write for WebhdfsBlockWriter {
    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        self.inner.resume_token()
    }

    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.failed_upload.check()?;
        let result = self.inner.write(bs).await;
        self.finish(result)
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: Range<u64>,
    ) -> Result<()> {
        self.failed_upload.check()?;
        let result = self.inner.write_source(reader, range).await;
        self.finish(result)
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.failed_upload.check()?;
        let result = self.inner.close().await;
        self.finish(result)
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

/// Commit progress of a multi-block write.
///
/// `Concatenating`, `Deleting` and `Renaming` are entered before their request is
/// sent. A confirmed `CONCAT` or `DELETE` moves to the next phase, and a confirmed
/// `RENAME` ends the write. A refused `CONCAT` or `DELETE` returns to the previous
/// phase. After a lost reply or a dropped `close` future the phase stays, and a later
/// `close` must not go on from there.
///
/// `RenameFailed` is final. Another client may have created a directory at the target
/// since then, and a second `RENAME` would move the staged file into it and succeed.
#[derive(Clone)]
enum Phase {
    Staged,
    Concatenating,
    Concatenated,
    Deleting,
    Renaming,
    RenameFailed(Arc<Error>),
}

pub struct WebhdfsWriter {
    core: Arc<WebhdfsCore>,
    ctx: OperationContext,

    path: String,
    phase: Mutex<Phase>,
    failed_upload: FailedUpload,
}

impl WebhdfsWriter {
    pub fn new(core: Arc<WebhdfsCore>, ctx: OperationContext, path: String) -> Self {
        WebhdfsWriter {
            core,
            ctx,
            path,
            phase: Mutex::new(Phase::Staged),
            failed_upload: FailedUpload::default(),
        }
    }

    fn phase(&self) -> Phase {
        self.phase
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set_phase(&self, phase: Phase) {
        *self.phase.lock().unwrap_or_else(PoisonError::into_inner) = phase;
    }

    /// Tell the caller where the new data is once the target may be deleted.
    fn with_staged_data(&self, err: Error, staged: &str) -> Error {
        let hint = match self.phase() {
            Phase::Staged | Phase::Concatenating | Phase::Concatenated => return err,
            Phase::Deleting | Phase::RenameFailed(_) => {
                format!("{staged}; an existing target may have been deleted")
            }
            Phase::Renaming => format!("{staged}, unless it has already moved to the target"),
        };
        err.with_context("staged_data", hint)
    }

    /// Create a file with this content.
    async fn upload(&self, path: &str, size: u64, body: Buffer) -> Result<()> {
        let req = self
            .core
            .webhdfs_create_request(&self.ctx, path, Some(size), body)
            .await?;

        let upload = self.ctx.http_transport().send(req);
        self.finish_upload(upload, &AtomicBool::new(false)).await
    }

    /// Create a file from one source range without buffering it.
    async fn upload_source(
        &self,
        path: &str,
        reader: Arc<dyn oio::ReadDyn>,
        range: Range<u64>,
    ) -> Result<()> {
        // A direct write has no `WebhdfsBlockWriter` that checks this.
        self.failed_upload.check()?;
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;
        let req = self
            .core
            .webhdfs_create_request(&self.ctx, path, Some(size), Buffer::new())
            .await?;
        let uri = req.uri().clone();
        let build = |uri, _| {
            // The upload URL carries all credentials, so none are added here.
            let mut req = req.clone();
            *req.uri_mut() = uri;
            async move { Ok(req) }
        };
        let started = Arc::new(AtomicBool::new(false));
        let reader = Arc::new(UploadSource {
            inner: reader,
            started: started.clone(),
        });
        let upload = send_write_source(self.ctx.http_transport(), reader, range, uri, build);
        self.finish_upload(upload, &started).await
    }

    /// Send the data and classify the outcome.
    ///
    /// The error is only temporary if the failed attempt cannot change the file any more:
    /// it never reached a server, or the server has answered with a rejection by the NameNode.
    ///
    /// Once `started` is set, a refused connection can also come from the source, or from
    /// the target of a redirect after a first DataNode has read the data.
    async fn finish_upload(
        &self,
        upload: impl Future<Output = Result<Response<Buffer>>> + MaybeSend,
        started: &AtomicBool,
    ) -> Result<()> {
        // An earlier attempt or another block may have failed in the meantime.
        self.failed_upload.check()?;
        let mut pending = PendingUpload(Some(&self.failed_upload));
        let result = upload.await;
        pending.0 = None;

        let (err, repeatable) = match result {
            Ok(resp) => match resp.status() {
                StatusCode::CREATED | StatusCode::OK => return Ok(()),
                _ => {
                    let refused = is_refused(&resp);
                    let ctx = ErrorContext::new(ServiceOperation("Create"));
                    (parse_error(ctx, resp), refused)
                }
            },
            Err(err) => {
                let refused = !started.load(Ordering::Relaxed) && is_connection_refused(&err);
                (err, refused)
            }
        };
        Err(if repeatable {
            err
        } else {
            self.failed_upload.set(err)
        })
    }

    async fn commit(&self, staged: &str, sources: Vec<String>) -> Result<Metadata> {
        match self.phase() {
            Phase::Concatenating | Phase::Deleting | Phase::Renaming => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "cannot resume the commit because the outcome of its last request is unknown",
                ));
            }
            Phase::RenameFailed(err) => return Err(rename_failed(err)),
            Phase::Staged | Phase::Concatenated => {}
        }

        if let Phase::Staged = self.phase() {
            if !sources.is_empty() {
                self.set_phase(Phase::Concatenating);
                let resp = self.core.webhdfs_concat(&self.ctx, staged, sources).await?;
                if resp.status() != StatusCode::OK {
                    if is_refused(&resp) {
                        self.set_phase(Phase::Staged);
                    }
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("Concat")),
                        resp,
                    ));
                }
            }
            self.set_phase(Phase::Concatenated);
        }

        self.create_parent_dir().await?;

        self.set_phase(Phase::Deleting);
        let resp = self
            .core
            .webhdfs_delete(&self.ctx, &self.path, false)
            .await?;
        if resp.status() != StatusCode::OK {
            if is_refused(&resp) {
                self.set_phase(Phase::Concatenated);
            }
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("Delete")),
                resp,
            ));
        }

        self.set_phase(Phase::Renaming);
        let resp = self
            .core
            .webhdfs_rename_object(&self.ctx, staged, &self.path)
            .await?;
        if resp.status() != StatusCode::OK {
            let refused = is_refused(&resp);
            let err = parse_error(ErrorContext::new(ServiceOperation("Rename")), resp);
            return Err(if refused { self.fail_rename(err) } else { err });
        }
        let resp = serde_json::from_reader::<_, BooleanResp>(resp.into_body().reader())
            .map_err(new_json_deserialize_error)?;
        if !resp.boolean {
            return Err(self.fail_rename(Error::new(
                ErrorKind::Unexpected,
                "webhdfs rename object failed",
            )));
        }
        Ok(MetadataBuilder::unknown().build())
    }

    /// Keep the error, so that every later `close` returns it without sending a request.
    fn fail_rename(&self, err: Error) -> Error {
        let err = Arc::new(err.set_permanent());
        self.set_phase(Phase::RenameFailed(err.clone()));
        rename_failed(err)
    }

    /// Ensure the parent directory exists before deleting the target or renaming,
    /// because WebHDFS op=RENAME does not auto-create parent directories.
    async fn create_parent_dir(&self) -> Result<()> {
        let parent = get_parent(&self.path);
        if parent == "/" {
            return Ok(());
        }
        let resp = self.core.webhdfs_create_dir(&self.ctx, parent).await?;
        match resp.status() {
            StatusCode::CREATED | StatusCode::OK => {
                let bs = resp.into_body();
                let resp = serde_json::from_reader::<_, BooleanResp>(bs.reader())
                    .map_err(new_json_deserialize_error)?;
                if !resp.boolean {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "webhdfs create parent dir failed",
                    ));
                }
                Ok(())
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("Mkdirs")),
                resp,
            )),
        }
    }
}

fn rename_failed(err: Arc<Error>) -> Error {
    Error::new(
        err.kind(),
        "the staged file was not renamed to the target, and this writer cannot try again",
    )
    .set_source(err)
}

fn block_path(dir: &str, id: &str) -> Result<String> {
    let id = Uuid::try_parse(id)
        .map_err(|_| Error::new(ErrorKind::ConfigInvalid, "invalid WebHDFS block ID"))?;
    Ok(format!("{dir}{id}"))
}

impl oio::BlockWrite for WebhdfsWriter {
    fn new_block_id(&self) -> String {
        Uuid::new_v4().to_string()
    }

    async fn write_once(&self, size: u64, body: Buffer) -> Result<Metadata> {
        self.upload(&self.path, size, body).await?;
        Ok(MetadataBuilder::unknown().build())
    }

    async fn write_block(&self, block_id: &str, size: u64, body: Buffer) -> Result<()> {
        let Some(ref atomic_write_dir) = self.core.atomic_write_dir else {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "write multi is not supported when atomic is not set",
            ));
        };
        self.upload(&block_path(atomic_write_dir, block_id)?, size, body)
            .await
    }

    fn can_write_source(&self) -> bool {
        self.core.atomic_write_dir.is_some()
    }

    async fn write_block_source(
        &self,
        block_id: &str,
        reader: Arc<dyn oio::ReadDyn>,
        range: Range<u64>,
    ) -> Result<()> {
        let Some(ref atomic_write_dir) = self.core.atomic_write_dir else {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "write multi is not supported when atomic is not set",
            ));
        };
        self.upload_source(&block_path(atomic_write_dir, block_id)?, reader, range)
            .await
    }

    async fn complete_block(&self, blocks: &[(String, u64)]) -> Result<Metadata> {
        let Some(ref atomic_write_dir) = self.core.atomic_write_dir else {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "write multi is not supported when atomic is not set",
            ));
        };
        let Some(((first, _), rest)) = blocks.split_first() else {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "empty WebHDFS block list",
            ));
        };
        let staged = block_path(atomic_write_dir, first)?;
        let sources = rest
            .iter()
            .map(|(id, _)| block_path(atomic_write_dir, id))
            .collect::<Result<Vec<_>>>()?;

        self.commit(&staged, sources).await.map_err(|err| {
            let unknown = matches!(
                self.phase(),
                Phase::Concatenating | Phase::Deleting | Phase::Renaming
            );
            let stop = unknown && err.is_temporary();
            self.with_staged_data(err.with_persistent(stop), &staged)
        })
    }

    async fn abort_block(&self, blocks: &[(String, u64)]) -> Result<()> {
        let Some(ref atomic_write_dir) = self.core.atomic_write_dir else {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "write multi is not supported when atomic is not set",
            ));
        };
        if let (Phase::Deleting | Phase::Renaming | Phase::RenameFailed(_), Some((first, _))) =
            (self.phase(), blocks.first())
        {
            let err = Error::new(
                ErrorKind::Unsupported,
                "cannot abort after the target may have been deleted",
            );
            return Err(self.with_staged_data(err, &block_path(atomic_write_dir, first)?));
        }
        for (block_id, _) in blocks {
            let resp = self
                .core
                .webhdfs_delete(&self.ctx, &block_path(atomic_write_dir, block_id)?, false)
                .await?;
            match resp.status() {
                StatusCode::OK => {}
                _ => {
                    return Err(parse_error(
                        ErrorContext::new(ServiceOperation("Delete")),
                        resp,
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Writes reader input straight to the target when there is no `atomic_write_dir`.
impl oio::OneShotWrite for WebhdfsWriter {
    async fn write_once(&self, bs: Buffer) -> Result<Metadata> {
        oio::BlockWrite::write_once(self, bs.len() as u64, bs).await
    }

    async fn write_once_source(
        &self,
        reader: Arc<dyn oio::ReadDyn>,
        range: Range<u64>,
    ) -> Result<Metadata> {
        self.upload_source(&self.path, reader, range).await?;
        Ok(MetadataBuilder::unknown().build())
    }
}

impl oio::AppendWrite for WebhdfsWriter {
    async fn offset(&self) -> Result<u64> {
        let resp = self
            .core
            .webhdfs_get_file_status(&self.ctx, &self.path)
            .await?;

        let status = resp.status();
        match status {
            StatusCode::OK => {
                let bs = resp.into_body();
                let file_status = serde_json::from_reader::<_, FileStatusWrapper>(bs.reader())
                    .map_err(new_json_deserialize_error)?
                    .file_status;

                Ok(file_status.length)
            }
            StatusCode::NOT_FOUND => {
                let resp = self
                    .core
                    .webhdfs_create_object(&self.ctx, &self.path, None, Buffer::new())
                    .await?;

                let status = resp.status();
                match status {
                    StatusCode::CREATED | StatusCode::OK => Ok(0),
                    _ => Err(parse_error(
                        ErrorContext::new(ServiceOperation("Create")),
                        resp,
                    )),
                }
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetFileStatus")),
                resp,
            )),
        }
    }

    async fn append(&self, _offset: u64, size: u64, body: Buffer) -> Result<Metadata> {
        let resp = self
            .core
            .webhdfs_append(&self.ctx, &self.path, size, body)
            .await?;

        let status = resp.status();
        match status {
            StatusCode::OK => Ok(MetadataBuilder::unknown().build()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("Append")),
                resp,
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashSet, VecDeque};
    use std::io;
    use std::time::Duration;

    use asyncband::once::OnceCell;
    use http::Request;
    use oio::{BlockWrite, ReadStream};
    use opendal_executor_tokio::TokioExecutor;
    use opendal_layer_retry::RetryLayer;

    use super::*;

    type RecordedRequests = Arc<Mutex<Vec<(String, String)>>>;

    enum Reply {
        Response(Response<Buffer>),
        /// The transport fails, so the caller cannot tell whether the server acted.
        Lost,
        /// The transport fails with this error.
        Failed(Error),
        /// The request stays in flight until the caller drops it.
        Pending,
        /// Arrives once an upload has been answered.
        AfterUpload(Response<Buffer>),
    }

    fn connection_refused() -> Error {
        let err = io::Error::from(io::ErrorKind::ConnectionRefused);
        let err = anyhow::Error::new(err).context("tcp connect error");
        Error::new(ErrorKind::Unexpected, "send http request")
            .set_source(err)
            .set_temporary()
    }

    fn lost() -> Error {
        Error::new(ErrorKind::Unexpected, "reply lost").set_temporary()
    }

    impl From<Response<Buffer>> for Reply {
        fn from(resp: Response<Buffer>) -> Self {
            Reply::Response(resp)
        }
    }

    struct SequenceTransport {
        requests: RecordedRequests,
        responses: Mutex<VecDeque<Reply>>,
    }

    impl SequenceTransport {
        fn new(responses: Vec<Reply>) -> (Self, RecordedRequests) {
            let requests = Arc::new(Mutex::new(Vec::new()));
            (
                Self {
                    requests: requests.clone(),
                    responses: Mutex::new(VecDeque::from(responses)),
                },
                requests,
            )
        }
    }

    impl HttpTransport for SequenceTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.requests
                .lock()
                .unwrap()
                .push((req.method().to_string(), req.uri().to_string()));
            let resp = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected request in SequenceTransport");
            let resp = match resp {
                Reply::Response(resp) | Reply::AfterUpload(resp) => resp,
                Reply::Lost => return Err(lost()),
                Reply::Failed(err) => return Err(err),
                Reply::Pending => std::future::pending().await,
            };
            let (parts, body) = resp.into_parts();
            Ok(Response::from_parts(parts, HttpBody::from_buffer(body)))
        }
    }

    fn writer_with_responses(
        path: &str,
        responses: Vec<impl Into<Reply>>,
    ) -> (WebhdfsWriter, RecordedRequests) {
        let (transport, requests) =
            SequenceTransport::new(responses.into_iter().map(Into::into).collect());
        (writer_with_transport(path, transport), requests)
    }

    fn writer_with_transport(path: &str, transport: impl HttpTransport) -> WebhdfsWriter {
        let core = Arc::new(WebhdfsCore {
            info: ServiceInfo::new("webhdfs", "/", ""),
            capability: Capability::new()
                .with_write(true)
                .with_write_can_multi(true),
            root: "/".to_string(),
            endpoint: "http://127.0.0.1:9870".to_string(),
            user_name: None,
            delegation: None,
            root_checker: OnceCell::new(),
            atomic_write_dir: Some(".opendal_tmp/".to_string()),
            disable_list_batch: false,
        });
        let ctx = OperationContext::default().with_http_transport(HttpTransporter::new(transport));
        WebhdfsWriter::new(core, ctx, path.to_string())
    }

    #[tokio::test]
    async fn abort_deletes_only_the_staged_block_paths() -> Result<()> {
        let (writer, requests) = writer_with_responses(
            "dest",
            vec![Response::new(Buffer::new()), Response::new(Buffer::new())],
        );
        let blocks = [(writer.new_block_id(), 2), (writer.new_block_id(), 1)];
        assert_ne!(blocks[0].0, blocks[1].0);
        writer.abort_block(&blocks).await?;
        let captured = requests.lock().unwrap();
        assert_eq!(captured.len(), 2);
        for (id, _) in blocks {
            assert!(captured.contains(&(
                "DELETE".into(),
                format!(
                    "http://127.0.0.1:9870/webhdfs/v1/.opendal_tmp/{id}?op=DELETE&recursive=false"
                )
            )));
        }
        Ok(())
    }

    #[tokio::test]
    async fn reject_non_uuid_staging_paths_before_io() {
        let (writer, requests) = writer_with_responses("dest", Vec::<Reply>::new());
        let invalid = "../other";
        let blocks = [(invalid.to_owned(), 1)];
        for err in [
            writer
                .write_block(invalid, 1, Buffer::from("a"))
                .await
                .unwrap_err(),
            writer.complete_block(&blocks).await.unwrap_err(),
            writer.abort_block(&blocks).await.unwrap_err(),
        ] {
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
        assert!(requests.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn complete_block_creates_parent_dir_and_checks_rename_boolean() -> Result<()> {
        let block1 = Uuid::new_v4();
        let block2 = Uuid::new_v4();

        let (writer, requests) = writer_with_responses(
            "sub/dir/file.bin",
            vec![
                // CONCAT
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::new())
                    .unwrap(),
                // MKDIRS for sub/dir/
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::from(r#"{"boolean":true}"#))
                    .unwrap(),
                // DELETE existing target (returns false when absent)
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::from(r#"{"boolean":false}"#))
                    .unwrap(),
                // RENAME
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::from(r#"{"boolean":true}"#))
                    .unwrap(),
            ],
        );

        writer
            .complete_block(&[(block1.to_string(), 1), (block2.to_string(), 1)])
            .await?;

        let captured = requests.lock().unwrap();
        assert_eq!(captured.len(), 4);
        assert!(captured[0].1.contains("op=CONCAT"));
        assert!(captured[0].1.contains(&block1.to_string()));
        assert!(captured[0].1.contains(&block2.to_string()));
        assert_eq!(
            captured[1],
            (
                "PUT".to_string(),
                "http://127.0.0.1:9870/webhdfs/v1/sub/dir/?op=MKDIRS&overwrite=true&noredirect=true"
                    .to_string()
            )
        );
        assert!(captured[2].1.contains("op=DELETE"));
        assert!(captured[3].1.contains("op=RENAME"));
        assert!(captured[3].1.contains(&block1.to_string()));

        Ok(())
    }

    #[tokio::test]
    async fn complete_block_returns_error_when_rename_returns_false() {
        let block1 = Uuid::new_v4();

        let (writer, requests) = writer_with_responses(
            "sub/dir/file.bin",
            vec![
                // MKDIRS
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::from(r#"{"boolean":true}"#))
                    .unwrap(),
                // DELETE
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::from(r#"{"boolean":true}"#))
                    .unwrap(),
                // RENAME returns HTTP 200 OK with {"boolean": false}
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::from(r#"{"boolean":false}"#))
                    .unwrap(),
            ],
        );

        let err = writer
            .complete_block(&[(block1.to_string(), 1)])
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(requests.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn complete_block_aborts_before_delete_when_parent_mkdir_fails() {
        let block1 = Uuid::new_v4();

        let (writer, requests) = writer_with_responses(
            "sub/dir/file.bin",
            vec![
                // MKDIRS fails with ParentNotDirectoryException
                Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .body(Buffer::from(
                        r#"{"RemoteException":{"exception":"ParentNotDirectoryException","javaClassName":"org.apache.hadoop.fs.ParentNotDirectoryException","message":"Parent path is not a directory"}}"#,
                    ))
                    .unwrap(),
            ],
        );

        let err = writer
            .complete_block(&[(block1.to_string(), 1)])
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory);
        // Must not call DELETE when parent directory creation failed.
        let captured = requests.lock().unwrap();
        assert_eq!(captured.len(), 1);
        assert!(captured[0].1.contains("op=MKDIRS"));
    }

    #[tokio::test]
    async fn complete_block_skips_mkdir_for_root_level_file() -> Result<()> {
        let block1 = Uuid::new_v4();

        let (writer, requests) = writer_with_responses(
            "file.bin",
            vec![
                // DELETE
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::from(r#"{"boolean":false}"#))
                    .unwrap(),
                // RENAME
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Buffer::from(r#"{"boolean":true}"#))
                    .unwrap(),
            ],
        );

        writer.complete_block(&[(block1.to_string(), 1)]).await?;

        let captured = requests.lock().unwrap();
        assert_eq!(captured.len(), 2);
        assert!(captured[0].1.contains("op=DELETE"));
        assert!(captured[1].1.contains("op=RENAME"));

        Ok(())
    }

    fn reply(status: StatusCode, body: &'static str) -> Reply {
        Response::builder()
            .status(status)
            .body(Buffer::from(body))
            .unwrap()
            .into()
    }

    fn done() -> Reply {
        reply(StatusCode::OK, r#"{"boolean":true}"#)
    }

    fn safe_mode() -> Reply {
        reply(
            StatusCode::FORBIDDEN,
            r#"{"RemoteException":{"exception":"SafeModeException","javaClassName":"org.apache.hadoop.hdfs.server.namenode.SafeModeException","message":"Name node is in safe mode."}}"#,
        )
    }

    /// Complete the blocks, or drop the future if its request never finishes.
    async fn complete(
        writer: &WebhdfsWriter,
        blocks: &[(String, u64)],
    ) -> Option<Result<Metadata>> {
        tokio::select! {
            biased;
            result = writer.complete_block(blocks) => Some(result),
            () = tokio::task::yield_now() => None,
        }
    }

    fn two_blocks(writer: &WebhdfsWriter) -> [(String, u64); 2] {
        [(writer.new_block_id(), 1), (writer.new_block_id(), 1)]
    }

    fn assert_names_staged_file(err: &Error, blocks: &[(String, u64)]) {
        let expected = format!("staged_data: .opendal_tmp/{}", blocks[0].0);
        assert!(err.to_string().contains(&expected), "{err}");
    }

    fn sent(requests: &RecordedRequests) -> Vec<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .map(|(_, uri)| {
                let (_, op) = uri.split_once("op=").unwrap();
                op.split('&').next().unwrap().to_string()
            })
            .collect()
    }

    #[tokio::test]
    async fn failed_rename_is_final_and_keeps_the_staged_file() {
        for (rejection, kind, reason) in [
            (
                reply(StatusCode::OK, r#"{"boolean":false}"#),
                ErrorKind::Unexpected,
                "webhdfs rename object failed",
            ),
            (
                safe_mode(),
                ErrorKind::Unexpected,
                "Name node is in safe mode",
            ),
            // HttpFS reports NameNode rejections as 500 and drops this exception class.
            (
                reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"RemoteException":{"message":"Cannot rename /a. Name node is in safe mode.","exception":"RemoteException","javaClassName":"org.apache.hadoop.ipc.RemoteException"}}"#,
                ),
                ErrorKind::Unexpected,
                "Name node is in safe mode",
            ),
            (
                reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"RemoteException":{"exception":"DSQuotaExceededException","javaClassName":"org.apache.hadoop.hdfs.protocol.DSQuotaExceededException","message":"quota exceeded"}}"#,
                ),
                ErrorKind::Unexpected,
                "quota exceeded",
            ),
            (
                reply(
                    StatusCode::FORBIDDEN,
                    r#"{"RemoteException":{"exception":"AccessControlException","javaClassName":"org.apache.hadoop.security.AccessControlException","message":"Permission denied"}}"#,
                ),
                ErrorKind::PermissionDenied,
                "Permission denied",
            ),
        ] {
            // The last reply accepts a second RENAME, as HDFS does when the target has
            // become a directory. It must stay unused.
            let (writer, requests) =
                writer_with_responses("dest", vec![done(), done(), rejection, done()]);
            let blocks = two_blocks(&writer);

            let first = writer.complete_block(&blocks).await.unwrap_err();
            assert_eq!(first.kind(), kind);
            assert!(!first.is_temporary(), "{first}");
            assert!(first.to_string().contains(reason), "{first}");
            assert_names_staged_file(&first, &blocks);

            let second = writer.complete_block(&blocks).await.unwrap_err();
            assert_eq!(second.kind(), kind);
            assert!(!second.is_temporary(), "{second}");
            assert_eq!(second.to_string(), first.to_string());

            let err = writer.abort_block(&blocks).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);
            assert_names_staged_file(&err, &blocks);

            assert_eq!(sent(&requests), ["CONCAT", "DELETE", "RENAME"]);
        }
    }

    #[tokio::test]
    async fn unknown_concat_outcome_stops_before_delete() -> Result<()> {
        for unknown in [
            Reply::Lost,
            Reply::Pending,
            reply(StatusCode::SERVICE_UNAVAILABLE, ""),
        ] {
            let (writer, requests) = writer_with_responses("dest", vec![unknown, done(), done()]);
            let blocks = two_blocks(&writer);

            if let Some(result) = complete(&writer, &blocks).await {
                assert!(!result.unwrap_err().is_temporary());
            }
            let err = writer.complete_block(&blocks).await.unwrap_err();
            assert!(!err.is_temporary(), "{err}");
            assert_eq!(sent(&requests), ["CONCAT"]);

            // The target is untouched, so abort still removes the staged blocks.
            writer.abort_block(&blocks).await?;
            assert_eq!(sent(&requests), ["CONCAT", "DELETE", "DELETE"]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn unknown_delete_or_rename_outcome_is_not_repeated_or_aborted() {
        for confirmed in [1, 2] {
            for unknown in [
                Reply::Lost,
                Reply::Pending,
                reply(StatusCode::SERVICE_UNAVAILABLE, ""),
                // A router can report this after losing the reply of the active NameNode.
                reply(
                    StatusCode::FORBIDDEN,
                    r#"{"RemoteException":{"exception":"StandbyException","javaClassName":"org.apache.hadoop.ipc.StandbyException","message":"No namenode available"}}"#,
                ),
                reply(
                    StatusCode::FORBIDDEN,
                    r#"{"RemoteException":{"exception":"StandbyException","javaClassName":"org.apache.hadoop.ipc.StandbyException","message":"Name node is in safe mode."}}"#,
                ),
                // A gateway status does not tell whether an earlier attempt was applied.
                reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    r#"{"RemoteException":{"exception":"SafeModeException","javaClassName":"org.apache.hadoop.hdfs.server.namenode.SafeModeException","message":"Name node is in safe mode."}}"#,
                ),
                // HttpFS lost its own connection to the NameNode.
                reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"RemoteException":{"exception":"SocketException","javaClassName":"java.net.SocketException","message":"Connection reset"}}"#,
                ),
            ] {
                let mut replies: Vec<Reply> = (0..confirmed).map(|_| done()).collect();
                replies.push(unknown);
                let (writer, requests) = writer_with_responses("dest", replies);
                let blocks = two_blocks(&writer);
                let expected = &["CONCAT", "DELETE", "RENAME"][..=confirmed];

                if let Some(result) = complete(&writer, &blocks).await {
                    let err = result.unwrap_err();
                    assert!(!err.is_temporary(), "{err}");
                    assert_names_staged_file(&err, &blocks);
                }
                let err = writer.complete_block(&blocks).await.unwrap_err();
                assert!(!err.is_temporary(), "{err}");
                assert_names_staged_file(&err, &blocks);

                let may_have_moved = err.to_string().contains("unless it has already moved");
                assert_eq!(may_have_moved, confirmed == 2, "{err}");

                let err = writer.abort_block(&blocks).await.unwrap_err();
                assert_eq!(err.kind(), ErrorKind::Unsupported);
                assert_eq!(sent(&requests), expected);
            }
        }
    }

    #[tokio::test]
    async fn refused_delete_can_be_retried_or_aborted() -> Result<()> {
        let refused = || {
            writer_with_responses(
                "dir/dest",
                vec![done(), done(), safe_mode(), done(), done(), done()],
            )
        };

        let (writer, requests) = refused();
        let blocks = two_blocks(&writer);
        let err = writer.complete_block(&blocks).await.unwrap_err();
        assert!(err.is_temporary(), "{err}");
        writer.complete_block(&blocks).await?;
        assert_eq!(
            sent(&requests),
            ["CONCAT", "MKDIRS", "DELETE", "MKDIRS", "DELETE", "RENAME"]
        );

        let (writer, requests) = refused();
        let blocks = two_blocks(&writer);
        writer.complete_block(&blocks).await.unwrap_err();
        writer.abort_block(&blocks).await?;
        assert_eq!(
            sent(&requests),
            ["CONCAT", "MKDIRS", "DELETE", "DELETE", "DELETE"]
        );
        Ok(())
    }

    /// Answers the NameNode requests with success and scripts the uploads to the DataNode.
    struct UploadTransport {
        locations: Mutex<VecDeque<Reply>>,
        uploads: Mutex<VecDeque<Reply>>,
        /// Every request as `op path`, with uploads as `UPLOAD path`.
        requests: Arc<Mutex<Vec<String>>>,
    }

    impl HttpTransport for UploadTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let path = req.uri().path().trim_start_matches("/webhdfs/v1/");
            let (op, scripted) = if req.uri().host() == Some("datanode") {
                ("UPLOAD", self.uploads.lock().unwrap().pop_front())
            } else {
                let query = req.uri().query().unwrap();
                let op = query.split('&').next().unwrap().trim_start_matches("op=");
                let scripted = match op {
                    "CREATE" => self.locations.lock().unwrap().pop_front(),
                    _ => None,
                };
                (op, scripted)
            };
            let record = |v| self.requests.lock().unwrap().push(v);
            record(format!("{op} {path}"));
            if op == "UPLOAD" {
                let data = String::from_utf8(req.body().to_vec()).unwrap();
                record(format!("DATA {data}"));
            }
            let location = format!(r#"{{"Location":"http://datanode/webhdfs/v1/{path}"}}"#);
            let resp = match scripted {
                Some(Reply::Response(resp)) => resp,
                Some(Reply::Failed(err)) => return Err(err),
                Some(Reply::Lost) => return Err(lost()),
                Some(Reply::Pending) => std::future::pending().await,
                Some(Reply::AfterUpload(resp)) => {
                    while requests_of(&self.requests, "UPLOAD").is_empty() {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    resp
                }
                None if op == "CREATE" => Response::new(Buffer::from(location)),
                None => Response::new(Buffer::from(r#"{"boolean":true}"#)),
            };
            let (parts, body) = resp.into_parts();
            Ok(Response::from_parts(parts, HttpBody::from_buffer(body)))
        }
    }

    /// How the data reaches HDFS: straight to the target, or staged by one or two tasks.
    const LAYOUTS: [(bool, usize); 3] = [(false, 1), (true, 1), (true, 2)];

    /// A writer with retries that holds `data`, and the requests it sends. Two blocks if staged.
    async fn upload_writer(
        (staged, concurrent): (bool, usize),
        locations: Vec<Reply>,
        uploads: Vec<Reply>,
    ) -> Result<(Writer, Arc<Mutex<Vec<String>>>)> {
        let executor = Executor::with(TokioExecutor::default());
        let (op, requests) = upload_operator(staged, locations, uploads, executor)?;
        let op = op.layer(RetryLayer::new().with_min_delay(Duration::from_millis(1)));
        let writer = op.writer_with("dest").concurrent(concurrent);
        let writer = if staged { writer.chunk(4) } else { writer };
        Ok((writer.await?, requests))
    }

    fn upload_operator(
        staged: bool,
        locations: Vec<Reply>,
        uploads: Vec<Reply>,
        executor: Executor,
    ) -> Result<(Operator, Arc<Mutex<Vec<String>>>)> {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let transport = UploadTransport {
            locations: Mutex::new(locations.into()),
            uploads: Mutex::new(uploads.into()),
            requests: requests.clone(),
        };
        let mut builder = crate::Webhdfs::default().endpoint("http://namenode");
        if staged {
            builder = builder.atomic_write_dir("tmp/");
        }
        let ctx = OperationContext::new()
            .with_http_transport(HttpTransporter::new(transport))
            .with_executor(executor);
        Ok((Operator::new(builder)?.with_context(ctx), requests))
    }

    async fn write_all(writer: &mut Writer) -> Result<Metadata> {
        writer.write("data").await?;
        writer.close().await
    }

    async fn write_two_blocks(writer: &mut Writer) -> Result<Metadata> {
        writer.write("dataDATA").await?;
        writer.close().await
    }

    fn requests_of(requests: &Arc<Mutex<Vec<String>>>, op: &str) -> Vec<String> {
        let prefix = format!("{op} ");
        let requests = requests.lock().unwrap();
        let paths = requests.iter().filter_map(|v| v.strip_prefix(&prefix));
        paths.map(str::to_string).collect()
    }

    /// Neither a path nor its data went to a DataNode twice, and nothing was committed.
    fn assert_sent_once(requests: &Arc<Mutex<Vec<String>>>) {
        for op in ["UPLOAD", "DATA"] {
            let sent = requests_of(requests, op);
            let mut unique = sent.clone();
            unique.sort();
            unique.dedup();
            assert_eq!(unique.len(), sent.len(), "{sent:?}");
            assert!(!sent.is_empty());
        }
        assert!(requests_of(requests, "CONCAT").is_empty());
        assert!(!requests_of(requests, "DELETE").contains(&"dest".to_string()));
    }

    #[tokio::test]
    async fn upload_with_unknown_outcome_is_final() -> Result<()> {
        let failures: [fn() -> Reply; 5] = [
            || Reply::Lost,
            // A gateway status does not tell whether the DataNode got the request.
            || reply(StatusCode::SERVICE_UNAVAILABLE, ""),
            || reply(StatusCode::GATEWAY_TIMEOUT, ""),
            || {
                reply(
                    StatusCode::FORBIDDEN,
                    r#"{"RemoteException":{"exception":"StandbyException","javaClassName":"org.apache.hadoop.ipc.StandbyException","message":"Operation category WRITE is not supported in state standby"}}"#,
                )
            },
            // HttpFS lost its own connection to the NameNode.
            || {
                reply(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"RemoteException":{"exception":"SocketException","javaClassName":"java.net.SocketException","message":"Connection reset"}}"#,
                )
            },
        ];
        for layout in LAYOUTS {
            for failure in failures {
                let (mut writer, requests) = upload_writer(layout, vec![], vec![failure()]).await?;
                let first = if layout.0 {
                    write_two_blocks(&mut writer).await.unwrap_err()
                } else {
                    write_all(&mut writer).await.unwrap_err()
                };
                assert!(!first.is_temporary(), "{first}");

                let second = writer.close().await.unwrap_err();
                assert!(!second.is_temporary(), "{second}");
                assert_eq!(second.to_string(), first.to_string());
                assert_sent_once(&requests);

                // Abort still removes what the failed upload may have left behind.
                writer.abort().await?;
                if layout.0 {
                    let deleted = requests_of(&requests, "DELETE");
                    for staged in requests_of(&requests, "UPLOAD") {
                        assert!(deleted.contains(&staged), "{staged} {deleted:?}");
                    }
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn close_after_a_partly_accepted_write_does_not_send_again() -> Result<()> {
        let (mut writer, requests) = upload_writer((true, 1), vec![], vec![Reply::Lost]).await?;
        // The first upload fails while `write` still holds the last of the three blocks.
        let err = writer.write("dataDATAlast").await.unwrap_err();
        assert!(!err.is_temporary(), "{err}");
        for _ in 0..2 {
            let err = writer.close().await.unwrap_err();
            assert!(!err.is_temporary(), "{err}");
        }
        assert_eq!(requests_of(&requests, "UPLOAD").len(), 1);
        assert_sent_once(&requests);
        Ok(())
    }

    #[tokio::test]
    async fn canceled_upload_is_not_sent_again() -> Result<()> {
        // Concurrent uploads run in their own tasks, which survive a dropped future.
        for layout in [(false, 1), (true, 1)] {
            let (mut writer, requests) =
                upload_writer(layout, vec![], vec![Reply::Pending]).await?;
            let write = async {
                if layout.0 {
                    write_two_blocks(&mut writer).await
                } else {
                    write_all(&mut writer).await
                }
            };
            let result = tokio::time::timeout(Duration::from_millis(50), write).await;
            assert!(result.is_err());

            let first = writer.close().await.unwrap_err();
            assert!(!first.is_temporary(), "{first}");
            assert!(first.to_string().contains("canceled"), "{first}");
            let second = writer.close().await.unwrap_err();
            assert_eq!(second.to_string(), first.to_string());
            assert_sent_once(&requests);
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_upload_outranks_other_errors() -> Result<()> {
        // The first block is rejected after the upload of the second one got lost.
        let rejected = Response::builder().status(StatusCode::BAD_REQUEST);
        let rejected = Reply::AfterUpload(rejected.body(Buffer::new()).unwrap());
        let (mut writer, requests) =
            upload_writer((true, 2), vec![rejected], vec![Reply::Lost]).await?;

        let first = write_two_blocks(&mut writer).await.unwrap_err();
        let second = writer.close().await.unwrap_err();
        assert_eq!(second.to_string(), first.to_string());
        assert_sent_once(&requests);
        Ok(())
    }

    #[tokio::test]
    async fn no_upload_starts_after_another_one_failed() {
        let location = Response::new(Buffer::from(r#"{"Location":"http://datanode/"}"#));
        let (writer, requests) = writer_with_responses("dest", vec![location]);
        writer.failed_upload.set(lost());
        let block = writer.new_block_id();
        let data = Buffer::from("a");
        let err = writer.write_block(&block, 1, data).await.unwrap_err();
        assert!(!err.is_temporary(), "{err}");
        assert_eq!(sent(&requests), ["CREATE"]);
    }

    #[tokio::test]
    async fn upload_that_cannot_arrive_later_is_retried() -> Result<()> {
        for layout in LAYOUTS {
            for (locations, uploads) in [
                // The NameNode only names a DataNode, so any failure is safe to repeat.
                (vec![Reply::Lost], vec![]),
                (vec![reply(StatusCode::SERVICE_UNAVAILABLE, "")], vec![]),
                (vec![], vec![safe_mode()]),
                (
                    vec![],
                    vec![reply(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"RemoteException":{"message":"Cannot create file/dest. Name node is in safe mode.","exception":"RemoteException","javaClassName":"org.apache.hadoop.ipc.RemoteException"}}"#,
                    )],
                ),
                (vec![], vec![Reply::Failed(connection_refused())]),
            ] {
                let failed_uploads = uploads.len();
                let (mut writer, requests) = upload_writer(layout, locations, uploads).await?;
                let blocks = if layout.0 {
                    write_two_blocks(&mut writer).await?;
                    2
                } else {
                    write_all(&mut writer).await?;
                    1
                };
                assert_eq!(requests_of(&requests, "CREATE").len(), blocks + 1);
                assert_eq!(
                    requests_of(&requests, "UPLOAD").len(),
                    blocks + failed_uploads
                );
            }
        }
        Ok(())
    }

    enum Upload {
        Status(StatusCode),
        /// Redirect to another DataNode.
        Redirect(StatusCode, &'static str),
        /// HDFS rejects the upload.
        Refused(Response<Buffer>),
        /// Break the connection after the first bytes.
        Broken,
        /// Refuse the connection, so that no byte of the body is read.
        Unreachable,
    }

    /// Opens, but then the server of the source is down.
    struct SourceDown;

    impl oio::Read for SourceDown {
        async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            Ok((RpRead::default(), Box::new(SourceDown)))
        }

        async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
            panic!("an upload must stream")
        }
    }

    impl oio::ReadStream for SourceDown {
        async fn read(&mut self) -> Result<Buffer> {
            Err(connection_refused())
        }
    }

    #[derive(Default)]
    struct Recorded {
        /// Every request as `op path`.
        requests: Vec<String>,
        uploads: Vec<(String, Vec<u8>)>,
    }

    /// Answers metadata requests with success and scripts the data uploads.
    struct StreamTransport {
        uploads: Mutex<VecDeque<Upload>>,
        recorded: Arc<Mutex<Recorded>>,
    }

    impl HttpTransport for StreamTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            assert_ne!(req.uri().host(), Some("datanode"), "upload must stream");
            let path = req.uri().path().trim_start_matches("/webhdfs/v1/");
            let query = req.uri().query().unwrap();
            let op = query.split('&').next().unwrap().trim_start_matches("op=");
            let param = |name| query.split('&').find_map(|v| v.strip_prefix(name));
            let request = match op {
                "CREATE" => {
                    assert_eq!(param("overwrite="), Some("true"));
                    assert_eq!(param("noredirect="), Some("true"));
                    format!("{op} {path}")
                }
                "CONCAT" => format!("{op} {path} {}", param("sources=").unwrap()),
                "RENAME" => format!("{op} {path} {}", param("destination=").unwrap()),
                _ => format!("{op} {path}"),
            };
            self.recorded.lock().unwrap().requests.push(request);
            let body = match op {
                "CREATE" => format!(r#"{{"Location":"http://datanode/{path}?token=a%2Fb"}}"#),
                _ => r#"{"boolean":true}"#.to_string(),
            };
            Ok(Response::new(HttpBody::from_buffer(Buffer::from(body))))
        }

        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let (parts, mut body) = req.into_parts();
            assert_eq!(parts.method, "PUT");
            let token = match parts.uri.host() {
                Some("datanode") => "token=a%2Fb",
                _ => "token=c",
            };
            assert_eq!(parts.uri.query(), Some(token));
            assert_eq!(
                parts.headers[http::header::CONTENT_LENGTH],
                body.size().unwrap().to_string()
            );
            assert_eq!(
                parts.headers[http::header::CONTENT_TYPE],
                "application/octet-stream"
            );
            let upload = self.uploads.lock().unwrap().pop_front();
            let upload = upload.unwrap_or(Upload::Status(StatusCode::CREATED));
            let target = parts.uri.to_string();
            let target = target.split_once('?').unwrap().0.to_string();
            if let Upload::Unreachable = upload {
                return Err(connection_refused());
            }
            let content = match upload {
                Upload::Broken => body.read().await?,
                _ => body.to_buffer().await?,
            };
            self.recorded
                .lock()
                .unwrap()
                .uploads
                .push((target, content.to_vec()));
            let resp = Response::builder();
            let resp = match upload {
                Upload::Status(status) => resp.status(status),
                Upload::Redirect(status, location) => {
                    resp.status(status).header(http::header::LOCATION, location)
                }
                Upload::Refused(resp) => return Ok(resp.map(HttpBody::from_buffer)),
                Upload::Broken | Upload::Unreachable => return Err(lost()),
            };
            Ok(resp.body(HttpBody::empty()).unwrap())
        }
    }

    fn destination(
        atomic_write_dir: Option<&str>,
        uploads: impl IntoIterator<Item = Upload>,
    ) -> Result<(Operator, Arc<Mutex<Recorded>>)> {
        let recorded = Arc::new(Mutex::new(Recorded::default()));
        let transport = StreamTransport {
            uploads: Mutex::new(uploads.into_iter().collect()),
            recorded: recorded.clone(),
        };
        let mut builder = crate::Webhdfs::default().endpoint("http://namenode");
        if let Some(dir) = atomic_write_dir {
            builder = builder.atomic_write_dir(dir);
        }
        let op = Operator::new(builder)?
            .with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(transport))
                    .with_executor(Executor::with(TokioExecutor::default())),
            )
            .layer(
                RetryLayer::new()
                    .with_min_delay(Duration::from_millis(1))
                    .with_max_times(1),
            );
        Ok((op, recorded))
    }

    async fn source() -> Result<Reader> {
        let op = Operator::new(services::Memory::default())?;
        op.write("input", "0123456789").await?;
        // Small chunks make every upload consist of several buffers.
        op.reader_with("input").chunk(2).await
    }

    const OCTET_STREAM: &str = "application/octet-stream";

    /// Replace the random block IDs by their position in the first upload order.
    fn normalize(recorded: &Recorded) -> (Vec<String>, Vec<(String, String)>) {
        let mut ids: Vec<&str> = Vec::new();
        for (target, _) in &recorded.uploads {
            if let Some((_, id)) = target.split_once("/tmp/")
                && !ids.contains(&id)
            {
                ids.push(id);
            }
        }
        let name = |v: &str| {
            ids.iter()
                .enumerate()
                .fold(v.to_owned(), |v, (i, id)| v.replace(id, &format!("#{i}")))
        };
        (
            recorded.requests.iter().map(|v| name(v)).collect(),
            recorded
                .uploads
                .iter()
                .map(|(target, content)| {
                    (name(target), String::from_utf8(content.clone()).unwrap())
                })
                .collect(),
        )
    }

    fn uploads<const N: usize>(expected: [(&str, &str); N]) -> Vec<(String, String)> {
        expected
            .iter()
            .map(|(target, content)| (target.to_string(), content.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn reader_chunks_become_staged_blocks() -> Result<()> {
        let (op, recorded) = destination(Some("tmp/"), [])?;
        op.write_with("dest", (source().await?, 1..10))
            .content_type(OCTET_STREAM)
            .chunk(4)
            .await?;
        let (requests, sent) = normalize(&recorded.lock().unwrap());
        assert_eq!(
            requests,
            [
                "CREATE tmp/#0",
                "CREATE tmp/#1",
                "CREATE tmp/#2",
                "CONCAT tmp/#0 /tmp/#1%2C/tmp/#2",
                "DELETE dest",
                "RENAME tmp/#0 /dest",
            ]
        );
        assert_eq!(
            sent,
            uploads([
                ("http://datanode/tmp/#0", "1234"),
                ("http://datanode/tmp/#1", "5678"),
                ("http://datanode/tmp/#2", "9"),
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn reader_in_one_block_is_staged_too() -> Result<()> {
        for (range, content) in [(2..9, "2345678"), (3..3, "")] {
            let (op, recorded) = destination(Some("tmp/"), [])?;
            op.write_with("dest", (source().await?, range))
                .content_type(OCTET_STREAM)
                .await?;
            let (requests, sent) = normalize(&recorded.lock().unwrap());
            assert_eq!(
                requests,
                ["CREATE tmp/#0", "DELETE dest", "RENAME tmp/#0 /dest"]
            );
            assert_eq!(sent, uploads([("http://datanode/tmp/#0", content)]));
        }
        Ok(())
    }

    #[tokio::test]
    async fn reader_without_atomic_write_dir_uses_one_create() -> Result<()> {
        for (range, content) in [(2..9, "2345678"), (3..3, "")] {
            let (op, recorded) = destination(None, [])?;
            op.write_with("dest", (source().await?, range))
                .content_type(OCTET_STREAM)
                .chunk(4)
                .concurrent(2)
                .await?;
            let (requests, sent) = normalize(&recorded.lock().unwrap());
            assert_eq!(requests, ["CREATE dest"]);
            assert_eq!(sent, uploads([("http://datanode/dest", content)]));
        }
        Ok(())
    }

    fn safe_mode_upload() -> Upload {
        let Reply::Response(resp) = safe_mode() else {
            unreachable!()
        };
        Upload::Refused(resp)
    }

    #[tokio::test]
    async fn refused_upload_replays_only_its_range_to_the_same_file() -> Result<()> {
        let ok = Upload::Status(StatusCode::CREATED);
        let (op, recorded) = destination(Some("tmp/"), [ok, safe_mode_upload()])?;
        op.write_with("dest", (source().await?, 1..10))
            .content_type(OCTET_STREAM)
            .chunk(4)
            .await?;
        let (requests, sent) = normalize(&recorded.lock().unwrap());
        assert_eq!(
            requests[..4],
            [
                "CREATE tmp/#0",
                "CREATE tmp/#1",
                "CREATE tmp/#1",
                "CREATE tmp/#2"
            ]
        );
        assert_eq!(
            sent,
            uploads([
                ("http://datanode/tmp/#0", "1234"),
                ("http://datanode/tmp/#1", "5678"),
                ("http://datanode/tmp/#1", "5678"),
                ("http://datanode/tmp/#2", "9"),
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn reader_upload_with_unknown_outcome_is_not_repeated() -> Result<()> {
        for (failure, partial) in [
            (
                || Upload::Status(StatusCode::SERVICE_UNAVAILABLE),
                ["1234", "123456789"],
            ),
            (|| Upload::Broken, ["12", "12"]),
        ] as [(fn() -> Upload, _); 2]
        {
            for concurrent in [1, 2] {
                let (op, recorded) = destination(Some("tmp/"), [failure()])?;
                let err = op
                    .write_with("dest", (source().await?, 1..10))
                    .content_type(OCTET_STREAM)
                    .chunk(4)
                    .concurrent(concurrent)
                    .await
                    .unwrap_err();
                assert!(!err.is_temporary(), "{err}");
                let (requests, sent) = normalize(&recorded.lock().unwrap());
                if concurrent == 1 {
                    assert_eq!(sent, uploads([("http://datanode/tmp/#0", partial[0])]));
                }
                // No range was sent twice, neither to the same file nor to a new one.
                let targets = sent.iter().map(|(v, _)| v).collect::<HashSet<_>>();
                let contents = sent.iter().map(|(_, v)| v).collect::<HashSet<_>>();
                assert_eq!((targets.len(), contents.len()), (sent.len(), sent.len()));
                // The staged files are removed and the target stays.
                assert!(requests.contains(&"DELETE tmp/#0".to_string()));
                let commit = |v: &String| v == "DELETE dest" || v.starts_with("CONCAT");
                assert!(!requests.iter().any(commit), "{requests:?}");
            }

            let (op, recorded) = destination(None, [failure()])?;
            let err = op
                .write_with("dest", (source().await?, 1..10))
                .content_type(OCTET_STREAM)
                .await
                .unwrap_err();
            assert!(!err.is_temporary(), "{err}");
            let (requests, sent) = normalize(&recorded.lock().unwrap());
            assert_eq!(requests, ["CREATE dest"]);
            assert_eq!(sent, uploads([("http://datanode/dest", partial[1])]));
        }
        Ok(())
    }

    #[tokio::test]
    async fn refused_connection_is_only_safe_before_the_body_is_read() -> Result<()> {
        for atomic_write_dir in [None, Some("tmp/")] {
            let creates = |recorded: &Mutex<Recorded>| {
                let requests = &recorded.lock().unwrap().requests;
                requests.iter().filter(|v| v.starts_with("CREATE")).count()
            };

            let (op, recorded) = destination(atomic_write_dir, [Upload::Unreachable])?;
            op.write_with("dest", (source().await?, 1..10))
                .content_type(OCTET_STREAM)
                .await?;
            assert_eq!(creates(&recorded), 2);

            // A DataNode has read the body before it redirects to one that is down.
            let status = StatusCode::TEMPORARY_REDIRECT;
            let redirect = Upload::Redirect(status, "http://other/dest?token=c");
            let (op, recorded) = destination(atomic_write_dir, [redirect, Upload::Unreachable])?;
            let err = op
                .write_with("dest", (source().await?, 1..10))
                .content_type(OCTET_STREAM)
                .await
                .unwrap_err();
            assert!(!err.is_temporary(), "{err}");
            assert_eq!(creates(&recorded), 1);
        }
        Ok(())
    }

    /// The source reports the same error as an unreachable DataNode, but the upload has started.
    #[tokio::test]
    async fn failed_source_ends_the_writer() -> Result<()> {
        let recorded = Arc::new(Mutex::new(Recorded::default()));
        let transport = StreamTransport {
            uploads: Mutex::default(),
            recorded: recorded.clone(),
        };
        let writer = writer_with_transport("dest", transport);
        let upload = || writer.upload_source("dest", Arc::new(SourceDown), 0..4);
        let first = upload().await.unwrap_err();
        assert!(!first.is_temporary(), "{first}");
        assert!(is_connection_refused(&first), "lost the cause: {first:?}");
        let second = upload().await.unwrap_err();
        assert_eq!(second.to_string(), first.to_string());
        assert_eq!(recorded.lock().unwrap().requests, ["CREATE dest"]);
        Ok(())
    }

    #[tokio::test]
    async fn redirected_upload_replays_its_range() -> Result<()> {
        for status in [
            StatusCode::TEMPORARY_REDIRECT,
            StatusCode::PERMANENT_REDIRECT,
        ] {
            let redirect = Upload::Redirect(status, "http://other/dest?token=c");
            let (op, recorded) = destination(None, [redirect])?;
            op.write_with("dest", (source().await?, 2..9))
                .content_type(OCTET_STREAM)
                .await?;
            let (requests, sent) = normalize(&recorded.lock().unwrap());
            assert_eq!(requests, ["CREATE dest"]);
            assert_eq!(
                sent,
                uploads([
                    ("http://datanode/dest", "2345678"),
                    ("http://other/dest", "2345678"),
                ])
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_source_never_reaches_the_target() -> Result<()> {
        // The source ends in the middle of the last block.
        let (op, recorded) = destination(Some("tmp/"), [])?;
        let err = op
            .write_with("dest", (source().await?, 2..12))
            .content_type(OCTET_STREAM)
            .chunk(6)
            .await
            .unwrap_err();
        assert!(err.is_permanent());
        let requests = recorded.lock().unwrap().requests.clone();
        let ops = requests
            .iter()
            .map(|v| v.split_once("/").map_or(v.as_str(), |(v, _)| v))
            .collect::<Vec<_>>();
        assert_eq!(
            ops,
            ["CREATE tmp", "CREATE tmp", "DELETE tmp", "DELETE tmp"]
        );
        assert_eq!(requests[0].replace("CREATE", "DELETE"), requests[2]);
        assert_eq!(requests[1].replace("CREATE", "DELETE"), requests[3]);
        Ok(())
    }

    /// Answers like HttpFS, which rejects uploads without `Content-Type: application/octet-stream`.
    #[derive(Clone, Default)]
    struct HttpFsTransport(Arc<Mutex<Vec<String>>>);

    impl HttpFsTransport {
        fn respond(&self, parts: http::request::Parts, upload: String) -> Response<HttpBody> {
            let query = parts.uri.query().unwrap();
            let (status, body) = if query.contains("op=GETFILESTATUS") {
                (StatusCode::NOT_FOUND, String::new())
            } else if query.contains("noredirect=true") {
                let query = query.replace("noredirect=true", "data=true");
                let body = format!(r#"{{"Location":"http://httpfs/file?{query}"}}"#);
                (StatusCode::OK, body)
            } else {
                let op = query.split('&').next().unwrap();
                let upload = format!("{} {op} {upload}", parts.method);
                self.0.lock().unwrap().push(upload);
                let types = parts.headers.get_all(http::header::CONTENT_TYPE);
                match types.iter().collect::<Vec<_>>()[..] {
                    [v] if v == OCTET_STREAM => (StatusCode::OK, String::new()),
                    _ => (StatusCode::BAD_REQUEST, String::new()),
                }
            };
            let body = HttpBody::from_buffer(Buffer::from(body));
            Response::builder().status(status).body(body).unwrap()
        }
    }

    impl HttpTransport for HttpFsTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let (parts, body) = req.into_parts();
            Ok(self.respond(parts, format!("{} bytes", body.len())))
        }

        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let (parts, mut body) = req.into_parts();
            let size = body.to_buffer().await?.len();
            Ok(self.respond(parts, format!("{size} bytes streamed")))
        }
    }

    #[tokio::test]
    async fn uploads_have_the_content_type_that_httpfs_requires() -> Result<()> {
        let write: &[&str] = &["PUT op=CREATE 4 bytes"];
        let append: &[&str] = &["PUT op=CREATE 0 bytes", "POST op=APPEND 4 bytes"];
        let stream: &[&str] = &["PUT op=CREATE 4 bytes streamed"];
        let mut failed = Vec::new();
        // HDFS does not store a content type, so the option must not break the upload.
        for content_type in [None, Some(OCTET_STREAM), Some("text/plain")] {
            for (name, expected) in [("write", write), ("append", append), ("stream", stream)] {
                let transport = HttpFsTransport::default();
                let ctx = OperationContext::new()
                    .with_http_transport(HttpTransporter::new(transport.clone()));
                let builder = crate::Webhdfs::default().endpoint("http://httpfs");
                let op = Operator::new(builder)?.with_context(ctx);
                let mut options = options::WriteOptions::default();
                options.append = name == "append";
                options.content_type = content_type.map(str::to_string);
                let result = match name {
                    "stream" => {
                        let input = (source().await?, 0..4);
                        op.write_options("file", input, options).await
                    }
                    _ => op.write_options("file", "data", options).await,
                };
                let uploads = transport.0.lock().unwrap().clone();
                if result.is_err() || uploads != expected {
                    failed.push((name, content_type, uploads));
                }
            }
        }
        assert!(failed.is_empty(), "{failed:#?}");
        Ok(())
    }
}
