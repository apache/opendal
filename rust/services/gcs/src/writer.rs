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

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use bytes::Buf;
use crc_fast::{CrcAlgorithm, Digest};
use http::Request;
use http::Response;
use http::StatusCode;
use http::header::LOCATION;
use http::header::RANGE;

use super::core::CompleteMultipartUploadRequestPart;
use super::core::ErrorContext;
use super::core::GcsCore;
use super::core::InitiateMultipartUploadResult;
use super::core::constants::GCS_MAX_OBJECT_SIZE;
use super::core::constants::X_GOOG_GENERATION;
use super::core::constants::X_GOOG_HASH;
use super::core::is_connection_refused;
use super::core::parse_crc32c;
use super::core::parse_error;
use super::core::persist_if_temporary;
use opendal_core::raw::*;
use opendal_core::*;

pub type GcsWriters = TwoWays<oio::MultipartWriter<GcsWriter>, ResumableWriter>;

const MAX_OBJECT_SIZE: u64 = GCS_MAX_OBJECT_SIZE;
const RESUMABLE_CHUNK_SIZE: usize = 8 * 1024 * 1024;

// Mark `commit_attempted` only once the final chunk of a fixed-length streamed body
// is yielded to the transport. Before that chunk, `ExactUpload` has not released the
// final byte of `Content-Length`, so pre-body connect or mid-stream source read errors
// cannot have committed the object and stay retryable.
struct CommitOnFinalChunk {
    inner: Box<dyn HttpBodyStream>,
    remaining: u64,
    commit_attempted: Arc<AtomicBool>,
}

impl HttpBodyStream for CommitOnFinalChunk {
    fn poll_next(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Buffer>>> {
        let item = std::task::ready!(self.inner.poll_next(cx));
        if let Some(Ok(buf)) = &item {
            self.remaining = self.remaining.saturating_sub(buf.len() as u64);
            if self.remaining == 0 {
                self.commit_attempted.store(true, Ordering::Relaxed);
            }
        }
        std::task::Poll::Ready(item)
    }
}

// Track when a committing single-object upload reaches a point where GCS could
// commit it, so a lost response, failed body read, gateway error, or canceled
// close cannot replay the upload over a newer object.
struct PutTransport {
    inner: HttpTransporter,
    commit_attempted: Arc<AtomicBool>,
}

impl HttpTransport for PutTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        self.inner.fetch(req).await
    }

    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        if self.commit_attempted.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS commit outcome is unknown; refusing to replay InsertObject",
            )
            .set_persistent());
        }
        let (req, is_empty) = match req.body().size() {
            Some(total) if total > 0 => {
                let commit_attempted = self.commit_attempted.clone();
                (
                    req.map(|body| {
                        HttpBody::new(
                            CommitOnFinalChunk {
                                inner: body.into_stream(),
                                remaining: total,
                                commit_attempted,
                            },
                            Some(total),
                        )
                    }),
                    false,
                )
            }
            _ => {
                if self.commit_attempted.swap(true, Ordering::Relaxed) {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "GCS commit outcome is unknown; refusing to replay InsertObject",
                    )
                    .set_persistent());
                }
                (req, true)
            }
        };
        match self.inner.fetch_stream(req).await {
            Ok(resp) => {
                let status = resp.status();
                if matches!(
                    status,
                    StatusCode::TEMPORARY_REDIRECT
                        | StatusCode::PERMANENT_REDIRECT
                        | StatusCode::TOO_MANY_REQUESTS
                ) {
                    // Explicit redirect or pre-commit rate limit did not commit the object.
                    self.commit_attempted.store(false, Ordering::Relaxed);
                } else if status.is_success() {
                    // Guard even an early 2xx returned before body completion.
                    self.commit_attempted.store(true, Ordering::Relaxed);
                }
                Ok(resp)
            }
            Err(err) => {
                if err.kind() == ErrorKind::Unsupported || (is_empty && is_connection_refused(&err))
                {
                    // Non-streaming transports or refused connections never sent a committing request.
                    self.commit_attempted.store(false, Ordering::Relaxed);
                    return Err(err);
                }
                if self.commit_attempted.load(Ordering::Relaxed) {
                    Err(persist_if_temporary(err))
                } else {
                    Err(err)
                }
            }
        }
    }
}

fn parse_xml_upload_metadata(path: &str, headers: &http::HeaderMap) -> Result<Metadata> {
    let mut metadata = if path.ends_with('/') {
        MetadataBuilder::dir()
    } else {
        MetadataBuilder::unknown()
    };
    if let Some(etag) = parse_etag(headers)?.filter(|v| !v.is_empty()) {
        metadata.etag(etag);
    }
    if let Some(generation) =
        parse_header_to_str(headers, X_GOOG_GENERATION)?.filter(|v| !v.is_empty())
    {
        metadata.version(generation);
    }
    for value in headers
        .get_all(X_GOOG_HASH)
        .iter()
        .filter_map(|v| v.to_str().ok())
    {
        for hash in value.split(',') {
            let hash = hash.trim();
            if let Some(md5) = hash.strip_prefix("md5=").filter(|v| !v.is_empty()) {
                metadata.content_md5(md5);
            } else if let Some(checksum) = hash.strip_prefix("crc32c=").and_then(parse_crc32c) {
                metadata.checksum(checksum);
            }
        }
    }
    Ok(metadata.build())
}

pub struct GcsWriter {
    core: Arc<GcsCore>,
    ctx: OperationContext,
    path: String,
    op: OpWrite,
    source_used: AtomicBool,
    commit_attempted: Arc<AtomicBool>,
}

impl GcsWriter {
    pub fn new(core: Arc<GcsCore>, ctx: OperationContext, path: &str, op: OpWrite) -> Self {
        GcsWriter {
            core,
            ctx,
            path: path.to_string(),
            op,
            source_used: AtomicBool::new(false),
            commit_attempted: Arc::new(AtomicBool::new(false)),
        }
    }

    // Explicit pre-commit rejections (`RateLimited`) prove GCS did not commit the
    // object, so clear `commit_attempted` and keep them temporary for `RetryLayer`.
    // Ambiguous server or gateway failures keep `commit_attempted` set and become
    // persistent once the upload may have committed.
    fn finish_commit_error(&self, err: Error) -> Error {
        if err.is_temporary() && err.kind() == ErrorKind::RateLimited {
            self.commit_attempted.store(false, Ordering::Relaxed);
            err
        } else if self.commit_attempted.load(Ordering::Relaxed) {
            persist_if_temporary(err)
        } else {
            err
        }
    }
}

impl oio::MultipartWrite for GcsWriter {
    fn can_resume(&self) -> bool {
        self.op.source().is_none()
    }

    fn source_size(&self) -> Option<u64> {
        if self.op.checksum().is_some() || self.op.resume_token().is_some() {
            return None;
        }
        self.op.source().map(|(size, _)| size)
    }

    async fn write_once(&self, _: u64, body: Buffer) -> Result<Metadata> {
        let size = body.len() as u64;
        // Request builders own percent-encoding; writers pass logical paths unchanged.
        let req = self.core.gcs_insert_object_request(
            &self.path,
            Some(size),
            &self.op,
            body,
            None,
            None,
        )?;

        let req = self.core.sign(&self.ctx, req).await?;

        let resp = self.core.send(&self.ctx, req).await?;

        let status = resp.status();

        match status {
            StatusCode::CREATED | StatusCode::OK => {
                let metadata =
                    GcsCore::build_metadata_from_object_response(&self.path, resp.into_body())?;
                Ok(metadata)
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("InsertObject"))
                    .with_caller_condition(self.op.is_conditional()),
                resp,
            )),
        }
    }

    async fn write_once_source(
        &self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<Metadata> {
        if self.op.checksum().is_some() || self.op.resume_token().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "GCS reader input does not support resume_token or write checksums",
            ));
        }
        if self.commit_attempted.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS commit outcome is unknown; refusing to replay InsertObject",
            )
            .set_persistent());
        }
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;
        let use_json_media = self
            .core
            .gcs_insert_request_metadata(&self.op, None)
            .is_empty();
        let req = if use_json_media {
            self.core.gcs_insert_object_request(
                &self.path,
                Some(size),
                &self.op,
                Buffer::new(),
                None,
                None,
            )?
        } else {
            self.core
                .gcs_insert_object_xml_source_request(&self.path, size, &self.op)?
        };
        let transport = HttpTransporter::new(PutTransport {
            inner: self.ctx.http_transport().clone(),
            commit_attempted: self.commit_attempted.clone(),
        });
        match self
            .core
            .send_source_with_transport(&transport, &self.ctx, req, reader, range)
            .await
        {
            Ok(resp) => match resp.status() {
                StatusCode::CREATED | StatusCode::OK => {
                    if use_json_media {
                        GcsCore::build_metadata_from_object_response(&self.path, resp.into_body())
                    } else {
                        parse_xml_upload_metadata(&self.path, resp.headers())
                    }
                }
                _ => Err(self.finish_commit_error(parse_error(
                    ErrorContext::new(ServiceOperation("InsertObject"))
                        .with_caller_condition(self.op.is_conditional()),
                    resp,
                ))),
            },
            Err(err) => {
                if self.commit_attempted.load(Ordering::Relaxed) {
                    Err(persist_if_temporary(err))
                } else {
                    Err(err)
                }
            }
        }
    }

    async fn initiate_part(&self) -> Result<String> {
        let resp = self
            .core
            .gcs_initiate_multipart_upload(&self.ctx, &self.path, &self.op)
            .await?;

        if !resp.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("CreateMultipartUpload")),
                resp,
            ));
        }

        let buf = resp.into_body();
        let upload_id: InitiateMultipartUploadResult = quick_xml::de::from_reader(buf.reader())
            .map_err(|e| Error::new(ErrorKind::Unexpected, "deserialize xml").set_source(e))?;
        Ok(upload_id.upload_id)
    }

    async fn write_part(
        &self,
        upload_id: &str,
        part_number: usize,
        size: u64,
        body: Buffer,
    ) -> Result<oio::MultipartPart> {
        // Gcs requires part number must between [1..=10000]
        let part_number = part_number + 1;

        let resp = self
            .core
            .gcs_upload_part(&self.ctx, &self.path, upload_id, part_number, size, body)
            .await?;

        if !resp.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("UploadPart")),
                resp,
            ));
        }

        let etag = parse_etag(resp.headers())?
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "ETag not present in returning response",
                )
            })?
            .to_string();

        Ok(oio::MultipartPart {
            part_number,
            etag,
            checksum: None,
            size: None,
        })
    }

    async fn write_part_source(
        &self,
        upload_id: &str,
        part_number: usize,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<oio::MultipartPart> {
        if self.op.checksum().is_some() || self.op.resume_token().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "GCS reader input does not support resume_token or write checksums",
            ));
        }
        self.source_used.store(true, Ordering::Relaxed);
        // Gcs requires part number must between [1..=10000]
        let part_number = part_number + 1;
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;

        let resp = self
            .core
            .gcs_upload_part_source(&self.ctx, &self.path, upload_id, part_number, reader, range)
            .await?;

        if !resp.status().is_success() {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("UploadPart")),
                resp,
            ));
        }

        let etag = parse_etag(resp.headers())?
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "ETag not present in returning response",
                )
            })?
            .to_string();

        Ok(oio::MultipartPart {
            part_number,
            etag,
            checksum: None,
            size: Some(size),
        })
    }

    async fn complete_part(
        &self,
        upload_id: &str,
        parts: &[oio::MultipartPart],
    ) -> Result<Metadata> {
        let parts = parts
            .iter()
            .map(|p| CompleteMultipartUploadRequestPart {
                part_number: p.part_number,
                etag: p.etag.clone(),
            })
            .collect();

        let guard_commit = self.op.source().is_some() || self.source_used.load(Ordering::Relaxed);
        let resp = if guard_commit {
            self.core
                .gcs_complete_multipart_upload_guarded(
                    &self.ctx,
                    &self.path,
                    upload_id,
                    parts,
                    &self.commit_attempted,
                )
                .await?
        } else {
            self.core
                .gcs_complete_multipart_upload(&self.ctx, &self.path, upload_id, parts)
                .await?
        };

        if !resp.status().is_success() {
            let err = parse_error(
                ErrorContext::new(ServiceOperation("CompleteMultipartUpload")),
                resp,
            );
            return Err(if guard_commit {
                self.finish_commit_error(err)
            } else {
                err
            });
        }
        let mut metadata = if self.path.ends_with('/') {
            MetadataBuilder::dir()
        } else {
            MetadataBuilder::unknown()
        };
        if let Some(etag) = parse_etag(resp.headers())?.filter(|v| !v.is_empty()) {
            metadata.etag(etag);
        }
        if let Some(generation) =
            parse_header_to_str(resp.headers(), X_GOOG_GENERATION)?.filter(|v| !v.is_empty())
        {
            metadata.version(generation);
        }
        Ok(metadata.build())
    }

    async fn abort_part(&self, upload_id: &str) -> Result<()> {
        let resp = self
            .core
            .gcs_abort_multipart_upload(&self.ctx, &self.path, upload_id)
            .await?;
        match resp.status() {
            // gcs returns code 204 if abort succeeds.
            StatusCode::NO_CONTENT => Ok(()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("AbortMultipartUpload")),
                resp,
            )),
        }
    }
}

#[derive(Clone)]
struct SourcePiece {
    reader: Arc<dyn oio::ReadDyn>,
    range: std::ops::Range<u64>,
}

struct ChainedSource {
    pieces: Vec<SourcePiece>,
    total: u64,
}

struct ChainedReadStream {
    remaining: VecDeque<SourcePiece>,
    current: Option<(Box<dyn oio::ReadStreamDyn>, u64)>,
}

impl oio::ReadStream for ChainedReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        loop {
            if let Some((stream, expected)) = &mut self.current {
                let buf = stream.read_dyn().await?;
                if !buf.is_empty() {
                    let len = buf.len() as u64;
                    if len > *expected {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "upload source exceeded range",
                        ));
                    }
                    *expected -= len;
                    return Ok(buf);
                }
                if *expected != 0 {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "upload source ended early",
                    ));
                }
                self.current = None;
            }
            let Some(piece) = self.remaining.pop_front() else {
                return Ok(Buffer::new());
            };
            let len = piece.range.end - piece.range.start;
            let (_, stream) = piece.reader.open_dyn(piece.range.into()).await?;
            self.current = Some((stream, len));
        }
    }
}

impl oio::Read for ChainedSource {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let start = range.offset();
        let end = match range.size() {
            Some(size) => start
                .checked_add(size)
                .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "upload range overflow"))?,
            None => self.total,
        };
        if start > end || end > self.total {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "chained source range out of bounds",
            ));
        }
        let mut remaining = VecDeque::new();
        let mut pos = 0u64;
        for piece in &self.pieces {
            let piece_len = piece.range.end - piece.range.start;
            let piece_end = pos + piece_len;
            let ov_start = start.max(pos);
            let ov_end = end.min(piece_end);
            if ov_start < ov_end {
                let src_start = piece.range.start + (ov_start - pos);
                let src_end = piece.range.start + (ov_end - pos);
                remaining.push_back(SourcePiece {
                    reader: piece.reader.clone(),
                    range: src_start..src_end,
                });
            }
            pos = piece_end;
        }
        Ok((
            RpRead::default(),
            Box::new(ChainedReadStream {
                remaining,
                current: None,
            }),
        ))
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let (rp, mut stream) = self.open(range).await?;
        let mut out = oio::QueueBuf::new();
        loop {
            let buf = stream.read_dyn().await?;
            if buf.is_empty() {
                break;
            }
            out.push(buf);
        }
        Ok((rp, out.collect()))
    }
}

struct SourceSegment {
    dest_start: u64,
    reader: Arc<dyn oio::ReadDyn>,
    range: std::ops::Range<u64>,
}

impl SourceSegment {
    fn dest_end(&self) -> u64 {
        self.dest_start + (self.range.end - self.range.start)
    }
}

struct SourceStream {
    segments: VecDeque<SourceSegment>,
    queued_len: u64,
    in_flight: Option<std::ops::Range<u64>>,
}

impl SourceStream {
    fn prune_before(&mut self, offset: u64) {
        while self
            .segments
            .front()
            .is_some_and(|seg| seg.dest_end() <= offset)
        {
            self.segments.pop_front();
        }
    }

    fn slice(
        &self,
        dest_start: u64,
        dest_end: u64,
    ) -> Result<(Arc<dyn oio::ReadDyn>, std::ops::Range<u64>)> {
        let size = dest_end
            .checked_sub(dest_start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;
        if size == 0 {
            return Ok((Arc::new(()), 0..0));
        }
        let mut pieces = Vec::new();
        let mut covered = 0u64;
        for seg in &self.segments {
            let seg_end = seg.dest_end();
            let ov_start = dest_start.max(seg.dest_start);
            let ov_end = dest_end.min(seg_end);
            if ov_start < ov_end {
                let src_start = seg.range.start + (ov_start - seg.dest_start);
                let src_end = seg.range.start + (ov_end - seg.dest_start);
                covered += ov_end - ov_start;
                pieces.push(SourcePiece {
                    reader: seg.reader.clone(),
                    range: src_start..src_end,
                });
            }
        }
        if covered != size {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS resumable writer source segments do not cover requested range",
            ));
        }
        if pieces.len() == 1 {
            let piece = pieces.pop().unwrap();
            return Ok((piece.reader, piece.range));
        }
        Ok((
            Arc::new(ChainedSource {
                pieces,
                total: size,
            }),
            0..size,
        ))
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ResumableState {
    Open,
    Aborting,
    Done,
}

pub struct ResumableWriter {
    core: Arc<GcsCore>,
    ctx: OperationContext,
    path: String,
    op: OpWrite,
    state: ResumableState,
    session_uri: Option<String>,
    offset: u64,
    pending: oio::QueueBuf,
    source: Option<SourceStream>,
    finalize_state: FinalizeState,
    crc32c: Option<WriteCrc32c>,
    // Retries of the same request reuse its token so GCS can return the original
    // response instead of applying the write twice.
    insert_idempotency_token: String,
    session_idempotency_token: String,
}

enum ResumableUploadStatus {
    Incomplete(u64),
    Complete(Box<Metadata>),
}

#[derive(Eq, PartialEq)]
enum FinalizeState {
    Ready,
    CheckStatus,
}

enum WriteCrc32c {
    Computed(Box<Digest>),
    Expected([u8; 4]),
}

impl WriteCrc32c {
    fn digest(&self) -> [u8; 4] {
        match self {
            Self::Computed(digest) => (digest.finalize() as u32).to_be_bytes(),
            Self::Expected(value) => *value,
        }
    }
}

// Transport errors and service replies can echo the bearer session URI.
fn session_error(error: Error) -> Error {
    let redacted = Error::new(error.kind(), "GCS resumable upload request failed");
    if error.is_temporary() {
        redacted.set_temporary()
    } else if error.is_persistent() {
        redacted.set_persistent()
    } else {
        redacted
    }
}

impl ResumableWriter {
    fn check_checkpoint(crc32c: Option<&WriteCrc32c>) -> Result<()> {
        if matches!(crc32c, Some(WriteCrc32c::Computed(_))) {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "GCS cannot resume a computed CRC32C",
            ));
        }
        Ok(())
    }

    fn validate_session(endpoint: &str, uri: &str, offset: u64) -> Result<()> {
        let invalid = || Error::new(ErrorKind::ConfigInvalid, "invalid GCS upload checkpoint");
        let endpoint = endpoint.parse::<http::Uri>().map_err(|_| invalid())?;
        let session = uri.parse::<http::Uri>().map_err(|_| invalid())?;
        if offset > MAX_OBJECT_SIZE
            || uri.contains('#')
            || session.scheme().is_none()
            || session.scheme() != endpoint.scheme()
            || session.authority() != endpoint.authority()
            || session.authority().is_none_or(|a| a.as_str().contains('@'))
            || !session.query().is_some_and(|query| {
                query.split('&').any(|pair| {
                    pair.strip_prefix("upload_id=")
                        .is_some_and(|id| !id.is_empty())
                })
            })
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn chunk_end(&self, len: usize) -> Result<u64> {
        self.offset
            .checked_add(len as u64)
            .filter(|&n| n <= MAX_OBJECT_SIZE)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "GCS upload exceeds the maximum object size",
                )
            })
    }

    pub fn new(core: Arc<GcsCore>, ctx: OperationContext, path: &str, op: OpWrite) -> Result<Self> {
        let crc32c = if let Some(intent) = op.checksum() {
            op.check(&core.capability)?;
            let checksum = match intent {
                WriteChecksum::Any
                | WriteChecksum::Fast
                | WriteChecksum::Algo(ChecksumAlgo::Crc32c) => {
                    WriteCrc32c::Computed(Box::new(Digest::new(CrcAlgorithm::Crc32Iscsi)))
                }
                WriteChecksum::Expected(checksum) if checksum.algo == ChecksumAlgo::Crc32c => {
                    WriteCrc32c::Expected(checksum.value.try_into().map_err(|_| {
                        Error::new(
                            ErrorKind::ConfigInvalid,
                            "CRC32C requires a four-byte digest",
                        )
                    })?)
                }
                _ => {
                    return Err(Error::new(
                        ErrorKind::Unsupported,
                        "GCS write checksums require CRC32C",
                    ));
                }
            };
            Some(checksum)
        } else {
            None
        };
        let (session_uri, offset) = if let Some(token) = op.resume_token() {
            Self::check_checkpoint(crc32c.as_ref())?;
            let (uri, offset) = oio::session_write_resume_state(token)?;
            Self::validate_session(&core.endpoint, uri, offset)?;
            (Some(uri.to_owned()), offset)
        } else {
            (None, 0)
        };
        Ok(Self {
            core,
            ctx,
            path: path.to_string(),
            op,
            state: ResumableState::Open,
            session_uri,
            offset,
            pending: oio::QueueBuf::new(),
            source: None,
            finalize_state: FinalizeState::Ready,
            crc32c,
            insert_idempotency_token: uuid::Uuid::new_v4().to_string(),
            session_idempotency_token: uuid::Uuid::new_v4().to_string(),
        })
    }

    async fn ensure_session(&mut self) -> Result<&str> {
        if self.session_uri.is_none() {
            let resp = self
                .core
                .gcs_initiate_resumable_upload(
                    &self.ctx,
                    &self.path,
                    &self.op,
                    &self.session_idempotency_token,
                )
                .await?;
            if !resp.status().is_success() {
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("InitiateResumableUpload"))
                        .with_caller_condition(self.op.is_conditional()),
                    resp,
                ));
            }
            let location = parse_header_to_str(resp.headers(), LOCATION)?
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::Unexpected,
                        "GCS resumable upload response is missing Location",
                    )
                })?
                .to_string();
            self.session_uri = Some(location);
        }
        Ok(self.session_uri.as_deref().unwrap())
    }

    fn persisted_offset(resp: &http::Response<Buffer>) -> Result<u64> {
        let mut ranges = resp.headers().get_all(RANGE).iter();
        let Some(range) = ranges.next() else {
            return Ok(0);
        };
        range
            .to_str()
            .ok()
            .and_then(|v| v.strip_prefix("bytes=0-"))
            .filter(|v| ranges.next().is_none() && v.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|v| v.parse::<u64>().ok())
            .and_then(|end| end.checked_add(1))
            .filter(|&offset| offset <= MAX_OBJECT_SIZE)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "invalid Range header in GCS resumable upload response",
                )
            })
    }

    async fn query_status(&mut self, total: u64) -> Result<ResumableUploadStatus> {
        let session_uri = self.ensure_session().await?.to_string();
        let resp = self
            .core
            .gcs_query_resumable_upload(&self.ctx, &session_uri, total)
            .await
            .map_err(session_error)?;

        match resp.status() {
            StatusCode::PERMANENT_REDIRECT => {
                let persisted = Self::persisted_offset(&resp)?;
                Ok(ResumableUploadStatus::Incomplete(persisted))
            }
            StatusCode::OK | StatusCode::CREATED => {
                let metadata =
                    GcsCore::build_metadata_from_object_response(&self.path, resp.into_body())
                        .map_err(session_error)?;
                Ok(ResumableUploadStatus::Complete(Box::new(metadata)))
            }
            _ => Err(session_error(parse_error(
                ErrorContext::new(ServiceOperation("QueryResumableUpload"))
                    .with_caller_condition(self.op.is_conditional()),
                resp,
            ))),
        }
    }

    async fn upload_chunk(&mut self, body: Buffer) -> Result<()> {
        let start = self.offset;
        let end = self.chunk_end(body.len())?;
        let session_uri = self.ensure_session().await?.to_string();
        let resp = self
            .core
            .gcs_upload_resumable_chunk(&self.ctx, &session_uri, start, body, None, None)
            .await
            .map_err(session_error)?;

        if resp.status() == StatusCode::PERMANENT_REDIRECT {
            let persisted = Self::persisted_offset(&resp)?;
            // An older checkpoint can replay chunks that GCS already has. Only
            // confirm bytes supplied by this writer, even if Range extends further.
            if persisted < start || (persisted > end && self.op.resume_token().is_none()) {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "GCS resumable upload reported invalid persisted range",
                )
                .with_context("start", start)
                .with_context("end", end)
                .with_context("persisted", persisted)
                .set_temporary());
            }
            if persisted < end {
                // GCS ignores an already persisted prefix when the same chunk
                // is retried, so advance only after the full chunk is acknowledged.
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "GCS resumable upload persisted only part of a chunk",
                )
                .with_context("start", start)
                .with_context("end", end)
                .with_context("persisted", persisted)
                .set_temporary());
            }
            self.offset = end;
            return Ok(());
        }

        if resp.status() == StatusCode::OK || resp.status() == StatusCode::CREATED {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS finalized a resumable upload before the last chunk",
            ));
        }

        Err(session_error(parse_error(
            ErrorContext::new(ServiceOperation("UploadResumableChunk"))
                .with_caller_condition(self.op.is_conditional()),
            resp,
        )))
    }

    async fn write_once(&self, body: Buffer, crc32c: Option<[u8; 4]>) -> Result<Metadata> {
        let req = self.core.gcs_insert_object_request(
            &self.path,
            Some(body.len() as u64),
            &self.op,
            body,
            Some(&self.insert_idempotency_token),
            crc32c,
        )?;
        let req = self.core.sign(&self.ctx, req).await?;
        let resp = self.core.send(&self.ctx, req).await?;

        if resp.status() == StatusCode::OK || resp.status() == StatusCode::CREATED {
            let metadata =
                GcsCore::build_metadata_from_object_response(&self.path, resp.into_body())?;
            return Self::verify_receipt(metadata, crc32c);
        }
        let error = parse_error(
            ErrorContext::new(ServiceOperation("InsertObject"))
                .with_caller_condition(self.op.is_conditional()),
            resp,
        );
        if error.kind() == ErrorKind::ChecksumMismatch
            && matches!(self.crc32c, Some(WriteCrc32c::Computed(_)))
        {
            // The rejected insert retains the same replayable body and idempotency token.
            return Err(error.set_temporary());
        }
        Err(error)
    }

    fn verify_receipt(metadata: Metadata, sent: Option<[u8; 4]>) -> Result<Metadata> {
        if let Some(sent) = sent
            && metadata
                .checksum()
                .is_none_or(|received| received.value != sent)
        {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS completed the write without confirming the requested CRC32C",
            ));
        }
        Ok(metadata)
    }

    fn finish(
        &mut self,
        metadata: Metadata,
        total: u64,
        crc32c: Option<[u8; 4]>,
    ) -> Result<Metadata> {
        // A completed session can return the original receipt even for a shorter replay.
        if self.op.resume_token().is_some() && metadata.content_length() != total {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS completed upload size differs from the replayed length",
            ));
        }
        let metadata = Self::verify_receipt(metadata, crc32c)?;
        self.state = ResumableState::Done;
        self.session_uri = None;
        self.finalize_state = FinalizeState::Ready;
        self.offset = total;
        self.pending.clear();
        self.source = None;
        Ok(metadata)
    }

    async fn check_finalize_status(&mut self, start: u64, total: u64) -> Result<Option<Metadata>> {
        if self.finalize_state != FinalizeState::CheckStatus {
            return Ok(None);
        }
        match self.query_status(total).await? {
            ResumableUploadStatus::Incomplete(persisted) => {
                if persisted < start || persisted > total {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "GCS resumable upload reported invalid persisted range",
                    )
                    .with_context("start", start)
                    .with_context("end", total)
                    .with_context("persisted", persisted)
                    .set_temporary());
                }
                self.finalize_state = FinalizeState::Ready;
                Ok(None)
            }
            ResumableUploadStatus::Complete(metadata) => Ok(Some(*metadata)),
        }
    }

    fn handle_incomplete_final_308(
        &mut self,
        resp: &http::Response<Buffer>,
        start: u64,
        total: u64,
    ) -> Error {
        let persisted = match Self::persisted_offset(resp) {
            Ok(persisted) => persisted,
            Err(err) => return err,
        };
        if persisted < start || persisted > total {
            return Error::new(
                ErrorKind::Unexpected,
                "GCS resumable upload reported invalid persisted range",
            )
            .with_context("start", start)
            .with_context("end", total)
            .with_context("persisted", persisted)
            .set_temporary();
        }
        self.finalize_state = FinalizeState::Ready;
        Error::new(
            ErrorKind::Unexpected,
            "GCS did not finalize the last resumable upload chunk",
        )
        .with_context("persisted", persisted)
        .set_temporary()
    }

    async fn flush_pending(&mut self) -> Result<()> {
        while self.pending.len() > RESUMABLE_CHUNK_SIZE {
            let mut chunk = self.pending.clone().collect();
            chunk.truncate(RESUMABLE_CHUNK_SIZE);
            self.upload_chunk(chunk).await?;
            self.pending.advance(RESUMABLE_CHUNK_SIZE);
        }
        Ok(())
    }

    async fn upload_chunk_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        let size = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;
        let start = self.offset;
        let end = start
            .checked_add(size)
            .filter(|&n| n <= MAX_OBJECT_SIZE)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "GCS upload exceeds the maximum object size",
                )
            })?;
        let session_uri = self.ensure_session().await?.to_string();
        let (resp, complete) = self
            .core
            .gcs_upload_resumable_chunk_source(&self.ctx, &session_uri, start, None, reader, range)
            .await
            .map_err(session_error)?;

        if resp.status() == StatusCode::PERMANENT_REDIRECT {
            let persisted = Self::persisted_offset(&resp)?;
            if persisted < start || persisted > end {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "GCS resumable upload reported invalid persisted range",
                )
                .with_context("start", start)
                .with_context("end", end)
                .with_context("persisted", persisted)
                .set_temporary());
            }
            if persisted < end {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "GCS resumable upload persisted only part of a chunk",
                )
                .with_context("start", start)
                .with_context("end", end)
                .with_context("persisted", persisted)
                .set_temporary());
            }
            if !complete {
                // Defend against a premature 308 acknowledgment before source EOF is
                // verified; a duplicate chunk retry whose server stops draining early
                // is intentionally treated as permanent rather than advancing offset.
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "GCS resumable upload acknowledged chunk before consuming the entire request body",
                ));
            }
            self.offset = end;
            if let Some(src) = &mut self.source {
                src.prune_before(end);
            }
            return Ok(());
        }

        if resp.status() == StatusCode::OK || resp.status() == StatusCode::CREATED {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS finalized a resumable upload before the last chunk",
            ));
        }

        Err(session_error(parse_error(
            ErrorContext::new(ServiceOperation("UploadResumableChunk"))
                .with_caller_condition(self.op.is_conditional()),
            resp,
        )))
    }

    async fn flush_source_until(&mut self) -> Result<()> {
        while let Some(src) = &self.source {
            let remaining = src.queued_len.saturating_sub(self.offset);
            if remaining <= RESUMABLE_CHUNK_SIZE as u64 {
                break;
            }
            let chunk_start = self.offset;
            let chunk_end = chunk_start + RESUMABLE_CHUNK_SIZE as u64;
            let (reader, range) = src.slice(chunk_start, chunk_end)?;
            self.upload_chunk_source(reader, range).await?;
        }
        Ok(())
    }

    fn finish_source(&mut self, metadata: Metadata, total: u64) -> Result<Metadata> {
        self.state = ResumableState::Done;
        self.session_uri = None;
        self.finalize_state = FinalizeState::Ready;
        self.offset = total;
        self.pending.clear();
        self.source = None;
        Ok(metadata)
    }

    async fn close_source(&mut self) -> Result<Metadata> {
        if self
            .source
            .as_ref()
            .is_some_and(|src| src.in_flight.is_some())
        {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "resumable writer has an unfinished source range",
            ));
        }
        let total = self.source.as_ref().map_or(0, |src| src.queued_len);

        // A small metadata-free conditional upload can stream in a single
        // idempotent media insert without opening a resumable session.
        // Exclude `if_version_not_match` because GCS idempotency token
        // deduplication is time-limited; once the dedup window expires,
        // replaying `ifGenerationNotMatch` can overwrite a newer generation
        // written in between, whereas a resumable session is single-use and
        // reconciles lost replies via status queries.
        if self.session_uri.is_none()
            && self.op.if_version_not_match().is_none()
            && total <= RESUMABLE_CHUNK_SIZE as u64
            && self
                .core
                .gcs_insert_request_metadata(&self.op, None)
                .is_empty()
        {
            let (reader, range) = match &self.source {
                Some(src) => src.slice(0, total)?,
                None => (Arc::new(()) as Arc<dyn oio::ReadDyn>, 0..0),
            };
            let req = self.core.gcs_insert_object_request(
                &self.path,
                Some(total),
                &self.op,
                Buffer::new(),
                Some(&self.insert_idempotency_token),
                None,
            )?;
            let resp = self.core.send_source(&self.ctx, req, reader, range).await?;
            if resp.status() == StatusCode::OK || resp.status() == StatusCode::CREATED {
                let metadata =
                    GcsCore::build_metadata_from_object_response(&self.path, resp.into_body())?;
                return self.finish_source(metadata, total);
            }
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("InsertObject"))
                    .with_caller_condition(self.op.is_conditional()),
                resp,
            ));
        }

        self.flush_source_until().await?;
        let start = self.offset;

        if let Some(metadata) = self.check_finalize_status(start, total).await? {
            return self.finish_source(metadata, total);
        }

        let (reader, range) = match &self.source {
            Some(src) => src.slice(start, total)?,
            None => (Arc::new(()) as Arc<dyn oio::ReadDyn>, 0..0),
        };
        let session_uri = self.ensure_session().await?.to_string();
        self.finalize_state = FinalizeState::CheckStatus;
        let (resp, _) = self
            .core
            .gcs_upload_resumable_chunk_source(
                &self.ctx,
                &session_uri,
                start,
                Some(total),
                reader,
                range,
            )
            .await
            .map_err(session_error)?;

        if resp.status() == StatusCode::PERMANENT_REDIRECT {
            return Err(self.handle_incomplete_final_308(&resp, start, total));
        }

        if resp.status() == StatusCode::OK || resp.status() == StatusCode::CREATED {
            let metadata =
                GcsCore::build_metadata_from_object_response(&self.path, resp.into_body())
                    .map_err(session_error)?;
            return self.finish_source(metadata, total);
        }

        let err = session_error(parse_error(
            ErrorContext::new(ServiceOperation("UploadResumableChunk"))
                .with_caller_condition(self.op.is_conditional()),
            resp,
        ));
        if !err.is_temporary() {
            self.finalize_state = FinalizeState::Ready;
        }
        Err(err)
    }
}

impl oio::Write for ResumableWriter {
    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        if self.op.source().is_some() || self.source.is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "GCS streamed writes do not support resume_token",
            ));
        }
        Self::check_checkpoint(self.crc32c.as_ref())?;
        if self.state != ResumableState::Open {
            return Ok(None);
        }
        let Some(uri) = &self.session_uri else {
            return Ok(None);
        };
        Self::validate_session(&self.core.endpoint, uri, self.offset)?;
        Ok(Some(oio::session_write_resume_token(uri, self.offset)))
    }

    async fn write(&mut self, body: Buffer) -> Result<()> {
        if self.state != ResumableState::Open {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "resumable writer is aborting or finished",
            ));
        }
        if self.source.is_some() || self.op.source().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "cannot mix reader and buffer writes",
            ));
        }
        self.flush_pending().await?;
        if let Some(WriteCrc32c::Computed(digest)) = &mut self.crc32c {
            // Hash input after the previous flush succeeds so a retried write counts it once.
            for chunk in body.clone() {
                digest.update(&chunk);
            }
        }
        self.pending.push(body);
        Ok(())
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        if self.state != ResumableState::Open {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "resumable writer is aborting or finished",
            ));
        }
        if self.crc32c.is_some() || self.op.resume_token().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "GCS reader input does not support resume_token or write checksums",
            ));
        }
        if !self.pending.is_empty()
            || (self.source.is_none() && (self.session_uri.is_some() || self.offset > 0))
        {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "cannot mix reader input with pending data",
            ));
        }
        let len = range
            .end
            .checked_sub(range.start)
            .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted write source range"))?;

        if let Some(src) = &mut self.source
            && let Some(pending_range) = &src.in_flight
        {
            if *pending_range != range {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "resumable writer has an unfinished source range",
                ));
            }
            // Refresh the in-flight segment's reader so replay-intercepting layers
            // (such as ThrottleLayer) observe every retry.
            if let Some(last) = src.segments.back_mut() {
                last.reader = reader;
            }
        } else {
            let current_len = self.source.as_ref().map_or(0, |src| src.queued_len);
            let new_queued = current_len
                .checked_add(len)
                .filter(|&n| n <= MAX_OBJECT_SIZE)
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::ConfigInvalid,
                        "GCS upload exceeds the maximum object size",
                    )
                })?;
            let src = self.source.get_or_insert_with(|| SourceStream {
                segments: VecDeque::new(),
                queued_len: 0,
                in_flight: None,
            });
            if len > 0 {
                let dest_start = src.queued_len;
                src.segments.push_back(SourceSegment {
                    dest_start,
                    reader,
                    range: range.clone(),
                });
                src.queued_len = new_queued;
                src.in_flight = Some(range);
            }
        }
        self.flush_source_until().await?;
        if let Some(src) = &mut self.source {
            src.in_flight = None;
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        if self.state != ResumableState::Open {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "resumable writer is aborting or finished",
            ));
        }
        if self.source.is_some() || self.op.source().is_some() {
            return self.close_source().await;
        }
        let crc32c = self.crc32c.as_ref().map(WriteCrc32c::digest);
        // A body that fits in one chunk has no partial upload to resume, so it skips the
        // request that opens a resumable session.
        if self.session_uri.is_none() && self.pending.len() <= RESUMABLE_CHUNK_SIZE {
            let body = self.pending.clone().collect();
            let metadata = self.write_once(body, crc32c).await?;
            self.state = ResumableState::Done;
            self.pending.clear();
            return Ok(metadata);
        }

        self.flush_pending().await?;
        let body = self.pending.clone().collect();
        let start = self.offset;
        let total = self.chunk_end(body.len())?;

        if let Some(metadata) = self.check_finalize_status(start, total).await? {
            return self.finish(metadata, total, crc32c);
        }

        let session_uri = self.ensure_session().await?.to_string();
        self.finalize_state = FinalizeState::CheckStatus;
        let resp = self
            .core
            .gcs_upload_resumable_chunk(&self.ctx, &session_uri, start, body, Some(total), crc32c)
            .await
            .map_err(session_error)?;

        if resp.status() == StatusCode::PERMANENT_REDIRECT {
            return Err(self.handle_incomplete_final_308(&resp, start, total));
        }

        if resp.status() == StatusCode::OK || resp.status() == StatusCode::CREATED {
            let metadata =
                GcsCore::build_metadata_from_object_response(&self.path, resp.into_body())
                    .map_err(session_error)?;
            return self.finish(metadata, total, crc32c);
        }

        let err = session_error(parse_error(
            ErrorContext::new(ServiceOperation("UploadResumableChunk"))
                .with_caller_condition(self.op.is_conditional()),
            resp,
        ));
        if !err.is_temporary() && err.kind() != ErrorKind::ChecksumMismatch {
            self.finalize_state = FinalizeState::Ready;
        }
        Err(err)
    }

    async fn abort(&mut self) -> Result<()> {
        if self.state == ResumableState::Done {
            return Ok(());
        }
        self.state = ResumableState::Aborting;
        let Some(session_uri) = self.session_uri.as_deref() else {
            self.pending.clear();
            self.source = None;
            self.state = ResumableState::Done;
            return Ok(());
        };
        let resp = self
            .core
            .gcs_cancel_resumable_upload(&self.ctx, session_uri)
            .await
            .map_err(session_error)?;
        if !resp.status().is_success()
            && resp.status().as_u16() != 499
            && resp.status() != StatusCode::NOT_FOUND
            && resp.status() != StatusCode::GONE
        {
            let error = session_error(parse_error(
                ErrorContext::new(ServiceOperation("CancelResumableUpload")),
                resp,
            ));
            // A session with a rejected final CRC32C replays its terminal error on DELETE.
            if error.kind() != ErrorKind::ChecksumMismatch {
                return Err(error);
            }
        }
        self.session_uri = None;
        self.finalize_state = FinalizeState::Ready;
        self.pending.clear();
        self.source = None;
        self.state = ResumableState::Done;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use bytes::Bytes;
    use http::Request;
    use http::Response;
    use http::header::CONTENT_LENGTH;
    use opendal_core::raw::oio::Write as _;

    use reqsign_core::ProvideCredentialChain;
    use reqsign_google::RequestSigner;
    use reqsign_google::TokenCredentialProvider;

    use super::super::core::constants::X_GOOG_GCS_IDEMPOTENCY_TOKEN;
    use super::*;
    use crate::Gcs;
    use crate::backend::GcsBackend;

    const SESSION_URI: &str = "https://storage.googleapis.com/session?upload_id=private";

    #[derive(Default)]
    struct MockState {
        uploaded: Vec<u8>,
        ranges: Vec<String>,
        fail_chunk_response: bool,
        fail_final_response: bool,
        fail_final_response_partially: bool,
        fail_insert_response: bool,
        fail_initiate_response: bool,
        finalized: bool,
        generation: Option<u64>,
        requests: Vec<String>,
        idempotency_tokens: Vec<Option<String>>,
        honor_idempotency_tokens: bool,
        insert_results_by_token: HashMap<String, (usize, u64)>,
    }

    #[derive(Clone, Copy)]
    enum MockFinalResponse {
        Committed(Option<&'static str>),
        BadRequest(&'static str),
        PreconditionFailed,
    }

    #[derive(Clone)]
    struct MockResumableTransport {
        state: Arc<Mutex<MockState>>,
        user_project: Option<&'static str>,
        insert_checksums: Option<(&'static str, &'static str)>,
        final_hash: Option<&'static str>,
        final_response: MockFinalResponse,
    }

    impl Default for MockResumableTransport {
        fn default() -> Self {
            Self {
                state: Arc::new(Mutex::new(MockState {
                    honor_idempotency_tokens: true,
                    ..Default::default()
                })),
                insert_checksums: None,
                user_project: None,
                final_hash: None,
                final_response: MockFinalResponse::Committed(None),
            }
        }
    }

    impl MockResumableTransport {
        fn fail_chunk_response(&self) {
            self.state.lock().unwrap().fail_chunk_response = true;
        }

        fn fail_final_response(&self) {
            self.state.lock().unwrap().fail_final_response = true;
        }

        fn fail_final_response_partially(&self) {
            self.state.lock().unwrap().fail_final_response_partially = true;
        }

        fn fail_insert_response(&self) {
            self.state.lock().unwrap().fail_insert_response = true;
        }

        fn fail_initiate_response(&self) {
            self.state.lock().unwrap().fail_initiate_response = true;
        }

        // Models a retry sent after GCS's deduplication window has passed.
        fn ignore_idempotency_tokens(&self) {
            self.state.lock().unwrap().honor_idempotency_tokens = false;
        }

        fn idempotency_tokens(&self) -> Vec<Option<String>> {
            self.state.lock().unwrap().idempotency_tokens.clone()
        }

        fn existing_object(&self, generation: u64) {
            self.state.lock().unwrap().generation = Some(generation);
        }

        fn requests(&self) -> Vec<String> {
            self.state.lock().unwrap().requests.clone()
        }

        fn uploaded(&self) -> Vec<u8> {
            self.state.lock().unwrap().uploaded.clone()
        }

        fn ranges(&self) -> Vec<String> {
            self.state.lock().unwrap().ranges.clone()
        }

        fn response(
            status: StatusCode,
            range: Option<String>,
            body: Option<String>,
        ) -> Result<Response<HttpBody>> {
            let body = body.unwrap_or_default();
            let size = body.len() as u64;
            let mut response = Response::builder()
                .status(status)
                .header(CONTENT_LENGTH, size);
            if let Some(range) = range {
                response = response.header(RANGE, range);
            }
            Ok(response
                .body(HttpBody::from_buffer(Buffer::from(body)))
                .expect("mock response must build"))
        }

        fn completed_response(
            size: usize,
            generation: u64,
            crc32c: Option<&str>,
        ) -> Result<Response<HttpBody>> {
            let mut metadata = serde_json::json!({
                "size": size.to_string(),
                "generation": generation.to_string(),
            });
            if let Some(crc32c) = crc32c {
                metadata["crc32c"] = serde_json::json!(crc32c);
            }
            Self::response(StatusCode::OK, None, Some(metadata.to_string()))
        }

        fn finalized_response(&self, state: &MockState) -> Result<Response<HttpBody>> {
            match self.final_response {
                MockFinalResponse::Committed(crc32c) => Self::completed_response(
                    state.uploaded.len(),
                    state.generation.unwrap(),
                    crc32c,
                ),
                MockFinalResponse::PreconditionFailed => {
                    Self::response(StatusCode::PRECONDITION_FAILED, None, None)
                }
                MockFinalResponse::BadRequest(error) => {
                    Self::response(StatusCode::BAD_REQUEST, None, Some(error.to_owned()))
                }
            }
        }

        // https://cloud.google.com/storage/docs/json_api/v1/objects/insert: ifGenerationMatch=0
        // passes only when no live object exists, and ifGenerationNotMatch fails when no live
        // object exists. GCS does not document the status for the second case; 412 is assumed.
        fn precondition_failure(query: &str, generation: Option<u64>) -> Option<StatusCode> {
            query
                .split('&')
                .find_map(|pair| match (pair.split_once('='), generation) {
                    (Some(("ifGenerationMatch", v)), _) => (v.parse::<u64>().unwrap()
                        != generation.unwrap_or(0))
                    .then_some(StatusCode::PRECONDITION_FAILED),
                    (Some(("ifGenerationNotMatch", _)), None) => {
                        Some(StatusCode::PRECONDITION_FAILED)
                    }
                    (Some(("ifGenerationNotMatch", v)), Some(current)) => {
                        (v.parse::<u64>().unwrap() == current).then_some(StatusCode::NOT_MODIFIED)
                    }
                    _ => None,
                })
        }
    }

    impl HttpTransport for MockResumableTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let query = req.uri().query().unwrap_or_default().to_string();
            let projects = query
                .split('&')
                .filter_map(|v| v.strip_prefix("userProject="))
                .collect::<Vec<_>>();
            let expected = if req.method() == http::Method::POST {
                self.user_project
            } else {
                None
            };
            assert_eq!(projects, expected.into_iter().collect::<Vec<_>>());
            let kind = match *req.method() {
                http::Method::POST if query.contains("uploadType=resumable") => {
                    "initiate".to_string()
                }
                http::Method::POST => format!("insert {query}"),
                _ => "chunk".to_string(),
            };
            let token = req
                .headers()
                .get(X_GOOG_GCS_IDEMPOTENCY_TOKEN)
                .map(|v| v.to_str().unwrap().to_string());
            {
                let mut state = self.state.lock().unwrap();
                state.requests.push(kind);
                state.idempotency_tokens.push(token.clone());
            }

            if let Some((request_crc32c, receipt_crc32c)) = self.insert_checksums {
                assert_eq!(req.method(), http::Method::POST);
                assert!(
                    query
                        .split('&')
                        .any(|param| param == "uploadType=multipart")
                );
                let boundary = parse_multipart_boundary(req.headers())
                    .unwrap()
                    .expect("insert must contain multipart object metadata");
                let body = String::from_utf8(req.body().to_vec()).unwrap();
                let (_, parts) = body.split_once("\r\n\r\n").unwrap();
                let (metadata, media) = parts.split_once(&format!("\r\n--{boundary}\r\n")).unwrap();
                let metadata: serde_json::Value = serde_json::from_str(metadata).unwrap();
                assert_eq!(
                    metadata["crc32c"], request_crc32c,
                    "CRC32C in insert metadata"
                );
                let (_, media) = media.split_once("\r\n\r\n").unwrap();
                let (media, _) = media.split_once(&format!("\r\n--{boundary}--")).unwrap();
                return Self::completed_response(media.len(), 1, Some(receipt_crc32c));
            }

            if req.method() == http::Method::POST && !query.contains("uploadType=resumable") {
                let mut state = self.state.lock().unwrap();
                if state.honor_idempotency_tokens
                    && let Some((size, generation)) = token
                        .as_ref()
                        .and_then(|t| state.insert_results_by_token.get(t))
                {
                    return Self::completed_response(*size, *generation, None);
                }
                if let Some(status) = Self::precondition_failure(&query, state.generation) {
                    return Self::response(status, None, None);
                }
                state.uploaded = req.body().to_vec();
                let generation = state.generation.map_or(1, |g| g + 1);
                state.generation = Some(generation);
                if let Some(token) = token {
                    let size = state.uploaded.len();
                    state
                        .insert_results_by_token
                        .insert(token, (size, generation));
                }
                if state.fail_insert_response {
                    state.fail_insert_response = false;
                    return Err(
                        Error::new(ErrorKind::Unexpected, "mock lost insert response")
                            .set_temporary(),
                    );
                }
                return Self::completed_response(state.uploaded.len(), generation, None);
            }

            let hash = req
                .headers()
                .get("x-goog-hash")
                .map(|value| value.to_str().unwrap());
            if req.method() == http::Method::POST {
                assert_eq!(hash, None, "session initiation must not send a hash header");
                let metadata: serde_json::Value =
                    serde_json::from_slice(&req.body().to_bytes()).unwrap();
                assert!(
                    metadata.get("crc32c").is_none(),
                    "session initiation must not send CRC32C metadata"
                );
                let mut state = self.state.lock().unwrap();
                if state.fail_initiate_response {
                    state.fail_initiate_response = false;
                    return Err(
                        Error::new(ErrorKind::Unexpected, "mock lost initiate response")
                            .set_temporary(),
                    );
                }
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header(LOCATION, SESSION_URI)
                    .header(CONTENT_LENGTH, 0)
                    .body(HttpBody::empty())
                    .expect("mock response must build"));
            }

            assert_eq!(req.method(), http::Method::PUT);
            assert_eq!(req.uri(), SESSION_URI);

            let content_range = req
                .headers()
                .get("content-range")
                .unwrap()
                .to_str()
                .unwrap()
                .to_string();
            let body = req.body().to_bytes();
            let mut state = self.state.lock().unwrap();
            state.ranges.push(content_range.clone());

            if body.is_empty() {
                assert_eq!(hash, None, "a status query must not send a hash header");
                if state.finalized {
                    return self.finalized_response(&state);
                }
                let range = (!state.uploaded.is_empty())
                    .then(|| format!("bytes=0-{}", state.uploaded.len() - 1));
                return Self::response(StatusCode::PERMANENT_REDIRECT, range, None);
            }

            let value = content_range.strip_prefix("bytes ").unwrap();
            let (range, total) = value.split_once('/').unwrap();
            let (start, end) = range.split_once('-').unwrap();
            let start = start.parse::<usize>().unwrap();
            let end = end.parse::<usize>().unwrap();
            assert_eq!(end + 1 - start, body.len());
            assert!(start <= state.uploaded.len());
            let persisted = (state.uploaded.len() - start).min(body.len());
            assert_eq!(
                &state.uploaded[start..start + persisted],
                &body[..persisted]
            );
            let remaining = &body[persisted..];

            if total == "*" {
                assert_eq!(hash, None, "a non-final PUT must not send a hash header");
                if state.fail_chunk_response {
                    state.fail_chunk_response = false;
                    state
                        .uploaded
                        .extend_from_slice(&remaining[..remaining.len() / 2]);
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "mock lost chunk response for upload_id=private",
                    )
                    .set_temporary());
                }
                state.uploaded.extend_from_slice(remaining);
                let range = Some(format!("bytes=0-{}", state.uploaded.len() - 1));
                return Self::response(StatusCode::PERMANENT_REDIRECT, range, None);
            }

            assert_eq!(hash, self.final_hash, "hash header on the final data PUT");
            if state.fail_final_response_partially {
                state.fail_final_response_partially = false;
                state
                    .uploaded
                    .extend_from_slice(&remaining[..remaining.len() / 2]);
                return Err(
                    Error::new(ErrorKind::Unexpected, "mock lost partial final response")
                        .set_temporary(),
                );
            }
            assert_eq!(
                total.parse::<usize>().unwrap(),
                state.uploaded.len() + remaining.len()
            );
            if matches!(self.final_response, MockFinalResponse::Committed(_)) {
                state.uploaded.extend_from_slice(remaining);
                state.generation = Some(state.generation.map_or(1, |g| g + 1));
            }
            state.finalized = true;
            if state.fail_final_response {
                state.fail_final_response = false;
                return Err(
                    Error::new(ErrorKind::Unexpected, "mock lost final response").set_temporary(),
                );
            }
            self.finalized_response(&state)
        }
    }

    fn test_writer(transport: MockResumableTransport) -> GcsWriters {
        test_writer_with(transport, {
            let mut options = options::WriteOptions::default();
            options.if_not_exists = true;
            options
        })
    }

    fn test_writer_with(
        transport: MockResumableTransport,
        options: options::WriteOptions,
    ) -> GcsWriters {
        let core = Arc::new(GcsCore {
            info: ServiceInfo::new("gcs", "/", "test-bucket"),
            capability: Capability::new()
                .with_write(true)
                .with_write_can_empty(true)
                .with_write_can_multi(true)
                .with_write_with_resume_token(true)
                .with_write_with_user_metadata(true)
                .with_write_with_if_not_exists(true)
                .with_write_with_if_version_match(true)
                .with_write_with_if_version_not_match(true)
                .with_write_with_checksum(true),
            endpoint: "https://storage.googleapis.com".to_string(),
            bucket: "test-bucket".to_string(),
            root: "/".to_string(),
            sign_ctx: opendal_reqsign::context(),
            credential_provider: Arc::new(
                ProvideCredentialChain::new().push(TokenCredentialProvider::new("test-token")),
            ),
            request_signer: Arc::new(RequestSigner::new("storage")),
            signers: HttpTransportCache::new(),
            user_project: transport.user_project.map(str::to_string),
            predefined_acl: None,
            default_storage_class: None,
            skip_signature: true,
        });
        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
        let (op, _) = OpWrite::from_options(&core.capability, options).unwrap();
        Service::write(&GcsBackend { core }, &ctx, "object", op).unwrap()
    }

    #[tokio::test]
    async fn replay_confirms_only_submitted_chunks_and_checks_completed_size() {
        let transport = MockResumableTransport::default();
        let n = RESUMABLE_CHUNK_SIZE;
        transport.state.lock().unwrap().uploaded = vec![7; 3 * n];
        let token = oio::session_write_resume_token(SESSION_URI, n as u64);
        let mut options = options::WriteOptions::default();
        options.if_not_exists = true;
        options.resume_token = Some(token.clone());
        let mut writer = test_writer_with(transport.clone(), options.clone());
        writer.write(vec![7; n + 1].into()).await.unwrap();
        writer.write(vec![7; n].into()).await.unwrap();
        assert_eq!(
            writer.resume_token().unwrap().unwrap().offset(),
            (2 * n) as u64
        );
        let metadata = writer.close().await.unwrap();
        assert_eq!(metadata.content_length(), (3 * n + 1) as u64);
        assert!(writer.resume_token().unwrap().is_none());

        let mut stale = test_writer_with(transport.clone(), options);
        let err = stale.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("size differs"));
        assert_eq!(stale.resume_token().unwrap(), Some(token));
        assert_eq!(transport.ranges().last().unwrap(), &format!("bytes */{n}"));
    }

    #[test]
    fn acknowledgments_require_one_contiguous_bounded_range() {
        for range in [
            "bytes=1-8",
            "bytes=0-+8",
            "bytes=0-18446744073709551615",
            "bytes=0-5497558138880",
        ] {
            let resp = Response::builder()
                .header(RANGE, range)
                .body(Buffer::new())
                .unwrap();
            assert_eq!(
                ResumableWriter::persisted_offset(&resp).unwrap_err().kind(),
                ErrorKind::Unexpected
            );
        }
        let resp = Response::builder()
            .header(RANGE, "bytes=0-8")
            .header(RANGE, "bytes=0-3")
            .body(Buffer::new())
            .unwrap();
        assert!(ResumableWriter::persisted_offset(&resp).is_err());
    }

    #[tokio::test]
    async fn retry_write_resends_interrupted_chunk_before_accepting_input() {
        let transport = MockResumableTransport::default();
        transport.fail_chunk_response();
        let mut writer = test_writer(transport.clone());
        let mut expected = vec![7; RESUMABLE_CHUNK_SIZE + 3];
        let body = Buffer::from(Bytes::copy_from_slice(&expected));
        let next = Bytes::from_static(b"next");

        writer.write(body).await.unwrap();
        let err = writer.write(Buffer::from(next.clone())).await.unwrap_err();
        assert!(err.is_temporary());
        assert!(!format!("{err:?}").contains("private"));
        assert_eq!(writer.resume_token().unwrap().unwrap().offset(), 0);
        writer.write(Buffer::from(next.clone())).await.unwrap();
        let metadata = writer.close().await.unwrap();

        expected.extend_from_slice(&next);
        assert_eq!(transport.uploaded(), expected);
        assert_eq!(
            metadata.content_length(),
            (RESUMABLE_CHUNK_SIZE + 3 + next.len()) as u64
        );
        assert_eq!(
            transport.ranges(),
            vec![
                format!("bytes 0-{}/*", RESUMABLE_CHUNK_SIZE - 1),
                format!("bytes 0-{}/*", RESUMABLE_CHUNK_SIZE - 1),
                format!(
                    "bytes {}-{}/{}",
                    RESUMABLE_CHUNK_SIZE,
                    RESUMABLE_CHUNK_SIZE + 2 + next.len(),
                    RESUMABLE_CHUNK_SIZE + 3 + next.len()
                ),
            ]
        );
    }

    fn multi_chunk_body() -> Vec<u8> {
        let mut body = vec![7; RESUMABLE_CHUNK_SIZE];
        body.extend_from_slice(b"hello");
        body
    }

    #[tokio::test]
    async fn retry_close_reconciles_lost_final_response() {
        let transport = MockResumableTransport {
            user_project: Some("billing-project"),
            ..Default::default()
        };
        transport.fail_final_response();
        let mut writer = test_writer(transport.clone());
        let expected = multi_chunk_body();
        writer
            .write(Buffer::from(Bytes::copy_from_slice(&expected)))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();
        assert!(err.is_temporary());
        let metadata = writer.close().await.unwrap();

        let total = RESUMABLE_CHUNK_SIZE + 5;
        assert_eq!(transport.uploaded(), expected);
        assert_eq!(metadata.content_length(), total as u64);
        assert_eq!(
            transport.ranges(),
            vec![
                format!("bytes 0-{}/*", RESUMABLE_CHUNK_SIZE - 1),
                format!("bytes {RESUMABLE_CHUNK_SIZE}-{}/{total}", total - 1),
                format!("bytes */{total}"),
            ]
        );
    }

    #[tokio::test]
    async fn retry_close_reports_lost_precondition_failure() {
        let transport = MockResumableTransport {
            final_response: MockFinalResponse::PreconditionFailed,
            ..Default::default()
        };
        transport.fail_final_response();
        let mut writer = test_writer(transport);
        writer
            .write(Buffer::from(multi_chunk_body()))
            .await
            .unwrap();

        assert!(writer.close().await.unwrap_err().is_temporary());
        let err = writer.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(!err.is_temporary());
    }

    #[tokio::test]
    async fn close_resumable_requires_matching_crc32c_receipt() {
        // CRC32C of 8 MiB of 0x07 followed by "hello", in big-endian byte order.
        let checksum = Checksum::new(ChecksumAlgo::Crc32c, [0x0e, 0x9e, 0x4d, 0x7f]);
        for (lose_final_response, receipt_crc32c, expect_success) in [
            (false, Some("Dp5Nfw=="), true),
            (true, Some("Dp5Nfw=="), true),
            (false, None, false),
            (true, Some("AAAAAA=="), false),
        ] {
            let transport = MockResumableTransport {
                final_hash: Some("crc32c=Dp5Nfw=="),
                final_response: MockFinalResponse::Committed(receipt_crc32c),
                ..Default::default()
            };
            if lose_final_response {
                transport.fail_final_response();
            }
            let mut options = options::WriteOptions::default();
            options.checksum = Some(WriteChecksum::Algo(ChecksumAlgo::Crc32c));
            let mut writer = test_writer_with(transport.clone(), options);
            let mut body = Buffer::from(multi_chunk_body());
            writer
                .write(body.split_to(RESUMABLE_CHUNK_SIZE))
                .await
                .unwrap();
            writer.write(body).await.unwrap();
            if lose_final_response {
                let error = writer.close().await.expect_err("final response was lost");
                assert!(error.is_temporary());
            }

            let total = RESUMABLE_CHUNK_SIZE + 5;
            let result = writer.close().await;
            let mut ranges = vec![
                format!("bytes 0-{}/*", RESUMABLE_CHUNK_SIZE - 1),
                format!("bytes {RESUMABLE_CHUNK_SIZE}-{}/{total}", total - 1),
            ];
            if lose_final_response {
                ranges.push(format!("bytes */{total}"));
            }
            assert_eq!(transport.ranges(), ranges);
            if expect_success {
                let metadata = result.unwrap();
                assert_eq!(metadata.checksum().as_ref(), Some(&checksum));
                assert_eq!(metadata.content_length(), total as u64);
                assert_eq!(metadata.version(), Some("1"));
            } else {
                let error = result.expect_err("close must reject an unconfirmed CRC32C receipt");
                assert_eq!(error.kind(), ErrorKind::Unexpected);
                assert!(!error.is_temporary());
            }
        }
    }

    #[tokio::test]
    async fn resumed_close_requires_the_expected_crc32c_even_with_a_matching_size() {
        let transport = MockResumableTransport {
            final_hash: Some("crc32c=AAAAAA=="),
            final_response: MockFinalResponse::Committed(Some("Dp5Nfw==")),
            ..Default::default()
        };
        let mut options = options::WriteOptions::default();
        options.checksum = Some(WriteChecksum::Expected(Checksum::new(
            ChecksumAlgo::Crc32c,
            [0; 4],
        )));
        let token = oio::session_write_resume_token(SESSION_URI, 0);
        options.resume_token = Some(token.clone());
        let mut writer = test_writer_with(transport, options);
        writer.write(Buffer::from("hello")).await.unwrap();
        let err = writer.close().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.to_string().contains("CRC32C"));
        assert_eq!(writer.resume_token().unwrap(), Some(token));
    }

    #[tokio::test]
    async fn close_resumable_rejects_incorrect_expected_crc32c() {
        let transport = MockResumableTransport {
            final_hash: Some("crc32c=AAAAAA=="),
            final_response: MockFinalResponse::BadRequest(
                r#"{"error":{"code":400,"message":"Provided CRC32C 'AAAAAA==' doesn't match calculated CRC32C 'Dp5Nfw=='.","errors":[{"reason":"invalid"}]}}"#,
            ),
            ..Default::default()
        };
        let mut options = options::WriteOptions::default();
        options.checksum = Some(WriteChecksum::Expected(Checksum::new(
            ChecksumAlgo::Crc32c,
            [0; 4],
        )));
        let mut writer = test_writer_with(transport.clone(), options);
        writer
            .write(Buffer::from(multi_chunk_body()))
            .await
            .unwrap();

        for _ in 0..2 {
            let error = writer
                .close()
                .await
                .expect_err("GCS rejected the final CRC32C");
            assert_eq!(error.kind(), ErrorKind::ChecksumMismatch);
            assert!(!error.is_temporary());
        }
        let total = RESUMABLE_CHUNK_SIZE + 5;
        assert_eq!(
            transport.ranges(),
            vec![
                format!("bytes 0-{}/*", RESUMABLE_CHUNK_SIZE - 1),
                format!("bytes {RESUMABLE_CHUNK_SIZE}-{}/{total}", total - 1),
                format!("bytes */{total}"),
            ]
        );
    }

    #[tokio::test]
    async fn retry_close_resends_after_incomplete_status() {
        let transport = MockResumableTransport::default();
        transport.fail_final_response_partially();
        let mut writer = test_writer(transport.clone());
        let expected = multi_chunk_body();
        writer
            .write(Buffer::from(Bytes::copy_from_slice(&expected)))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();
        assert!(err.is_temporary());
        let metadata = writer.close().await.unwrap();

        let total = RESUMABLE_CHUNK_SIZE + 5;
        assert_eq!(transport.uploaded(), expected);
        assert_eq!(metadata.content_length(), total as u64);
        assert_eq!(
            transport.ranges(),
            vec![
                format!("bytes 0-{}/*", RESUMABLE_CHUNK_SIZE - 1),
                format!("bytes {RESUMABLE_CHUNK_SIZE}-{}/{total}", total - 1),
                format!("bytes */{total}"),
                format!("bytes {RESUMABLE_CHUNK_SIZE}-{}/{total}", total - 1),
            ]
        );
    }

    #[tokio::test]
    async fn close_small_object_sends_one_conditional_insert() {
        let transport = MockResumableTransport::default();
        let mut writer = test_writer(transport.clone());
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let metadata = writer.close().await.unwrap();

        assert_eq!(metadata.content_length(), 5);
        assert_eq!(transport.uploaded(), b"hello".to_vec());
        assert_eq!(
            transport.requests(),
            vec!["insert uploadType=media&name=object&ifGenerationMatch=0".to_string()]
        );
    }

    #[tokio::test]
    async fn close_small_object_requires_matching_crc32c_receipt() {
        let body = "a complete GCS CRC32C control\n";
        // CRC32C of the payload from the GCS insert control, in big-endian byte order.
        let checksum = Checksum::new(ChecksumAlgo::Crc32c, [0xcf, 0xc6, 0x9a, 0x90]);
        for (receipt_crc32c, expected) in [
            ("z8aakA==", Ok(checksum)),
            ("AAAAAA==", Err(ErrorKind::Unexpected)),
        ] {
            let transport = MockResumableTransport {
                insert_checksums: Some(("z8aakA==", receipt_crc32c)),
                ..Default::default()
            };
            let op = Operator::new(
                Gcs::default()
                    .bucket("example")
                    .token("test-token".to_string())
                    .disable_config_load()
                    .disable_vm_metadata(),
            )
            .unwrap()
            .with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(transport.clone())),
            );
            let mut writer = op
                .writer_with("object")
                .content_type("application/octet-stream")
                .checksum(WriteChecksum::Fast)
                .await
                .unwrap();
            writer.write(body).await.unwrap();

            let result = writer.close().await;
            assert_eq!(transport.requests().len(), 1);
            match expected {
                Ok(checksum) => {
                    let metadata = result.expect("close must accept the matching CRC32C receipt");
                    assert_eq!(metadata.checksum(), Some(checksum));
                    assert_eq!(metadata.content_length(), body.len() as u64);
                }
                Err(kind) => {
                    let error = result.expect_err("close must reject a mismatched CRC32C receipt");
                    assert_eq!(error.kind(), kind);
                }
            }
        }
    }

    #[tokio::test]
    async fn close_full_chunk_sends_one_conditional_insert() {
        let transport = MockResumableTransport::default();
        let mut writer = test_writer(transport.clone());
        let expected = vec![7; RESUMABLE_CHUNK_SIZE];
        writer
            .write(Buffer::from(Bytes::copy_from_slice(&expected)))
            .await
            .unwrap();

        writer.close().await.unwrap();

        assert_eq!(transport.uploaded(), expected);
        assert_eq!(
            transport.requests(),
            vec!["insert uploadType=media&name=object&ifGenerationMatch=0".to_string()]
        );
    }

    #[tokio::test]
    async fn close_multi_chunk_object_uses_resumable_upload() {
        let transport = MockResumableTransport::default();
        let mut writer = test_writer(transport.clone());
        let expected = multi_chunk_body();
        writer
            .write(Buffer::from(Bytes::copy_from_slice(&expected)))
            .await
            .unwrap();

        writer.close().await.unwrap();

        assert_eq!(transport.uploaded(), expected);
        assert_eq!(transport.requests(), vec!["initiate", "chunk", "chunk"]);
    }

    #[tokio::test]
    async fn close_empty_object_sends_one_conditional_insert() {
        let transport = MockResumableTransport::default();
        let mut writer = test_writer(transport.clone());

        let metadata = writer.close().await.unwrap();

        assert_eq!(metadata.content_length(), 0);
        assert_eq!(transport.uploaded(), Vec::<u8>::new());
        assert_eq!(
            transport.requests(),
            vec!["insert uploadType=media&name=object&ifGenerationMatch=0".to_string()]
        );
    }

    #[tokio::test]
    async fn close_if_version_match_sends_one_conditional_insert() {
        let transport = MockResumableTransport::default();
        transport.existing_object(123);
        let mut options = options::WriteOptions::default();
        options.if_version_match = Some("123".to_string());
        let mut writer = test_writer_with(transport.clone(), options);
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let metadata = writer.close().await.unwrap();

        assert_eq!(metadata.version(), Some("124"));
        assert_eq!(transport.uploaded(), b"hello".to_vec());
        assert_eq!(
            transport.requests(),
            vec!["insert uploadType=media&name=object&ifGenerationMatch=123".to_string()]
        );
    }

    #[tokio::test]
    async fn close_stale_if_version_match_reports_condition_not_match() {
        let transport = MockResumableTransport::default();
        transport.existing_object(5);
        let mut options = options::WriteOptions::default();
        options.if_version_match = Some("4".to_string());
        let mut writer = test_writer_with(transport.clone(), options);
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(!err.is_temporary());
        assert_eq!(transport.uploaded(), Vec::<u8>::new());
        assert_eq!(
            transport.requests(),
            vec!["insert uploadType=media&name=object&ifGenerationMatch=4".to_string()]
        );
    }

    #[tokio::test]
    async fn close_if_version_not_match_sends_one_conditional_insert() {
        let transport = MockResumableTransport::default();
        transport.existing_object(5);
        let mut options = options::WriteOptions::default();
        options.if_version_not_match = Some("7".to_string());
        let mut writer = test_writer_with(transport.clone(), options);
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let metadata = writer.close().await.unwrap();

        assert_eq!(metadata.version(), Some("6"));
        assert_eq!(transport.uploaded(), b"hello".to_vec());
        assert_eq!(
            transport.requests(),
            vec!["insert uploadType=media&name=object&ifGenerationNotMatch=7".to_string()]
        );
    }

    #[tokio::test]
    async fn close_with_metadata_sends_one_conditional_multipart_insert() {
        let transport = MockResumableTransport::default();
        let mut options = options::WriteOptions::default();
        options.if_not_exists = true;
        options.content_type = Some("text/plain".to_string());
        options.user_metadata = Some(HashMap::from([("owner".to_string(), "alice".to_string())]));
        let mut writer = test_writer_with(transport.clone(), options);
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        writer.close().await.unwrap();

        assert_eq!(
            transport.requests(),
            vec!["insert uploadType=multipart&name=object&ifGenerationMatch=0".to_string()]
        );
        let sent = String::from_utf8(transport.uploaded()).unwrap();
        assert!(sent.contains(r#""contentType":"text/plain""#), "{sent}");
        assert!(sent.contains(r#""metadata":{"owner":"alice"}"#), "{sent}");
        assert!(sent.contains("hello"), "{sent}");
    }

    #[tokio::test]
    async fn retry_close_reuses_insert_idempotency_token_after_lost_response() {
        let transport = MockResumableTransport::default();
        transport.fail_insert_response();
        let mut writer = test_writer(transport.clone());
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();
        assert!(err.is_temporary());
        let metadata = writer.close().await.unwrap();

        assert_eq!(metadata.content_length(), 5);
        assert_eq!(metadata.version(), Some("1"));
        assert_eq!(transport.uploaded(), b"hello".to_vec());
        let tokens = transport.idempotency_tokens();
        assert_eq!(tokens.len(), 2);
        assert!(tokens[0].is_some());
        assert_eq!(tokens[0], tokens[1]);

        let other = MockResumableTransport::default();
        let mut other_writer = test_writer(other.clone());
        other_writer.close().await.unwrap();
        assert_ne!(other.idempotency_tokens()[0], tokens[0]);
    }

    #[tokio::test]
    async fn retry_close_reuses_session_idempotency_token_after_lost_response() {
        let transport = MockResumableTransport {
            user_project: Some("billing-project"),
            ..Default::default()
        };
        transport.fail_initiate_response();
        let mut writer = test_writer(transport.clone());
        let expected = multi_chunk_body();
        writer
            .write(Buffer::from(Bytes::copy_from_slice(&expected)))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();
        assert!(err.is_temporary());
        writer.close().await.unwrap();

        assert_eq!(transport.uploaded(), expected);
        assert_eq!(
            transport.requests(),
            vec!["initiate", "initiate", "chunk", "chunk"]
        );
        let tokens = transport.idempotency_tokens();
        assert!(tokens[0].is_some());
        assert_eq!(tokens[0], tokens[1]);

        let other = MockResumableTransport::default();
        let mut other_writer = test_writer(other.clone());
        other_writer
            .write(Buffer::from(Bytes::copy_from_slice(&expected)))
            .await
            .unwrap();
        other_writer.close().await.unwrap();
        assert_eq!(other.requests()[0], "initiate");
        assert_ne!(other.idempotency_tokens()[0], tokens[0]);
    }

    #[tokio::test]
    async fn close_if_version_not_match_on_missing_object_reports_condition_not_match() {
        let transport = MockResumableTransport::default();
        let mut options = options::WriteOptions::default();
        options.if_version_not_match = Some("7".to_string());
        let mut writer = test_writer_with(transport.clone(), options);
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(!err.is_temporary());
        assert_eq!(transport.uploaded(), Vec::<u8>::new());
    }

    #[tokio::test]
    async fn close_if_version_match_on_missing_object_reports_condition_not_match() {
        let transport = MockResumableTransport::default();
        let mut options = options::WriteOptions::default();
        options.if_version_match = Some("7".to_string());
        let mut writer = test_writer_with(transport.clone(), options);
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(!err.is_temporary());
        assert_eq!(transport.uploaded(), Vec::<u8>::new());
    }

    #[tokio::test]
    async fn close_current_if_version_not_match_reports_condition_not_match() {
        let transport = MockResumableTransport::default();
        transport.existing_object(5);
        let mut options = options::WriteOptions::default();
        options.if_version_not_match = Some("5".to_string());
        let mut writer = test_writer_with(transport.clone(), options);
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(!err.is_temporary());
        assert_eq!(transport.uploaded(), Vec::<u8>::new());
    }

    #[tokio::test]
    async fn retry_close_after_dedup_window_reports_precondition_failure() {
        let transport = MockResumableTransport::default();
        transport.fail_insert_response();
        transport.ignore_idempotency_tokens();
        let mut writer = test_writer(transport.clone());
        writer
            .write(Buffer::from(Bytes::from_static(b"hello")))
            .await
            .unwrap();

        let err = writer.close().await.unwrap_err();
        assert!(err.is_temporary());
        let err = writer.close().await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
        assert!(!err.is_temporary());
        let insert = "insert uploadType=media&name=object&ifGenerationMatch=0".to_string();
        assert_eq!(transport.requests(), vec![insert.clone(), insert]);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod write_source_tests {
    use std::collections::HashMap;
    use std::future::Future;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::task::{Context as TaskContext, Waker};

    use bytes::Bytes;
    use http::Request;
    use http::Response;
    use http::header::CONTENT_LENGTH;
    use opendal_core::raw::oio::Write as _;
    use reqsign_core::{Context as SignContext, ProvideCredential, ProvideCredentialChain};
    use reqsign_google::{Credential, RequestSigner, TokenCredentialProvider};

    use super::super::core::constants::X_GOOG_GCS_IDEMPOTENCY_TOKEN;
    use super::*;
    use crate::Gcs;

    const SESSION_URI: &str =
        "https://storage.googleapis.com/upload/storage/v1/b/test-bucket/o?upload_id=session-1";

    struct PatternSource {
        total_len: u64,
        slice_size: usize,
    }

    struct PatternStream {
        pos: u64,
        end: u64,
        slice_size: usize,
    }

    impl oio::ReadStream for PatternStream {
        async fn read(&mut self) -> Result<Buffer> {
            if self.pos >= self.end {
                return Ok(Buffer::new());
            }
            let len = ((self.end - self.pos) as usize).min(self.slice_size);
            let bytes: Vec<u8> = (0..len)
                .map(|i| ((self.pos + i as u64) % 251) as u8)
                .collect();
            self.pos += len as u64;
            Ok(Buffer::from(bytes))
        }
    }

    impl oio::Read for PatternSource {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let start = range.offset();
            let len = range.size().unwrap_or(self.total_len.saturating_sub(start));
            if start > self.total_len {
                return Err(Error::new(ErrorKind::RangeNotSatisfied, "range past EOF"));
            }
            let end = (start + len).min(self.total_len);
            Ok((
                RpRead::default(),
                Box::new(PatternStream {
                    pos: start,
                    end,
                    slice_size: self.slice_size,
                }),
            ))
        }

        async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
            panic!("streamed upload must call open")
        }
    }

    fn pattern_src(total_len: u64, slice_size: usize) -> Arc<dyn oio::ReadDyn> {
        Arc::new(PatternSource {
            total_len,
            slice_size,
        })
    }

    fn pattern_bytes(range: std::ops::Range<u64>) -> Vec<u8> {
        range.map(|i| (i % 251) as u8).collect()
    }

    async fn memory_reader(content: &[u8], chunk: usize) -> Result<Reader> {
        let op = Operator::new(services::Memory::default())?;
        op.write("input", content.to_vec()).await?;
        op.reader_with("input").chunk(chunk).await
    }

    #[derive(Clone)]
    struct RecordedStreamReq {
        streamed: bool,
        method: http::Method,
        uri: String,
        headers: http::HeaderMap,
        body: Bytes,
    }

    enum ScriptedStreamReply {
        Response(Response<Bytes>),
        BrokenBody(StatusCode),
        LostHeaders,
        ConnectionRefused,
        FailBeforeBody,
        PendingThenLost,
        Early308(&'static str),
    }

    struct FailingStream;

    impl HttpBodyStream for FailingStream {
        fn poll_next(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<Buffer>>> {
            std::task::Poll::Ready(Some(Err(Error::new(
                ErrorKind::Unexpected,
                "response body failed",
            )
            .set_temporary())))
        }
    }

    fn reply_status(status: StatusCode, body: impl Into<Bytes>) -> ScriptedStreamReply {
        ScriptedStreamReply::Response(
            Response::builder()
                .status(status)
                .body(body.into())
                .unwrap(),
        )
    }

    fn reply_headers(
        status: StatusCode,
        headers: &[(&str, &str)],
        body: impl Into<Bytes>,
    ) -> ScriptedStreamReply {
        let mut b = Response::builder().status(status);
        for (k, v) in headers {
            b = b.header(*k, *v);
        }
        ScriptedStreamReply::Response(b.body(body.into()).unwrap())
    }

    fn ok_json(size: u64, extra: &str) -> ScriptedStreamReply {
        let body = if extra.is_empty() {
            format!(r#"{{"size":"{size}"}}"#)
        } else {
            format!(r#"{{"size":"{size}",{extra}}}"#)
        };
        reply_status(StatusCode::OK, body)
    }

    fn session_ok() -> ScriptedStreamReply {
        reply_headers(StatusCode::OK, &[("location", SESSION_URI)], Bytes::new())
    }

    fn range_308(end: usize) -> ScriptedStreamReply {
        let hdr = format!("bytes=0-{end}");
        reply_headers(
            StatusCode::PERMANENT_REDIRECT,
            &[("range", &hdr)],
            Bytes::new(),
        )
    }

    fn init_mp(id: &str) -> ScriptedStreamReply {
        reply_status(
            StatusCode::OK,
            format!(
                "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
            ),
        )
    }

    fn part_ok(etag: &str) -> ScriptedStreamReply {
        reply_headers(StatusCode::OK, &[("etag", etag)], Bytes::new())
    }

    fn rate_limited() -> ScriptedStreamReply {
        reply_status(StatusCode::TOO_MANY_REQUESTS, Bytes::new())
    }

    fn conn_refused_err() -> Error {
        Error::new(ErrorKind::Unexpected, "connection refused")
            .set_source(std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                "connection refused",
            ))
            .set_temporary()
    }

    #[derive(Clone)]
    struct ScriptedStreamTransport {
        replies: Arc<Mutex<VecDeque<ScriptedStreamReply>>>,
        requests: Arc<Mutex<Vec<RecordedStreamReq>>>,
    }

    impl ScriptedStreamTransport {
        fn new(replies: Vec<ScriptedStreamReply>) -> Self {
            Self {
                replies: Arc::new(Mutex::new(VecDeque::from(replies))),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        async fn finish_reply(&self, reply: ScriptedStreamReply) -> Result<Response<HttpBody>> {
            match reply {
                ScriptedStreamReply::Response(resp) => {
                    Ok(resp.map(|b| HttpBody::from_buffer(Buffer::from(b))))
                }
                ScriptedStreamReply::BrokenBody(status) => Ok(Response::builder()
                    .status(status)
                    .body(HttpBody::new(FailingStream, None))
                    .unwrap()),
                ScriptedStreamReply::LostHeaders | ScriptedStreamReply::FailBeforeBody => {
                    Err(Error::new(
                        ErrorKind::Unexpected,
                        "connection dropped before response headers",
                    )
                    .set_temporary())
                }
                ScriptedStreamReply::ConnectionRefused => Err(conn_refused_err()),
                ScriptedStreamReply::PendingThenLost => {
                    tokio::task::yield_now().await;
                    Err(Error::new(
                        ErrorKind::Unexpected,
                        "connection dropped before response headers",
                    )
                    .set_temporary())
                }
                ScriptedStreamReply::Early308(_) => unreachable!(),
            }
        }
    }

    impl HttpTransport for ScriptedStreamTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.requests.lock().unwrap().push(RecordedStreamReq {
                streamed: false,
                method: req.method().clone(),
                uri: req.uri().to_string(),
                headers: req.headers().clone(),
                body: req.body().to_bytes(),
            });
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected buffered request");
            self.finish_reply(reply).await
        }

        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let front_special = {
                let mut q = self.replies.lock().unwrap();
                match q.front() {
                    Some(ScriptedStreamReply::Early308(_))
                    | Some(ScriptedStreamReply::FailBeforeBody) => q.pop_front(),
                    _ => None,
                }
            };
            let (parts, mut body) = req.into_parts();
            if let Some(reply) = front_special {
                match reply {
                    ScriptedStreamReply::FailBeforeBody => {
                        self.requests.lock().unwrap().push(RecordedStreamReq {
                            streamed: true,
                            method: parts.method,
                            uri: parts.uri.to_string(),
                            headers: parts.headers,
                            body: Bytes::new(),
                        });
                        return self.finish_reply(reply).await;
                    }
                    ScriptedStreamReply::Early308(range) => {
                        let partial = oio::ReadStream::read(&mut body).await?.to_bytes();
                        self.requests.lock().unwrap().push(RecordedStreamReq {
                            streamed: true,
                            method: parts.method,
                            uri: parts.uri.to_string(),
                            headers: parts.headers,
                            body: partial,
                        });
                        return Ok(Response::builder()
                            .status(StatusCode::PERMANENT_REDIRECT)
                            .header(RANGE, range)
                            .body(HttpBody::empty())
                            .unwrap());
                    }
                    _ => unreachable!(),
                }
            }
            let content = body.to_buffer().await?.to_bytes();
            self.requests.lock().unwrap().push(RecordedStreamReq {
                streamed: true,
                method: parts.method,
                uri: parts.uri.to_string(),
                headers: parts.headers,
                body: content,
            });
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected streamed request");
            self.finish_reply(reply).await
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum WriterWrapMode {
        Retry(usize),
        SkipSource,
    }

    #[derive(Debug, Clone, Copy)]
    struct WrapWriterLayer(WriterWrapMode);

    #[derive(Debug)]
    struct WrapWriterService {
        inner: Servicer,
        mode: WriterWrapMode,
    }

    struct WrappedWriter {
        inner: oio::Writer,
        mode: WriterWrapMode,
    }

    impl Layer for WrapWriterLayer {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(WrapWriterService {
                inner,
                mode: self.0,
            })
        }
    }

    impl Service for WrapWriterService {
        type Reader = oio::Reader;
        type Writer = WrappedWriter;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;

        fn info(&self) -> ServiceInfo {
            self.inner.info_dyn()
        }
        fn capability(&self) -> Capability {
            self.inner.capability_dyn()
        }
        fn hints(&self) -> Hints {
            self.inner.hints_dyn()
        }
        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> Result<RpCreateDir> {
            self.inner.create_dir_dyn(ctx, path, args).await
        }
        async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
            self.inner.stat_dyn(ctx, path, args).await
        }
        fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
            self.inner.read_dyn(ctx, path, args)
        }
        fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
            Ok(WrappedWriter {
                inner: self.inner.write_dyn(ctx, path, args)?,
                mode: self.mode,
            })
        }
        fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
            self.inner.delete_dyn(ctx)
        }
        fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
            self.inner.list_dyn(ctx, path, args)
        }
        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> Result<Self::Copier> {
            self.inner.copy_dyn(ctx, from, to, args)
        }
        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> Result<RpRename> {
            self.inner.rename_dyn(ctx, from, to, args).await
        }
        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> Result<RpPresign> {
            self.inner.presign_dyn(ctx, path, args).await
        }
    }

    impl oio::Write for WrappedWriter {
        async fn write(&mut self, bs: Buffer) -> Result<()> {
            let mut left = match self.mode {
                WriterWrapMode::Retry(n) => n,
                WriterWrapMode::SkipSource => 0,
            };
            loop {
                match self.inner.write_dyn(bs.clone()).await {
                    Ok(()) => return Ok(()),
                    Err(err) if err.is_temporary() && left > 0 => left -= 1,
                    Err(err) => return Err(err),
                }
            }
        }

        async fn write_source(
            &mut self,
            reader: Arc<dyn oio::ReadDyn>,
            range: std::ops::Range<u64>,
        ) -> Result<()> {
            let mut left = match self.mode {
                WriterWrapMode::SkipSource => return Ok(()),
                WriterWrapMode::Retry(n) => n,
            };
            loop {
                match self
                    .inner
                    .write_source_dyn(reader.clone(), range.clone())
                    .await
                {
                    Ok(()) => return Ok(()),
                    Err(err) if err.is_temporary() && left > 0 => left -= 1,
                    Err(err) => return Err(err),
                }
            }
        }

        async fn close(&mut self) -> Result<Metadata> {
            let mut left = match self.mode {
                WriterWrapMode::Retry(n) => n,
                WriterWrapMode::SkipSource => 0,
            };
            loop {
                match self.inner.close_dyn().await {
                    Ok(meta) => return Ok(meta),
                    Err(err) if err.is_temporary() && left > 0 => left -= 1,
                    Err(err) => return Err(err),
                }
            }
        }

        async fn abort(&mut self) -> Result<()> {
            self.inner.abort_dyn().await
        }
    }

    fn gcs_token_builder() -> Gcs {
        Gcs::default()
            .bucket("test-bucket")
            .token("bearer-secret".to_string())
            .disable_config_load()
            .disable_vm_metadata()
    }

    fn gcs_stream_operator(builder: Gcs, transport: ScriptedStreamTransport) -> Operator {
        Operator::new(builder)
            .expect("gcs operator must build")
            .with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(transport))
                    .with_executor(Executor::with(
                        opendal_executor_tokio::TokioExecutor::default(),
                    )),
            )
    }

    fn raw_cond_writer(
        op: &Operator,
        path: &str,
        opts: options::WriteOptions,
    ) -> Result<impl oio::Write> {
        let backend = Builder::build(gcs_token_builder())?;
        let (args, _) = OpWrite::from_options(&backend.capability(), opts)?;
        backend.write(op.context(), path, args)
    }

    fn make_core_with(
        provider: Arc<dyn reqsign_core::ProvideCredentialDyn<Credential = Credential>>,
    ) -> Arc<GcsCore> {
        Arc::new(GcsCore {
            info: ServiceInfo::new("gcs", "/", "test-bucket"),
            capability: Capability::new()
                .with_write(true)
                .with_write_can_empty(true)
                .with_write_can_multi(true),
            endpoint: "https://storage.googleapis.com".to_string(),
            bucket: "test-bucket".to_string(),
            root: "/".to_string(),
            sign_ctx: opendal_reqsign::context(),
            credential_provider: provider,
            request_signer: Arc::new(RequestSigner::new("storage")),
            signers: HttpTransportCache::new(),
            user_project: None,
            predefined_acl: None,
            default_storage_class: None,
            skip_signature: false,
        })
    }

    fn make_core() -> Arc<GcsCore> {
        make_core_with(Arc::new(
            ProvideCredentialChain::new().push(TokenCredentialProvider::new("secret")),
        ))
    }

    #[tokio::test]
    async fn write_source_unconditional_single_shot_json_media_and_xml_metadata() -> Result<()> {
        // 1. Metadata-free (non-empty and empty) uses JSON uploadType=media via fetch_stream.
        for (range, expected_body) in [(1..5, b"bcde".as_slice()), (2..2, b"".as_slice())] {
            let transport = ScriptedStreamTransport::new(vec![ok_json(
                expected_body.len() as u64,
                r#""etag":"\"e1\"","generation":"42","md5Hash":"md5val","crc32c":"z8aakA==""#,
            )]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder().user_project("bill-proj"), transport);
            let reader = memory_reader(b"abcdef", 2).await?;

            let meta = op.write("plain.bin", (reader, range)).await?;
            assert_eq!(meta.content_length(), expected_body.len() as u64);
            assert_eq!(meta.etag(), Some("\"e1\""));
            assert_eq!(meta.version(), Some("42"));
            assert_eq!(meta.content_md5(), Some("md5val"));
            assert_eq!(
                meta.checksum(),
                Some(Checksum::new(
                    ChecksumAlgo::Crc32c,
                    [0xcf, 0xc6, 0x9a, 0x90]
                ))
            );

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert!(recorded[0].streamed);
            assert_eq!(recorded[0].method, http::Method::POST);
            assert!(recorded[0].uri.contains("uploadType=media"));
            assert!(recorded[0].uri.contains("userProject=bill-proj"));
            assert_eq!(
                recorded[0].headers[http::header::AUTHORIZATION],
                "Bearer bearer-secret"
            );
            assert!(!recorded[0].headers.contains_key(http::header::HOST));
            assert_eq!(
                recorded[0].headers[CONTENT_LENGTH],
                expected_body.len().to_string()
            );
            assert_eq!(&recorded[0].body[..], expected_body);
        }

        // 2. Metadata-bearing single-shot uses XML PUT with GCS path encoding so dot-segments
        //    such as `album/../photo.jpg` target the same object name as metadata-free JSON writes.
        let transport = ScriptedStreamTransport::new(vec![reply_headers(
            StatusCode::OK,
            &[
                ("etag", "\"xml-etag\""),
                (X_GOOG_GENERATION, "99"),
                (X_GOOG_HASH, "crc32c=z8aakA==, md5=xmlmd5"),
            ],
            Bytes::new(),
        )]);
        let requests = transport.requests.clone();
        let op = gcs_stream_operator(
            gcs_token_builder()
                .user_project("bill-proj")
                .predefined_acl("publicRead")
                .default_storage_class("NEARLINE"),
            transport,
        );
        let reader = memory_reader(b"abcdef", 2).await?;
        let meta = op
            .write_with("album/../photo.jpg", (reader.clone(), 1..5))
            .content_type("text/plain")
            .content_disposition("inline")
            .content_encoding("gzip")
            .cache_control("max-age=60")
            .user_metadata([("env".to_string(), "prod".to_string())])
            .await?;
        assert_eq!(meta.content_length(), 4);
        assert_eq!(meta.etag(), Some("\"xml-etag\""));
        assert_eq!(meta.version(), Some("99"));
        assert_eq!(meta.content_md5(), Some("xmlmd5"));
        assert_eq!(
            meta.checksum(),
            Some(Checksum::new(
                ChecksumAlgo::Crc32c,
                [0xcf, 0xc6, 0x9a, 0x90]
            ))
        );

        {
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert!(recorded[0].streamed);
            assert_eq!(recorded[0].method, http::Method::PUT);
            assert_eq!(
                recorded[0].uri,
                "https://storage.googleapis.com/test-bucket/album%2F..%2Fphoto.jpg"
            );
            assert_eq!(recorded[0].headers[CONTENT_LENGTH], "4");
            assert_eq!(
                recorded[0].headers[http::header::CONTENT_TYPE],
                "text/plain"
            );
            assert_eq!(
                recorded[0].headers[http::header::CONTENT_DISPOSITION],
                "inline"
            );
            assert_eq!(recorded[0].headers[http::header::CONTENT_ENCODING], "gzip");
            assert_eq!(
                recorded[0].headers[http::header::CACHE_CONTROL],
                "max-age=60"
            );
            assert_eq!(recorded[0].headers["x-goog-meta-env"], "prod");
            assert_eq!(recorded[0].headers["x-goog-acl"], "public-read");
            assert_eq!(recorded[0].headers["x-goog-storage-class"], "NEARLINE");
            assert_eq!(recorded[0].headers["x-goog-user-project"], "bill-proj");
            assert_eq!(&recorded[0].body[..], b"bcde");
        }

        // 3. Post-2xx response-body read failure on write_once_source is marked persistent.
        let broken =
            ScriptedStreamTransport::new(vec![ScriptedStreamReply::BrokenBody(StatusCode::OK)]);
        let err = gcs_stream_operator(gcs_token_builder(), broken)
            .write("broken.bin", (reader, 0..4))
            .await
            .unwrap_err();
        assert!(err.is_persistent(), "{err}");
        Ok(())
    }

    #[tokio::test]
    async fn write_source_unconditional_multipart_streams_parts_and_commits_in_order() -> Result<()>
    {
        let part_size = 5 * 1024 * 1024;
        let total = (2 * part_size + 1024) as u64;
        let payload = pattern_bytes(0..total);
        for concurrent in [1usize, 3] {
            let transport = ScriptedStreamTransport::new(vec![
                init_mp("up-123"),
                part_ok("\"p-a\""),
                part_ok("\"p-b\""),
                part_ok("\"p-c\""),
                reply_headers(
                    StatusCode::OK,
                    &[("etag", "\"final-etag\""), (X_GOOG_GENERATION, "777")],
                    Bytes::new(),
                ),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(
                gcs_token_builder()
                    .user_project("proj")
                    .default_storage_class("NEARLINE"),
                transport,
            );
            let reader = memory_reader(&payload, 1024 * 1024).await?;

            let meta = op
                .write_with("multi.bin", (reader, 0..total))
                .chunk(part_size)
                .concurrent(concurrent)
                .content_type("application/octet-stream")
                .await?;
            assert_eq!(meta.content_length(), total);
            assert_eq!(meta.etag(), Some("\"final-etag\""));
            assert_eq!(meta.version(), Some("777"));

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 5);
            assert!(!recorded[0].streamed);
            assert!(recorded[0].uri.ends_with("/test-bucket/multi.bin?uploads"));
            assert_eq!(recorded[0].headers["x-goog-user-project"], "proj");
            assert_eq!(recorded[0].headers["x-goog-storage-class"], "NEARLINE");

            let mut by_part = HashMap::new();
            for req in &recorded[1..4] {
                assert!(req.streamed, "UploadPart must use fetch_stream");
                assert_eq!(req.method, http::Method::PUT);
                assert_eq!(req.headers["x-goog-user-project"], "proj");
                assert_eq!(
                    req.headers[http::header::AUTHORIZATION],
                    "Bearer bearer-secret"
                );
                let num: usize = req
                    .uri
                    .split_once("partNumber=")
                    .unwrap()
                    .1
                    .split_once('&')
                    .unwrap()
                    .0
                    .parse()
                    .unwrap();
                by_part.insert(num, req.body.clone());
            }
            assert_eq!(&by_part[&1][..], &payload[..part_size]);
            assert_eq!(&by_part[&2][..], &payload[part_size..2 * part_size]);
            assert_eq!(&by_part[&3][..], &payload[2 * part_size..]);

            let commit = &recorded[4];
            assert!(!commit.streamed);
            assert!(
                commit
                    .uri
                    .ends_with("/test-bucket/multi.bin?uploadId=up-123")
            );
            let xml = std::str::from_utf8(&commit.body).unwrap();
            let p1 = xml.find("<PartNumber>1</PartNumber>").unwrap();
            let p2 = xml.find("<PartNumber>2</PartNumber>").unwrap();
            let p3 = xml.find("<PartNumber>3</PartNumber>").unwrap();
            assert!(p1 < p2 && p2 < p3, "{xml}");
        }

        // CompleteMultipartUpload post-2xx response-body failure is marked persistent.
        let transport = ScriptedStreamTransport::new(vec![
            init_mp("up-broken"),
            part_ok("\"p1\""),
            part_ok("\"p2\""),
            ScriptedStreamReply::BrokenBody(StatusCode::OK),
            reply_status(StatusCode::NO_CONTENT, Bytes::new()),
        ]);
        let op = gcs_stream_operator(gcs_token_builder(), transport);
        let reader = memory_reader(&payload[..(part_size + 10)], 1024 * 1024).await?;
        let err = op
            .write_with("commit-broken.bin", (reader, 0..(part_size as u64 + 10)))
            .chunk(part_size)
            .await
            .unwrap_err();
        assert!(err.is_persistent(), "{err}");
        Ok(())
    }

    #[tokio::test]
    async fn write_source_redirects_and_mid_stream_abort() -> Result<()> {
        // Same-origin 307 keeps Bearer (without Host); cross-origin 308 drops Bearer even if redirected back.
        let transport = ScriptedStreamTransport::new(vec![
            reply_headers(
                StatusCode::TEMPORARY_REDIRECT,
                &[(
                    "location",
                    "/upload/storage/v1/b/test-bucket/o?uploadType=media&name=hop1",
                )],
                Bytes::new(),
            ),
            reply_headers(
                StatusCode::PERMANENT_REDIRECT,
                &[("location", "https://other.example/upload")],
                Bytes::new(),
            ),
            reply_headers(
                StatusCode::TEMPORARY_REDIRECT,
                &[("location", "https://storage.googleapis.com/back")],
                Bytes::new(),
            ),
            ok_json(4, r#""generation":"1""#),
        ]);
        let requests = transport.requests.clone();
        let op = gcs_stream_operator(gcs_token_builder(), transport);
        let reader = memory_reader(b"abcdef", 2).await?;
        op.write("redir.bin", (reader, 1..5)).await?;

        {
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 4);
            assert_eq!(
                recorded[0].headers[http::header::AUTHORIZATION],
                "Bearer bearer-secret"
            );
            assert_eq!(
                recorded[1].headers[http::header::AUTHORIZATION],
                "Bearer bearer-secret"
            );
            assert!(!recorded[1].headers.contains_key(http::header::HOST));
            assert!(
                !recorded[2]
                    .headers
                    .contains_key(http::header::AUTHORIZATION)
            );
            assert!(
                !recorded[3]
                    .headers
                    .contains_key(http::header::AUTHORIZATION)
            );
            assert!(recorded.iter().all(|r| &r.body[..] == b"bcde"));
        }

        // Cross-origin redirect with sensitive header returns Unsupported without leaking header.
        {
            let transport = ScriptedStreamTransport::new(vec![reply_headers(
                StatusCode::TEMPORARY_REDIRECT,
                &[("location", "https://other.example/upload")],
                Bytes::new(),
            )]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let mut sensitive = http::HeaderValue::from_static("secret-key");
            sensitive.set_sensitive(true);
            let req = Request::put("https://storage.googleapis.com/test-bucket/a.bin")
                .header("x-goog-encryption-key", sensitive)
                .body(Buffer::new())
                .unwrap();
            let err = make_core()
                .send_source(op.context(), req, pattern_src(16, 4), 0..4)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);
            assert_eq!(requests.lock().unwrap().len(), 1);
        }

        // Mid-stream short reader on part 2 aborts multipart upload and never completes it.
        let part_size = 5 * 1024 * 1024;
        let transport = ScriptedStreamTransport::new(vec![
            init_mp("up-abort"),
            part_ok("\"p1\""),
            reply_status(StatusCode::NO_CONTENT, Bytes::new()),
        ]);
        let requests = transport.requests.clone();
        let op = gcs_stream_operator(gcs_token_builder(), transport);
        let short_reader = memory_reader(&vec![1u8; part_size + 100], 1024 * 1024).await?;
        let err = op
            .write_with("abort.bin", (short_reader, 0..(part_size as u64 + 500)))
            .chunk(part_size)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        let recorded = requests.lock().unwrap();
        assert_eq!(recorded.len(), 3);
        assert_eq!(recorded[2].method, http::Method::DELETE);
        assert!(recorded[2].uri.ends_with("?uploadId=up-abort"));
        Ok(())
    }

    #[tokio::test]
    async fn write_source_conditional_small_media_and_resumable_paths() -> Result<()> {
        // 1. if_not_exists small metadata-free (including 0..0) streams via idempotent media insert
        //    and reuses insert_idempotency_token on retry after LostHeaders.
        for (range, expected) in [(1..5, b"bcde".as_slice()), (3..3, b"".as_slice())] {
            let transport = ScriptedStreamTransport::new(vec![
                ScriptedStreamReply::LostHeaders,
                ok_json(expected.len() as u64, r#""generation":"10""#),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport)
                .layer(WrapWriterLayer(WriterWrapMode::Retry(1)));
            let reader = memory_reader(b"abcdef", 2).await?;
            let meta = op
                .write_with("cond-plain.bin", (reader, range))
                .if_not_exists(true)
                .await?;
            assert_eq!(meta.content_length(), expected.len() as u64);
            assert_eq!(meta.version(), Some("10"));

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert!(recorded[0].streamed && recorded[1].streamed);
            assert!(recorded[0].uri.contains("uploadType=media"));
            assert!(recorded[0].uri.contains("ifGenerationMatch=0"));
            assert_eq!(
                recorded[0].headers[X_GOOG_GCS_IDEMPOTENCY_TOKEN],
                recorded[1].headers[X_GOOG_GCS_IDEMPOTENCY_TOKEN]
            );
            assert_eq!(&recorded[1].body[..], expected);
        }

        // 2. Small metadata-free if_version_not_match (non-empty and empty) always uses a
        //    single-use resumable session and reconciles lost final replies via query_status
        //    rather than replaying InsertObject after a dedup window could expire.
        for (range, expected, expected_range_hdr) in [
            (1..5, b"bcde".as_slice(), "bytes 0-3/4"),
            (2..2, b"".as_slice(), "bytes */0"),
        ] {
            let transport = ScriptedStreamTransport::new(vec![
                session_ok(),
                ScriptedStreamReply::LostHeaders,
                ok_json(expected.len() as u64, r#""generation":"12""#),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport)
                .layer(WrapWriterLayer(WriterWrapMode::Retry(1)));
            let reader = memory_reader(b"abcdef", 2).await?;
            let meta = op
                .write_with("cond-not-match.bin", (reader, range))
                .if_version_not_match("7")
                .await?;
            assert_eq!(meta.content_length(), expected.len() as u64);
            assert_eq!(meta.version(), Some("12"));

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 3);
            assert!(!recorded[0].streamed);
            assert!(recorded[0].uri.contains("uploadType=resumable"));
            assert!(recorded[0].uri.contains("ifGenerationNotMatch=7"));
            assert!(recorded[1].streamed);
            assert_eq!(recorded[1].uri, SESSION_URI);
            assert_eq!(
                recorded[1].headers[http::header::CONTENT_RANGE],
                expected_range_hdr
            );
            assert_eq!(&recorded[1].body[..], expected);
            assert!(!recorded[2].streamed);
            assert_eq!(recorded[2].uri, SESSION_URI);
            assert_eq!(
                recorded[2].headers[http::header::CONTENT_RANGE],
                format!("bytes */{}", expected.len())
            );
        }

        // 3. Conditional metadata-bearing small + empty writes open a resumable session.
        for (range, expected, expected_range_hdr) in [
            (1..5, b"bcde".as_slice(), "bytes 0-3/4"),
            (2..2, b"".as_slice(), "bytes */0"),
        ] {
            let transport = ScriptedStreamTransport::new(vec![
                session_ok(),
                ok_json(expected.len() as u64, r#""generation":"11""#),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let reader = memory_reader(b"abcdef", 2).await?;
            let meta = op
                .write_with("cond-meta.bin", (reader, range))
                .if_version_match("7")
                .if_version_not_match("9")
                .content_type("text/plain")
                .user_metadata([("k".to_string(), "v".to_string())])
                .await?;
            assert_eq!(meta.content_length(), expected.len() as u64);
            assert_eq!(meta.version(), Some("11"));

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert!(!recorded[0].streamed);
            assert!(recorded[0].uri.contains("uploadType=resumable"));
            assert!(recorded[0].uri.contains("ifGenerationMatch=7"));
            assert!(recorded[0].uri.contains("ifGenerationNotMatch=9"));
            assert!(recorded[1].streamed);
            assert_eq!(
                recorded[1].headers[http::header::CONTENT_RANGE],
                expected_range_hdr
            );
            assert_eq!(&recorded[1].body[..], expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn write_source_conditional_multi_chunk_resumable_retries_and_aligned_sizes() -> Result<()>
    {
        let total = (RESUMABLE_CHUNK_SIZE + 500_000) as u64;
        let payload = pattern_bytes(100..(100 + total));
        let mut full_input = vec![0u8; 100];
        full_input.extend_from_slice(&payload);

        // Both default 5 MiB chunk and non-256 KiB aligned 6_000_000 chunk flush exact 8 MiB chunks.
        for chunk in [5 * 1024 * 1024, 6_000_000] {
            let transport = ScriptedStreamTransport::new(vec![
                session_ok(),
                range_308(RESUMABLE_CHUNK_SIZE - 1),
                ok_json(total, r#""generation":"21""#),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let reader = memory_reader(&full_input, 1024 * 1024).await?;

            let meta = op
                .write_with("resumable-multi.bin", (reader, 100..(100 + total)))
                .chunk(chunk)
                .if_not_exists(true)
                .await?;
            assert_eq!(meta.content_length(), total);
            assert_eq!(meta.version(), Some("21"));

            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 3);
            assert_eq!(
                recorded[1].headers[http::header::CONTENT_RANGE],
                format!("bytes 0-{}/*", RESUMABLE_CHUNK_SIZE - 1)
            );
            assert_eq!(&recorded[1].body[..], &payload[..RESUMABLE_CHUNK_SIZE]);
            assert_eq!(
                recorded[2].headers[http::header::CONTENT_RANGE],
                format!("bytes {RESUMABLE_CHUNK_SIZE}-{}/{total}", total - 1)
            );
            assert_eq!(&recorded[2].body[..], &payload[RESUMABLE_CHUNK_SIZE..]);
        }

        // Exact 8 MiB (with metadata) and exact 16 MiB emit no trailing empty finalize.
        for (aligned_total, expected_chunks) in
            [(8 * 1024 * 1024u64, 1usize), (16 * 1024 * 1024, 2)]
        {
            let mut replies = vec![session_ok()];
            if expected_chunks == 2 {
                replies.push(range_308(RESUMABLE_CHUNK_SIZE - 1));
            }
            replies.push(ok_json(aligned_total, r#""etag":"\"aligned\"""#));
            let transport = ScriptedStreamTransport::new(replies);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let mut opts = options::WriteOptions::default();
            opts.if_not_exists = true;
            opts.content_type = Some("application/octet-stream".to_string());
            let mut writer = raw_cond_writer(&op, "aligned.bin", opts)?;
            writer
                .write_source(pattern_src(aligned_total, 1024 * 1024), 0..aligned_total)
                .await?;
            assert_eq!(writer.close().await?.content_length(), aligned_total);
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 1 + expected_chunks);
            assert_eq!(recorded.last().unwrap().body.len(), RESUMABLE_CHUNK_SIZE);
        }

        // Partial 308 chunk retry + lost final reply (503 -> query_status 200 Complete;
        // LostHeaders -> query_status 308 Incomplete -> resend final chunk) + URI redaction.
        {
            let transport = ScriptedStreamTransport::new(vec![
                session_ok(),
                range_308(1023),
                range_308(RESUMABLE_CHUNK_SIZE - 1),
                reply_status(StatusCode::SERVICE_UNAVAILABLE, "upload_id=private failed"),
                ok_json(total, r#""generation":"22""#),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let mut opts = options::WriteOptions::default();
            opts.if_not_exists = true;
            let mut writer = raw_cond_writer(&op, "retry-resumable.bin", opts)?;
            let src = pattern_src(100 + total, 1024 * 1024);

            let err = writer
                .write_source(src.clone(), 100..(100 + total))
                .await
                .unwrap_err();
            assert!(err.is_temporary() && !format!("{err:?}").contains("private"));
            writer.write_source(src, 100..(100 + total)).await?;

            let err = writer.close().await.unwrap_err();
            assert!(err.is_temporary() && !format!("{err:?}").contains("private"));
            assert_eq!(writer.close().await?.version(), Some("22"));
            assert_eq!(
                requests.lock().unwrap()[4].headers[http::header::CONTENT_RANGE],
                format!("bytes */{total}")
            );
        }
        {
            let nine_mib = 9 * 1024 * 1024u64;
            let transport = ScriptedStreamTransport::new(vec![
                session_ok(),
                range_308(RESUMABLE_CHUNK_SIZE - 1),
                ScriptedStreamReply::LostHeaders,
                range_308(RESUMABLE_CHUNK_SIZE - 1),
                ok_json(nine_mib, r#""etag":"\"resent\"""#),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let mut opts = options::WriteOptions::default();
            opts.if_not_exists = true;
            let mut writer = raw_cond_writer(&op, "incomplete-retry.bin", opts)?;
            writer
                .write_source(pattern_src(nine_mib, 1024 * 1024), 0..nine_mib)
                .await?;
            assert!(writer.close().await.unwrap_err().is_temporary());
            assert_eq!(writer.close().await?.etag(), Some("\"resent\""));
            let recorded = requests.lock().unwrap();
            assert_eq!(recorded.len(), 5);
            assert_eq!(
                recorded[3].headers[http::header::CONTENT_RANGE],
                format!("bytes */{nine_mib}")
            );
            assert_eq!(
                recorded[4].headers[http::header::CONTENT_RANGE],
                format!("bytes 8388608-{}/{nine_mib}", nine_mib - 1)
            );
        }

        // Premature 308 claiming persisted == end without consuming full body fails permanently.
        let early_transport = ScriptedStreamTransport::new(vec![
            session_ok(),
            ScriptedStreamReply::Early308("bytes=0-8388607"),
        ]);
        let early_op = gcs_stream_operator(gcs_token_builder(), early_transport);
        let mut opts = options::WriteOptions::default();
        opts.if_not_exists = true;
        let mut early_writer = raw_cond_writer(&early_op, "early.bin", opts)?;
        let err = early_writer
            .write_source(pattern_src(total, 1024 * 1024), 0..total)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        Ok(())
    }

    #[tokio::test]
    async fn write_source_rejects_unsupported_options_limits_and_non_streaming_transport()
    -> Result<()> {
        let reader = memory_reader(b"0123456789", 2).await?;

        #[derive(Default, Clone)]
        struct FetchOnlyTransport(Arc<Mutex<Vec<http::Method>>>);
        impl HttpTransport for FetchOnlyTransport {
            async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
                self.0.lock().unwrap().push(req.method().clone());
                match *req.method() {
                    http::Method::POST => Ok(Response::builder()
                        .status(StatusCode::OK)
                        .header(LOCATION, SESSION_URI)
                        .body(HttpBody::empty())
                        .unwrap()),
                    http::Method::DELETE => Ok(Response::builder()
                        .status(StatusCode::from_u16(499).unwrap())
                        .body(HttpBody::empty())
                        .unwrap()),
                    _ => panic!("unexpected buffered method {}", req.method()),
                }
            }
        }

        for (if_not_exists, content_type, range, expect_session_cancel) in [
            (false, None, 0..4, false),
            (false, None, 0..0, false),
            (false, Some("text/plain"), 0..4, false),
            (true, None, 0..4, false),
            (true, None, 0..0, false),
            (true, Some("text/plain"), 0..0, true),
        ] {
            let transport = FetchOnlyTransport::default();
            let methods = transport.0.clone();
            let op = Operator::new(gcs_token_builder())?.with_context(
                OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
            );
            let mut write = op.write_with("no-stream.bin", (reader.clone(), range));
            if if_not_exists {
                write = write.if_not_exists(true);
            }
            if let Some(ct) = content_type {
                write = write.content_type(ct);
            }
            assert_eq!(write.await.unwrap_err().kind(), ErrorKind::Unsupported);
            let methods = methods.lock().unwrap().clone();
            if expect_session_cancel {
                assert_eq!(methods, vec![http::Method::POST, http::Method::DELETE]);
            } else {
                assert!(methods.is_empty(), "{methods:?}");
            }
        }

        let transport = ScriptedStreamTransport::new(vec![]);
        let requests = transport.requests.clone();
        let op = gcs_stream_operator(gcs_token_builder(), transport);
        let five_mib = 5 * 1024 * 1024u64;

        assert_eq!(
            op.write_with("crc.bin", (reader.clone(), 0..4))
                .checksum(WriteChecksum::Any)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            op.write_with(
                "too-many-parts.bin",
                (reader.clone(), 0..(10_001 * five_mib))
            )
            .chunk(five_mib as usize)
            .await
            .unwrap_err()
            .kind(),
            ErrorKind::ConfigInvalid
        );
        assert_eq!(
            op.write_with("too-big.bin", (reader.clone(), 0..(MAX_OBJECT_SIZE + 1)))
                .chunk(1024 * 1024 * 1024)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::ConfigInvalid
        );
        assert_eq!(
            op.write_with(
                "too-big-cond.bin",
                (reader.clone(), 0..(MAX_OBJECT_SIZE + 1))
            )
            .if_not_exists(true)
            .await
            .unwrap_err()
            .kind(),
            ErrorKind::ConfigInvalid
        );

        let mut opts = options::WriteOptions::default();
        opts.if_not_exists = true;
        let mut writer = raw_cond_writer(&op, "raw-cond.bin", opts.clone())?;
        let src = pattern_src(100, 16);
        writer.write_source(src.clone(), 0..10).await?;
        assert_eq!(
            writer.resume_token().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            writer.write(Buffer::from("x")).await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );

        let mut writer2 = raw_cond_writer(&op, "raw-mix.bin", opts)?;
        writer2.write(Buffer::from("abc")).await?;
        assert_eq!(
            writer2.write_source(src, 0..10).await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );

        let bad_acl_op = gcs_stream_operator(
            gcs_token_builder().predefined_acl("not-a-valid-acl"),
            ScriptedStreamTransport::new(vec![]),
        );
        assert_eq!(
            bad_acl_op
                .write_with("bad-acl.bin", (reader, 0..4))
                .content_type("text/plain")
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::ConfigInvalid
        );
        assert!(requests.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn write_source_resumable_supports_reader_wrapping_layers_and_lifecycle_guards()
    -> Result<()> {
        // 1. Reader-wrapping layers (such as ThrottleLayer) supply a fresh Arc on every call and retry.
        struct CountingWrapper {
            inner: Arc<dyn oio::ReadDyn>,
            opens: Arc<AtomicUsize>,
        }
        impl oio::Read for CountingWrapper {
            async fn open(
                &self,
                range: BytesRange,
            ) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                self.opens.fetch_add(1, Ordering::Relaxed);
                self.inner.open_dyn(range).await
            }
            async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
                self.inner.read_dyn(range).await
            }
        }
        {
            let total = 17 * 1024 * 1024u64;
            let five_mib = 5 * 1024 * 1024u64;
            let transport = ScriptedStreamTransport::new(vec![
                session_ok(),
                reply_status(StatusCode::SERVICE_UNAVAILABLE, Bytes::new()),
                range_308(8 * 1024 * 1024 - 1),
                range_308(16 * 1024 * 1024 - 1),
                ok_json(total, r#""etag":"\"wrapped\"""#),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let mut opts = options::WriteOptions::default();
            opts.if_not_exists = true;
            let mut writer = raw_cond_writer(&op, "wrapped.bin", opts)?;
            let base = pattern_src(total, 1024 * 1024);

            writer
                .write_source(
                    Arc::new(CountingWrapper {
                        inner: base.clone(),
                        opens: Arc::new(AtomicUsize::new(0)),
                    }),
                    0..five_mib,
                )
                .await?;
            let opens_first = Arc::new(AtomicUsize::new(0));
            let err = writer
                .write_source(
                    Arc::new(CountingWrapper {
                        inner: base.clone(),
                        opens: opens_first.clone(),
                    }),
                    five_mib..(2 * five_mib),
                )
                .await
                .unwrap_err();
            assert!(err.is_temporary());
            let opens_retry = Arc::new(AtomicUsize::new(0));
            writer
                .write_source(
                    Arc::new(CountingWrapper {
                        inner: base.clone(),
                        opens: opens_retry.clone(),
                    }),
                    five_mib..(2 * five_mib),
                )
                .await?;
            assert_eq!(opens_first.load(Ordering::Relaxed), 1);
            assert_eq!(opens_retry.load(Ordering::Relaxed), 1);

            for range in [(2 * five_mib)..(3 * five_mib), (3 * five_mib)..total] {
                writer
                    .write_source(
                        Arc::new(CountingWrapper {
                            inner: base.clone(),
                            opens: Arc::new(AtomicUsize::new(0)),
                        }),
                        range,
                    )
                    .await?;
            }
            assert_eq!(writer.close().await?.etag(), Some("\"wrapped\""));
            let recorded = requests.lock().unwrap();
            assert_eq!(
                recorded[2].body.as_ref(),
                &pattern_bytes(0..8 * 1024 * 1024)
            );
            assert_eq!(
                recorded[3].body.as_ref(),
                &pattern_bytes(8 * 1024 * 1024..16 * 1024 * 1024)
            );
            assert_eq!(
                recorded[4].body.as_ref(),
                &pattern_bytes(16 * 1024 * 1024..total)
            );
        }

        // 2. Mid-range failure after chunk 1: close() and mismatched range fail; exact retry completes;
        //    Done state rejects further ops while abort() is a no-op.
        {
            let total = 20 * 1024 * 1024u64;
            let transport = ScriptedStreamTransport::new(vec![
                session_ok(),
                range_308(8 * 1024 * 1024 - 1),
                reply_status(StatusCode::SERVICE_UNAVAILABLE, Bytes::new()),
                range_308(16 * 1024 * 1024 - 1),
                ok_json(total, r#""etag":"\"mid\"""#),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let mut opts = options::WriteOptions::default();
            opts.if_not_exists = true;
            let mut writer = raw_cond_writer(&op, "mid-fail.bin", opts)?;
            let src = pattern_src(total, 1024 * 1024);

            assert!(
                writer
                    .write_source(src.clone(), 0..total)
                    .await
                    .unwrap_err()
                    .is_temporary()
            );
            assert_eq!(
                writer.close().await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            assert_eq!(
                writer
                    .write_source(src.clone(), 0..(8 * 1024 * 1024))
                    .await
                    .unwrap_err()
                    .kind(),
                ErrorKind::Unexpected
            );
            assert_eq!(requests.lock().unwrap().len(), 3);

            writer.write_source(src.clone(), 0..total).await?;
            assert_eq!(writer.close().await?.content_length(), total);
            assert_eq!(
                writer.close().await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            assert_eq!(
                writer.write_source(src, 0..1).await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            assert_eq!(
                writer.write(Buffer::from("x")).await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            writer.abort().await?;
            assert_eq!(requests.lock().unwrap().len(), 5);
        }

        // 3. Failure before chunk 1 succeeds must not let close() commit 0 bytes, and transient
        //    abort() failure keeps Aborting state until retried abort() succeeds.
        {
            let total = 10 * 1024 * 1024u64;
            let transport = ScriptedStreamTransport::new(vec![reply_status(
                StatusCode::SERVICE_UNAVAILABLE,
                Bytes::new(),
            )]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let mut opts = options::WriteOptions::default();
            opts.if_not_exists = true;
            let mut writer = raw_cond_writer(&op, "fail-before-1.bin", opts)?;
            assert!(
                writer
                    .write_source(pattern_src(total, 1024 * 1024), 0..total)
                    .await
                    .unwrap_err()
                    .is_temporary()
            );
            assert_eq!(
                writer.close().await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            writer.abort().await?;
            assert_eq!(
                writer.close().await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            assert_eq!(requests.lock().unwrap().len(), 1);
        }
        {
            let total = 10 * 1024 * 1024u64;
            let transport = ScriptedStreamTransport::new(vec![
                session_ok(),
                range_308(8 * 1024 * 1024 - 1),
                reply_status(StatusCode::SERVICE_UNAVAILABLE, Bytes::new()),
                reply_status(StatusCode::from_u16(499).unwrap(), Bytes::new()),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let mut opts = options::WriteOptions::default();
            opts.if_not_exists = true;
            let mut writer = raw_cond_writer(&op, "abort-retry.bin", opts)?;
            let src = pattern_src(total, 1024 * 1024);
            writer.write_source(src.clone(), 0..total).await?;
            assert!(writer.abort().await.unwrap_err().is_temporary());
            assert_eq!(
                writer.close().await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            assert_eq!(
                writer.write_source(src, 0..1).await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            writer.abort().await?;
            assert_eq!(requests.lock().unwrap()[3].method, http::Method::DELETE);
        }

        // 4. close() before write_source() with op.source().is_some() still uses fetch_stream.
        {
            struct FetchOnly;
            impl HttpTransport for FetchOnly {
                async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
                    panic!("source close must not fall back to buffered fetch")
                }
            }
            let op = Operator::new(gcs_token_builder())?
                .with_context(
                    OperationContext::new().with_http_transport(HttpTransporter::new(FetchOnly)),
                )
                .layer(WrapWriterLayer(WriterWrapMode::SkipSource));
            let reader = memory_reader(b"", 1).await?;
            assert_eq!(
                op.write_with("empty-source-close.bin", (reader, 0..0))
                    .if_not_exists(true)
                    .await
                    .unwrap_err()
                    .kind(),
                ErrorKind::Unsupported
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn write_source_commit_guards_pre_dispatch_retries_and_source_errors() -> Result<()> {
        let reader = memory_reader(b"0123456789abcdef", 2).await?;
        let source = pattern_src(16, 4);
        let ok_xml = || {
            reply_headers(
                StatusCode::OK,
                &[
                    ("etag", ""),
                    (X_GOOG_GENERATION, ""),
                    (X_GOOG_HASH, "md5=, crc32c=invalid"),
                ],
                Bytes::new(),
            )
        };

        // 0. parse_xml_upload_metadata ignores empty etag, generation, and md5 values.
        {
            let ScriptedStreamReply::Response(resp) = ok_xml() else {
                unreachable!()
            };
            let meta = parse_xml_upload_metadata("file.bin", resp.headers())?;
            assert!(meta.etag().is_none() && meta.version().is_none());
            assert!(meta.content_md5().is_none() && meta.checksum().is_none());
        }

        // 1. Existing buffered single-shot and multipart writes preserve pre-dispatch retries.
        for first_reply in [ScriptedStreamReply::LostHeaders, rate_limited()] {
            let transport =
                ScriptedStreamTransport::new(vec![first_reply, ok_json(4, r#""etag":"\"ok\"""#)]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport)
                .layer(WrapWriterLayer(WriterWrapMode::Retry(1)));
            op.write("buf-retry.bin", "data").await?;
            assert_eq!(requests.lock().unwrap().len(), 2);
        }
        {
            let five_mib = 5 * 1024 * 1024usize;
            let transport = ScriptedStreamTransport::new(vec![
                init_mp("buf-mp"),
                part_ok("\"p1\""),
                part_ok("\"p2\""),
                ScriptedStreamReply::LostHeaders,
                reply_headers(StatusCode::OK, &[("etag", "\"done\"")], Bytes::new()),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport)
                .layer(WrapWriterLayer(WriterWrapMode::Retry(1)));
            op.write_with("buf-mp.bin", vec![b'a'; five_mib + 16])
                .chunk(five_mib)
                .await?;
            assert_eq!(requests.lock().unwrap().len(), 5);
        }

        // 2. Streamed write_once_source guards LostHeaders, 200 BrokenBody, and 503 persistently;
        //    allows pre-body transport failures, ConnectionRefused (empty), 429 (incl. broken body),
        //    pre-EOF source hiccups, and transient signing failures.
        for (range, reply) in [
            (0..4, ScriptedStreamReply::LostHeaders),
            (0..0, ScriptedStreamReply::LostHeaders),
            (0..4, ScriptedStreamReply::BrokenBody(StatusCode::OK)),
            (
                0..4,
                reply_status(StatusCode::SERVICE_UNAVAILABLE, Bytes::new()),
            ),
        ] {
            let transport = ScriptedStreamTransport::new(vec![reply]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport)
                .layer(WrapWriterLayer(WriterWrapMode::Retry(2)));
            let err = op
                .write_with("once-fail.bin", (reader.clone(), range))
                .await
                .unwrap_err();
            assert!(err.is_persistent(), "{err}");
            assert_eq!(requests.lock().unwrap().len(), 1);
        }

        for (range, content_type, first_reply, ok_resp) in [
            (
                0..4,
                None,
                ScriptedStreamReply::FailBeforeBody,
                ok_json(4, ""),
            ),
            (
                0..0,
                None,
                ScriptedStreamReply::ConnectionRefused,
                ok_json(0, ""),
            ),
            (0..4, None, rate_limited(), ok_json(4, "")),
            (
                0..4,
                None,
                ScriptedStreamReply::BrokenBody(StatusCode::TOO_MANY_REQUESTS),
                ok_json(4, ""),
            ),
            (0..4, Some("text/plain"), rate_limited(), ok_xml()),
        ] {
            let transport = ScriptedStreamTransport::new(vec![first_reply, ok_resp]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport)
                .layer(WrapWriterLayer(WriterWrapMode::Retry(1)));
            let mut write = op.write_with("once-retry.bin", (reader.clone(), range));
            if let Some(ct) = content_type {
                write = write.content_type(ct);
            }
            write.await?;
            assert_eq!(requests.lock().unwrap().len(), 2);
        }

        // Pre-EOF transient source error on write_once_source stays temporary and retries cleanly.
        {
            struct FlakyMidSource(Arc<AtomicUsize>);
            struct FlakyMidStream(usize, bool);
            impl oio::ReadStream for FlakyMidStream {
                async fn read(&mut self) -> Result<Buffer> {
                    match self.0 {
                        0 => {
                            self.0 = 1;
                            Ok(Buffer::from("ab"))
                        }
                        1 if self.1 => {
                            self.0 = 2;
                            Err(Error::new(ErrorKind::Unexpected, "transient").set_temporary())
                        }
                        1 => {
                            self.0 = 2;
                            Ok(Buffer::from("cd"))
                        }
                        _ => Ok(Buffer::new()),
                    }
                }
            }
            impl oio::Read for FlakyMidSource {
                async fn open(
                    &self,
                    _: BytesRange,
                ) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                    let first = self.0.fetch_add(1, Ordering::Relaxed) == 0;
                    Ok((RpRead::default(), Box::new(FlakyMidStream(0, first))))
                }
                async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
                    unreachable!()
                }
            }
            let attempts = Arc::new(AtomicUsize::new(0));
            let transport = ScriptedStreamTransport::new(vec![ok_json(4, r#""etag":"\"ok\"""#)]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let writer = GcsWriter::new(
                make_core(),
                op.context().clone(),
                "mid.bin",
                OpWrite::default(),
            );
            let flaky: Arc<dyn oio::ReadDyn> = Arc::new(FlakyMidSource(attempts.clone()));
            assert!(
                oio::MultipartWrite::write_once_source(&writer, flaky.clone(), 0..4)
                    .await
                    .unwrap_err()
                    .is_temporary()
            );
            assert_eq!(
                oio::MultipartWrite::write_once_source(&writer, flaky, 0..4)
                    .await?
                    .etag(),
                Some("\"ok\"")
            );
            assert_eq!(attempts.load(Ordering::Relaxed), 2);
            assert_eq!(
                requests.lock().unwrap()[0].body,
                Bytes::from_static(b"abcd")
            );
        }

        // 3. Streamed CompleteMultipartUpload retries ConnectionRefused and 429, then guards
        //    LostHeaders persistently; UploadPart retries 503 and LostHeaders.
        {
            let five_mib = 5 * 1024 * 1024usize;
            let mp_total = five_mib + 1024;
            let mp_reader = memory_reader(&vec![b'x'; mp_total], 1024 * 1024).await?;
            let transport = ScriptedStreamTransport::new(vec![
                init_mp("u-429"),
                reply_status(StatusCode::SERVICE_UNAVAILABLE, Bytes::new()),
                ScriptedStreamReply::LostHeaders,
                part_ok("\"p1\""),
                part_ok("\"p2\""),
                ScriptedStreamReply::ConnectionRefused,
                rate_limited(),
                ScriptedStreamReply::LostHeaders,
                reply_status(StatusCode::NO_CONTENT, Bytes::new()),
            ]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport)
                .layer(WrapWriterLayer(WriterWrapMode::Retry(3)));
            let err = op
                .write_with("mp-429.bin", (mp_reader, 0..mp_total as u64))
                .chunk(five_mib)
                .await
                .unwrap_err();
            assert!(err.is_persistent(), "{err}");
            let complete_reqs = requests
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r.method == http::Method::POST && r.uri.contains("uploadId=u-429"))
                .count();
            assert_eq!(complete_reqs, 3);
        }

        // 4. Canceled close() mid-write_once_source and mid-CompleteMultipartUpload refuses replay.
        {
            let transport =
                ScriptedStreamTransport::new(vec![ScriptedStreamReply::PendingThenLost]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let writer = GcsWriter::new(
                make_core(),
                op.context().clone(),
                "cancel-once.bin",
                OpWrite::default(),
            );
            {
                let mut fut = std::pin::pin!(oio::MultipartWrite::write_once_source(
                    &writer,
                    source.clone(),
                    0..4
                ));
                assert!(
                    fut.as_mut()
                        .poll(&mut TaskContext::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            assert!(
                oio::MultipartWrite::write_once_source(&writer, source.clone(), 0..4)
                    .await
                    .unwrap_err()
                    .is_persistent()
            );
            assert_eq!(requests.lock().unwrap().len(), 1);
        }
        {
            let transport =
                ScriptedStreamTransport::new(vec![ScriptedStreamReply::PendingThenLost]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let writer = GcsWriter::new(
                make_core(),
                op.context().clone(),
                "cancel-mp.bin",
                OpWrite::default(),
            );
            writer.source_used.store(true, Ordering::Relaxed);
            let parts = vec![oio::MultipartPart {
                part_number: 1,
                etag: "\"p1\"".into(),
                checksum: None,
                size: Some(4),
            }];
            {
                let mut fut =
                    std::pin::pin!(oio::MultipartWrite::complete_part(&writer, "u-1", &parts));
                assert!(
                    fut.as_mut()
                        .poll(&mut TaskContext::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            assert!(
                oio::MultipartWrite::complete_part(&writer, "u-1", &parts)
                    .await
                    .unwrap_err()
                    .is_persistent()
            );
            assert_eq!(requests.lock().unwrap().len(), 1);
        }

        // 5. Transient pre-dispatch signing failure still retries safely on write_once_source.
        #[derive(Debug)]
        struct FailOnceToken(Arc<AtomicUsize>);
        impl ProvideCredential for FailOnceToken {
            type Credential = Credential;
            async fn provide_credential(
                &self,
                ctx: &SignContext,
            ) -> reqsign_core::Result<Option<Self::Credential>> {
                if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                    return Err(
                        reqsign_core::Error::unexpected("transient token").set_retryable(true)
                    );
                }
                TokenCredentialProvider::new("fresh-token")
                    .provide_credential(ctx)
                    .await
            }
        }
        {
            let calls = Arc::new(AtomicUsize::new(0));
            let transport = ScriptedStreamTransport::new(vec![ok_json(4, "")]);
            let requests = transport.requests.clone();
            let op = gcs_stream_operator(gcs_token_builder(), transport);
            let writer = GcsWriter::new(
                make_core_with(Arc::new(FailOnceToken(calls.clone()))),
                op.context().clone(),
                "sign.bin",
                OpWrite::default(),
            );
            assert!(
                oio::MultipartWrite::write_once_source(&writer, source.clone(), 0..4)
                    .await
                    .unwrap_err()
                    .is_temporary()
            );
            oio::MultipartWrite::write_once_source(&writer, source, 0..4).await?;
            assert_eq!(calls.load(Ordering::Relaxed), 2);
            assert_eq!(requests.lock().unwrap().len(), 1);
        }

        // 6. Source error fidelity (ChecksumMismatch and NotFound) across GcsWriter and ResumableWriter.
        struct FailingSource(ErrorKind);
        struct FailingSourceStream(ErrorKind);
        impl oio::ReadStream for FailingSourceStream {
            async fn read(&mut self) -> Result<Buffer> {
                Err(Error::new(self.0, "source failed"))
            }
        }
        impl oio::Read for FailingSource {
            async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
                Ok((RpRead::default(), Box::new(FailingSourceStream(self.0))))
            }
            async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
                unreachable!()
            }
        }
        for kind in [ErrorKind::ChecksumMismatch, ErrorKind::NotFound] {
            let op = gcs_stream_operator(gcs_token_builder(), ScriptedStreamTransport::new(vec![]));
            let writer = GcsWriter::new(
                make_core(),
                op.context().clone(),
                "err.bin",
                OpWrite::default(),
            );
            assert_eq!(
                oio::MultipartWrite::write_once_source(
                    &writer,
                    Arc::new(FailingSource(kind)),
                    0..4
                )
                .await
                .unwrap_err()
                .kind(),
                kind
            );

            let mut opts = options::WriteOptions::default();
            opts.if_not_exists = true;
            let mut cond = raw_cond_writer(&op, "err-cond.bin", opts.clone())?;
            cond.write_source(Arc::new(FailingSource(kind)), 0..4)
                .await?;
            assert_eq!(cond.close().await.unwrap_err().kind(), kind);

            let chain_op = gcs_stream_operator(
                gcs_token_builder(),
                ScriptedStreamTransport::new(vec![session_ok()]),
            );
            let mut chain = raw_cond_writer(&chain_op, "err-chain.bin", opts)?;
            let five_mib = 5 * 1024 * 1024u64;
            chain
                .write_source(pattern_src(five_mib, 1024 * 1024), 0..five_mib)
                .await?;
            assert_eq!(
                chain
                    .write_source(Arc::new(FailingSource(kind)), 0..five_mib)
                    .await
                    .unwrap_err()
                    .kind(),
                kind
            );
        }
        Ok(())
    }
}
