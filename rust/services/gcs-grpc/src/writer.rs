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

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use crc_fast::{CrcAlgorithm, Digest};
use futures_core::Stream;

use opendal_core::raw::*;
use opendal_core::*;

use crate::core::{ErrorContext, GcsGrpcCore, parse_object, parse_status};
use crate::generated::google::storage::v2::*;

const WRITE_CHUNK_ALIGNMENT: usize = 256 * 1024;
const MAX_WRITE_CHUNK_SIZE: usize = 2 * 1024 * 1024;

pub(super) struct GcsGrpcWriter {
    core: Arc<GcsGrpcCore>,
    ctx: OperationContext,
    path: String,
    args: OpWrite,
    crc32c: Option<WriteCrc32c>,
    buffer: Option<Buffer>,
    upload_id: Option<String>,
    write_offset: i64,
    pending: Option<PendingUpload>,
    state: GcsGrpcWriterState,
}

impl GcsGrpcWriter {
    pub(super) fn new(
        core: Arc<GcsGrpcCore>,
        ctx: OperationContext,
        path: &str,
        args: OpWrite,
    ) -> Result<Self> {
        let crc32c = if let Some(intent) = args.checksum() {
            args.check(&core.capability)?;
            Some(match intent {
                WriteChecksum::Any
                | WriteChecksum::Fast
                | WriteChecksum::Algo(ChecksumAlgo::Crc32c) => {
                    WriteCrc32c::Computed(Box::new(Digest::new(CrcAlgorithm::Crc32Iscsi)))
                }
                WriteChecksum::Expected(checksum) if checksum.algo == ChecksumAlgo::Crc32c => {
                    let value = checksum.value.try_into().map_err(|_| {
                        Error::new(
                            ErrorKind::ConfigInvalid,
                            "CRC32C requires a four-byte digest",
                        )
                    })?;
                    WriteCrc32c::Expected(u32::from_be_bytes(value))
                }
                _ => {
                    return Err(Error::new(
                        ErrorKind::Unsupported,
                        "GCS gRPC write checksums require CRC32C",
                    ));
                }
            })
        } else {
            None
        };
        Ok(Self {
            core,
            ctx,
            path: path.to_string(),
            args,
            crc32c,
            buffer: None,
            upload_id: None,
            write_offset: 0,
            pending: None,
            state: GcsGrpcWriterState::Open,
        })
    }

    fn error_context(&self, service_operation: ServiceOperation) -> ErrorContext {
        ErrorContext::new(service_operation).with_if_not_exists(self.args.if_not_exists())
    }

    fn parse_write_status(&self, status: tonic::Status, checksum_sent: bool) -> Error {
        if checksum_sent && status.code() == tonic::Code::InvalidArgument {
            let message = status.message().to_ascii_lowercase();
            if message.starts_with("object crc32c mismatch")
                && message.contains("server computed")
                && message.contains("client provided")
            {
                return Error::new(
                    ErrorKind::ChecksumMismatch,
                    "GCS rejected the full-object CRC32C",
                )
                .with_context("grpc_code", status.code().description())
                .with_context("service_operation", "WriteObject");
            }
        }
        parse_status(self.error_context(ServiceOperation("WriteObject")), status)
    }

    fn ensure_open(&self) -> Result<()> {
        match self.state {
            GcsGrpcWriterState::Open => Ok(()),
            GcsGrpcWriterState::FinalizeFailed => Err(Error::new(
                ErrorKind::Unexpected,
                "writer cannot retry finalization",
            )),
            GcsGrpcWriterState::Closed => Err(Error::new(
                ErrorKind::Unexpected,
                "writer is already closed",
            )),
            GcsGrpcWriterState::Aborted => Err(Error::new(
                ErrorKind::Unexpected,
                "writer is already aborted",
            )),
        }
    }

    fn write_spec(&self) -> WriteObjectSpec {
        WriteObjectSpec {
            resource: Some(Object {
                name: self.core.object_name(&self.path),
                bucket: self.core.bucket_resource(),
                content_type: self.args.content_type().unwrap_or_default().to_string(),
                content_disposition: self
                    .args
                    .content_disposition()
                    .unwrap_or_default()
                    .to_string(),
                content_encoding: self.args.content_encoding().unwrap_or_default().to_string(),
                cache_control: self.args.cache_control().unwrap_or_default().to_string(),
                metadata: self
                    .args
                    .user_metadata()
                    .map(|metadata| {
                        metadata
                            .into_iter()
                            .map(|(key, value)| (key.to_owned(), value.to_owned()))
                            .collect()
                    })
                    .unwrap_or_default(),
                ..Default::default()
            }),
            if_generation_match: self.args.if_not_exists().then_some(0),
        }
    }

    async fn start_resumable_write(&mut self) -> Result<()> {
        if self.upload_id.is_some() {
            return Ok(());
        }

        let bucket = self.core.bucket_resource();
        let request = StartResumableWriteRequest {
            write_object_spec: Some(self.write_spec()),
        };
        let request = self
            .core
            .request(&self.ctx, request, &[("bucket", &bucket)])
            .await?;
        let response = self
            .core
            .client()
            .start_resumable_write(request)
            .await
            .map_err(|status| {
                parse_status(
                    self.error_context(ServiceOperation("StartResumableWrite")),
                    status,
                )
            })?
            .into_inner();
        if response.upload_id.is_empty() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS started a resumable write without an upload ID",
            ));
        }
        self.upload_id = Some(response.upload_id);
        Ok(())
    }

    fn hash_accepted(&mut self, body: &Buffer) {
        if let Some(WriteCrc32c::Computed(digest)) = &mut self.crc32c {
            for chunk in body.clone() {
                digest.update(&chunk);
            }
        }
    }

    async fn write_once(&mut self, body: Buffer) -> Result<Metadata> {
        let size = body.len();
        let crc32c = self.crc32c.as_ref().map(WriteCrc32c::value);
        let first_message = write_object_request::FirstMessage::WriteObjectSpec(self.write_spec());
        let requests = write_object_requests(body, 0, true, crc32c, first_message)?;
        let bucket = self.core.bucket_resource();
        let request = self
            .core
            .request(&self.ctx, requests, &[("bucket", &bucket)])
            .await?;
        if crc32c.is_some() {
            // A cancelled or lost single-request response has no upload ID to query.
            self.state = GcsGrpcWriterState::FinalizeFailed;
        }
        let response = self
            .core
            .client()
            .write_object(request)
            .await
            .map_err(|status| {
                let error = self.parse_write_status(status, crc32c.is_some());
                if crc32c.is_some() {
                    error.set_permanent()
                } else {
                    error
                }
            })?
            .into_inner();
        match response.write_status {
            Some(write_object_response::WriteStatus::Resource(object)) => {
                let size = i64::try_from(size).expect("validated GCS write size must fit in i64");
                self.finish_write(object, size, crc32c)
            }
            _ => Err(Error::new(
                ErrorKind::Unexpected,
                "GCS write completed without object metadata",
            )),
        }
    }

    fn finish_write(&mut self, object: Object, size: i64, crc32c: Option<u32>) -> Result<Metadata> {
        self.write_offset = size;
        self.buffer = None;
        self.upload_id = None;
        self.state = GcsGrpcWriterState::FinalizeFailed;

        let mut metadata = parse_object(&object);
        if let Some(crc32c) = crc32c {
            if object.name != self.core.object_name(&self.path)
                || object.bucket != self.core.bucket_resource()
                || object.generation <= 0
                || object.size != size
            {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "GCS write returned an incomplete or inconsistent object receipt",
                ));
            }
            if object.checksums.and_then(|checksums| checksums.crc32c) != Some(crc32c) {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "GCS completed the write without confirming the full-object CRC32C",
                ));
            }
            let mut builder = metadata.into_builder();
            builder.checksum(Checksum::new(ChecksumAlgo::Crc32c, crc32c.to_be_bytes()));
            metadata = builder.build();
        }

        self.state = GcsGrpcWriterState::Closed;
        Ok(metadata)
    }

    async fn finish_pending(&mut self) -> Result<Option<Metadata>> {
        let pending = self.pending.as_ref().expect("pending upload must exist");
        let crc32c = if pending.finish_write {
            self.crc32c.as_ref().map(WriteCrc32c::value)
        } else {
            None
        };
        let outcome = self.drive_pending(crc32c).await?;
        let pending = self
            .pending
            .take()
            .expect("pending upload must exist while finishing");
        match outcome {
            UploadOutcome::Persisted(size) if !pending.finish_write => {
                // A retried request may send only a suffix of the same logical write.
                self.hash_accepted(&pending.incoming);
                self.write_offset = size;
                self.buffer = Some(pending.tail);
                Ok(None)
            }
            UploadOutcome::Finalized(object) if pending.finish_write => self
                .finish_write(*object, pending.end_offset()?, crc32c)
                .map(Some),
            UploadOutcome::Persisted(_) => Err(Error::new(
                ErrorKind::Unexpected,
                "GCS write did not finalize the object",
            )),
            UploadOutcome::Finalized(_) => Err(Error::new(
                ErrorKind::Unexpected,
                "GCS finalized an object before close",
            )),
        }
    }

    async fn drive_pending(&mut self, crc32c: Option<u32>) -> Result<UploadOutcome> {
        loop {
            if self
                .pending
                .as_ref()
                .expect("pending upload must exist")
                .in_flight
            {
                match self.query_write_status().await? {
                    QueryOutcome::NotFound => {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "GCS resumable upload no longer exists",
                        ));
                    }
                    QueryOutcome::Persisted(size) => {
                        if let Some(outcome) = self.reconcile_persisted_size(size)? {
                            return Ok(outcome);
                        }
                    }
                    QueryOutcome::Finalized(object) => {
                        if self
                            .pending
                            .as_ref()
                            .expect("pending upload must exist")
                            .finish_write
                        {
                            return Ok(UploadOutcome::Finalized(object));
                        }
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "GCS finalized an object before close",
                        ));
                    }
                }
            }

            let pending = self.pending.as_ref().expect("pending upload must exist");
            let body = pending.body.clone();
            let write_offset = pending.write_offset;
            let finish_write = pending.finish_write;
            let upload_id = self
                .upload_id
                .clone()
                .expect("resumable upload ID must exist");
            self.pending
                .as_mut()
                .expect("pending upload must exist")
                .in_flight = true;

            let first_message = write_object_request::FirstMessage::UploadId(upload_id);
            let requests = write_object_requests(
                body.clone(),
                write_offset,
                finish_write,
                crc32c,
                first_message,
            )?;
            let bucket = self.core.bucket_resource();
            let request = self
                .core
                .request(&self.ctx, requests, &[("bucket", &bucket)])
                .await?;
            let response = self
                .core
                .client()
                .write_object(request)
                .await
                .map_err(|status| {
                    let error = self.parse_write_status(status, crc32c.is_some());
                    if error.kind() == ErrorKind::ChecksumMismatch {
                        self.state = GcsGrpcWriterState::FinalizeFailed;
                    }
                    error
                })?
                .into_inner();

            match response.write_status {
                Some(write_object_response::WriteStatus::PersistedSize(size)) => {
                    if let Some(outcome) = self.reconcile_persisted_size(size)? {
                        return Ok(outcome);
                    }
                    if finish_write && body.is_empty() {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "GCS did not finalize an empty final write",
                        ));
                    }
                    if size == write_offset {
                        return Err(Error::new(
                            ErrorKind::Unexpected,
                            "GCS write made no progress",
                        )
                        .with_context("write_offset", write_offset.to_string())
                        .with_context("persisted_size", size.to_string())
                        .set_temporary());
                    }
                }
                Some(write_object_response::WriteStatus::Resource(object)) => {
                    return Ok(UploadOutcome::Finalized(Box::new(object)));
                }
                None => {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "GCS write returned no persisted size or object metadata",
                    ));
                }
            }
        }
    }

    async fn query_write_status(&self) -> Result<QueryOutcome> {
        let upload_id = self
            .upload_id
            .as_deref()
            .expect("resumable upload ID must exist");
        let request = QueryWriteStatusRequest {
            upload_id: upload_id.to_string(),
        };
        let bucket = self.core.bucket_resource();
        let request = self
            .core
            .request(&self.ctx, request, &[("bucket", &bucket)])
            .await?;
        let response = match self.core.client().query_write_status(request).await {
            Ok(response) => response.into_inner(),
            Err(status) if status.code() == tonic::Code::NotFound => {
                return Ok(QueryOutcome::NotFound);
            }
            Err(status) => {
                return Err(parse_status(
                    ErrorContext::new(ServiceOperation("QueryWriteStatus")),
                    status,
                ));
            }
        };
        match response.write_status {
            Some(query_write_status_response::WriteStatus::PersistedSize(size)) => {
                Ok(QueryOutcome::Persisted(size))
            }
            Some(query_write_status_response::WriteStatus::Resource(object)) => {
                Ok(QueryOutcome::Finalized(Box::new(object)))
            }
            None => Err(Error::new(
                ErrorKind::Unexpected,
                "GCS query returned no persisted size or object metadata",
            )),
        }
    }

    fn reconcile_persisted_size(&mut self, size: i64) -> Result<Option<UploadOutcome>> {
        let pending = self.pending.as_mut().expect("pending upload must exist");
        let end_offset = pending.end_offset()?;
        if size < pending.write_offset || size > end_offset {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "GCS returned a persisted size outside the pending write range",
            )
            .with_context("write_offset", pending.write_offset.to_string())
            .with_context("end_offset", end_offset.to_string())
            .with_context("persisted_size", size.to_string()));
        }

        let consumed = usize::try_from(size - pending.write_offset).map_err(|err| {
            Error::new(ErrorKind::Unexpected, "GCS persisted size exceeds usize").set_source(err)
        })?;
        if consumed != 0 {
            pending.body = pending.body.slice(consumed..);
            pending.write_offset = size;
        }
        pending.in_flight = false;

        if pending.body.is_empty() && !pending.finish_write {
            Ok(Some(UploadOutcome::Persisted(size)))
        } else {
            Ok(None)
        }
    }
}

impl oio::Write for GcsGrpcWriter {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        self.ensure_open()?;

        if let Some(pending) = self.pending.as_ref() {
            if pending.finish_write {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "writer is already finishing",
                ));
            }
            if !buffers_equal(&pending.incoming, &bs) {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "writer has an unacknowledged pending write with different data; retry with the same buffer or abort",
                ));
            }
            self.finish_pending().await?;
            return Ok(());
        }

        if self.buffer.is_none() && self.upload_id.is_none() {
            self.hash_accepted(&bs);
            self.buffer = Some(bs);
            return Ok(());
        }

        self.start_resumable_write().await?;

        let combined = merge_buffers(self.buffer.clone().unwrap_or_default(), bs.clone());
        let upload_size = combined.len() / WRITE_CHUNK_ALIGNMENT * WRITE_CHUNK_ALIGNMENT;
        if upload_size == 0 {
            self.hash_accepted(&bs);
            self.buffer = Some(combined);
            return Ok(());
        }

        let mut body = combined;
        let tail = body.split_off(upload_size);
        self.pending = Some(PendingUpload {
            incoming: bs,
            body,
            tail,
            write_offset: self.write_offset,
            finish_write: false,
            in_flight: false,
        });
        self.finish_pending().await?;
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        self.ensure_open()?;

        if self
            .pending
            .as_ref()
            .is_some_and(|pending| !pending.finish_write)
        {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "writer has an unacknowledged pending write; retry write or abort before close",
            ));
        }

        if self.upload_id.is_none() {
            let body = self.buffer.clone().unwrap_or_default();
            return self.write_once(body).await;
        }

        if self.pending.is_none() {
            self.pending = Some(PendingUpload {
                incoming: Buffer::new(),
                body: self.buffer.clone().unwrap_or_default(),
                tail: Buffer::new(),
                write_offset: self.write_offset,
                finish_write: true,
                in_flight: false,
            });
        }
        self.finish_pending().await?.ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "GCS write finalized without object metadata",
            )
        })
    }

    async fn abort(&mut self) -> Result<()> {
        if self.state != GcsGrpcWriterState::FinalizeFailed {
            self.ensure_open()?;
        }
        if let Some(upload_id) = self.upload_id.as_deref() {
            let request = CancelResumableWriteRequest {
                upload_id: upload_id.to_string(),
            };
            let bucket = self.core.bucket_resource();
            let request = self
                .core
                .request(&self.ctx, request, &[("bucket", &bucket)])
                .await?;
            match self.core.client().cancel_resumable_write(request).await {
                Ok(_) => {}
                Err(status) if status.code() == tonic::Code::NotFound => {}
                Err(status) => {
                    return Err(parse_status(
                        ErrorContext::new(ServiceOperation("CancelResumableWrite")),
                        status,
                    ));
                }
            }
        }
        self.buffer = None;
        self.upload_id = None;
        self.pending = None;
        self.state = GcsGrpcWriterState::Aborted;
        Ok(())
    }
}

enum WriteCrc32c {
    Computed(Box<Digest>),
    Expected(u32),
}

impl WriteCrc32c {
    fn value(&self) -> u32 {
        match self {
            Self::Computed(digest) => digest.finalize() as u32,
            Self::Expected(value) => *value,
        }
    }
}

struct PendingUpload {
    incoming: Buffer,
    body: Buffer,
    tail: Buffer,
    write_offset: i64,
    finish_write: bool,
    in_flight: bool,
}

impl PendingUpload {
    fn end_offset(&self) -> Result<i64> {
        self.write_offset
            .checked_add(i64::try_from(self.body.len()).map_err(|err| {
                Error::new(ErrorKind::Unexpected, "GCS write body exceeds i64").set_source(err)
            })?)
            .ok_or_else(|| Error::new(ErrorKind::Unexpected, "GCS write offset exceeds i64"))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GcsGrpcWriterState {
    Open,
    FinalizeFailed,
    Closed,
    Aborted,
}

enum UploadOutcome {
    Persisted(i64),
    Finalized(Box<Object>),
}

enum QueryOutcome {
    NotFound,
    Persisted(i64),
    Finalized(Box<Object>),
}

fn merge_buffers(left: Buffer, right: Buffer) -> Buffer {
    left.into_iter().chain(right).collect()
}

fn buffers_equal(left: &Buffer, right: &Buffer) -> bool {
    use bytes::Buf as _;

    if left.len() != right.len() {
        return false;
    }
    let mut left = left.clone();
    let mut right = right.clone();
    while left.has_remaining() {
        let left_chunk = left.chunk();
        let right_chunk = right.chunk();
        let common = left_chunk.len().min(right_chunk.len());
        if left_chunk[..common] != right_chunk[..common] {
            return false;
        }
        left.advance(common);
        right.advance(common);
    }
    true
}

struct WriteObjectRequestState {
    body: Buffer,
    write_offset: i64,
    finish_write: bool,
    crc32c: Option<u32>,
    first_message: Option<write_object_request::FirstMessage>,
}

fn write_object_requests(
    body: Buffer,
    write_offset: i64,
    finish_write: bool,
    crc32c: Option<u32>,
    first_message: write_object_request::FirstMessage,
) -> Result<WriteObjectRequestState> {
    if !finish_write && !body.len().is_multiple_of(WRITE_CHUNK_ALIGNMENT) {
        return Err(Error::new(
            ErrorKind::Unexpected,
            "non-final GCS writes must be aligned to 256 KiB",
        ));
    }
    write_offset
        .checked_add(i64::try_from(body.len()).map_err(|err| {
            Error::new(ErrorKind::Unexpected, "GCS write body exceeds i64").set_source(err)
        })?)
        .ok_or_else(|| Error::new(ErrorKind::Unexpected, "GCS write offset exceeds i64"))?;

    Ok(WriteObjectRequestState {
        body,
        write_offset,
        finish_write,
        crc32c,
        first_message: Some(first_message),
    })
}

impl Stream for WriteObjectRequestState {
    type Item = WriteObjectRequest;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.first_message.is_none() && self.body.is_empty() {
            return Poll::Ready(None);
        }
        let (content, content_len) = if self.body.is_empty() {
            (None, 0)
        } else {
            let size = self.body.len().min(MAX_WRITE_CHUNK_SIZE);
            (Some(self.body.split_to(size).to_bytes()), size)
        };
        let finish_write = self.finish_write && self.body.is_empty();
        let object_checksums = if finish_write {
            self.crc32c.map(|crc32c| ObjectChecksums {
                crc32c: Some(crc32c),
            })
        } else {
            None
        };
        let request = WriteObjectRequest {
            write_offset: self.write_offset,
            finish_write,
            object_checksums,
            first_message: self.first_message.take(),
            data: content.map(|content| {
                write_object_request::Data::ChecksummedData(ChecksummedData { content })
            }),
        };
        if content_len != 0 {
            self.write_offset = self
                .write_offset
                .checked_add(
                    i64::try_from(content_len)
                        .expect("validated GCS write chunk size must fit in i64"),
                )
                .expect("validated GCS write offset must fit in i64");
        }
        Poll::Ready(Some(request))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_tests::test_writer;
    use bytes::Bytes;
    use opendal_core::raw::oio::Write as _;
    use std::future::poll_fn;

    async fn collect_requests(mut stream: WriteObjectRequestState) -> Vec<WriteObjectRequest> {
        let mut requests = Vec::new();
        while let Some(request) = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await {
            requests.push(request);
        }
        requests
    }

    fn request_content(request: &WriteObjectRequest) -> Option<&Bytes> {
        request.data.as_ref().map(|data| match data {
            write_object_request::Data::ChecksummedData(data) => &data.content,
        })
    }

    #[tokio::test]
    async fn writer_keeps_the_first_write_on_the_one_shot_path() {
        let mut writer = test_writer("http://127.0.0.1:1", "test", None);

        writer
            .write(Buffer::from(Bytes::from_static(b"hello world")))
            .await
            .unwrap();

        assert!(writer.upload_id.is_none());
        assert!(writer.pending.is_none());
        assert_eq!(
            writer.buffer.unwrap().to_bytes(),
            Bytes::from_static(b"hello world")
        );
    }

    #[tokio::test]
    async fn write_object_requests_builds_a_finite_put_stream() {
        let body = Buffer::from(vec![
            Bytes::from(vec![1; MAX_WRITE_CHUNK_SIZE - 1]),
            Bytes::from(vec![2; 2]),
            Bytes::from(vec![3; MAX_WRITE_CHUNK_SIZE + 16]),
        ]);
        let requests = collect_requests(
            write_object_requests(
                body,
                0,
                true,
                Some(0x1234_5678),
                write_object_request::FirstMessage::WriteObjectSpec(WriteObjectSpec::default()),
            )
            .unwrap(),
        )
        .await;

        assert!(matches!(
            requests[0].first_message,
            Some(write_object_request::FirstMessage::WriteObjectSpec(_))
        ));
        assert!(
            requests[1..]
                .iter()
                .all(|request| request.first_message.is_none())
        );
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].write_offset, 0);
        assert_eq!(requests[1].write_offset, MAX_WRITE_CHUNK_SIZE as i64);
        assert_eq!(requests[2].write_offset, (MAX_WRITE_CHUNK_SIZE * 2) as i64);
        assert_eq!(
            request_content(&requests[0]).unwrap().len(),
            MAX_WRITE_CHUNK_SIZE
        );
        assert_eq!(
            request_content(&requests[1]).unwrap().len(),
            MAX_WRITE_CHUNK_SIZE
        );
        assert_eq!(request_content(&requests[2]).unwrap().len(), 17);
        assert!(
            requests[..2]
                .iter()
                .all(|request| !request.finish_write && request.object_checksums.is_none())
        );
        assert!(requests[2].finish_write);
        assert_eq!(
            requests[2].object_checksums.unwrap().crc32c,
            Some(0x1234_5678)
        );
    }

    #[tokio::test]
    async fn write_object_requests_finishes_an_empty_object() {
        let requests = collect_requests(
            write_object_requests(
                Buffer::new(),
                0,
                true,
                Some(0),
                write_object_request::FirstMessage::WriteObjectSpec(WriteObjectSpec::default()),
            )
            .unwrap(),
        )
        .await;

        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].write_offset, 0);
        assert!(requests[0].data.is_none());
        assert!(requests[0].finish_write);
        assert_eq!(requests[0].object_checksums.unwrap().crc32c, Some(0));
        assert!(matches!(
            requests[0].first_message,
            Some(write_object_request::FirstMessage::WriteObjectSpec(_))
        ));
    }

    #[tokio::test]
    async fn resumable_request_stream_requires_aligned_non_final_data() {
        assert!(
            write_object_requests(
                Buffer::from(vec![0; WRITE_CHUNK_ALIGNMENT - 1]),
                0,
                false,
                None,
                write_object_request::FirstMessage::UploadId("upload-id".to_string()),
            )
            .is_err()
        );

        let requests = collect_requests(
            write_object_requests(
                Buffer::from(vec![0; WRITE_CHUNK_ALIGNMENT]),
                23,
                false,
                None,
                write_object_request::FirstMessage::UploadId("upload-id".to_string()),
            )
            .unwrap(),
        )
        .await;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].write_offset, 23);
        assert!(!requests[0].finish_write);
        assert!(matches!(
            requests[0].first_message.as_ref(),
            Some(write_object_request::FirstMessage::UploadId(upload_id))
                if upload_id == "upload-id"
        ));
    }

    #[test]
    fn merge_buffers_preserves_fragmented_input() {
        let merged = merge_buffers(
            Buffer::from(vec![Bytes::from_static(b"ab"), Bytes::from_static(b"cd")]),
            Buffer::from(vec![Bytes::from_static(b"ef"), Bytes::from_static(b"gh")]),
        );

        assert_eq!(merged.to_bytes(), Bytes::from_static(b"abcdefgh"));
    }

    #[test]
    fn persisted_size_advances_only_the_pending_range() {
        let mut writer = test_writer("http://127.0.0.1:1", "test", None);
        writer.pending = Some(PendingUpload {
            incoming: Buffer::new(),
            body: Buffer::from(vec![1; MAX_WRITE_CHUNK_SIZE * 2]),
            tail: Buffer::from(Bytes::from_static(b"tail")),
            write_offset: 17,
            finish_write: false,
            in_flight: true,
        });

        assert!(
            writer
                .reconcile_persisted_size(17 + MAX_WRITE_CHUNK_SIZE as i64)
                .unwrap()
                .is_none()
        );
        let pending = writer.pending.as_ref().unwrap();
        assert_eq!(pending.write_offset, 17 + MAX_WRITE_CHUNK_SIZE as i64);
        assert_eq!(pending.body.len(), MAX_WRITE_CHUNK_SIZE);
        assert!(!pending.in_flight);

        let outcome = writer
            .reconcile_persisted_size(17 + (MAX_WRITE_CHUNK_SIZE * 2) as i64)
            .unwrap();
        assert!(matches!(
            outcome,
            Some(UploadOutcome::Persisted(size))
                if size == 17 + (MAX_WRITE_CHUNK_SIZE * 2) as i64
        ));
        assert!(writer.pending.as_ref().unwrap().body.is_empty());
    }

    #[test]
    fn checksum_rejection_requires_the_object_checksum_diagnostic() {
        let writer = test_writer("http://127.0.0.1:1", "test", Some(WriteChecksum::Fast));
        let diagnostic = "Object CRC32C mismatch: server computed 1, client provided 0";
        for (status, sent, kind) in [
            (
                tonic::Status::invalid_argument(diagnostic),
                true,
                ErrorKind::ChecksumMismatch,
            ),
            (
                tonic::Status::invalid_argument(diagnostic),
                false,
                ErrorKind::Unexpected,
            ),
            (
                tonic::Status::invalid_argument("CRC32C value is malformed"),
                true,
                ErrorKind::Unexpected,
            ),
            (
                tonic::Status::failed_precondition(diagnostic),
                true,
                ErrorKind::Conflict,
            ),
        ] {
            let err = writer.parse_write_status(status, sent);
            assert_eq!(err.kind(), kind);
            assert!(!err.is_temporary());
        }
    }

    #[test]
    fn checksummed_close_requires_a_matching_receipt() {
        let mut writer = test_writer("http://127.0.0.1:1", "test", Some(WriteChecksum::Fast));
        let valid = Object {
            name: "test".to_string(),
            bucket: writer.core.bucket_resource(),
            generation: 42,
            size: 0,
            checksums: Some(ObjectChecksums { crc32c: Some(0) }),
            ..Default::default()
        };
        for object in [
            Object {
                name: "other".to_string(),
                ..valid.clone()
            },
            Object {
                bucket: String::new(),
                ..valid.clone()
            },
            Object {
                generation: 0,
                ..valid.clone()
            },
            Object {
                size: 1,
                ..valid.clone()
            },
            Object {
                checksums: None,
                ..valid.clone()
            },
            Object {
                checksums: Some(ObjectChecksums { crc32c: None }),
                ..valid.clone()
            },
            Object {
                checksums: Some(ObjectChecksums { crc32c: Some(1) }),
                ..valid.clone()
            },
        ] {
            let err = writer.finish_write(object, 0, Some(0)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unexpected);
            assert!(!err.is_temporary());
        }
        let metadata = writer.finish_write(valid, 0, Some(0)).unwrap();
        assert_eq!(
            metadata.checksum(),
            Some(Checksum::new(ChecksumAlgo::Crc32c, [0; 4]))
        );
    }

    #[test]
    fn buffers_equal_compares_logical_bytes_across_chunk_boundaries() {
        assert!(buffers_equal(&Buffer::new(), &Buffer::new()));

        let contiguous = Buffer::from(Bytes::from_static(b"abcdefgh"));
        let fragmented = Buffer::from(vec![
            Bytes::from_static(b"ab"),
            Bytes::from_static(b"cde"),
            Bytes::from_static(b"fgh"),
        ]);
        let differently_fragmented = Buffer::from(vec![
            Bytes::from_static(b"abcd"),
            Bytes::from_static(b"efgh"),
        ]);
        assert!(buffers_equal(&contiguous, &fragmented));
        assert!(buffers_equal(&fragmented, &differently_fragmented));

        let different_byte = Buffer::from(vec![
            Bytes::from_static(b"ab"),
            Bytes::from_static(b"cXe"),
            Bytes::from_static(b"fgh"),
        ]);
        assert!(!buffers_equal(&contiguous, &different_byte));
        assert!(!buffers_equal(
            &contiguous,
            &Buffer::from(Bytes::from_static(b"abcdefg"))
        ));
    }
}
