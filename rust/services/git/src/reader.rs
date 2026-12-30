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
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use http::StatusCode;
use http::header;
use opendal_core::raw::*;
use opendal_core::*;

use super::core::GitCore;
use super::core::LfsAction;
use super::core::LfsPointer;
use super::core::join_error;

/// Reader returned by the Git service.
pub struct GitReader {
    core: Arc<GitCore>,
    ctx: OperationContext,
    path: String,
    action: Mutex<Option<LfsAction>>,
}

impl GitReader {
    pub(super) fn new(core: Arc<GitCore>, ctx: OperationContext, path: String) -> Self {
        Self {
            core,
            ctx,
            path,
            action: Mutex::new(None),
        }
    }

    async fn read_blob(&self) -> Result<Bytes> {
        let core = self.core.clone();
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || core.read_blob_blocking(&path))
            .await
            .map_err(join_error)?
    }

    fn cached_action(&self) -> Result<Option<LfsAction>> {
        let guard = self
            .action
            .lock()
            .map_err(|_| Error::new(ErrorKind::Unexpected, "LFS action cache lock poisoned"))?;
        Ok(guard
            .clone()
            .filter(|action| action.is_fresh(Instant::now())))
    }

    fn store_action(&self, action: LfsAction) -> Result<()> {
        let mut guard = self
            .action
            .lock()
            .map_err(|_| Error::new(ErrorKind::Unexpected, "LFS action cache lock poisoned"))?;
        *guard = Some(action);
        Ok(())
    }

    fn invalidate_action(&self) -> Result<()> {
        let mut guard = self
            .action
            .lock()
            .map_err(|_| Error::new(ErrorKind::Unexpected, "LFS action cache lock poisoned"))?;
        *guard = None;
        Ok(())
    }

    async fn open_lfs(
        &self,
        range: BytesRange,
        pointer: &LfsPointer,
    ) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let resolved = resolve_lfs_range(range, pointer.size)?;
        if resolved.is_empty() {
            let rp = RpRead::new(MetadataBuilder::file(pointer.size).build());
            return Ok((rp, Box::new(Bytes::new())));
        }
        if let Some(action) = self.cached_action()? {
            match self
                .fetch_payload(&action, resolved.clone(), pointer.size)
                .await
            {
                Ok(result) => return Ok(result),
                Err(LfsFetchError::Rejected(_)) => self.invalidate_action()?,
                Err(LfsFetchError::Other(err)) => return Err(err),
            }
        }

        let action = self
            .core
            .resolve_lfs_action(&self.ctx, &pointer.oid, pointer.size)
            .await?;
        match self.fetch_payload(&action, resolved, pointer.size).await {
            Ok(result) => {
                self.store_action(action)?;
                Ok(result)
            }
            Err(LfsFetchError::Rejected(err)) | Err(LfsFetchError::Other(err)) => Err(err),
        }
    }

    async fn fetch_payload(
        &self,
        action: &LfsAction,
        range: Range<u64>,
        size: u64,
    ) -> std::result::Result<(RpRead, Box<dyn oio::ReadStreamDyn>), LfsFetchError> {
        let is_full = range.start == 0 && range.end == size;
        let mut builder = http::Request::builder()
            .method(http::Method::GET)
            .uri(action.url.as_str());
        for (name, value) in self.core.action_headers(action).iter() {
            if name.as_str() == header::RANGE.as_str() {
                continue;
            }
            builder = builder.header(name.clone(), value.clone());
        }
        if !is_full {
            let fetch_range = BytesRange::new(range.start, Some(range.end - range.start));
            builder = builder.header(header::RANGE, fetch_range.to_header());
        }
        let request = builder.body(Buffer::new()).map_err(|_| {
            LfsFetchError::Other(Error::new(
                ErrorKind::Unexpected,
                "failed to build LFS download request",
            ))
        })?;

        let response = self
            .ctx
            .http_transport()
            .fetch(request)
            .await
            .map_err(LfsFetchError::Other)?;

        let status = response.status();
        if status.is_success() {
            let rp = RpRead::new(MetadataBuilder::file(size).build());
            if status == StatusCode::OK && !is_full {
                return Ok((
                    rp,
                    Box::new(LfsRangeStream {
                        body: response.into_body(),
                        skip: range.start,
                        remaining: range.end - range.start,
                    }),
                ));
            }
            return Ok((
                rp,
                Box::new(response.into_body()) as Box<dyn oio::ReadStreamDyn>,
            ));
        }

        let error = if matches!(
            status,
            StatusCode::UNAUTHORIZED
                | StatusCode::FORBIDDEN
                | StatusCode::NOT_FOUND
                | StatusCode::GONE
        ) {
            LfsFetchError::Rejected(Error::new(
                ErrorKind::PermissionDenied,
                format!("LFS download rejected with status {status}"),
            ))
        } else {
            LfsFetchError::Other(Error::new(
                ErrorKind::Unexpected,
                format!("LFS download failed with status {status}"),
            ))
        };
        Err(error)
    }
}

/// Apply a byte range incrementally when a server sends the full object.
struct LfsRangeStream {
    body: HttpBody,
    skip: u64,
    remaining: u64,
}

impl oio::ReadStream for LfsRangeStream {
    async fn read(&mut self) -> Result<Buffer> {
        while self.remaining > 0 {
            let buffer = self.body.read().await?;
            if buffer.is_empty() {
                return Ok(buffer);
            }
            let length = buffer.len() as u64;
            if self.skip >= length {
                self.skip -= length;
                continue;
            }
            let start = self.skip as usize;
            let length = (length - self.skip).min(self.remaining);
            self.skip = 0;
            self.remaining -= length;
            return Ok(buffer.slice(start..start + length as usize));
        }
        Ok(Buffer::new())
    }
}

impl oio::StreamRead for GitReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let content = self.read_blob().await?;
        if self.core.resolve_lfs()
            && GitCore::is_lfs_pointer(&content)
            && let Ok(pointer) = GitCore::parse_lfs_pointer(&content)
        {
            return self.open_lfs(range, &pointer).await;
        }

        let (rp, body) = GitCore::slice_blob(content, range)?;
        Ok((rp, Box::new(body) as Box<dyn oio::ReadStreamDyn>))
    }
}

enum LfsFetchError {
    Rejected(Error),
    Other(Error),
}

fn resolve_lfs_range(range: BytesRange, content_length: u64) -> Result<Range<u64>> {
    let (offset, size) = match range {
        BytesRange::Range { offset, size } => (offset, size),
        BytesRange::Suffix { size } => {
            return Ok(content_length.saturating_sub(size)..content_length);
        }
    };
    if size == Some(0) {
        return Ok(0..0);
    }
    if offset >= content_length {
        if size.is_none() {
            return Ok(content_length..content_length);
        }
        return Err(Error::new(
            ErrorKind::RangeNotSatisfied,
            "range starts at or beyond the end of the object",
        )
        .with_operation("GitReader::open_lfs")
        .with_context("offset", offset)
        .with_context("content_length", content_length));
    }

    let end = size.map_or(content_length, |size| {
        offset.saturating_add(size).min(content_length)
    });
    Ok(offset..end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use http::{Request, Response, StatusCode};
    use opendal_core::Buffer;
    use opendal_core::HttpBody;
    use opendal_core::HttpTransport;
    use opendal_core::HttpTransporter;
    use opendal_core::Result;
    use opendal_core::raw::oio::ReadStreamDyn as _;
    use sha2::Digest;
    use sha2::Sha256;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};

    type SharedHeader = std::sync::Arc<std::sync::Mutex<std::option::Option<std::string::String>>>;

    #[derive(Clone)]
    struct MockTransport {
        payload: Vec<u8>,
        oid: String,
        authorization: SharedHeader,
        range: SharedHeader,
        batch_count: Arc<Mutex<usize>>,
        payload_count: Arc<Mutex<usize>>,
        pending_tail: bool,
        reject_cached: bool,
        honors_range: bool,
    }

    impl MockTransport {
        fn new(payload: &[u8]) -> Self {
            let oid = Sha256::digest(payload)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            Self {
                payload: payload.to_vec(),
                oid,
                authorization: SharedHeader::default(),
                range: SharedHeader::default(),
                batch_count: Arc::new(Mutex::new(0)),
                payload_count: Arc::new(Mutex::new(0)),
                pending_tail: false,
                reject_cached: false,
                honors_range: false,
            }
        }
    }

    struct Chunks {
        chunks: std::vec::IntoIter<Buffer>,
        pending_tail: bool,
    }

    impl opendal_core::HttpBodyStream for Chunks {
        fn poll_next(&mut self, _: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
            match self.chunks.next() {
                Some(chunk) => Poll::Ready(Some(Ok(chunk))),
                None if self.pending_tail => Poll::Pending,
                None => Poll::Ready(None),
            }
        }
    }

    impl HttpTransport for MockTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            if req.method() == http::Method::POST {
                *self.batch_count.lock().unwrap() += 1;
                let body = serde_json::json!({
                    "objects": [{
                        "oid": self.oid.clone(),
                        "size": self.payload.len(),
                        "actions": {
                            "download": {
                                "href": "https://cdn.example.net/object?token=action-token",
                                "header": {"Authorization": "Bearer action-token"}
                            }
                        }
                    }]
                });
                let body = Buffer::from(serde_json::to_vec(&body).unwrap());
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .body(HttpBody::new(
                        Chunks {
                            chunks: vec![body].into_iter(),
                            pending_tail: false,
                        },
                        None,
                    ))
                    .unwrap());
            }

            *self.payload_count.lock().unwrap() += 1;
            if self.reject_cached && *self.payload_count.lock().unwrap() == 2 {
                return Ok(Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .body(HttpBody::empty())
                    .unwrap());
            }
            *self.authorization.lock().unwrap() = req
                .headers()
                .get(http::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string);
            let range_header = req
                .headers()
                .get(http::header::RANGE)
                .and_then(|value| value.to_str().ok())
                .map(ToString::to_string);
            *self.range.lock().unwrap() = range_header.clone();

            if self.honors_range
                && let Some(raw_range) = range_header
            {
                let parsed: BytesRange = raw_range.parse().expect("range header must parse");
                let slice = parsed
                    .to_content_range(self.payload.len())
                    .expect("test range must be satisfiable");
                assert!(
                    !slice.is_empty(),
                    "empty range must not trigger an HTTP request"
                );
                let data = Bytes::copy_from_slice(&self.payload[slice.clone()]);
                let content_range = format!(
                    "bytes {}-{}/{}",
                    slice.start,
                    slice.end - 1,
                    self.payload.len()
                );
                return Ok(Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(http::header::CONTENT_RANGE, content_range)
                    .body(HttpBody::from_buffer(Buffer::from(data)))
                    .unwrap());
            }

            let split = 4.min(self.payload.len());
            let mut chunks = vec![Buffer::from(Bytes::copy_from_slice(&self.payload[..split]))];
            if !self.pending_tail {
                chunks.push(Buffer::from(Bytes::copy_from_slice(&self.payload[split..])));
            }
            let body = HttpBody::new(
                Chunks {
                    chunks: chunks.into_iter(),
                    pending_tail: self.pending_tail,
                },
                Some(self.payload.len() as u64),
            );
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(body)
                .unwrap())
        }
    }

    fn reader(transport: impl HttpTransport) -> GitReader {
        let core = Arc::new(GitCore::new(
            "https://example.com/repo".to_string(),
            "HEAD".to_string(),
            "/".to_string(),
            None,
            None,
            true,
        ));
        let context = OperationContext::new().with_http_transport(HttpTransporter::new(transport));
        GitReader::new(core, context, "model.bin".to_string())
    }

    fn pointer(transport: &MockTransport) -> LfsPointer {
        LfsPointer {
            oid: transport.oid.clone(),
            size: transport.payload.len() as u64,
        }
    }

    #[tokio::test]
    async fn lfs_reader_streams_action_chunks() {
        let payload = b"0123456789";
        let transport = MockTransport::new(payload);
        let reader = reader(transport.clone());

        let (rp, mut stream) = reader
            .open_lfs(BytesRange::default(), &pointer(&transport))
            .await
            .unwrap();
        assert_eq!(rp.metadata().unwrap().content_length(), 10);
        assert_eq!(
            stream.read_dyn().await.unwrap().to_bytes(),
            Bytes::from_static(b"0123")
        );
        assert_eq!(
            stream.read_dyn().await.unwrap().to_bytes(),
            Bytes::from_static(b"456789")
        );
        assert!(stream.read_dyn().await.unwrap().is_empty());
        assert_eq!(
            transport.authorization.lock().unwrap().as_deref(),
            Some("Bearer action-token")
        );
        assert_eq!(*transport.batch_count.lock().unwrap(), 1);
        assert_eq!(*transport.payload_count.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn lfs_reader_slices_ignored_range() {
        let payload = b"0123456789";
        let transport = MockTransport::new(payload);
        let reader = reader(transport.clone());

        let (rp, mut stream) = reader
            .open_lfs(BytesRange::new(2, Some(4)), &pointer(&transport))
            .await
            .unwrap();
        let mut result = Vec::new();
        loop {
            let buffer = stream.read_dyn().await.unwrap();
            if buffer.is_empty() {
                break;
            }
            result.extend_from_slice(&buffer.to_bytes());
        }
        assert_eq!(result, b"2345");
        assert_eq!(rp.metadata().unwrap().content_length(), 10);
        assert_eq!(
            transport.range.lock().unwrap().as_deref(),
            Some("bytes=2-5")
        );
        assert_eq!(*transport.payload_count.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn lfs_range_completes_without_waiting_for_full_body() {
        let mut transport = MockTransport::new(b"0123456789");
        transport.pending_tail = true;
        let reader = reader(transport.clone());
        let pointer = pointer(&transport);
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(opened) =
            std::pin::pin!(reader.open_lfs(BytesRange::new(0, Some(4)), &pointer)).poll(&mut cx)
        else {
            panic!("opening must not buffer the payload");
        };
        let (_, mut stream) = opened.unwrap();
        let Poll::Ready(first) = stream.read_dyn().as_mut().poll(&mut cx) else {
            panic!("the first chunk is ready");
        };
        assert_eq!(first.unwrap().to_bytes(), Bytes::from_static(b"0123"));
        let Poll::Ready(end) = stream.read_dyn().as_mut().poll(&mut cx) else {
            panic!("the range is complete despite a pending tail");
        };
        assert!(end.unwrap().is_empty());
    }

    #[tokio::test]
    async fn rejected_cached_action_is_refreshed_once() {
        let mut transport = MockTransport::new(b"0123456789");
        transport.reject_cached = true;
        let reader = reader(transport.clone());
        let pointer = pointer(&transport);
        let _ = reader
            .open_lfs(BytesRange::default(), &pointer)
            .await
            .unwrap();
        let _ = reader
            .open_lfs(BytesRange::default(), &pointer)
            .await
            .unwrap();
        assert_eq!(*transport.batch_count.lock().unwrap(), 2);
        assert_eq!(*transport.payload_count.lock().unwrap(), 3);
    }

    struct TemporaryFailure;

    impl HttpTransport for TemporaryFailure {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            Err(Error::new(ErrorKind::Unexpected, "temporary transport failure").set_temporary())
        }
    }

    #[tokio::test]
    async fn transport_errors_keep_retry_state() {
        let transport = MockTransport::new(b"0123456789");
        let pointer = pointer(&transport);
        let mut reader = reader(transport);
        let action = reader
            .core
            .resolve_lfs_action(&reader.ctx, &pointer.oid, pointer.size)
            .await
            .unwrap();
        reader.ctx =
            OperationContext::new().with_http_transport(HttpTransporter::new(TemporaryFailure));
        match reader
            .fetch_payload(&action, 0..pointer.size, pointer.size)
            .await
        {
            Err(LfsFetchError::Other(error)) => assert!(error.is_temporary()),
            _ => panic!("the transport error must propagate"),
        }
        match reader.open_lfs(BytesRange::default(), &pointer).await {
            Err(error) => assert!(error.is_temporary()),
            _ => panic!("the batch transport error must propagate"),
        }
    }

    async fn collect_stream(mut stream: Box<dyn oio::ReadStreamDyn>) -> Vec<u8> {
        let mut result = Vec::new();
        loop {
            let buffer = stream.read_dyn().await.unwrap();
            if buffer.is_empty() {
                break;
            }
            result.extend_from_slice(&buffer.to_bytes());
        }
        result
    }

    #[tokio::test]
    async fn lfs_reader_suffix_range_matches_contract_for_200_and_206() {
        for honors_range in [false, true] {
            let mut transport = MockTransport::new(b"0123456789");
            transport.honors_range = honors_range;
            let reader = reader(transport.clone());
            let pointer = pointer(&transport);

            let (rp, stream) = reader
                .open_lfs(BytesRange::suffix(4), &pointer)
                .await
                .unwrap();
            assert_eq!(rp.metadata().unwrap().content_length(), 10);
            assert_eq!(
                collect_stream(stream).await,
                b"6789",
                "honors_range={honors_range}"
            );
            assert_eq!(
                transport.range.lock().unwrap().as_deref(),
                Some("bytes=6-9"),
                "honors_range={honors_range}"
            );

            // A suffix larger than the object resolves to the full object without a Range header.
            let (rp, stream) = reader
                .open_lfs(BytesRange::suffix(20), &pointer)
                .await
                .unwrap();
            assert_eq!(rp.metadata().unwrap().content_length(), 10);
            assert_eq!(
                collect_stream(stream).await,
                b"0123456789",
                "honors_range={honors_range}"
            );
            assert_eq!(
                transport.range.lock().unwrap().as_deref(),
                None,
                "honors_range={honors_range}"
            );
        }
    }

    struct MockLfsStreamRead {
        reader: GitReader,
        pointer: LfsPointer,
    }

    impl oio::StreamRead for MockLfsStreamRead {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            self.reader.open_lfs(range, &self.pointer).await
        }
    }

    #[tokio::test]
    async fn lfs_reader_clamps_overflowing_bounded_range() {
        use opendal_core::raw::oio::Read as _;

        for honors_range in [false, true] {
            let mut transport = MockTransport::new(b"0123456789");
            transport.honors_range = honors_range;
            let git_reader = reader(transport.clone());
            let lfs_pointer = pointer(&transport);

            let (rp, stream) = git_reader
                .open_lfs(BytesRange::new(6, Some(u64::MAX)), &lfs_pointer)
                .await
                .unwrap();
            assert_eq!(rp.metadata().unwrap().content_length(), 10);
            assert_eq!(
                collect_stream(stream).await,
                b"6789",
                "honors_range={honors_range}"
            );
            assert_eq!(
                transport.range.lock().unwrap().as_deref(),
                Some("bytes=6-9"),
                "honors_range={honors_range}"
            );

            let stream_reader = oio::StreamReader::new(MockLfsStreamRead {
                reader: reader(transport.clone()),
                pointer: lfs_pointer,
            });
            let (rp, stream) = stream_reader
                .open(BytesRange::new(6, Some(100)))
                .await
                .unwrap();
            assert_eq!(rp.metadata().unwrap().content_length(), 10);
            assert_eq!(
                collect_stream(stream).await,
                b"6789",
                "honors_range={honors_range}"
            );
            assert_eq!(
                stream_reader
                    .read(BytesRange::new(6, Some(100)))
                    .await
                    .unwrap_err()
                    .kind(),
                ErrorKind::Unexpected,
                "honors_range={honors_range}"
            );
            let (_, suffix_buf) = stream_reader.read(BytesRange::suffix(4)).await.unwrap();
            assert_eq!(
                suffix_buf.to_bytes(),
                Bytes::from_static(b"6789"),
                "honors_range={honors_range}"
            );
            let (_, full_suffix_buf) = stream_reader.read(BytesRange::suffix(20)).await.unwrap();
            assert_eq!(
                full_suffix_buf.to_bytes(),
                Bytes::from_static(b"0123456789"),
                "honors_range={honors_range}"
            );
        }
    }

    #[tokio::test]
    async fn lfs_reader_handles_eof_and_empty_ranges_without_http_requests() {
        let transport = MockTransport::new(b"0123456789");
        let git_reader = reader(transport.clone());
        let lfs_pointer = pointer(&transport);

        for range in [
            BytesRange::new(10, None),
            BytesRange::new(15, None),
            BytesRange::new(u64::MAX, None),
            BytesRange::new(100, Some(0)),
            BytesRange::new(u64::MAX, Some(0)),
            BytesRange::suffix(0),
        ] {
            let (rp, stream) = git_reader
                .open_lfs(range, &lfs_pointer)
                .await
                .unwrap_or_else(|err| panic!("range {range:?} should succeed: {err:?}"));
            assert_eq!(rp.metadata().unwrap().content_length(), 10);
            assert!(collect_stream(stream).await.is_empty(), "range {range:?}");
        }

        for range in [BytesRange::new(10, Some(4)), BytesRange::new(15, Some(4))] {
            let err = git_reader
                .open_lfs(range, &lfs_pointer)
                .await
                .err()
                .unwrap_or_else(|| panic!("range {range:?} must fail"));
            assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied, "range {range:?}");
        }

        let empty_transport = MockTransport::new(b"");
        let empty_reader = reader(empty_transport.clone());
        let empty_pointer = pointer(&empty_transport);
        for range in [
            BytesRange::default(),
            BytesRange::new(0, Some(0)),
            BytesRange::new(5, None),
            BytesRange::suffix(4),
        ] {
            let (rp, stream) = empty_reader
                .open_lfs(range, &empty_pointer)
                .await
                .unwrap_or_else(|err| panic!("empty LFS range {range:?} should succeed: {err:?}"));
            assert_eq!(rp.metadata().unwrap().content_length(), 0);
            assert!(
                collect_stream(stream).await.is_empty(),
                "empty LFS range {range:?}"
            );
        }
        let err = empty_reader
            .open_lfs(BytesRange::new(0, Some(4)), &empty_pointer)
            .await
            .err()
            .expect("non-empty bounded range on empty LFS object must fail");
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);

        assert_eq!(*transport.batch_count.lock().unwrap(), 0);
        assert_eq!(*transport.payload_count.lock().unwrap(), 0);
        assert_eq!(*empty_transport.batch_count.lock().unwrap(), 0);
        assert_eq!(*empty_transport.payload_count.lock().unwrap(), 0);
    }

    #[test]
    fn resolve_lfs_range_handles_u64_bounds_without_overflow() {
        assert_eq!(
            resolve_lfs_range(BytesRange::new(1, Some(u64::MAX)), u64::MAX).unwrap(),
            1..u64::MAX
        );
        assert_eq!(
            resolve_lfs_range(BytesRange::suffix(4), u64::MAX).unwrap(),
            (u64::MAX - 4)..u64::MAX
        );
        let err = resolve_lfs_range(BytesRange::new(u64::MAX, Some(1)), u64::MAX).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);
    }
}
