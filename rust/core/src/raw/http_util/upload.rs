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

use crate::raw::MaybeSend;
use crate::raw::oio::ReadStream;
use crate::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Reader, Result};
use futures::{Stream, StreamExt, stream};
use http::{Request, Response, StatusCode, Uri};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use url::Url;

// A BufferStream may own a Send-only read future. HttpBody is also Sync,
// but polling always has exclusive access and never needs to lock.
fn upload_body(
    stream: impl Stream<Item = Result<Buffer>> + MaybeSend + 'static,
    size: Option<u64>,
) -> HttpBody {
    let mut stream = Mutex::new(Box::pin(stream));
    HttpBody::new(
        stream::poll_fn(move |cx| stream.get_mut().unwrap().as_mut().poll_next(cx)),
        size,
    )
}

/// Apply a layer's read-stream adapter to outgoing streaming requests only.
pub fn map_upload_stream<R: ReadStream + 'static>(
    inner: HttpTransporter,
    map: impl Fn(HttpBody) -> R + Send + Sync + Unpin + 'static,
) -> HttpTransporter {
    struct UploadTransport<F>(HttpTransporter, F);
    impl<R: ReadStream + 'static, F: Fn(HttpBody) -> R + Send + Sync + Unpin + 'static>
        HttpTransport for UploadTransport<F>
    {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.0.fetch(req).await
        }
        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let size = req.body().size();
            let req = req.map(|body| {
                upload_body(
                    stream::try_unfold((self.1)(body), |mut reader| async move {
                        let buf = reader.read().await?;
                        Ok((!buf.is_empty()).then_some((buf, reader)))
                    }),
                    size,
                )
            });
            self.0.fetch_stream(req).await
        }
    }
    HttpTransporter::new(UploadTransport(inner, map))
}

async fn source_body(
    reader: Reader,
    range: Range<u64>,
    size: u64,
    state: Arc<Mutex<Result<bool>>>,
) -> Result<HttpBody> {
    if size == 0 {
        Ok(HttpBody::new(stream::empty(), Some(0)))
    } else {
        let input = reader.into_stream(range).await?;

        let chunks = stream::try_unfold((input, size), |(mut input, remaining)| async move {
            if remaining == 0 {
                return Ok(None);
            }
            let buf =
                input.next().await.transpose()?.ok_or_else(|| {
                    Error::new(ErrorKind::Unexpected, "upload source ended early")
                })?;
            let remaining = remaining
                .checked_sub(buf.len() as u64)
                .ok_or_else(|| Error::new(ErrorKind::Unexpected, "upload source exceeded range"))?;
            // Content-Length lets a server commit before a transport polls EOF.
            if remaining == 0 && input.next().await.transpose()?.is_some() {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "upload source exceeded range",
                ));
            }
            Ok(Some(((buf, remaining), (input, remaining))))
        })
        .map(move |item| match item {
            Ok((buf, remaining)) => {
                if remaining == 0 {
                    *state.lock().unwrap() = Ok(true);
                }
                Ok(buf)
            }
            Err(err) => {
                *state.lock().unwrap() = Err(err);
                Err(Error::new(ErrorKind::Unexpected, "upload source failed"))
            }
        });
        Ok(upload_body(chunks, Some(size)))
    }
}

/// Send one exact range. Build each hop afresh so URI-bound conditions and
/// signatures never carry over. Once an origin changes, credentials stay off.
pub async fn send_write_source<F: Future<Output = Result<Request<Buffer>>> + MaybeSend>(
    transport: &HttpTransporter,
    reader: Reader,
    range: Range<u64>,
    mut uri: Uri,
    build: impl Fn(Uri, bool) -> F,
) -> Result<Response<Buffer>> {
    let size = range
        .end
        .checked_sub(range.start)
        .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "inverted upload range"))?;
    let mut credentials = true;
    for _ in 0..=10 {
        let req = build(uri.clone(), credentials).await?;
        // Some clients turn a body failure into a retryable network error.
        // Preserve the original error and detect premature success responses.
        let progress = Arc::new(Mutex::new(Ok(size == 0)));
        let body = source_body(reader.clone(), range.clone(), size, progress.clone()).await?;
        let result = transport.send_stream(req.map(|_| body)).await;
        let complete = std::mem::replace(&mut *progress.lock().unwrap(), Ok(false))?;
        let response = result?;
        if response.status().is_success() && !complete {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "upload succeeded before source EOF",
            ));
        }
        if !matches!(
            response.status(),
            StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT
        ) {
            return Ok(response);
        }
        let invalid = || Error::new(ErrorKind::Unexpected, "invalid streaming redirect");
        let location = response
            .headers()
            .get(http::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(invalid)?;
        let base = Url::parse(&uri.to_string()).map_err(|_| invalid())?;
        let mut next = base.join(location).map_err(|_| invalid())?;
        if !matches!(next.scheme(), "http" | "https")
            || !next.username().is_empty()
            || next.password().is_some()
        {
            return Err(invalid());
        }
        next.set_fragment(None);
        credentials &= base.origin() == next.origin();
        uri = next.as_str().parse().map_err(|_| invalid())?;
    }
    Err(Error::new(
        ErrorKind::Unexpected,
        "too many streaming redirects",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReadContext;
    use crate::raw::{OpRead, OpReader, RpRead, oio};
    use crate::{BytesRange, Operator, services};

    struct Source(ErrorKind);
    impl oio::StreamRead for Source {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            assert_eq!(range, BytesRange::from(7..13));
            let chunks = stream::iter([
                Ok(Buffer::from("abc")),
                Ok(Buffer::from("def")),
                Err(Error::new(self.0, "source verification")),
            ]);
            Ok((RpRead::default(), Box::new(HttpBody::new(chunks, Some(6)))))
        }
    }
    struct Transport;
    impl HttpTransport for Transport {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            panic!("must stream")
        }
        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            let mut body = req.into_body();
            assert_eq!(body.size(), Some(6));
            assert_eq!(body.read().await?.to_bytes(), "abc");
            body.read()
                .await
                .expect_err("final bytes must wait for clean EOF");
            Err(Error::new(ErrorKind::Unexpected, "network send failed").set_temporary())
        }
    }
    #[tokio::test]
    async fn preserves_source_failure_before_releasing_last_bytes() -> Result<()> {
        let op = Operator::new(services::Memory::default())?;
        for kind in [ErrorKind::ChecksumMismatch, ErrorKind::Conflict] {
            let reader = Reader::new(ReadContext::new(
                op.context().clone(),
                op.service().clone(),
                "input".to_owned(),
                OpRead::new(),
                OpReader::new(),
                Box::new(oio::StreamReader::new(Source(kind))),
            ));
            let err = send_write_source(
                &HttpTransporter::new(Transport),
                reader,
                7..13,
                Uri::from_static("http://localhost/"),
                |_, _| async { Ok(Request::new(Buffer::new())) },
            )
            .await
            .unwrap_err();
            assert_eq!(err.kind(), kind);
            assert!(err.is_permanent());
        }
        Ok(())
    }
}
