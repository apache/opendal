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
use crate::{Buffer, Error, ErrorKind, HttpBody, HttpTransporter, Reader, Result};
use http::{Request, Response, StatusCode, Uri};
use neostream::{Stream, StreamExt, from_iter, poll_fn};
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use url::Url;

fn try_unfold<S, T, F>(initial: S, mut step: impl FnMut(S) -> F) -> impl Stream<Item = Result<T>>
where
    F: Future<Output = Result<Option<(T, S)>>>,
{
    enum State<S, F> {
        Idle(S),
        Running(Pin<Box<F>>),
        Done,
    }

    let mut state = State::Idle(initial);
    poll_fn(move |cx| {
        let mut future = match std::mem::replace(&mut state, State::Done) {
            State::Idle(input) => Box::pin(step(input)),
            State::Running(future) => future,
            State::Done => return Poll::Ready(None),
        };
        match future.as_mut().poll(cx) {
            Poll::Pending => {
                state = State::Running(future);
                Poll::Pending
            }
            Poll::Ready(Ok(Some((item, next)))) => {
                state = State::Idle(next);
                Poll::Ready(Some(Ok(item)))
            }
            Poll::Ready(Ok(None)) => Poll::Ready(None),
            Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
        }
    })
}

// A BufferStream may own a Send-only read future. HttpBody is also Sync,
// but polling always has exclusive access and never needs to lock.
fn upload_body(
    stream: impl Stream<Item = Result<Buffer>> + MaybeSend + 'static,
    size: Option<u64>,
) -> HttpBody {
    let mut stream = Mutex::new(Box::pin(stream));
    HttpBody::from_stream(
        poll_fn(move |cx| stream.get_mut().unwrap().as_mut().poll_next(cx)),
        size,
    )
}

/// Wrap every range opened for an upload, including retries and redirects.
/// The adapter travels with the source even if a route replaces the destination context.
pub fn map_upload_stream<R: ReadStream + 'static>(
    mut reader: Reader,
    map: impl Fn(HttpBody) -> R + Send + Sync + 'static,
) -> Reader {
    let previous = reader.upload_map.take();
    reader.upload_map = Some(Arc::new(move |body| {
        let body = match &previous {
            Some(wrap) => wrap(body),
            None => body,
        };

        upload_body(
            try_unfold(map(body), |mut reader| async move {
                let buf = reader.read().await?;
                Ok((!buf.is_empty()).then_some((buf, reader)))
            }),
            None,
        )
    }));
    reader
}

async fn source_body(
    reader: Reader,
    range: Range<u64>,
    size: u64,
    state: Arc<Mutex<Result<bool>>>,
) -> Result<HttpBody> {
    if size == 0 {
        Ok(HttpBody::from_stream(from_iter([]), Some(0)))
    } else {
        let mut reader = reader;
        let map = reader.upload_map.take();
        let input = reader.into_stream(range).await?;
        // Count bytes after any adapter has split its pending buffer. A successful
        // source read alone does not mean the transport has consumed the request.
        let mut input = upload_body(input, None);
        if let Some(map) = map {
            input = map(input);
        }

        let chunks = try_unfold((input, size), |(mut input, remaining)| async move {
            if remaining == 0 {
                return Ok(None);
            }
            let buf = input.read().await?;
            if buf.is_empty() {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "upload source ended early",
                ));
            }
            let remaining = remaining
                .checked_sub(buf.len() as u64)
                .ok_or_else(|| Error::new(ErrorKind::Unexpected, "upload source exceeded range"))?;
            // Content-Length lets a server commit before a transport polls EOF.
            if remaining == 0 && !input.read().await?.is_empty() {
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
                "upload succeeded before consuming the entire request body",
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
    use crate::raw::{OpRead, OpReader, RpRead, oio};
    use crate::{BytesRange, Operator, services};
    use crate::{HttpTransport, ReadContext};

    struct Source(ErrorKind);
    impl oio::StreamRead for Source {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            assert_eq!(range, BytesRange::from(7..13));
            let chunks = neostream::from_iter([
                Ok(Buffer::from("abc")),
                Ok(Buffer::from("def")),
                Err(Error::new(self.0, "source verification")),
            ]);
            Ok((
                RpRead::default(),
                Box::new(HttpBody::from_stream(chunks, Some(6))),
            ))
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
