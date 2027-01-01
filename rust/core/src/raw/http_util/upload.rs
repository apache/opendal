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

use crate::raw::oio::ReadStream;
use crate::raw::{MaybeSend, parse_host_port};
use crate::{
    Buffer, BufferStream, Error, ErrorKind, HttpBody, HttpBodyStream, HttpTransporter, Reader,
    Result,
};
use http::uri::Scheme;
use http::{Request, Response, StatusCode, Uri};
use std::net::Ipv6Addr;
use std::ops::Range;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

// Pending reads can be Send-only. Polling has exclusive access, so neither
// adapter needs to acquire its mutex.
struct UploadStream(Mutex<BufferStream>);

impl HttpBodyStream for UploadStream {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        self.0.get_mut().unwrap().poll_next_inner(cx)
    }
}

async fn read_mapped<R: ReadStream>(mut reader: R) -> (R, Result<Buffer>) {
    let result = reader.read().await;
    (reader, result)
}

struct MappedStream<R, F> {
    read: Option<Mutex<Pin<Box<F>>>>,
    next: fn(R) -> F,
}

impl<R, F> HttpBodyStream for MappedStream<R, F>
where
    R: ReadStream + 'static,
    F: Future<Output = (R, Result<Buffer>)> + MaybeSend + 'static,
{
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        let Some(read) = &mut self.read else {
            return Poll::Ready(None);
        };
        let read = read.get_mut().unwrap();
        let (reader, result) = ready!(read.as_mut().poll(cx));
        match result {
            Ok(buf) if !buf.is_empty() => {
                // Reuse the pinned storage. The next read starts only when polled.
                read.set((self.next)(reader));
                Poll::Ready(Some(Ok(buf)))
            }
            terminal => {
                self.read = None;
                Poll::Ready(terminal.err().map(Err))
            }
        }
    }
}

struct ExactUpload {
    input: Box<dyn HttpBodyStream>,
    remaining: u64,
    last: Option<Buffer>,
    progress: Arc<Mutex<Result<bool>>>,
}

impl HttpBodyStream for ExactUpload {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        loop {
            if self.remaining == 0 && self.last.is_none() {
                return Poll::Ready(None);
            }
            let error = match ready!(self.input.poll_next(cx)) {
                Some(Err(err)) => err,
                Some(Ok(buf)) if buf.is_empty() => continue,
                Some(Ok(buf)) if buf.len() as u64 <= self.remaining => {
                    self.remaining -= buf.len() as u64;
                    if self.remaining > 0 {
                        return Poll::Ready(Some(Ok(buf)));
                    }
                    // Content-Length lets a server commit before a transport polls EOF.
                    self.last = Some(buf);
                    continue;
                }
                Some(Ok(_)) => Error::new(ErrorKind::Unexpected, "upload source exceeded range"),
                None => {
                    if let Some(buf) = self.last.take() {
                        *self.progress.lock().unwrap() = Ok(true);
                        return Poll::Ready(Some(Ok(buf)));
                    }
                    Error::new(ErrorKind::Unexpected, "upload source ended early")
                }
            };
            self.remaining = 0;
            self.last = None;
            *self.progress.lock().unwrap() = Err(error);
            return Poll::Ready(Some(Err(Error::new(
                ErrorKind::Unexpected,
                "upload source failed",
            ))));
        }
    }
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

        HttpBody::new(
            MappedStream {
                read: Some(Mutex::new(Box::pin(read_mapped(map(body))))),
                next: read_mapped,
            },
            None,
        )
    }));
    reader
}

/// Open one range with all adapters installed by [`map_upload_stream`].
/// Writers must check the length after the adapters and read through EOF.
pub async fn open_upload_stream(mut reader: Reader, range: Range<u64>) -> Result<HttpBody> {
    let map = reader.upload_map.take();
    let input = HttpBody::new(
        UploadStream(Mutex::new(reader.into_stream(range).await?)),
        None,
    );
    Ok(match map {
        Some(map) => map(input),
        None => input,
    })
}

async fn source_body(
    reader: Reader,
    range: Range<u64>,
    size: u64,
    state: Arc<Mutex<Result<bool>>>,
) -> Result<HttpBody> {
    if size == 0 {
        Ok(HttpBody::empty())
    } else {
        // Count bytes after any adapter has split its pending buffer. A successful
        // source read alone does not mean the transport has consumed the request.
        let input = open_upload_stream(reader, range).await?;
        Ok(HttpBody::new(
            ExactUpload {
                input: input.into_stream(),
                remaining: size,
                last: None,
                progress: state,
            },
            Some(size),
        ))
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
        let next = resolve_redirect(&uri, location).ok_or_else(invalid)?;
        credentials &= same_origin(&uri, &next);
        uri = next;
    }
    Err(Error::new(
        ErrorKind::Unexpected,
        "too many streaming redirects",
    ))
}

// Resolve a Location reference as in RFC 3986 section 5.2. Signed queries
// must keep their exact spelling, and a fragment never travels on the wire.
fn resolve_redirect(base: &Uri, location: &str) -> Option<Uri> {
    let location = location.split_once('#').map_or(location, |(s, _)| s);
    if location.contains('\\') || location.contains(|c: char| c.is_whitespace() || c.is_control()) {
        return None;
    }
    let (reference, query) = location.split_at(location.find('?').unwrap_or(location.len()));
    let (scheme, reference) = match reference.split_once(':') {
        Some((scheme, rest)) if !scheme.contains('/') => {
            if !rest.starts_with("//") {
                return None;
            }
            (scheme.parse::<Scheme>().ok()?, rest)
        }
        _ => (base.scheme()?.clone(), reference),
    };
    if scheme != Scheme::HTTP && scheme != Scheme::HTTPS {
        return None;
    }
    let (authority, path) = if let Some(rest) = reference.strip_prefix("//") {
        let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        (authority, remove_dot_segments(path))
    } else {
        let authority = base.authority()?.as_str();
        let path = if reference.is_empty() {
            base.path().to_owned()
        } else if reference.starts_with('/') {
            remove_dot_segments(reference)
        } else {
            let (directory, _) = base.path().rsplit_once('/')?;
            remove_dot_segments(&format!("{directory}/{reference}"))
        };
        (authority, path)
    };
    parse_host_port(authority)?;
    let target = if location.is_empty() {
        base.path_and_query()?.as_str().to_owned()
    } else {
        format!("{path}{query}")
    };
    Uri::builder()
        .scheme(scheme)
        .authority(authority)
        .path_and_query(target)
        .build()
        .ok()
}

fn remove_dot_segments(path: &str) -> String {
    let mut segments = Vec::new();
    for segment in path.split('/').skip(1) {
        match segment {
            "." => {}
            ".." => {
                segments.pop();
            }
            _ => segments.push(segment),
        }
    }
    if path.ends_with("/.") || path.ends_with("/..") {
        segments.push("");
    }
    format!("/{}", segments.join("/"))
}

fn same_origin(base: &Uri, next: &Uri) -> bool {
    let port = |uri: &Uri| {
        uri.port_u16()
            .unwrap_or(if uri.scheme() == Some(&Scheme::HTTPS) {
                443
            } else {
                80
            })
    };
    let ipv6 = |host: &str| {
        host.strip_prefix('[')?
            .strip_suffix(']')?
            .parse::<Ipv6Addr>()
            .ok()
    };
    base.scheme() == next.scheme()
        && base.host().zip(next.host()).is_some_and(|(a, b)| {
            a.eq_ignore_ascii_case(b) || ipv6(a).zip(ipv6(b)).is_some_and(|(a, b)| a == b)
        })
        && port(base) == port(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raw::{OpRead, OpReader, RpRead, oio};
    use crate::{BytesRange, Operator, services};
    use crate::{HttpTransport, ReadContext};

    #[test]
    fn redirect_references_preserve_signed_queries() {
        let base = Uri::from_static("https://host/a/b/file?old");
        for (location, expected) in [
            ("HTTP://other/a/../file#part", "http://other/file"),
            ("//[::1]:9000/path", "https://[::1]:9000/path"),
            ("//other?x", "https://other/?x"),
            ("/root/./dir/..", "https://host/root/"),
            ("foo/bar", "https://host/a/b/foo/bar"),
            ("../baz", "https://host/a/baz"),
            ("../../../f//g", "https://host/f//g"),
            ("?k=v+%2F#part", "https://host/a/b/file?k=v+%2F"),
            ("#part", "https://host/a/b/file?old"),
        ] {
            assert_eq!(
                resolve_redirect(&base, location).unwrap().to_string(),
                expected
            );
        }
        for invalid in [
            "ftp://host",
            "https:/file",
            "//user@host",
            "//host:",
            "//host:65536",
            "//[bad]",
            "//例子.example",
            "//%61.example",
            "//",
            "file:other",
        ] {
            assert!(resolve_redirect(&base, invalid).is_none(), "{invalid}");
        }
    }

    #[tokio::test]
    async fn redirect_credentials_stay_off_after_leaving_origin() -> Result<()> {
        struct Redirects;
        impl HttpTransport for Redirects {
            async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
                panic!("must stream")
            }
            async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
                let (location, credentials) = match req.uri().path() {
                    "/start" => ("https://HOST:443/same", true),
                    "/same" => ("//host:9443/other", true),
                    "/other" => ("https://host/back", false),
                    "/back" => {
                        assert!(!req.headers().contains_key(http::header::AUTHORIZATION));
                        return Ok(Response::new(HttpBody::empty()));
                    }
                    path => panic!("unexpected redirect to {path}"),
                };
                assert_eq!(
                    req.headers().contains_key(http::header::AUTHORIZATION),
                    credentials
                );
                Ok(Response::builder()
                    .status(StatusCode::TEMPORARY_REDIRECT)
                    .header(http::header::LOCATION, location)
                    .body(HttpBody::empty())
                    .unwrap())
            }
        }
        let op = Operator::new(services::Memory::default())?;
        op.write("input", "").await?;
        send_write_source(
            &HttpTransporter::new(Redirects),
            op.reader("input").await?,
            0..0,
            Uri::from_static("https://host/start"),
            |uri, credentials| async move {
                let mut request = Request::put(uri);
                if credentials {
                    request = request.header(http::header::AUTHORIZATION, "test");
                }
                Ok(request.body(Buffer::new()).unwrap())
            },
        )
        .await?;
        let base = Uri::from_static("http://host/a");
        assert!(same_origin(&base, &Uri::from_static("http://host:80/b")));
        assert!(!same_origin(&base, &Uri::from_static("http://other/a")));
        assert!(!same_origin(&base, &Uri::from_static("https://host:80/a")));
        Ok(())
    }

    #[test]
    fn ipv6_redirect_origin_compares_addresses() {
        let base = Uri::from_static("https://[2001:db8::1]/file");
        assert!(same_origin(
            &base,
            &Uri::from_static("https://[2001:0db8:0:0:0:0:0:1]:443/next")
        ));
        for other in [
            "https://[2001:db8::2]/",
            "https://[2001:db8::1]:8443/",
            "http://[2001:db8::1]:443/",
        ] {
            assert!(!same_origin(&base, &Uri::from_static(other)), "{other}");
        }
    }

    struct Source(ErrorKind);
    impl oio::StreamRead for Source {
        async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            assert_eq!(range, BytesRange::from(7..13));
            let chunks = [
                Ok(Buffer::from("abc")),
                Ok(Buffer::from("def")),
                Err(Error::new(self.0, "source verification")),
            ]
            .into_iter();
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
    async fn mapped_upload_resumes_pending_reads_and_stops_after_error() -> Result<()> {
        struct Delayed(HttpBody);
        impl ReadStream for Delayed {
            async fn read(&mut self) -> Result<Buffer> {
                let buf = self.0.read().await?;
                // Cancel after consuming the input, before handing it to the transport.
                tokio::task::yield_now().await;
                if buf.is_empty() {
                    return Err(Error::new(ErrorKind::ChecksumMismatch, "bad checksum"));
                }
                Ok(buf)
            }
        }

        let op = Operator::new(services::Memory::default())?;
        op.write("input", "abc").await?;
        let reader = map_upload_stream(op.reader("input").await?, Delayed);
        let mut body = open_upload_stream(reader, 0..3).await?;
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(std::pin::pin!(body.read()).poll(&mut cx).is_pending());
        assert_eq!(body.read().await?.to_bytes(), "abc");
        assert!(std::pin::pin!(body.read()).poll(&mut cx).is_pending());
        assert_eq!(
            body.read().await.unwrap_err().kind(),
            ErrorKind::ChecksumMismatch
        );
        assert!(body.read().await?.is_empty());
        Ok(())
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
