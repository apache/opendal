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

#![cfg(all(
    feature = "layers-route",
    feature = "layers-throttle",
    feature = "services-webdav",
    not(target_arch = "wasm32")
))]

use http::{Request, Response};
use opendal::layers::{RouteLayer, ThrottleLayer};
use opendal::raw::oio::ReadStream;
use opendal::services::{Memory, Webdav};
use opendal::{
    Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator, Result,
};

struct PartialSink;

impl HttpTransport for PartialSink {
    async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
        panic!("unexpected buffered request")
    }
    async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
        assert_eq!(req.method(), "PUT");
        let mut body = req.into_body();
        assert_eq!(body.read().await?.to_vec(), b"ab");
        Ok(Response::new(HttpBody::new(
            futures::stream::empty(),
            Some(0),
        )))
    }
}

#[tokio::test]
async fn throttled_upload_rejects_success_after_only_one_burst() -> Result<()> {
    opendal::install_default();
    let target = Operator::new(
        Webdav::default()
            .endpoint("http://example.invalid")
            .disable_create_dir(true),
    )?
    .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(PartialSink)));
    let source = Operator::new(Memory::default())?;
    source.write("in", "abcdefgh").await?;
    let route = RouteLayer::builder()
        .route("remote/**", target.clone())
        .build()?;
    let dst = target.layer(route).layer(ThrottleLayer::new(1_000_000, 2));
    for path in ["local/out", "remote/out"] {
        let error = dst
            .write(path, (source.reader("in").await?, 0..8))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unexpected);
        assert!(!error.is_temporary());
    }
    Ok(())
}

#[cfg(feature = "services-s3")]
#[tokio::test]
async fn routed_reader_uses_destination_upload_limits() -> Result<()> {
    use opendal::layers::CapabilityOverrideLayer;
    use opendal::services::S3;
    use std::sync::{Arc, Mutex};

    const PART: usize = 5 * 1024 * 1024;
    struct Sink(Arc<Mutex<Vec<u64>>>);
    impl HttpTransport for Sink {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            panic!("unexpected multipart initiation")
        }
        async fn fetch_stream(&self, req: Request<HttpBody>) -> Result<Response<HttpBody>> {
            assert_eq!(req.method(), "PUT");
            let mut body = req.into_body();
            self.0.lock().unwrap().push(body.size().unwrap());
            assert_eq!(body.size(), Some(PART as u64 + 1));
            while !body.read().await?.is_empty() {}
            Ok(Response::new(HttpBody::new(
                futures::stream::empty(),
                Some(0),
            )))
        }
    }
    opendal::install_default();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let ctx =
        OperationContext::new().with_http_transport(HttpTransporter::new(Sink(requests.clone())));
    let dav = Operator::new(
        Webdav::default()
            .endpoint("http://example.invalid")
            .disable_create_dir(true),
    )?
    .with_context(ctx.clone());
    let s3 = Operator::new(
        S3::default()
            .bucket("test")
            .region("us-east-1")
            .skip_signature()
            .disable_config_load()
            .disable_ec2_metadata(),
    )?
    .with_context(ctx);
    let src = Operator::new(Memory::default())?;
    src.write("in", vec![1; PART + 1]).await?;
    let reader = src.reader("in").await?;
    let routed = s3.clone().layer(
        RouteLayer::builder()
            .route("remote/**", dav.clone())
            .build()?,
    );
    let size = PART as u64 + 1;
    let metadata = routed
        .write("remote/out", (reader.clone(), 0..size))
        .await?;
    assert_eq!(metadata.content_length(), size);
    assert_eq!(std::mem::take(&mut *requests.lock().unwrap()), [size]);

    let limited = dav.clone().layer(CapabilityOverrideLayer::new(|cap| {
        cap.with_write_total_max_size(Some(8))
    }));
    let routed = dav.layer(
        RouteLayer::builder()
            .route("remote/**", s3)
            .route("limited/**", limited)
            .build()?,
    );
    // A larger explicit part size must survive the single-PUT default service.
    routed
        .write_with("remote/out", (reader.clone(), 0..size))
        .chunk(PART * 2)
        .await?;
    assert_eq!(std::mem::take(&mut *requests.lock().unwrap()), [size]);

    for (path, len) in [("remote/out", PART as u64 * 10_000 + 1), ("limited/out", 9)] {
        let err = routed
            .write_with(path, (reader.clone(), 0..len))
            .chunk(PART)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(requests.lock().unwrap().is_empty());
    }
    Ok(())
}
