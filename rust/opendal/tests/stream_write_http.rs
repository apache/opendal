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
