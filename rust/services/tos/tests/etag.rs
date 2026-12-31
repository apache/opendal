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

use http::header::{CONTENT_LENGTH, CONTENT_RANGE, ETAG};
use http::{Request, Response, StatusCode};
use opendal_core::raw::ServiceOperation;
use opendal_core::{
    Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator, Result,
};
use opendal_service_tos::Tos;

const OBJECT_ETAG: &str = r#""object""#;
const PART_SIZE: usize = 5 * 1024 * 1024;

struct QuotedEtagTransport;

struct ResponseBody(Option<Buffer>);

impl opendal_core::HttpBodyStream for ResponseBody {
    fn poll_next(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Buffer>>> {
        std::task::Poll::Ready(self.0.take().map(Ok))
    }
}

impl HttpTransport for QuotedEtagTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        let object_size = 2 * PART_SIZE;
        let response = Response::builder();
        let (response, body) = match req.extensions().get::<ServiceOperation>().unwrap().0 {
            "HeadObject" => (
                response
                    .header(ETAG, OBJECT_ETAG)
                    .header(CONTENT_LENGTH, object_size),
                "",
            ),
            "GetObject" => (
                response
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(ETAG, OBJECT_ETAG)
                    .header(CONTENT_RANGE, format!("bytes 0-3/{object_size}")),
                "data",
            ),
            "PutObject" => (response.header(ETAG, OBJECT_ETAG), ""),
            "CopyObject" => (response, r#"{"ETag":"\"object\""}"#),
            "CreateMultipartUpload" => (response, r#"{"UploadId":"upload"}"#),
            "UploadPart" => (response.header(ETAG, r#""part""#), ""),
            "UploadPartCopy" => (response, r#"{"ETag":"\"part\""}"#),
            "CompleteMultipartUpload" => {
                let body = String::from_utf8(req.body().to_vec()).unwrap();
                assert_eq!(body.matches(r#""ETag":"part""#).count(), 2, "{body}");
                (response, r#"{"ETag":"\"object\""}"#)
            }
            operation => panic!("unexpected {operation} request"),
        };
        let body = HttpBody::new(ResponseBody(Some(Buffer::from(body))), None);
        Ok(response.body(body).unwrap())
    }
}

fn operator() -> Operator {
    let builder = Tos::default()
        .bucket("test")
        .disable_config_load()
        .skip_signature();
    Operator::new(builder).unwrap().with_context(
        OperationContext::new().with_http_transport(HttpTransporter::new(QuotedEtagTransport)),
    )
}

#[tokio::test]
async fn stat_and_read_return_the_same_quoted_etag() {
    let op = operator();

    let stat = op.stat("object").await.unwrap();
    let reader = op.reader("object").await.unwrap();
    let mut stream = reader.into_stream(0..4).await.unwrap();
    let read = stream.metadata().await.unwrap();

    assert_eq!(read.etag(), Some(OBJECT_ETAG));
    assert_eq!(stat.etag(), read.etag());
}

#[tokio::test]
async fn write_returns_the_quoted_etag() {
    let op = operator();

    let meta = op.write("object", "data").await.unwrap();
    assert_eq!(meta.etag(), Some(OBJECT_ETAG));

    let meta = op
        .write_with("object", vec![0; 2 * PART_SIZE])
        .chunk(PART_SIZE)
        .await
        .unwrap();
    assert_eq!(meta.etag(), Some(OBJECT_ETAG));
}

#[tokio::test]
async fn copy_returns_the_quoted_etag() {
    let op = operator();

    let meta = op.copy("object", "target").await.unwrap();
    assert_eq!(meta.etag(), Some(OBJECT_ETAG));

    let meta = op
        .copy_with("object", "target")
        .chunk(PART_SIZE)
        .await
        .unwrap();
    assert_eq!(meta.etag(), Some(OBJECT_ETAG));
}
