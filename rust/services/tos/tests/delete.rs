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

use http::{Method, Request, Response};
use opendal_core::{
    Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator, Result,
};
use opendal_service_tos::Tos;

struct DeleteResponse(&'static str);

struct ResponseBody(Option<Buffer>);

impl opendal_core::HttpBodyStream for ResponseBody {
    fn poll_next(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Buffer>>> {
        std::task::Poll::Ready(self.0.take().map(Ok))
    }
}

impl HttpTransport for DeleteResponse {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        assert_eq!(req.method(), Method::POST);
        assert_eq!(req.uri().query(), Some("delete"));
        let body = HttpBody::new(ResponseBody(Some(Buffer::from(self.0))), None);
        Ok(Response::new(body))
    }
}

#[tokio::test]
async fn batch_delete_reports_access_denied_as_permission_denied() {
    for response in [
        r#"{"Error":[{"Key":"a","Code":"AccessDenied"},{"Key":"b","Code":"AccessDenied"}]}"#,
        r#"{"Deleted":[{"Key":"a"}],"Error":[{"Key":"b","Code":"AccessDenied"}]}"#,
    ] {
        let builder = Tos::default()
            .bucket("test")
            .disable_config_load()
            .skip_signature();
        let op = Operator::new(builder).unwrap().with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(DeleteResponse(response))),
        );
        let err = op.delete_iter(["a", "b"]).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{err}");
        assert!(!err.is_temporary());
    }
}
