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
use std::sync::{Arc, Mutex};

use http::{Method, Request, Response, StatusCode, header};
use opendal_core::{Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter, OperationContext};
use opendal_core::{Operator, Result};
use opendal_reqsign::reqsign_core::{self, ProvideCredentialChain};
use opendal_service_gdrive::{Gdrive, reqsign_google};

const LIST_RESPONSE: &str = r#"{"files":[]}"#;

#[derive(Clone, Default)]
struct ScriptedTransport {
    requests: Arc<Mutex<Vec<Request<Buffer>>>>,
    responses: Arc<Mutex<VecDeque<Response<Buffer>>>>,
}

impl ScriptedTransport {
    fn new(responses: impl IntoIterator<Item = Response<Buffer>>) -> Self {
        Self {
            responses: Arc::new(Mutex::new(responses.into_iter().collect())),
            ..Self::default()
        }
    }

    fn context(&self) -> OperationContext {
        OperationContext::new().with_http_transport(HttpTransporter::new(self.clone()))
    }

    fn take_requests(&self) -> Vec<Request<Buffer>> {
        assert!(self.responses.lock().unwrap().is_empty());
        std::mem::take(&mut *self.requests.lock().unwrap())
    }
}

impl HttpTransport for ScriptedTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        self.requests.lock().unwrap().push(req);
        let response = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected HTTP request");
        Ok(response.map(|body| {
            let size = body.len() as u64;
            HttpBody::new(futures::stream::iter([Ok(body)]), Some(size))
        }))
    }
}

fn response(body: &'static str) -> Response<Buffer> {
    Response::new(Buffer::from(body))
}

fn refresh_builder() -> Gdrive {
    Gdrive::default()
        .refresh_token("test-refresh+%=&")
        .client_id("test-client")
        .client_secret("test-client-secret")
}

fn assert_bearer(req: &Request<Buffer>, token: &str) {
    let authorization = &req.headers()[header::AUTHORIZATION];
    assert_eq!(authorization.to_str().unwrap(), format!("Bearer {token}"));
    assert!(authorization.is_sensitive());
}

#[test]
fn validates_explicit_token_configuration() {
    for (builder, message) in [
        (
            Gdrive::default().access_token("test").refresh_token("test"),
            "access_token and refresh_token cannot be set at the same time",
        ),
        (
            Gdrive::default().refresh_token("test"),
            "client_id must be set when refresh_token is set",
        ),
        (
            Gdrive::default().refresh_token("test").client_id("test"),
            "client_secret must be set when refresh_token is set",
        ),
    ] {
        let err = Operator::new(builder).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(err.to_string().contains(message));
    }
}

#[tokio::test]
async fn access_token_signs_path_lookup_and_revision_requests() {
    let transport = ScriptedTransport::new([
        response(
            r#"{"files":[{"id":"test-file","name":"it's + report","mimeType":"text/plain"}]}"#,
        ),
        response(
            r#"{"id":"rev/1+%","size":"4","mimeType":"text/plain","modifiedTime":"2026-01-01T00:00:00Z"}"#,
        ),
        Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::CONTENT_RANGE, "bytes 1-2/4")
            .body(Buffer::from("es"))
            .unwrap(),
    ]);
    let op = Operator::new(
        Gdrive::default()
            .drive_id("test-drive")
            .access_token("test-access")
            .client_id("unused-client")
            .credential("invalid base64"),
    )
    .unwrap()
    .with_context(transport.context());
    let path = "it's + report";
    let revision = "rev/1+%";

    let metadata = op.stat_with(path).version(revision).await.unwrap();
    assert_eq!(metadata.version(), Some(revision));
    assert_eq!(metadata.content_length(), 4);
    let content = op
        .read_with(path)
        .version(revision)
        .range(1..3)
        .await
        .unwrap();
    assert_eq!(content.to_bytes().as_ref(), b"es");

    let requests = transport.take_requests();
    assert_eq!(requests.len(), 3);
    for req in &requests {
        assert_eq!(req.method(), Method::GET);
        assert_eq!(req.uri().host(), Some("www.googleapis.com"));
        assert_bearer(req, "test-access");
    }
    assert_eq!(requests[0].uri().path(), "/drive/v3/files");
    let query = requests[0].uri().query().unwrap();
    assert!(query.contains("q=name%20%3D%20'it%5C's%20%2B%20report'%20and%20'test-drive'%20in%20parents%20and%20trashed%20%3D%20false"));
    assert!(query.contains("corpora=drive&driveId=test-drive"));
    assert_eq!(
        requests[1].uri().path_and_query().unwrap(),
        "/drive/v3/files/test-file/revisions/rev%2F1%2B%25?fields=id,size,mimeType,modifiedTime"
    );
    assert_eq!(
        requests[2].uri().path_and_query().unwrap(),
        "/drive/v3/files/test-file/revisions/rev%2F1%2B%25?alt=media"
    );
    assert_eq!(requests[2].headers()[header::RANGE], "bytes=1-2");
}

#[tokio::test]
async fn refresh_exchange_uses_the_operation_transport_and_caches_per_transport() {
    let first = ScriptedTransport::new([
        response(r#"{"access_token":"first-token","expires_in":3600}"#),
        response(LIST_RESPONSE),
        response(LIST_RESPONSE),
    ]);
    let second = ScriptedTransport::new([
        response(r#"{"access_token":"second-token","expires_in":3600}"#),
        response(LIST_RESPONSE),
    ]);
    let op = Operator::new(refresh_builder().credential("invalid base64"))
        .unwrap()
        .with_context(first.context());
    let other = op.clone().with_context(second.context());

    op.list("/").await.unwrap();
    other.list("/").await.unwrap();
    op.list("/").await.unwrap();

    for (transport, token, list_count) in [(first, "first-token", 2), (second, "second-token", 1)] {
        let requests = transport.take_requests();
        assert_eq!(requests.len(), list_count + 1);
        let exchange = &requests[0];
        assert_eq!(exchange.method(), Method::POST);
        assert_eq!(exchange.uri(), "https://oauth2.googleapis.com/token");
        assert_eq!(exchange.headers()[header::CONTENT_TYPE], "application/json");
        assert!(!exchange.headers().contains_key(header::AUTHORIZATION));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&exchange.body().to_bytes()).unwrap(),
            serde_json::json!({
                "grant_type": "refresh_token",
                "refresh_token": "test-refresh+%=&",
                "client_id": "test-client",
                "client_secret": "test-client-secret",
            })
        );
        for req in &requests[1..] {
            assert_eq!(req.uri().host(), Some("www.googleapis.com"));
            assert_bearer(req, token);
        }
    }
}

#[tokio::test]
async fn custom_provider_replaces_configured_credentials() {
    for builder in [
        refresh_builder().access_token("ignored-access"),
        Gdrive::default().refresh_token("ignored-refresh"),
        Gdrive::default()
            .refresh_token("ignored-refresh")
            .client_id("ignored-client"),
        refresh_builder(),
    ] {
        let transport = ScriptedTransport::new([response(LIST_RESPONSE)]);
        let op = Operator::new(
            builder
                .credential_provider(reqsign_google::TokenCredentialProvider::new(
                    "earlier-token",
                ))
                .credential_provider(
                    ProvideCredentialChain::new()
                        .push(reqsign_google::TokenCredentialProvider::new("custom-token")),
                ),
        )
        .unwrap()
        .with_context(transport.context());

        op.list("/").await.unwrap();

        let requests = transport.take_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].uri().host(), Some("www.googleapis.com"));
        assert_bearer(&requests[0], "custom-token");
    }
}

#[tokio::test]
async fn custom_provider_error_reaches_the_caller() {
    #[derive(Debug)]
    struct FailingProvider;

    impl reqsign_core::ProvideCredential for FailingProvider {
        type Credential = reqsign_google::Credential;

        async fn provide_credential(
            &self,
            _ctx: &reqsign_core::Context,
        ) -> reqsign_core::Result<Option<Self::Credential>> {
            Err(reqsign_core::Error::unexpected("custom provider failed").set_retryable(true))
        }
    }

    let transport = ScriptedTransport::default();
    let op = Operator::new(Gdrive::default().credential_provider(FailingProvider))
        .unwrap()
        .with_context(transport.context());
    let error = op.list("/").await.unwrap_err();
    assert!(error.is_temporary());
    assert!(error.to_string().contains("custom provider failed"));
    assert!(transport.take_requests().is_empty());
}

#[test]
fn rejects_invalid_inline_credential() {
    let err = Operator::new(Gdrive::default().credential("invalid base64")).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(err.to_string().contains("invalid base64 credential"));
}

#[tokio::test]
async fn refresh_errors_preserve_retryability_and_omit_response_details() {
    for (status, code, kind, retryable) in [
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "temporarily_unavailable",
            reqsign_core::ErrorKind::Unexpected,
            true,
        ),
        (
            StatusCode::BAD_REQUEST,
            "invalid_grant",
            reqsign_core::ErrorKind::CredentialInvalid,
            false,
        ),
    ] {
        let body = serde_json::json!({"error": code, "error_description": "test-redacted-detail"});
        let transport = ScriptedTransport::new([Response::builder()
            .status(status)
            .body(Buffer::from(body.to_string()))
            .unwrap()]);
        let op = Operator::new(refresh_builder())
            .unwrap()
            .with_context(transport.context());

        let err = op.list("/").await.unwrap_err();
        assert_eq!(err.is_temporary(), retryable);
        let source = std::error::Error::source(&err)
            .and_then(|source| source.downcast_ref::<reqsign_core::Error>())
            .expect("the signing error retains its Reqsign source");
        assert_eq!(source.kind(), kind);
        assert!(!format!("{err:?} {source:?}").contains("test-redacted-detail"));
        assert_eq!(transport.take_requests().len(), 1);
    }
}
