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

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::Gcs;
use crate::reqsign_google::StaticCredentialProvider;
use http::{Method, Request, Response, StatusCode};
use opendal_core::{
    Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator, Result,
};

#[derive(Clone, Default)]
struct RecordingTransport(Arc<Mutex<Vec<http::request::Parts>>>);

fn response(status: StatusCode, body: &str) -> Result<Response<HttpBody>> {
    let body = Buffer::from(body.to_string());
    let len = body.len() as u64;
    Ok(Response::builder()
        .status(status)
        .header("content-length", len)
        .body(HttpBody::new(futures::stream::iter([Ok(body)]), Some(len)))
        .unwrap())
}

impl HttpTransport for RecordingTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        let (parts, _) = req.into_parts();
        let method = parts.method.clone();
        let path = parts.uri.path().to_string();
        let query = parts.uri.query().unwrap_or_default().to_string();
        let range = parts
            .headers
            .get("content-range")
            .map(|v| v.to_str().unwrap().to_string());
        self.0.lock().unwrap().push(parts);

        if path == "/session" {
            if method == Method::DELETE {
                return response(StatusCode::NO_CONTENT, "");
            }
            if let Some(range) = range.filter(|v| v.ends_with("/*")) {
                let end = range.split_once('-').unwrap().1.split_once('/').unwrap().0;
                let mut resp = response(StatusCode::PERMANENT_REDIRECT, "")?;
                resp.headers_mut()
                    .insert("range", format!("bytes=0-{end}").parse().unwrap());
                return Ok(resp);
            }
            return response(StatusCode::OK, r#"{"size":"9437184","generation":"44"}"#);
        }
        if query.contains("uploadType=resumable") {
            let mut resp = response(StatusCode::OK, "")?;
            resp.headers_mut().insert(
                "location",
                "https://storage.googleapis.com/session?upload_id=opaque%2Bsession"
                    .parse()
                    .unwrap(),
            );
            return Ok(resp);
        }
        if query == "uploads" {
            return response(
                StatusCode::OK,
                "<InitiateMultipartUploadResult><UploadId>test-upload</UploadId></InitiateMultipartUploadResult>",
            );
        }
        if query.contains("partNumber=") {
            let mut resp = response(StatusCode::OK, "")?;
            resp.headers_mut()
                .insert("etag", "\"part-etag\"".parse().unwrap());
            return Ok(resp);
        }
        if method == Method::DELETE {
            return response(StatusCode::NO_CONTENT, "");
        }
        if path.contains("/rewriteTo/") {
            if query.contains("rewriteToken=") {
                return response(
                    StatusCode::OK,
                    r#"{"done":true,"totalBytesRewritten":"2","objectSize":"2","resource":{"size":"2","generation":"44"}}"#,
                );
            }
            return response(
                StatusCode::OK,
                r#"{"done":false,"totalBytesRewritten":"1","objectSize":"2","rewriteToken":"next+/="}"#,
            );
        }
        if method == Method::GET && path.ends_with("/missing") {
            return response(StatusCode::NOT_FOUND, "");
        }
        if method == Method::GET && path.ends_with("/o") {
            if !query.contains("pageToken=") {
                return response(StatusCode::OK, r#"{"items":[],"nextPageToken":"page+/="}"#);
            }
            if query.contains("softDeleted=true") {
                return response(
                    StatusCode::OK,
                    r#"{"items":[{"name":"missing","generation":"7","softDeleteTime":"2026-12-05T00:00:00Z"}]}"#,
                );
            }
            return response(StatusCode::OK, r#"{"items":[]}"#);
        }
        response(StatusCode::OK, r#"{"size":"2","generation":"44"}"#)
    }
}

fn operator(project: Option<&str>) -> (Operator, RecordingTransport) {
    let transport = RecordingTransport::default();
    let mut builder = Gcs::default()
        .bucket("test-bucket")
        .token("test-token".to_string())
        .disable_config_load()
        .disable_vm_metadata();
    if let Some(project) = project {
        builder = builder.user_project(project);
    }
    let op = Operator::new(builder).unwrap().with_context(
        OperationContext::new().with_http_transport(HttpTransporter::new(transport.clone())),
    );
    (op, transport)
}

fn assert_json_project(req: &http::request::Parts, project: Option<&str>) {
    let projects = req
        .uri
        .query()
        .unwrap_or_default()
        .split('&')
        .filter_map(|pair| pair.strip_prefix("userProject="))
        .collect::<Vec<_>>();
    assert_eq!(
        projects,
        project.into_iter().collect::<Vec<_>>(),
        "{} {}",
        req.method,
        req.uri
    );
}

#[tokio::test]
async fn multipart_upload_complete_and_abort_carry_billing_headers() -> Result<()> {
    for project in [None, Some("billing-project")] {
        let (op, transport) = operator(project);
        for abort in [false, true] {
            let mut writer = op.writer_with("multipart").chunk(5 * 1024 * 1024).await?;
            writer.write(vec![7; 6 * 1024 * 1024]).await?;
            writer.write(vec![7; 6 * 1024 * 1024]).await?;
            writer.write(vec![7; 6 * 1024 * 1024]).await?;
            if abort {
                writer.abort().await?;
            } else {
                writer.close().await?;
            }
        }
        let requests = transport.0.lock().unwrap();
        assert!(requests.iter().any(|r| r.uri.query() == Some("uploads")));
        assert!(
            requests
                .iter()
                .any(|r| r.uri.query().unwrap_or_default().contains("partNumber="))
        );
        assert!(
            requests
                .iter()
                .any(|r| r.method == Method::POST && r.uri.query() == Some("uploadId=test-upload"))
        );
        assert!(
            requests.iter().any(
                |r| r.method == Method::DELETE && r.uri.query() == Some("uploadId=test-upload")
            )
        );
        for req in requests.iter() {
            assert_eq!(
                req.headers
                    .get("x-goog-user-project")
                    .map(|v| v.to_str().unwrap()),
                project
            );
            assert!(req.headers.contains_key("authorization"));
            assert_json_project(req, None);
        }
    }
    Ok(())
}

#[tokio::test]
async fn resumable_upload_and_abort_preserve_session_uri() -> Result<()> {
    for project in [None, Some("billing-project")] {
        let (op, transport) = operator(project);
        op.write_with("resumable", vec![7; 9 * 1024 * 1024])
            .if_not_exists(true)
            .await?;
        let mut writer = op
            .writer_with("resumable-abort")
            .if_not_exists(true)
            .chunk(8 * 1024 * 1024)
            .await?;
        writer.write(vec![7; 9 * 1024 * 1024]).await?;
        writer.write(vec![7; 9 * 1024 * 1024]).await?;
        writer.write(vec![7; 9 * 1024 * 1024]).await?;
        writer.abort().await?;
        let requests = transport.0.lock().unwrap();
        assert_eq!(
            requests.iter().filter(|r| r.method == Method::POST).count(),
            2
        );
        assert!(requests.iter().any(|r| r.method == Method::DELETE));
        for req in requests.iter() {
            if req.method == Method::POST {
                assert_json_project(req, project);
                assert!(req.headers.contains_key("authorization"));
            } else {
                assert_eq!(
                    req.uri.to_string(),
                    "https://storage.googleapis.com/session?upload_id=opaque%2Bsession"
                );
                assert!(!req.headers.contains_key("authorization"));
                assert_json_project(req, None);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn rewrite_compose_cleanup_and_restore_carry_billing_project() -> Result<()> {
    for project in [None, Some("billing-project")] {
        let (op, transport) = operator(project);
        op.copy("source", "target").await?;
        let sources = (0..33).map(|i| format!("source-{i}")).collect::<Vec<_>>();
        op.compose(sources, "composed").await?;
        op.restore("missing").await?;
        let requests = transport.0.lock().unwrap();
        assert!(requests.iter().any(|r| {
            r.uri
                .query()
                .unwrap_or_default()
                .contains("rewriteToken=next%2B%2F%3D")
        }));
        assert!(
            requests
                .iter()
                .filter(|r| r.uri.path().ends_with("/compose"))
                .count()
                >= 2
        );
        assert!(
            requests
                .iter()
                .any(|r| r.method == Method::DELETE && r.uri.path().contains("__opendal"))
        );
        assert!(requests.iter().any(|r| {
            r.uri
                .query()
                .unwrap_or_default()
                .contains("pageToken=page%2B%2F%3D")
        }));
        assert!(requests.iter().any(|r| r.uri.path().ends_with("/restore")));
        for req in requests.iter() {
            assert_json_project(req, project);
        }
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn presigned_requests_sign_and_return_billing_header() -> Result<()> {
    for project in [None, Some("billing-project")] {
        // Public test key from Reqsign's RSA signing fixtures; no live credentials.
        let credential = serde_json::json!({
            "type": "service_account",
            "private_key": include_str!("testdata/rsa_pkcs8.pem"),
            "client_email": "test@example.iam.gserviceaccount.com",
        })
        .to_string();
        let mut builder = Gcs::default()
            .bucket("test-bucket")
            .disable_config_load()
            .disable_vm_metadata()
            .credential_provider(StaticCredentialProvider::new(credential));
        if let Some(project) = project {
            builder = builder.user_project(project);
        }
        let op = Operator::new(builder)?;
        let expire = Duration::from_secs(60);
        for req in [
            op.presign_read("object", expire).await?,
            op.presign_stat("object", expire).await?,
            op.presign_write("object", expire).await?,
        ] {
            assert_eq!(
                req.header()
                    .get("x-goog-user-project")
                    .map(|v| v.to_str().unwrap()),
                project
            );
            let query = req.uri().query().unwrap();
            assert!(query.contains("X-Goog-Signature="));
            let headers = query
                .split('&')
                .find_map(|p| p.strip_prefix("X-Goog-SignedHeaders="))
                .unwrap();
            assert_eq!(headers.contains("x-goog-user-project"), project.is_some());
        }
    }
    Ok(())
}
