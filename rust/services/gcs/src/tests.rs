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

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::Gcs;
use crate::reqsign_google::StaticCredentialProvider;
use futures::TryStreamExt;
use http::{Method, Request, Response, StatusCode};
use opendal_core::raw::oio;
use opendal_core::{
    Buffer, ChecksumAlgo, ErrorKind, Executor, HttpBody, HttpTransport, HttpTransporter,
    OperationContext, Operator, Result, WriteChecksum,
};
use opendal_executor_tokio::TokioExecutor;
use percent_encoding::percent_decode_str;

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
async fn json_writes_reject_multipart_checkpoints() -> Result<()> {
    let (op, _) = operator(None);
    let chunk = 5 * 1024 * 1024;
    let mut writer = op.writer_with("key").chunk(chunk).await?;
    writer.write(vec![1; 2 * chunk + 1]).await?;
    let token = writer.resume_token()?.unwrap();
    drop(writer);

    let (op, transport) = operator(None);
    let err = op
        .writer_with("key")
        .checksum(WriteChecksum::Fast)
        .resume_token(token.clone())
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    let err = op
        .writer_with("key")
        .if_not_exists(true)
        .resume_token(token)
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(transport.0.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn json_checkpoint_validation_is_local() -> Result<()> {
    let (op, transport) = operator(None);
    let uri = "https://storage.googleapis.com/session?upload_id=private";
    let token = oio::gcs_write_resume_token(uri, 0);
    let writer = op
        .writer_with("key")
        .if_not_exists(true)
        .resume_token(token.clone())
        .await?;
    assert_eq!(writer.resume_token()?.unwrap().offset(), 0);
    let err = op
        .writer_with("key")
        .resume_token(token.clone())
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    for checksum in [
        WriteChecksum::Any,
        WriteChecksum::Fast,
        WriteChecksum::Algo(ChecksumAlgo::Crc32c),
    ] {
        let writer = op.writer_with("key").checksum(checksum.clone()).await?;
        assert_eq!(
            writer.resume_token().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        let err = op
            .writer_with("key")
            .checksum(checksum)
            .resume_token(token.clone())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
    }
    for (session, offset) in [
        (uri, u64::MAX),
        ("https://other.example/session?upload_id=private", 0),
        ("http://storage.googleapis.com/session?upload_id=private", 0),
        ("https://storage.googleapis.com/{{BUCKET_decvooia}}", 0),
    ] {
        let err = op
            .writer_with("key")
            .if_not_exists(true)
            .resume_token(oio::gcs_write_resume_token(session, offset))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        assert!(!format!("{err:?}").contains("private"));
    }
    assert!(transport.0.lock().unwrap().is_empty());
    Ok(())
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
        let token = writer.resume_token()?.unwrap();
        assert_eq!(token.offset(), 8 * 1024 * 1024);
        assert!(!format!("{token:?}").contains("opaque"));
        let saved = serde_json::to_vec(&token).unwrap();
        drop(writer);
        let before = transport.0.lock().unwrap().len();
        let mut resumed = op
            .writer_with("resumable-abort")
            .if_not_exists(true)
            .resume_token(serde_json::from_slice(&saved).unwrap())
            .await?;
        assert_eq!(resumed.resume_token()?, Some(token));
        assert_eq!(transport.0.lock().unwrap().len(), before);
        resumed.abort().await?;
        assert!(resumed.resume_token()?.is_none());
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

#[derive(Clone)]
struct ListingTransport {
    objects: &'static [&'static str],
    soft_deleted: &'static [&'static str],
    page_size: usize,
    queries: Arc<Mutex<Vec<String>>>,
}

impl ListingTransport {
    fn new(objects: &'static [&'static str], page_size: usize) -> Self {
        Self {
            objects,
            soft_deleted: &[],
            page_size,
            queries: Arc::default(),
        }
    }

    fn queries(&self) -> Vec<String> {
        self.queries.lock().unwrap().clone()
    }

    fn page(&self, query: &str) -> String {
        let param = |key: &str| {
            query.split('&').find_map(|pair| {
                let value = pair.strip_prefix(key)?.strip_prefix('=')?;
                Some(
                    percent_decode_str(value)
                        .decode_utf8()
                        .unwrap()
                        .into_owned(),
                )
            })
        };
        for pair in query.split('&') {
            let key = pair.split('=').next().unwrap();
            assert!(
                [
                    "prefix",
                    "delimiter",
                    "pageToken",
                    "softDeleted",
                    "startOffset"
                ]
                .contains(&key),
                "unsupported query parameter: {query}"
            );
        }
        let prefix = param("prefix").unwrap_or_default();
        let delimited = param("delimiter").is_some();
        let soft_deleted = param("softDeleted").is_some();
        let names = if soft_deleted {
            self.soft_deleted
        } else {
            self.objects
        };

        let mut entries = BTreeSet::new();
        for name in names.iter().filter(|name| name.starts_with(&prefix)) {
            let child = &name[prefix.len()..];
            match child.find('/').filter(|_| delimited) {
                Some(end) => entries.insert((format!("{prefix}{}", &child[..=end]), true)),
                None => entries.insert((name.to_string(), false)),
            };
        }
        let start = if let Some(token) = param("pageToken") {
            token.parse().unwrap()
        } else if let Some(offset) = param("startOffset") {
            entries.iter().take_while(|(key, _)| key < &offset).count()
        } else {
            0
        };
        let end = (start + self.page_size).min(entries.len());
        let page = entries.iter().skip(start).take(end - start);
        let (prefixes, items): (Vec<_>, Vec<_>) = page.partition(|(_, is_prefix)| *is_prefix);

        let items = items
            .into_iter()
            .map(|(name, _)| {
                let mut item = serde_json::json!({
                    "name": name,
                    "size": "4",
                    "generation": if soft_deleted { "2" } else { "1" },
                    "updated": "2026-01-01T00:00:00Z",
                });
                if soft_deleted {
                    item["softDeleteTime"] = "2026-01-02T00:00:00Z".into();
                }
                item
            })
            .collect::<Vec<_>>();
        let mut body = serde_json::json!({
            "items": items,
            "prefixes": prefixes.into_iter().map(|(name, _)| name).collect::<Vec<_>>(),
        });
        if end < entries.len() {
            body["nextPageToken"] = end.to_string().into();
        }
        body.to_string()
    }
}

impl HttpTransport for ListingTransport {
    async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        assert_eq!(req.uri().path(), "/storage/v1/b/test-bucket/o");
        let query = req.uri().query().unwrap_or_default().to_string();
        self.queries.lock().unwrap().push(query.clone());
        response(StatusCode::OK, &self.page(&query))
    }
}

fn listing_operator(transport: &ListingTransport) -> Operator {
    let builder = Gcs::default()
        .bucket("test-bucket")
        .token("test-token".to_string())
        .disable_config_load()
        .disable_vm_metadata();
    Operator::new(builder).unwrap().with_context(
        OperationContext::new()
            .with_http_transport(HttpTransporter::new(transport.clone()))
            .with_executor(Executor::with(TokioExecutor::default())),
    )
}

async fn glob(op: &Operator, path: &str, pattern: &str) -> Result<Vec<String>> {
    let mut paths: Vec<String> = op
        .lister_with(path)
        .glob(pattern)
        .await?
        .map_ok(|entry| entry.path().to_string())
        .try_collect()
        .await?;
    paths.sort();
    Ok(paths)
}

#[tokio::test]
async fn glob_matches_files_in_nested_partitions() -> Result<()> {
    let transport = ListingTransport::new(
        &[
            "hive/other.parquet",
            "hive/year=2023/month=01/a.parquet",
            "hive/year=2023/month=02/b.parquet",
            "hive/year=2024/month=01/c.json",
            "hive/year=2024/month=01/c.parquet",
        ],
        1000,
    );
    let op = listing_operator(&transport);

    let paths = glob(&op, "hive/", "year=*/month=*/*.parquet").await?;

    assert_eq!(
        paths,
        [
            "hive/year=2023/month=01/a.parquet",
            "hive/year=2023/month=02/b.parquet",
            "hive/year=2024/month=01/c.parquet",
        ]
    );
    Ok(())
}

#[tokio::test]
async fn glob_matches_siblings_across_pages() -> Result<()> {
    let transport = ListingTransport::new(
        &[
            "wide/t0/_meta.json",
            "wide/t1/_meta.json",
            "wide/t2/_meta.json",
            "wide/t3/_meta.json",
            "wide/t4/_meta.json",
            "wide/t5/_meta.json",
        ],
        3,
    );
    let op = listing_operator(&transport);

    let paths = glob(&op, "wide/", "*/_meta.json").await?;

    assert_eq!(
        paths,
        [
            "wide/t0/_meta.json",
            "wide/t1/_meta.json",
            "wide/t2/_meta.json",
            "wide/t3/_meta.json",
            "wide/t4/_meta.json",
            "wide/t5/_meta.json",
        ]
    );
    let queries = transport.queries();
    assert!(queries.iter().all(|query| query.contains("delimiter=")));
    Ok(())
}

#[tokio::test]
async fn resume_listing_after_inclusive_offset_and_across_pages() -> Result<()> {
    let transport = ListingTransport::new(&["a", "b:é", "c", "d", "e"], 3);
    let op = listing_operator(&transport);
    let mut list = op.lister_with("").start_after("b:é").await?;
    for expected in ["c", "d", "e"] {
        let saved = list.resume_token()?.unwrap();
        list = op.lister_with("").resume_token(saved).await?;
        assert_eq!(list.try_next().await?.unwrap().path(), expected);
    }
    let saved = list.resume_token()?.unwrap();
    let mut end = op.lister_with("").resume_token(saved).await?;
    assert!(end.try_next().await?.is_none());
    assert!(end.resume_token()?.is_none());

    let queries = transport.queries();
    assert_eq!(queries.len(), 4);
    assert!(queries[..2].iter().all(|q| q.contains("startOffset=")));
    assert!(
        queries[2..]
            .iter()
            .all(|q| q.contains("pageToken=4") && !q.contains("startOffset="))
    );
    Ok(())
}

#[tokio::test]
async fn deleted_listing_cannot_resume_one_of_its_two_streams() -> Result<()> {
    let transport = ListingTransport::new(&["a"], 1);
    let op = listing_operator(&transport);
    let saved = op.lister("").await?.resume_token()?.unwrap();
    let list = op.lister_with("").deleted(true).await?;
    assert_eq!(
        list.resume_token().unwrap_err().kind(),
        opendal_core::ErrorKind::Unsupported
    );
    let error = op
        .lister_with("")
        .deleted(true)
        .resume_token(saved)
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), opendal_core::ErrorKind::Unsupported);
    assert!(transport.queries().is_empty());
    Ok(())
}

#[tokio::test]
async fn list_with_deleted_merges_both_streams_and_returns_each_prefix_once() -> Result<()> {
    let transport = ListingTransport {
        soft_deleted: &["dir/a", "dir/sub/y"],
        ..ListingTransport::new(&["dir/a", "dir/sub/x"], 1000)
    };
    let op = listing_operator(&transport);

    let entries = op.list_with("dir/").deleted(true).await?;
    let entries = entries
        .iter()
        .map(|entry| {
            let meta = entry.metadata();
            (entry.path(), meta.version(), meta.is_deleted())
        })
        .collect::<Vec<_>>();

    assert_eq!(
        entries,
        [
            ("dir/sub/", None, false),
            ("dir/a", Some("1"), false),
            ("dir/a", Some("2"), true),
        ]
    );
    let queries = transport.queries();
    assert_eq!(queries.len(), 2);
    assert!(queries[1].contains("softDeleted=true"), "{queries:?}");
    Ok(())
}
