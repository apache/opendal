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

use std::str::FromStr;
use std::time::Duration;

use anyhow::Result;
use http::header;
use log::debug;
use opendal::raw;
use reqwest::Url;

use crate::*;

pub fn tests(op: &Operator, tests: &mut Vec<Case>) {
    let cap = op.info().capability();

    tests.extend([
        case!(
            test_presign_write,
            covers(presign_write),
            cap.presign_write() && cap.stat() && cap.delete()
        ),
        case!(
            test_presign_read,
            covers(presign_read),
            cap.write() && cap.presign_read() && cap.delete()
        ),
        case!(
            test_presign_stat,
            covers(presign_stat),
            cap.write() && cap.presign_stat() && cap.delete()
        ),
        case!(
            test_presign_delete,
            covers(presign_delete),
            cap.write() && cap.presign_delete() && cap.stat()
        ),
        case!(
            test_presign_write_with_metadata,
            op.info().scheme() == "s3" && cap.presign_write() && cap.stat(),
            "metadata"
        ),
        case!(
            test_presign_read_with_range,
            op.info().scheme() == "swift" && cap.write() && cap.presign_read()
        ),
    ]);
}

/// Presign write should succeed.
pub async fn test_presign_write(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    debug!("Generate a random file: {}", path);
    let (content, size) = gen_bytes(op.info().capability());

    let signed_req = op.presign_write(&path, Duration::from_secs(3600)).await?;
    debug!("Generated request: {signed_req:?}");

    let client = reqwest::Client::new();
    let mut req = client.request(
        signed_req.method().clone(),
        Url::from_str(&signed_req.uri().to_string()).expect("must be valid url"),
    );
    for (k, v) in signed_req.header() {
        req = req.header(k, v);
    }
    req = req.header(header::CONTENT_LENGTH, content.len());
    req = req.body(reqwest::Body::from(content));

    let resp = req.send().await.expect("send request must succeed");
    debug!(
        "write response: {:?}",
        resp.text().await.expect("read response must succeed")
    );

    let meta = op.stat(&path).await.expect("stat must succeed");
    assert_eq!(meta.content_length(), size as u64);

    Ok(())
}

/// A presigned PUT should store the metadata supplied when it was generated.
async fn test_presign_write_with_metadata(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    let content_type = "text/plain";
    let content_language = "fr-CA";
    let content_disposition = "attachment; filename=\"greeting.txt\"";
    let cache_control = "max-age=300";
    let signed_req = op
        .presign_write_options(&path, Duration::from_secs(3600), {
            let mut options = options::WriteOptions::default();
            options.content_type = Some(content_type.to_owned());
            options.content_language = Some(content_language.to_owned());
            options.content_disposition = Some(content_disposition.to_owned());
            options.cache_control = Some(cache_control.to_owned());
            options
        })
        .await?;

    let url = Url::parse(&signed_req.uri().to_string())?;
    // The anonymous S3 fixture also exercises metadata forwarding without signing.
    if let Some((_, signed_headers)) = url
        .query_pairs()
        .find(|(name, _)| name == "X-Amz-SignedHeaders")
    {
        for header in [
            header::CONTENT_TYPE,
            header::CONTENT_LANGUAGE,
            header::CONTENT_DISPOSITION,
            header::CACHE_CONTROL,
        ] {
            assert!(
                signed_headers
                    .split(';')
                    .any(|name| name == header.as_str()),
                "{header} must be signed"
            );
        }
    }

    let response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .request(signed_req.method().clone(), url)
        .headers(signed_req.header().clone())
        .body("bonjour")
        .send()
        .await
        .map_err(reqwest::Error::without_url)?;
    let status = response.status();
    assert!(
        status.is_success(),
        "presigned PUT returned {status}: {}",
        response.text().await?
    );

    let metadata = op.stat(&path).await?;
    assert_eq!(metadata.content_type(), Some(content_type));
    assert_eq!(metadata.content_language(), Some(content_language));
    assert_eq!(metadata.content_disposition(), Some(content_disposition));
    assert_eq!(metadata.cache_control(), Some(cache_control));
    Ok(())
}

pub async fn test_presign_stat(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    debug!("Generate a random file: {}", path);
    let (content, size) = gen_bytes(op.info().capability());
    op.write(&path, content.clone())
        .await
        .expect("write must succeed");
    let signed_req = op.presign_stat(&path, Duration::from_secs(3600)).await?;
    debug!("Generated request: {signed_req:?}");
    let client = reqwest::Client::new();
    let mut req = client.request(
        signed_req.method().clone(),
        Url::from_str(&signed_req.uri().to_string()).expect("must be valid url"),
    );
    for (k, v) in signed_req.header() {
        req = req.header(k, v);
    }
    let resp = req.send().await.expect("send request must succeed");
    assert_eq!(resp.status(), http::StatusCode::OK, "status ok",);

    let content_length = raw::parse_content_length(resp.headers())
        .expect("no content length")
        .expect("content length must be present");
    assert_eq!(content_length, size as u64);

    Ok(())
}

// Presign read should read content successfully.
pub async fn test_presign_read(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    debug!("Generate a random file: {}", path);
    let (content, size) = gen_bytes(op.info().capability());

    op.write(&path, content.clone())
        .await
        .expect("write must succeed");

    let signed_req = op.presign_read(&path, Duration::from_secs(3600)).await?;
    debug!("Generated request: {signed_req:?}");

    let client = reqwest::Client::new();
    let mut req = client.request(
        signed_req.method().clone(),
        Url::from_str(&signed_req.uri().to_string()).expect("must be valid url"),
    );
    for (k, v) in signed_req.header() {
        req = req.header(k, v);
    }

    let resp = req.send().await.expect("send request must succeed");

    let bs = resp.bytes().await.expect("read response must succeed");
    assert_eq!(size, bs.len(), "read size");
    assert_eq!(sha256_digest(&bs), sha256_digest(&content), "read content");

    Ok(())
}

/// A presigned read should return only the requested bytes.
async fn test_presign_read_with_range(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    op.write(&path, "abcdefgh").await?;

    let signed_req = op
        .presign_read_options(&path, Duration::from_secs(3600), {
            let mut options = options::ReadOptions::default();
            options.range = (2..5).into();
            options
        })
        .await?;

    let resp = reqwest::Client::new()
        .request(signed_req.method().clone(), signed_req.uri().to_string())
        .headers(signed_req.header().clone())
        .send()
        .await?;
    let status = resp.status();
    let body = resp.bytes().await?;

    assert_eq!(status, http::StatusCode::PARTIAL_CONTENT, "body: {body:?}");
    assert_eq!(body.as_ref(), b"cde");
    Ok(())
}

/// Presign delete should succeed.
pub async fn test_presign_delete(op: Operator, fixture: &mut Fixture) -> Result<()> {
    let path = fixture.new_file_path();
    debug!("Generate a random file: {}", path);
    let (content, _size) = gen_bytes(op.info().capability());
    // create a file
    op.write(&path, content.clone())
        .await
        .expect("write must succeed");

    // presign delete it
    let signed_req = op.presign_delete(&path, Duration::from_secs(3600)).await?;
    debug!("Generated request: {signed_req:?}");

    let client = reqwest::Client::new();
    let mut req = client.request(
        signed_req.method().clone(),
        Url::from_str(&signed_req.uri().to_string()).expect("must be valid url"),
    );
    for (k, v) in signed_req.header() {
        req = req.header(k, v);
    }

    let _resp = req.send().await.expect("send request must succeed");

    assert!(!op.exists(&path).await.expect("delete must succeed"));
    Ok(())
}
