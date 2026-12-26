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

#![cfg(feature = "services-s3")]

use std::time::Duration;

use http::Method;
use http::header;
use opendal::raw::{PresignedRequest, Timestamp};
use opendal::{
    Checksum, ChecksumAlgo, ErrorKind, MetadataBuilder, Operator, Result, WriteChecksum, options,
    services,
};

fn s3_operator() -> Result<Operator> {
    Operator::new(
        services::S3::default()
            .bucket("example-bucket")
            .region("us-west-2")
            .endpoint("https://example.com")
            .disable_config_load()
            .disable_ec2_metadata()
            .skip_signature(),
    )
}

fn assert_same_request(fluent: PresignedRequest, options: PresignedRequest) {
    assert_eq!(fluent.method(), options.method());
    assert_eq!(fluent.uri(), options.uri());
    assert_eq!(fluent.header(), options.header());
}

#[tokio::test]
async fn presign_stat_matches_options() -> Result<()> {
    let op = s3_operator()?;
    let expire = Duration::from_secs(60);
    let start = Timestamp::from_second(1_700_000_000)?;
    let end = start + Duration::from_secs(3600);
    let fluent = op
        .presign_stat_with("file", expire)
        .version("a+b")
        .if_modified_since(start)
        .if_unmodified_since(end)
        .await?;
    let opts = options::StatOptions {
        version: Some("a+b".to_string()),
        if_modified_since: Some(start),
        if_unmodified_since: Some(end),
        ..Default::default()
    };
    assert_same_request(fluent, op.presign_stat_options("file", expire, opts).await?);
    Ok(())
}

#[tokio::test]
async fn presign_delete_matches_options() -> Result<()> {
    let op = s3_operator()?;
    let expire = Duration::from_secs(60);
    let mut metadata = MetadataBuilder::unknown();
    metadata.version("a+b").etag("\"etag\"");
    let metadata = metadata.build();
    let delete = || {
        op.presign_delete_with("file", expire)
            .version("a+b")
            .if_not_changed(&metadata)
    };
    let mut opts = options::DeleteOptions {
        version: Some("a+b".to_string()),
        if_not_changed: Some(metadata.clone()),
        ..Default::default()
    };
    let fluent = delete().await?;
    let options = op
        .presign_delete_options("file", expire, opts.clone())
        .await?;
    assert_eq!(fluent.header()[header::IF_MATCH], "\"etag\"");
    assert_same_request(fluent, options);

    let fluent = delete().if_match("\"other\"").await.unwrap_err();
    opts.if_match = Some("\"other\"".to_string());
    let options = op
        .presign_delete_options("file", expire, opts)
        .await
        .unwrap_err();
    assert_eq!(fluent.kind(), ErrorKind::ConditionNotMatch);
    assert_eq!(fluent.kind(), options.kind());
    assert_eq!(fluent.message(), options.message());
    Ok(())
}

#[tokio::test]
async fn presign_read_matches_options() -> Result<()> {
    let op = s3_operator()?;
    let expire = Duration::from_secs(60);
    let fluent = op
        .presign_read_with("file", expire)
        .range(2..5)
        .version("a+b")
        .await?;
    let options = op
        .presign_read_options(
            "file",
            expire,
            options::ReadOptions {
                range: (2..5).into(),
                version: Some("a+b".to_string()),
                ..Default::default()
            },
        )
        .await?;

    assert_eq!(fluent.method(), Method::GET);
    assert_eq!(fluent.uri().query(), Some("versionId=a%2Bb"));
    assert_eq!(fluent.header()[header::RANGE], "bytes=2-4");
    assert_same_request(fluent, options);
    Ok(())
}

#[tokio::test]
async fn presign_write_matches_options() -> Result<()> {
    let op = s3_operator()?;
    let expire = Duration::from_secs(60);
    let checksum = Checksum::new(ChecksumAlgo::Crc32c, 0xe306_9283_u32.to_be_bytes());
    let metadata = [("language".to_string(), "rust".to_string())];
    let fluent = op
        .presign_write_with("file", expire)
        .content_language("fr-CA")
        .if_not_exists(true)
        .user_metadata(metadata.clone())
        .checksum(checksum.clone())
        .await?;
    let options = op
        .presign_write_options(
            "file",
            expire,
            options::WriteOptions {
                content_language: Some("fr-CA".to_string()),
                if_not_exists: true,
                user_metadata: Some(metadata.into_iter().collect()),
                checksum: Some(WriteChecksum::Expected(checksum)),
                ..Default::default()
            },
        )
        .await?;

    assert_eq!(fluent.method(), Method::PUT);
    let headers = fluent.header();
    assert_eq!(headers[header::CONTENT_LANGUAGE], "fr-CA");
    assert_eq!(headers[header::IF_NONE_MATCH], "*");
    assert_eq!(headers["x-amz-meta-language"], "rust");
    assert_eq!(headers["x-amz-checksum-crc32c"], "4waSgw==");
    assert_same_request(fluent, options);

    let etag = "\"etag\"";
    let fluent = op
        .presign_write_with("file", expire)
        .if_not_exists(true)
        .if_not_exists(false)
        .if_match(etag)
        .await?;
    let options = op
        .presign_write_options(
            "file",
            expire,
            options::WriteOptions {
                if_match: Some(etag.to_string()),
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(fluent.header()[header::IF_MATCH], etag);
    assert!(!fluent.header().contains_key(header::IF_NONE_MATCH));
    assert_same_request(fluent, options);
    Ok(())
}

#[tokio::test]
async fn presign_write_validates_checksum() -> Result<()> {
    let op = s3_operator()?;
    let expire = Duration::from_secs(60);
    let error = op
        .presign_write_with("file", expire)
        .checksum(Checksum::new(ChecksumAlgo::Crc32c, [0; 3]))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
    assert!(error.message().contains("requires a 4-byte digest"));

    let error = op
        .presign_write_with("file", expire)
        .checksum(Checksum::new(ChecksumAlgo::Sha256, [0; 32]))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(error.message().contains("does not support a full-object"));
    Ok(())
}
