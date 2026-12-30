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

use std::sync::Arc;

use bytes::Buf;
use quick_xml::de;

use crate::core::parse_error;
use crate::core::*;
use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::MetadataBuilder;
use opendal_core::OperationContext;
use opendal_core::Result;
use opendal_core::raw::oio::PageContext;
use opendal_core::raw::*;

pub type S3Listers = ThreeWays<
    oio::PageLister<S3ListerV1>,
    oio::PageLister<S3ListerV2>,
    oio::PageLister<S3ObjectVersionsLister>,
>;

/// S3ListerV1 implements ListObjectV1 for s3 backend.
pub struct S3ListerV1 {
    core: Arc<S3Core>,
    ctx: OperationContext,

    path: String,
    limit: Option<usize>,

    delimiter: &'static str,
}

impl S3ListerV1 {
    pub fn new(core: Arc<S3Core>, ctx: OperationContext, path: &str, args: &OpList) -> Self {
        let delimiter = if args.recursive() { "" } else { "/" };

        Self {
            core,
            ctx,

            path: path.to_string(),
            limit: args.limit(),
            delimiter,
        }
    }
}

impl oio::PageList for S3ListerV1 {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        let resp = self
            .core
            .s3_list_objects_v1(
                &self.ctx,
                &self.path,
                &ctx.token,
                self.delimiter,
                self.limit,
            )
            .await?;

        if resp.status() != http::StatusCode::OK {
            return Err(parse_error(
                ErrorContext::for_list(ServiceOperation("ListObjects"), &ctx.token),
                resp,
            ));
        }
        let bs = resp.into_body();

        let output: ListObjectsOutputV1 = de::from_reader(bs.reader())
            .map_err(|e| Error::new(ErrorKind::Unexpected, "deserialize xml").set_source(e))
            // Allow S3 list to retry on XML deserialization errors.
            //
            // This is because the S3 list API may return incomplete XML data under high load.
            // We are confident that our XML decoding logic is correct. When this error occurs,
            // we allow retries to obtain the correct data.
            .map_err(Error::set_temporary)?;

        // Try our best to check whether this list is done.
        //
        // - Check `is_truncated`
        // - Check the length of `common_prefixes` and `contents` (very rare case)
        ctx.done = if let Some(is_truncated) = output.is_truncated {
            !is_truncated
        } else {
            output.common_prefixes.is_empty() && output.contents.is_empty()
        };
        // Try out best to find the next marker.
        //
        // - Check `next-marker`
        // - Check the last object key
        // - Check the last common prefix
        ctx.token = if let Some(next_marker) = &output.next_marker {
            next_marker.clone()
        } else if let Some(content) = output.contents.last() {
            content.key.clone()
        } else if let Some(prefix) = output.common_prefixes.last() {
            prefix.prefix.clone()
        } else {
            "".to_string()
        };

        for prefix in output.common_prefixes {
            let de = oio::Entry::new(
                &build_relative_path(&self.core.root, &prefix.prefix),
                MetadataBuilder::dir().build(),
            );

            ctx.entries.push_back(de);
        }

        for object in output.contents {
            let mut path = build_relative_path(&self.core.root, &object.key);
            if path.is_empty() {
                path = "/".to_string();
            }

            let mut meta = if path.ends_with('/') {
                MetadataBuilder::dir()
            } else {
                MetadataBuilder::file(object.size)
            };
            meta.is_current(Some(true));
            if let Some(etag) = &object.etag {
                meta.etag(etag);
            }
            meta.last_modified(parse_timestamp(&object.last_modified)?);

            let de = oio::Entry::with(path, meta.build());
            ctx.entries.push_back(de);
        }

        Ok(())
    }
}

/// S3ListerV2 implements ListObjectV2 for s3 backend.
pub struct S3ListerV2 {
    core: Arc<S3Core>,
    ctx: OperationContext,

    path: String,
    limit: Option<usize>,

    delimiter: &'static str,
}

impl S3ListerV2 {
    pub fn new(core: Arc<S3Core>, ctx: OperationContext, path: &str, args: &OpList) -> Self {
        let delimiter = if args.recursive() { "" } else { "/" };

        Self {
            core,
            ctx,

            path: path.to_string(),
            limit: args.limit(),
            delimiter,
        }
    }
}

impl oio::PageList for S3ListerV2 {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        let (cursor, start) = if let Some(key) = ctx.token.strip_prefix("start:") {
            ("", Some(key.to_owned()))
        } else {
            (ctx.token.strip_prefix("next:").unwrap_or(&ctx.token), None)
        };
        let resp = self
            .core
            .s3_list_objects_v2(
                &self.ctx,
                &self.path,
                cursor,
                self.delimiter,
                self.limit,
                start,
            )
            .await?;

        if resp.status() != http::StatusCode::OK {
            return Err(parse_error(
                ErrorContext::for_list(ServiceOperation("ListObjectsV2"), &ctx.token),
                resp,
            ));
        }
        let bs = resp.into_body();

        let output: ListObjectsOutputV2 = de::from_reader(bs.reader())
            .map_err(|e| Error::new(ErrorKind::Unexpected, "deserialize xml").set_source(e))
            // Allow S3 list to retry on XML deserialization errors.
            //
            // This is because the S3 list API may return incomplete XML data under high load.
            // We are confident that our XML decoding logic is correct. When this error occurs,
            // we allow retries to obtain the correct data.
            .map_err(Error::set_temporary)?;

        // Try our best to check whether this list is done.
        //
        // - Check `is_truncated`
        // - Check `next_continuation_token`
        // - Check the length of `common_prefixes` and `contents` (very rare case)
        ctx.done = if let Some(is_truncated) = output.is_truncated {
            !is_truncated
        } else if let Some(next_continuation_token) = output.next_continuation_token.as_ref() {
            next_continuation_token.is_empty()
        } else {
            output.common_prefixes.is_empty() && output.contents.is_empty()
        };
        ctx.token = output
            .next_continuation_token
            .map(|token| format!("next:{token}"))
            .unwrap_or_default();

        for prefix in output.common_prefixes {
            let de = oio::Entry::new(
                &build_relative_path(&self.core.root, &prefix.prefix),
                MetadataBuilder::dir().build(),
            );

            ctx.entries.push_back(de);
        }

        for object in output.contents {
            let mut path = build_relative_path(&self.core.root, &object.key);
            if path.is_empty() {
                path = "/".to_string();
            }

            let mut meta = if path.ends_with('/') {
                MetadataBuilder::dir()
            } else {
                MetadataBuilder::file(object.size)
            };
            meta.is_current(Some(true));
            if let Some(etag) = &object.etag {
                meta.etag(etag);
            }
            meta.last_modified(parse_timestamp(&object.last_modified)?);

            let de = oio::Entry::with(path, meta.build());
            ctx.entries.push_back(de);
        }

        Ok(())
    }
}

/// refer: https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html
pub struct S3ObjectVersionsLister {
    core: Arc<S3Core>,
    ctx: OperationContext,

    prefix: String,
    limit: Option<usize>,
    versions: bool,
    deleted: bool,

    delimiter: &'static str,
}

impl S3ObjectVersionsLister {
    pub fn new(core: Arc<S3Core>, ctx: OperationContext, path: &str, args: &OpList) -> Self {
        let delimiter = if args.recursive() { "" } else { "/" };

        Self {
            core,
            ctx,
            prefix: path.to_string(),
            limit: args.limit(),
            versions: args.versions(),
            deleted: args.deleted(),
            delimiter,
        }
    }
}

impl oio::PageList for S3ObjectVersionsLister {
    async fn next_page(&self, ctx: &mut PageContext) -> Result<()> {
        let (key_marker, version_id_marker) = if ctx.token.is_empty() {
            ("", "")
        } else {
            ctx.token
                .split_once(':')
                .and_then(|(len, markers)| markers.split_at_checked(len.parse().ok()?))
                .ok_or_else(|| {
                    Error::new(
                        opendal_core::ErrorKind::ConfigInvalid,
                        "invalid version listing checkpoint",
                    )
                })?
        };

        let resp = self
            .core
            .s3_list_object_versions(
                &self.ctx,
                &self.prefix,
                self.delimiter,
                self.limit,
                key_marker,
                version_id_marker,
            )
            .await?;
        if resp.status() != http::StatusCode::OK {
            return Err(parse_error(
                ErrorContext::for_list(ServiceOperation("ListObjectVersions"), &ctx.token),
                resp,
            ));
        }

        let body = resp.into_body();
        let output: ListObjectVersionsOutput = de::from_reader(body.reader())
            .map_err(|e| Error::new(ErrorKind::Unexpected, "deserialize xml").set_source(e))
            // Allow S3 list to retry on XML deserialization errors.
            //
            // This is because the S3 list API may return incomplete XML data under high load.
            // We are confident that our XML decoding logic is correct. When this error occurs,
            // we allow retries to obtain the correct data.
            .map_err(Error::set_temporary)?;

        // Terminate pagination unless the server explicitly reports truncation
        // and provides a non-empty NextKeyMarker. Prefix the key's byte
        // length so the checkpoint can carry arbitrary keys without NULs.
        let next_key_marker = output.next_key_marker.as_deref().unwrap_or_default();
        let next_version_id_marker = output.next_version_id_marker.as_deref().unwrap_or_default();
        if output.is_truncated == Some(true) && !next_key_marker.is_empty() {
            ctx.done = false;
            ctx.token = format!(
                "{}:{next_key_marker}{next_version_id_marker}",
                next_key_marker.len()
            );
        } else {
            ctx.done = true;
            ctx.token.clear();
        }

        for prefix in output.common_prefixes {
            let de = oio::Entry::new(
                &build_relative_path(&self.core.root, &prefix.prefix),
                MetadataBuilder::dir().build(),
            );
            ctx.entries.push_back(de);
        }

        for version_object in output.version {
            // `list` must be additive, so we need to include the latest version object
            // even if `versions` is not enabled.
            //
            // Here we skip all non-latest version objects if `versions` is not enabled.
            if !(self.versions || version_object.is_latest) {
                continue;
            }

            let mut path = build_relative_path(&self.core.root, &version_object.key);
            if path.is_empty() {
                path = "/".to_owned();
            }

            let mut meta = if path.ends_with('/') {
                MetadataBuilder::dir()
            } else {
                MetadataBuilder::file(version_object.size)
            };
            meta.version(&version_object.version_id)
                .is_current(Some(version_object.is_latest))
                .last_modified(parse_timestamp(&version_object.last_modified)?);

            if let Some(etag) = version_object.etag {
                meta.etag(&etag);
            }

            let entry = oio::Entry::new(&path, meta.build());
            ctx.entries.push_back(entry);
        }

        if self.deleted {
            for delete_marker in output.delete_marker {
                let mut path = build_relative_path(&self.core.root, &delete_marker.key);
                if path.is_empty() {
                    path = "/".to_owned();
                }

                let mut meta = if path.ends_with('/') {
                    MetadataBuilder::dir()
                } else {
                    MetadataBuilder::file(0)
                };
                meta.version(&delete_marker.version_id)
                    .is_deleted(true)
                    .is_current(Some(delete_marker.is_latest))
                    .last_modified(parse_timestamp(&delete_marker.last_modified)?);

                let entry = oio::Entry::new(&path, meta.build());
                ctx.entries.push_back(entry);
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::Mutex;

    use bytes::Bytes;
    use http::Request;
    use http::Response;
    use http::StatusCode;
    use opendal_core::*;

    use crate::backend::S3Builder;
    use crate::core::{ErrorContext, parse_error};
    use opendal_core::raw::ServiceOperation;

    #[derive(Clone)]
    struct ScriptedListTransport {
        responses: Arc<Mutex<VecDeque<&'static str>>>,
        queries: Arc<Mutex<Vec<String>>>,
    }

    impl ScriptedListTransport {
        fn new(responses: Vec<&'static str>) -> Self {
            Self {
                responses: Arc::new(Mutex::new(responses.into())),
                queries: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    impl HttpTransport for ScriptedListTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.queries
                .lock()
                .unwrap()
                .push(req.uri().query().unwrap_or_default().to_string());

            let body = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected extra pagination request");
            let buf = Buffer::from(Bytes::from_static(body.as_bytes()));
            let size = buf.len() as u64;
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(HttpBody::new(
                    futures::stream::iter(vec![Ok(buf)]),
                    Some(size),
                ))
                .expect("mock response must build"))
        }
    }

    fn operator_with_responses(
        responses: Vec<&'static str>,
    ) -> (Operator, Arc<Mutex<Vec<String>>>) {
        let transport = ScriptedListTransport::new(responses);
        let queries = transport.queries.clone();
        let op = Operator::new(
            S3Builder::default()
                .bucket("example")
                .region("us-east-1")
                .skip_signature()
                .disable_config_load()
                .disable_ec2_metadata(),
        )
        .expect("S3 operator must build")
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(transport)));
        (op, queries)
    }

    #[tokio::test]
    async fn resume_uses_the_next_cursor_without_replaying_the_first_page() -> Result<()> {
        use futures::TryStreamExt;

        let (op, queries) = operator_with_responses(vec![
            r#"<ListBucketResult><IsTruncated>true</IsTruncated>
            <NextContinuationToken>start:opaque=</NextContinuationToken>
            <CommonPrefixes><Prefix>dir/a/</Prefix></CommonPrefixes></ListBucketResult>"#,
            r#"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"#,
        ]);
        for malformed in ["private", "bad:private", "-1:private"] {
            let err = op
                .list_with("dir/")
                .resume_token(malformed)
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert!(!format!("{err:?}").contains("private"));
        }
        let start = op
            .lister_with("dir/")
            .start_after("dir/0")
            .await?
            .resume_token()?
            .unwrap();
        let mut first = op.lister_with("dir/").resume_token(start).await?;
        assert_eq!(first.try_next().await?.unwrap().path(), "dir/a/");
        let saved = first.resume_token()?.unwrap();
        drop(first);
        assert!(op.list_with("dir/").resume_token(saved).await?.is_empty());
        let queries = queries.lock().unwrap();
        assert_eq!(queries.len(), 2);
        assert!(queries[0].contains("start-after=dir/0"));
        assert!(queries[1].contains("continuation-token=start%3Aopaque%3D"));
        assert!(!queries[1].contains("start-after="));
        Ok(())
    }

    #[test]
    fn list_errors_hide_echoed_cursors_and_keep_retry_classification() {
        let response = Response::builder()
            .status(503)
            .body(Buffer::from(
                "<Error><Code>SlowDown</Code><Message>private</Message></Error>",
            ))
            .unwrap();
        let err = parse_error(
            ErrorContext::for_list(ServiceOperation("ListObjectsV2"), "private"),
            response,
        );
        assert_eq!(err.kind(), ErrorKind::RateLimited);
        assert!(err.is_temporary());
        assert!(!format!("{err:?}").contains("private"));
    }

    #[tokio::test]
    async fn object_versions_lister_stops_when_is_truncated_missing() {
        let page = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult>
  <Version>
    <Key>alpha.txt</Key>
    <VersionId>v1</VersionId>
    <IsLatest>true</IsLatest>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <Size>5</Size>
  </Version>
</ListVersionsResult>"#;

        let (op, queries) = operator_with_responses(vec![page]);
        let entries = op.list_with("").versions(true).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path(), "alpha.txt");
        assert_eq!(queries.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn object_versions_lister_stops_when_next_key_marker_missing_or_empty() {
        for page in [
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult>
  <IsTruncated>true</IsTruncated>
  <Version>
    <Key>alpha.txt</Key>
    <VersionId>v1</VersionId>
    <IsLatest>true</IsLatest>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <Size>5</Size>
  </Version>
</ListVersionsResult>"#,
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult>
  <IsTruncated>true</IsTruncated>
  <NextKeyMarker></NextKeyMarker>
  <NextVersionIdMarker>v1</NextVersionIdMarker>
  <Version>
    <Key>alpha.txt</Key>
    <VersionId>v1</VersionId>
    <IsLatest>true</IsLatest>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <Size>5</Size>
  </Version>
</ListVersionsResult>"#,
        ] {
            let (op, queries) = operator_with_responses(vec![page]);
            let entries = op.list_with("").versions(true).await.unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(queries.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn object_versions_lister_preserves_spaces_in_key_and_version_markers() {
        let page1 = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult>
  <IsTruncated>true</IsTruncated>
  <NextKeyMarker>dir with spaces/file one.txt</NextKeyMarker>
  <NextVersionIdMarker>ver 1 alpha</NextVersionIdMarker>
  <Version>
    <Key>dir with spaces/file one.txt</Key>
    <VersionId>ver 1 alpha</VersionId>
    <IsLatest>true</IsLatest>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <Size>3</Size>
  </Version>
</ListVersionsResult>"#;
        let page2 = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListVersionsResult>
  <IsTruncated>false</IsTruncated>
  <Version>
    <Key>dir with spaces/file two.txt</Key>
    <VersionId>ver 2 beta</VersionId>
    <IsLatest>true</IsLatest>
    <LastModified>2026-01-02T00:00:00.000Z</LastModified>
    <Size>4</Size>
  </Version>
</ListVersionsResult>"#;

        let (op, queries) = operator_with_responses(vec![page1, page2]);
        let entries = op
            .list_with("")
            .versions(true)
            .recursive(true)
            .await
            .unwrap();
        let paths: Vec<_> = entries.iter().map(|e| e.path()).collect();
        assert_eq!(
            paths,
            vec![
                "dir with spaces/file one.txt",
                "dir with spaces/file two.txt",
            ]
        );

        let recorded = queries.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert!(
            recorded[1].contains("key-marker=dir%20with%20spaces/file%20one.txt"),
            "second page query must preserve key-marker with spaces: {}",
            recorded[1]
        );
        assert!(
            recorded[1].contains("version-id-marker=ver%201%20alpha"),
            "second page query must preserve version-id-marker with spaces: {}",
            recorded[1]
        );
    }
}
