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
use http::StatusCode;
use quick_xml::de;
use serde::Deserialize;

use super::core::parse_error;
use super::core::{AzfileCore, ErrorContext};
use opendal_core::raw::*;
use opendal_core::*;

pub struct AzfileLister {
    core: Arc<AzfileCore>,
    ctx: OperationContext,
    path: String,
    limit: Option<usize>,
}

impl AzfileLister {
    pub fn new(
        core: Arc<AzfileCore>,
        ctx: OperationContext,
        path: String,
        limit: Option<usize>,
    ) -> Self {
        let path = if path.is_empty() {
            "/".to_string()
        } else {
            path
        };
        Self {
            core,
            ctx,
            path,
            limit,
        }
    }
}

impl oio::PageList for AzfileLister {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        // Azure Files enumerates a single directory per request. Resolve a
        // non-directory path by listing its parent and filtering by prefix.
        let directory = if self.path.ends_with('/') {
            self.path.as_str()
        } else {
            get_parent(&self.path)
        };

        let resp = self
            .core
            .azfile_list(&self.ctx, directory, &self.limit, &ctx.token)
            .await?;

        let status = resp.status();

        if status != StatusCode::OK {
            if status == StatusCode::NOT_FOUND {
                ctx.done = true;
                return Ok(());
            }
            let err = parse_error(
                ErrorContext::new(ServiceOperation("ListDirectoriesAndFiles")),
                resp,
            );
            if err.kind() == ErrorKind::NotFound {
                ctx.done = true;
                return Ok(());
            }
            return Err(err);
        }

        let bs = resp.into_body();

        let results: EnumerationResults =
            de::from_reader(bs.reader()).map_err(new_xml_deserialize_error)?;

        // Return self at the first page when listing a directory directly.
        if directory == self.path && ctx.token.is_empty() && !ctx.done {
            let e = oio::Entry::new(directory, MetadataBuilder::dir().build());
            ctx.entries.push_back(e);
        }

        if results.next_marker.is_empty() {
            ctx.token.clear();
            ctx.done = true;
        } else {
            ctx.token = results.next_marker;
        }

        let dir_prefix = directory.trim_start_matches('/');

        for file in results.entries.file {
            let path = format!("{dir_prefix}{}", file.name);
            if directory != self.path && !path.starts_with(&self.path) {
                continue;
            }
            let content_length = file.properties.content_length.ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "azfile list response does not contain file content length",
                )
            })?;
            let mut meta = MetadataBuilder::file(content_length);
            meta.etag(file.properties.etag)
                .last_modified(Timestamp::parse_rfc2822(&file.properties.last_modified)?);
            ctx.entries.push_back(oio::Entry::with(path, meta.build()));
        }

        for dir in results.entries.directory {
            let path = format!("{dir_prefix}{}/", dir.name);
            if directory != self.path && !path.starts_with(&self.path) {
                continue;
            }
            let mut meta = MetadataBuilder::dir();
            meta.etag(dir.properties.etag)
                .last_modified(Timestamp::parse_rfc2822(&dir.properties.last_modified)?);
            ctx.entries.push_back(oio::Entry::with(path, meta.build()));
        }

        Ok(())
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct EnumerationResults {
    marker: Option<String>,
    prefix: Option<String>,
    max_results: Option<u32>,
    directory_id: Option<String>,
    entries: Entries,
    #[serde(default)]
    next_marker: String,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct Entries {
    #[serde(default)]
    file: Vec<File>,
    #[serde(default)]
    directory: Vec<Directory>,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct File {
    #[serde(rename = "FileId")]
    file_id: String,
    name: String,
    properties: Properties,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct Directory {
    #[serde(rename = "FileId")]
    file_id: String,
    name: String,
    properties: Properties,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct Properties {
    #[serde(rename = "Content-Length")]
    content_length: Option<u64>,
    #[serde(rename = "CreationTime")]
    creation_time: String,
    #[serde(rename = "LastAccessTime")]
    last_access_time: String,
    #[serde(rename = "LastWriteTime")]
    last_write_time: String,
    #[serde(rename = "ChangeTime")]
    change_time: String,
    #[serde(rename = "Last-Modified")]
    last_modified: String,
    #[serde(rename = "Etag")]
    etag: String,
}

#[cfg(test)]
mod tests {
    use quick_xml::de::from_str;

    use crate::{backend::AzfileBuilder, config::AzfileConfig};

    use super::*;

    #[test]
    fn test_parse_list_result() {
        let xml = r#"
<?xml version="1.0" encoding="utf-8"?>
<EnumerationResults ServiceEndpoint="https://myaccount.file.core.windows.net/" ShareName="myshare" ShareSnapshot="date-time" DirectoryPath="directory-path">
  <Marker>string-value</Marker>
  <Prefix>string-value</Prefix>
  <MaxResults>100</MaxResults>
  <DirectoryId>directory-id</DirectoryId>
  <Entries>
     <File>
        <Name>Rust By Example.pdf</Name>
        <FileId>13835093239654252544</FileId>
        <Properties>
            <Content-Length>5832374</Content-Length>
            <CreationTime>2023-09-25T12:43:05.8483527Z</CreationTime>
            <LastAccessTime>2023-09-25T12:43:05.8483527Z</LastAccessTime>
            <LastWriteTime>2023-09-25T12:43:08.6337775Z</LastWriteTime>
            <ChangeTime>2023-09-25T12:43:08.6337775Z</ChangeTime>
            <Last-Modified>Mon, 25 Sep 2023 12:43:08 GMT</Last-Modified>
            <Etag>\"0x8DBBDC4F8AC4AEF\"</Etag>
        </Properties>
    </File>
    <Directory>
        <Name>test_list_rich_dir</Name>
        <FileId>12105702186650959872</FileId>
        <Properties>
            <CreationTime>2023-10-15T12:03:40.7194774Z</CreationTime>
            <LastAccessTime>2023-10-15T12:03:40.7194774Z</LastAccessTime>
            <LastWriteTime>2023-10-15T12:03:40.7194774Z</LastWriteTime>
            <ChangeTime>2023-10-15T12:03:40.7194774Z</ChangeTime>
            <Last-Modified>Sun, 15 Oct 2023 12:03:40 GMT</Last-Modified>
            <Etag>\"0x8DBCD76C58C3E96\"</Etag>
        </Properties>
    </Directory>
  </Entries>
  <NextMarker />
</EnumerationResults>
        "#;

        let results: EnumerationResults = from_str(xml).unwrap();

        assert_eq!(results.entries.file[0].name, "Rust By Example.pdf");

        assert_eq!(
            results.entries.file[0].properties.etag,
            "\\\"0x8DBBDC4F8AC4AEF\\\""
        );

        assert_eq!(results.entries.directory[0].name, "test_list_rich_dir");

        assert_eq!(
            results.entries.directory[0].properties.etag,
            "\\\"0x8DBCD76C58C3E96\\\""
        );
    }

    fn xml_list_response(files: &[&str], dirs: &[&str], next_marker: &str) -> String {
        let mut body =
            String::from(r#"<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Entries>"#);
        for (idx, name) in files.iter().enumerate() {
            body.push_str(&format!(
                r#"<File><Name>{name}</Name><FileId>{}</FileId><Properties><Content-Length>5</Content-Length><CreationTime>2023-09-25T12:43:05.8483527Z</CreationTime><LastAccessTime>2023-09-25T12:43:05.8483527Z</LastAccessTime><LastWriteTime>2023-09-25T12:43:08.6337775Z</LastWriteTime><ChangeTime>2023-09-25T12:43:08.6337775Z</ChangeTime><Last-Modified>Mon, 25 Sep 2023 12:43:08 GMT</Last-Modified><Etag>0xETAG</Etag></Properties></File>"#,
                idx + 1
            ));
        }
        for (idx, name) in dirs.iter().enumerate() {
            body.push_str(&format!(
                r#"<Directory><Name>{name}</Name><FileId>{}</FileId><Properties><CreationTime>2023-09-25T12:43:05.8483527Z</CreationTime><LastAccessTime>2023-09-25T12:43:05.8483527Z</LastAccessTime><LastWriteTime>2023-09-25T12:43:08.6337775Z</LastWriteTime><ChangeTime>2023-09-25T12:43:08.6337775Z</ChangeTime><Last-Modified>Mon, 25 Sep 2023 12:43:08 GMT</Last-Modified><Etag>0xETAG</Etag></Properties></Directory>"#,
                files.len() + idx + 1
            ));
        }
        if next_marker.is_empty() {
            body.push_str("</Entries><NextMarker /></EnumerationResults>");
        } else {
            body.push_str(&format!(
                "</Entries><NextMarker>{next_marker}</NextMarker></EnumerationResults>"
            ));
        }
        body
    }

    fn http_response(status: StatusCode, body: String) -> Result<http::Response<HttpBody>> {
        let buf = Buffer::from(body);
        let len = buf.len() as u64;
        Ok(http::Response::builder()
            .status(status)
            .body(HttpBody::new(
                futures::stream::iter(vec![Ok(buf)]),
                Some(len),
            ))
            .expect("response must build"))
    }

    fn test_builder() -> AzfileBuilder {
        AzfileBuilder {
            config: AzfileConfig {
                endpoint: Some("https://account.file.core.windows.net".to_string()),
                share_name: "share".to_string(),
                account_name: Some("account".to_string()),
                account_key: Some("a2V5".to_string()),
                ..Default::default()
            },
            credential_provider: None,
        }
    }

    async fn collect_native_list(
        srv: &impl Service,
        ctx: &OperationContext,
        path: &str,
    ) -> Vec<String> {
        let normalized = normalize_path(path);
        let mut lister = srv.list(ctx, &normalized, OpList::default()).unwrap();
        let mut paths = Vec::new();
        while let Some(entry) = oio::List::next(&mut lister).await.unwrap() {
            paths.push(entry.path().to_string());
        }
        paths
    }

    #[tokio::test]
    async fn list_entries_match_prefix_and_directory_semantics() {
        struct ScriptedTransport;

        impl HttpTransport for ScriptedTransport {
            async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
                match req.uri().path() {
                    "/share/" => http_response(
                        StatusCode::OK,
                        xml_list_response(
                            &["dir-note.txt", "other.txt"],
                            &["dir", "dir2", "nested"],
                            "",
                        ),
                    ),
                    "/share/dir/" => {
                        http_response(StatusCode::OK, xml_list_response(&["a.txt"], &["sub"], ""))
                    }
                    "/share/nested/" => http_response(
                        StatusCode::OK,
                        xml_list_response(&["dir-note.txt", "other.txt"], &["dir", "dir2"], ""),
                    ),
                    "/share/nested/dir/" => {
                        http_response(StatusCode::OK, xml_list_response(&["a.txt"], &["sub"], ""))
                    }
                    "/share/missing/" => http_response(StatusCode::NOT_FOUND, String::new()),
                    unexpected => panic!("unexpected list request path: {unexpected}"),
                }
            }
        }

        let ctx =
            OperationContext::new().with_http_transport(HttpTransporter::new(ScriptedTransport));
        let srv = test_builder().build().unwrap();
        let op = Operator::new(test_builder())
            .unwrap()
            .with_context(ctx.clone());
        let simulated_op = Operator::new(test_builder())
            .unwrap()
            .layer(layers::SimulateLayer::default())
            .with_context(ctx.clone());

        for (path, expected) in [
            (
                "",
                vec!["/", "dir-note.txt", "other.txt", "dir/", "dir2/", "nested/"],
            ),
            (
                "/",
                vec!["/", "dir-note.txt", "other.txt", "dir/", "dir2/", "nested/"],
            ),
            ("dir", vec!["dir-note.txt", "dir/", "dir2/"]),
            ("di", vec!["dir-note.txt", "dir/", "dir2/"]),
            ("dir/", vec!["dir/", "dir/a.txt", "dir/sub/"]),
            ("dir-note.txt", vec!["dir-note.txt"]),
            ("no-match", vec![]),
            (
                "nested/dir",
                vec!["nested/dir-note.txt", "nested/dir/", "nested/dir2/"],
            ),
            (
                "nested/di",
                vec!["nested/dir-note.txt", "nested/dir/", "nested/dir2/"],
            ),
            (
                "nested/dir/",
                vec!["nested/dir/", "nested/dir/a.txt", "nested/dir/sub/"],
            ),
            ("missing/", vec![]),
            ("missing/child", vec![]),
        ] {
            let native_paths = collect_native_list(&srv, &ctx, path).await;
            let op_paths: Vec<String> = op
                .list(path)
                .await
                .unwrap()
                .iter()
                .map(|e| e.path().to_string())
                .collect();
            let simulated_paths: Vec<String> = simulated_op
                .list(path)
                .await
                .unwrap()
                .iter()
                .map(|e| e.path().to_string())
                .collect();

            assert_eq!(native_paths, expected, "native path={path}");
            assert_eq!(op_paths, expected, "operator path={path}");
            assert_eq!(simulated_paths, expected, "simulated path={path}");
        }
    }

    #[tokio::test]
    async fn list_prefix_and_directory_across_pages() {
        struct PagedTransport;

        impl HttpTransport for PagedTransport {
            async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
                let query = req.uri().query().unwrap_or_default();
                match (req.uri().path(), query.contains("marker=page2")) {
                    ("/share/", false) => http_response(
                        StatusCode::OK,
                        xml_list_response(&["alpha.txt"], &["beta"], "page2"),
                    ),
                    ("/share/", true) => http_response(
                        StatusCode::OK,
                        xml_list_response(&["dir-note.txt"], &["dir", "dir2"], ""),
                    ),
                    ("/share/dir/", false) => {
                        http_response(StatusCode::OK, xml_list_response(&["a.txt"], &[], "page2"))
                    }
                    ("/share/dir/", true) => {
                        http_response(StatusCode::OK, xml_list_response(&["b.txt"], &["sub"], ""))
                    }
                    (unexpected, _) => panic!("unexpected paged list request path: {unexpected}"),
                }
            }
        }

        let ctx = OperationContext::new().with_http_transport(HttpTransporter::new(PagedTransport));
        let srv = test_builder().build().unwrap();
        let simulated_op = Operator::new(test_builder())
            .unwrap()
            .layer(layers::SimulateLayer::default())
            .with_context(ctx.clone());

        for (path, expected) in [
            ("dir", vec!["dir-note.txt", "dir/", "dir2/"]),
            ("dir/", vec!["dir/", "dir/a.txt", "dir/b.txt", "dir/sub/"]),
        ] {
            let native_paths = collect_native_list(&srv, &ctx, path).await;
            let simulated_paths: Vec<String> = simulated_op
                .list(path)
                .await
                .unwrap()
                .iter()
                .map(|e| e.path().to_string())
                .collect();

            assert_eq!(native_paths, expected, "native paged path={path}");
            assert_eq!(simulated_paths, expected, "simulated paged path={path}");
        }
    }
}
