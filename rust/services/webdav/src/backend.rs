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

use std::fmt::Debug;
use std::str::FromStr;
use std::sync::Arc;

use http::StatusCode;
use log::debug;

use super::WEBDAV_SCHEME;
use super::config::WebdavConfig;
use super::core::parse_error;
use super::core::*;
use super::deleter::WebdavDeleter;
use super::lister::WebdavLister;
use super::reader::*;
use super::writer::WebdavWriter;
use opendal_core::raw::oio;
use opendal_core::raw::*;
use opendal_core::*;

/// [WebDAV](https://datatracker.ietf.org/doc/html/rfc4918) backend support.
#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct WebdavBuilder {
    pub(super) config: WebdavConfig,
}

impl Debug for WebdavBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebdavBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl WebdavBuilder {
    /// Set the WebDAV base URL without a query or fragment.
    ///
    /// For example: `https://example.com`
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        self.config.endpoint = if endpoint.is_empty() {
            None
        } else {
            Some(endpoint.to_string())
        };

        self
    }

    /// set the username for Webdav
    ///
    /// default: no username
    pub fn username(mut self, username: &str) -> Self {
        if !username.is_empty() {
            self.config.username = Some(username.to_owned());
        }
        self
    }

    /// set the password for Webdav
    ///
    /// default: no password
    pub fn password(mut self, password: &str) -> Self {
        if !password.is_empty() {
            self.config.password = Some(password.to_owned());
        }
        self
    }

    /// set the bearer token for Webdav
    ///
    /// default: no access token
    pub fn token(mut self, token: &str) -> Self {
        if !token.is_empty() {
            self.config.token = Some(token.to_string());
        }
        self
    }

    /// Set root path of http backend.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }

    /// Disable automatic parent directory creation before writing files.
    ///
    /// By default, OpenDAL checks for parent directories using `PROPFIND` and creates
    /// missing directories using `MKCOL` before writing files. Enable this option to
    /// skip those checks and `MKCOL` calls for servers such as `bazel-remote`.
    ///
    /// Explicit `create_dir` calls are unaffected.
    ///
    /// Default: `false`
    pub fn disable_create_dir(mut self, disable: bool) -> Self {
        self.config.disable_create_dir = disable;
        self
    }

    /// Disable native recursive listing with WebDAV's `Depth: infinity`.
    ///
    /// Set this to `true` for servers that reject or ignore infinity depth.
    /// With capability simulation enabled, OpenDAL walks the directory tree
    /// using `Depth: 1` requests instead.
    ///
    /// The default is `false`.
    pub fn disable_depth_infinity(mut self, disable: bool) -> Self {
        self.config.disable_depth_infinity = disable;
        self
    }

    /// Set the XML namespace prefix for user metadata properties.
    ///
    /// This prefix is used in PROPPATCH/PROPFIND XML requests.
    /// Different servers may require different prefixes.
    ///
    /// Default: "opendal"
    pub fn user_metadata_prefix(mut self, prefix: &str) -> Self {
        if !prefix.is_empty() {
            self.config.user_metadata_prefix = Some(prefix.to_string());
        }
        self
    }

    /// Set the XML namespace URI for user metadata properties.
    ///
    /// This URI uniquely identifies the namespace for custom properties.
    /// Different servers may require different namespace URIs.
    ///
    /// Default: `https://opendal.apache.org/ns`
    pub fn user_metadata_uri(mut self, uri: &str) -> Self {
        if !uri.is_empty() {
            self.config.user_metadata_uri = Some(uri.to_string());
        }
        self
    }
}

impl Builder for WebdavBuilder {
    type Config = WebdavConfig;

    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {:?}", self);

        let endpoint = match &self.config.endpoint {
            Some(v) => v,
            None => {
                return Err(Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")
                    .with_context("service", WEBDAV_SCHEME));
            }
        };
        validate_http_endpoint(endpoint)?;

        // Some services might return the path with suffix `/remote.php/webdav/`, we need to trim them.
        let server_path = http::Uri::from_str(endpoint)
            .map_err(|err| {
                Error::new(ErrorKind::ConfigInvalid, "endpoint is invalid")
                    .with_context("service", WEBDAV_SCHEME)
                    .set_source(err)
            })?
            .path()
            .trim_end_matches('/')
            .to_string();

        let root = normalize_root(&self.config.root.clone().unwrap_or_default());
        debug!("backend use root {root}");

        let mut authorization = None;
        if let Some(username) = &self.config.username {
            authorization = Some(format_authorization_by_basic(
                username,
                self.config.password.as_deref().unwrap_or_default(),
            )?);
        }
        if let Some(token) = &self.config.token {
            authorization = Some(format_authorization_by_bearer(token)?)
        }

        let core = Arc::new(WebdavCore {
            info: ServiceInfo::new(WEBDAV_SCHEME, &root, ""),
            capability: Capability::new()
                .with_stat(true)
                .with_read(true)
                .with_read_with_suffix(true)
                .with_read_with_if_match(true)
                .with_read_with_if_none_match(true)
                .with_read_with_if_modified_since(true)
                .with_read_with_if_unmodified_since(true)
                .with_write(true)
                .with_write_can_empty(true)
                .with_write_with_if_match(true)
                .with_write_with_if_none_match(true)
                .with_write_with_if_not_exists(true)
                .with_write_with_user_metadata(true)
                .with_create_dir(true)
                .with_delete(true)
                .with_delete_with_recursive(true)
                .with_delete_with_if_match(true)
                .with_copy(true)
                .with_rename(true)
                .with_rename_with_if_not_exists(true)
                .with_list(true)
                .with_list_with_recursive(!self.config.disable_depth_infinity),
            endpoint: endpoint.trim_end_matches('/').to_string(),
            server_path,
            authorization,
            root,
            user_metadata_prefix: self
                .config
                .user_metadata_prefix
                .unwrap_or_else(|| DEFAULT_USER_METADATA_PREFIX.to_string()),
            user_metadata_uri: self
                .config
                .user_metadata_uri
                .unwrap_or_else(|| DEFAULT_USER_METADATA_URI.to_string()),
            disable_create_dir: self.config.disable_create_dir,
        });
        Ok(WebdavBackend { core })
    }
}

#[derive(Clone, Debug)]
pub struct WebdavBackend {
    pub(crate) core: Arc<WebdavCore>,
}

impl Service for WebdavBackend {
    type Reader = oio::StreamReader<WebdavReader>;
    type Writer = oio::OneShotWriter<WebdavWriter>;
    type Lister = oio::PageLister<WebdavLister>;
    type Deleter = oio::OneShotDeleter<WebdavDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    fn hints(&self) -> Hints {
        Hints::new().with_shared(true).with_dir_stat(true)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        // `write`, `copy` and `rename` skip this check, since they report on their own
        // whether the target was stored.
        if !self.core.webdav_mkcol(ctx, path).await? {
            match self.core.webdav_stat(ctx, path).await {
                Ok(meta) if meta.is_dir() => {}
                Ok(_) => {
                    return Err(Error::new(
                        ErrorKind::NotADirectory,
                        "path exists and is not a directory",
                    ));
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "server rejected MKCOL with 405 and the directory does not exist",
                    ));
                }
                Err(err) => return Err(err),
            }
        }
        Ok(RpCreateDir::default())
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        let metadata = self.core.webdav_stat(ctx, path).await?;
        Ok(RpStat::new(metadata))
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(WebdavReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        if args.if_version_match().is_some() || args.if_version_not_match().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "WebDAV does not support write version conditions",
            ));
        }

        Ok(oio::OneShotWriter::new(WebdavWriter::new(
            self.core.clone(),
            ctx.clone(),
            args,
            path.to_string(),
        )))
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(WebdavDeleter::new(
            self.core.clone(),
            ctx.clone(),
        )))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        if args.recursive() && !self.core.capability.list_with_recursive() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "WebDAV recursive listing with Depth: infinity is disabled",
            ));
        }

        Ok(oio::PageLister::new(WebdavLister::new(
            self.core.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let backend = self.clone();
        let core = self.core.clone();
        let ctx = ctx.clone();
        let from = from.to_string();
        let to = to.to_string();
        let source_content_length_hint = args.source_content_length_hint();

        Ok(oio::OneShotCopier::new_with(move || {
            let backend = backend.clone();
            let core = core.clone();
            let ctx = ctx.clone();
            let from = from.clone();
            let to = to.clone();

            async move {
                let source_size = match source_content_length_hint {
                    Some(size) => size,
                    None => backend
                        .stat(&ctx, &from, OpStat::default())
                        .await?
                        .into_metadata()
                        .content_length(),
                };

                let resp = core.webdav_copy(&ctx, &from, &to).await?;
                let status = resp.status();

                match status {
                    StatusCode::CREATED | StatusCode::NO_CONTENT => {
                        Ok(MetadataBuilder::file(source_size).build())
                    }
                    _ => Err(parse_error(
                        ErrorContext::new(ServiceOperation("Copy")),
                        resp,
                    )),
                }
            }
        }))
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.core.webdav_stat(ctx, from).await?;
        self.core.webdav_mkcol(ctx, get_parent(to)).await?;
        let resp = self
            .core
            .webdav_move(ctx, from, to, args.if_not_exists())
            .await?;

        let status = resp.status();
        match status {
            StatusCode::CREATED | StatusCode::NO_CONTENT | StatusCode::OK => {
                Ok(RpRename::default())
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("Move")),
                resp,
            )),
        }
    }

    async fn presign(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpPresign,
    ) -> Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use bytes::Bytes;
    use futures::stream;
    use http::Request;
    use http::Response;

    use super::*;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct RecordedRequest {
        method: String,
        path: String,
        headers: http::HeaderMap,
    }

    #[derive(Clone, Default)]
    struct RecordingHttpTransport {
        requests: Arc<Mutex<Vec<RecordedRequest>>>,
    }

    impl RecordingHttpTransport {
        fn requests(&self) -> Vec<RecordedRequest> {
            self.requests.lock().unwrap().clone()
        }

        fn methods_and_paths(&self) -> Vec<(String, String)> {
            self.requests()
                .into_iter()
                .map(|req| (req.method, req.path))
                .collect()
        }
    }

    impl HttpTransport for RecordingHttpTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let method = req.method().as_str().to_string();
            let path = req.uri().path().to_string();
            let headers = req.headers().clone();
            self.requests.lock().unwrap().push(RecordedRequest {
                method: method.clone(),
                path: path.clone(),
                headers,
            });

            let (status, body) = match (method.as_str(), path.as_str()) {
                ("PROPFIND", "/scope/") => (
                    StatusCode::MULTI_STATUS,
                    r#"<D:multistatus xmlns:D="DAV:">
                        <D:response><D:href>/scope/</D:href><D:propstat>
                            <D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop>
                            <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
                        <D:response><D:href>/scope/child/</D:href><D:propstat>
                            <D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop>
                            <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
                    </D:multistatus>"#,
                ),
                ("PROPFIND", _) => (StatusCode::NOT_FOUND, ""),
                ("MKCOL", _) | ("PUT", _) => (StatusCode::CREATED, ""),
                ("DELETE", _) => (StatusCode::NO_CONTENT, ""),
                _ => (StatusCode::METHOD_NOT_ALLOWED, ""),
            };

            let data = Bytes::from_static(body.as_bytes());
            let size = data.len() as u64;
            Ok(Response::builder()
                .status(status)
                .body(HttpBody::new(
                    stream::iter([Ok(Buffer::from(data))]),
                    Some(size),
                ))
                .unwrap())
        }
    }

    fn test_operator_with_endpoint(
        endpoint: &str,
        disable_create_dir: bool,
    ) -> Result<(Operator, RecordingHttpTransport)> {
        let transport = RecordingHttpTransport::default();
        let op = Operator::new(
            WebdavBuilder::default()
                .endpoint(endpoint)
                .disable_create_dir(disable_create_dir),
        )?
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(transport.clone())),
        );
        Ok((op, transport))
    }

    fn test_operator(disable_create_dir: bool) -> Result<(Operator, RecordingHttpTransport)> {
        test_operator_with_endpoint("http://localhost:8080", disable_create_dir)
    }

    #[tokio::test]
    async fn recursive_root_delete_skips_the_collection_itself() -> Result<()> {
        let transport = RecordingHttpTransport::default();
        let service = WebdavBuilder::default()
            .endpoint("http://localhost:8080")
            .root("/scope/")
            .build()?;
        let ctx =
            OperationContext::new().with_http_transport(HttpTransporter::new(transport.clone()));
        let op = Operator::from_parts(ctx, Arc::new(service));
        op.delete_with("/").recursive(true).await?;
        assert_eq!(
            transport.methods_and_paths(),
            [
                ("PROPFIND".into(), "/scope/".into()),
                ("DELETE".into(), "/scope/child/".into()),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn reader_input_validates_before_mkcol_and_never_falls_back_to_buffer() -> Result<()> {
        let (op, transport) = test_operator(false)?;
        let source = Operator::new(services::Memory::default())?;
        source.write("source", "abc").await?;
        let reader = source.reader("source").await?;
        let path = "parent/file";
        let inverted = std::ops::Range { start: 2, end: 1 };
        assert_eq!(
            op.write(path, (reader.clone(), inverted))
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::ConfigInvalid
        );
        assert_eq!(
            op.write_with(path, (reader.clone(), 0..3))
                .checksum(WriteChecksum::Fast)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert!(transport.requests().is_empty());
        assert_eq!(
            op.write(path, (reader, 0..3)).await.unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            transport.methods_and_paths(),
            [
                ("PROPFIND".into(), "/parent/".into()),
                ("MKCOL".into(), "/parent/".into())
            ]
        );
        Ok(())
    }

    #[test]
    fn endpoint_rejects_queries_and_fragments() -> Result<()> {
        WebdavBuilder::default()
            .endpoint("http://localhost:8080/dav%3Fpart%23name/")
            .build()?;

        for suffix in ["?token=abc", "#part", "?", "#"] {
            let endpoint = format!("http://localhost:8080/dav{suffix}");
            let err = WebdavBuilder::default()
                .endpoint(&endpoint)
                .build()
                .expect_err("WebDAV endpoint with a query or fragment must be rejected");
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid, "{suffix}");
        }
        Ok(())
    }

    #[test]
    fn depth_infinity_is_enabled_by_default() -> Result<()> {
        let service = WebdavBuilder::default()
            .endpoint("http://localhost:8080")
            .build()?;
        let mut args = options::ListOptions::default();
        args.recursive = true;

        assert!(service.capability().list_with_recursive());
        assert!(service.capability().delete_with_recursive());
        assert!(
            service
                .list(&OperationContext::default(), "/", args.into())
                .is_ok()
        );
        Ok(())
    }

    #[test]
    fn disabling_depth_infinity_rejects_native_recursive_list() -> Result<()> {
        let service = WebdavBuilder::default()
            .endpoint("http://localhost:8080")
            .disable_depth_infinity(true)
            .build()?;
        let ctx = OperationContext::default();
        let mut args = options::ListOptions::default();
        args.recursive = true;

        assert!(!service.capability().list_with_recursive());
        // `disable_depth_infinity` only controls recursive `PROPFIND`;
        // collection `DELETE` stays recursive per RFC 4918 §9.6.1.
        assert!(service.capability().delete_with_recursive());
        let err = service.list(&ctx, "/", args.into()).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert!(service.list(&ctx, "/", OpList::default()).is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn write_and_explicit_create_dir_respect_disable_create_dir() -> Result<()> {
        let (op, transport) = test_operator(true)?;
        assert!(op.info().capability().create_dir());

        op.write("nested/dir/dst.txt", "hello").await?;
        assert_eq!(
            transport.methods_and_paths(),
            vec![("PUT".to_string(), "/nested/dir/dst.txt".to_string())]
        );

        op.create_dir("nested/dir/").await?;
        assert_eq!(
            transport.methods_and_paths(),
            vec![
                ("PUT".to_string(), "/nested/dir/dst.txt".to_string()),
                ("PROPFIND".to_string(), "/nested/dir/".to_string()),
                ("PROPFIND".to_string(), "/nested/".to_string()),
                ("MKCOL".to_string(), "/nested/".to_string()),
                ("MKCOL".to_string(), "/nested/dir/".to_string()),
            ]
        );
        Ok(())
    }

    struct ScriptedTransport(Mutex<VecDeque<(&'static str, StatusCode, &'static str)>>);

    impl HttpTransport for ScriptedTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let (method, status, body) = self.0.lock().unwrap().pop_front().unwrap();
            assert_eq!(req.method(), method);
            let data = Bytes::from_static(body.as_bytes());
            let size = data.len() as u64;
            Ok(Response::builder()
                .status(status)
                .body(HttpBody::new(
                    stream::iter([Ok(Buffer::from(data))]),
                    Some(size),
                ))
                .unwrap())
        }
    }

    #[tokio::test]
    async fn create_dir_checks_the_directory_after_method_not_allowed() -> Result<()> {
        const DIR: &str = r#"<D:multistatus xmlns:D="DAV:"><D:response><D:href>/path/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>"#;
        const FILE: &str = r#"<D:multistatus xmlns:D="DAV:"><D:response><D:href>/path</D:href><D:propstat><D:prop><D:getcontentlength>1</D:getcontentlength><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>"#;

        let missing = ("PROPFIND", StatusCode::NOT_FOUND, "");
        let dir = ("PROPFIND", StatusCode::MULTI_STATUS, DIR);
        let rejected = ("MKCOL", StatusCode::METHOD_NOT_ALLOWED, "");
        let run = |responses: Vec<(&'static str, StatusCode, &'static str)>| async move {
            let transport = ScriptedTransport(Mutex::new(responses.into()));
            let op = Operator::new(WebdavBuilder::default().endpoint("http://localhost:8080"))?
                .with_context(
                    OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
                );
            op.create_dir("path/").await
        };

        // The server does not allow MKCOL.
        let err = run(vec![missing, rejected, missing]).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);

        // Another client created the directory first.
        run(vec![missing, rejected, dir]).await?;

        // The path is a file.
        let file = ("PROPFIND", StatusCode::MULTI_STATUS, FILE);
        let err = run(vec![file, file]).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotADirectory);
        Ok(())
    }

    #[tokio::test]
    async fn strong_etag_if_match_uses_if_match_header_only() -> Result<()> {
        let (op, transport) = test_operator(true)?;

        op.write_with("nested/file.txt", "hello")
            .if_match("\"strong-1\"")
            .await?;
        op.delete_with("nested/file.txt")
            .if_match("\"strong-1\"")
            .await?;

        let requests = transport.requests();
        assert_eq!(requests.len(), 2);

        for (req, expected_method) in requests.iter().zip(["PUT", "DELETE"]) {
            assert_eq!(req.method, expected_method);
            assert_eq!(
                req.headers
                    .get(http::header::IF_MATCH)
                    .and_then(|v| v.to_str().ok()),
                Some("\"strong-1\"")
            );
            assert!(req.headers.get("If").is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn weak_etag_if_match_uses_tagged_dav_if_header_only() -> Result<()> {
        let (op, transport) = test_operator_with_endpoint("http://localhost:8080/dav/", true)?;

        op.write_with("nested/my file.txt", "hello")
            .if_match(" W/\"weak-1\" ")
            .await?;
        op.delete_with("nested/my file.txt")
            .if_match("W/\"weak-1\"")
            .await?;

        let requests = transport.requests();
        assert_eq!(requests.len(), 2);

        let expected_if = "<http://localhost:8080/dav/nested/my%20file.txt> ([W/\"weak-1\"])";
        for (req, expected_method) in requests.iter().zip(["PUT", "DELETE"]) {
            assert_eq!(req.method, expected_method);
            assert_eq!(req.path, "/dav/nested/my%20file.txt");
            assert!(req.headers.get(http::header::IF_MATCH).is_none());
            assert_eq!(req.headers.get_all("If").iter().count(), 1);
            assert_eq!(
                req.headers.get("If").and_then(|v| v.to_str().ok()),
                Some(expected_if)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn strong_etag_if_none_match_and_if_not_exists_use_if_none_match_only() -> Result<()> {
        let (op, transport) = test_operator(true)?;

        op.write_with("a.txt", "1")
            .if_none_match("\"strong-1\"")
            .await?;
        op.write_with("b.txt", "2").if_none_match("*").await?;
        op.write_with("c.txt", "3").if_not_exists(true).await?;

        let requests = transport.requests();
        assert_eq!(requests.len(), 3);

        for (req, expected) in requests.iter().zip(["\"strong-1\"", "*", "*"]) {
            assert_eq!(req.method, "PUT");
            assert_eq!(
                req.headers
                    .get(http::header::IF_NONE_MATCH)
                    .and_then(|v| v.to_str().ok()),
                Some(expected)
            );
            assert!(req.headers.get("If").is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn weak_etag_if_none_match_uses_if_none_match_and_tagged_dav_if() -> Result<()> {
        let (op, transport) = test_operator_with_endpoint("http://localhost:8080/dav/", true)?;

        op.write_with("nested/file.txt", "hello")
            .if_none_match(" W/\"weak-1\" ")
            .await?;

        let requests = transport.requests();
        assert_eq!(requests.len(), 1);
        let req = &requests[0];
        assert_eq!(req.method, "PUT");
        assert_eq!(
            req.headers
                .get(http::header::IF_NONE_MATCH)
                .and_then(|v| v.to_str().ok()),
            Some("W/\"weak-1\"")
        );
        assert_eq!(req.headers.get_all("If").iter().count(), 1);
        assert_eq!(
            req.headers.get("If").and_then(|v| v.to_str().ok()),
            Some("<http://localhost:8080/dav/nested/file.txt> (Not [W/\"weak-1\"])")
        );
        Ok(())
    }

    #[tokio::test]
    async fn combined_weak_if_match_and_if_none_match_merges_into_single_dav_if() -> Result<()> {
        let (op, transport) = test_operator(true)?;

        op.write_with("file.txt", "hello")
            .if_match("W/\"a\"")
            .if_none_match("W/\"b\"")
            .await?;

        let requests = transport.requests();
        assert_eq!(requests.len(), 1);
        let req = &requests[0];
        assert!(req.headers.get(http::header::IF_MATCH).is_none());
        assert_eq!(
            req.headers
                .get(http::header::IF_NONE_MATCH)
                .and_then(|v| v.to_str().ok()),
            Some("W/\"b\"")
        );
        assert_eq!(req.headers.get_all("If").iter().count(), 1);
        assert_eq!(
            req.headers.get("If").and_then(|v| v.to_str().ok()),
            Some("<http://localhost:8080/file.txt> ([W/\"a\"] Not [W/\"b\"])")
        );
        Ok(())
    }

    #[tokio::test]
    async fn invalid_weak_etag_returns_config_invalid_for_put_and_delete() -> Result<()> {
        let (op, transport) = test_operator(true)?;

        for invalid in [
            "W/\"bad]\"",
            "W/\"a)b\"",
            "W/unquoted",
            "W/\"a\" \"b\"",
            "W/\"a",
        ] {
            let err = op
                .write_with("file.txt", "hello")
                .if_match(invalid)
                .await
                .unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::ConfigInvalid,
                "PUT if_match: {invalid}"
            );

            let err = op
                .write_with("file.txt", "hello")
                .if_none_match(invalid)
                .await
                .unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::ConfigInvalid,
                "PUT if_none_match: {invalid}"
            );

            let err = op
                .delete_with("file.txt")
                .if_match(invalid)
                .await
                .unwrap_err();
            assert_eq!(
                err.kind(),
                ErrorKind::ConfigInvalid,
                "DELETE if_match: {invalid}"
            );
        }

        assert!(transport.requests().is_empty());
        Ok(())
    }
}
