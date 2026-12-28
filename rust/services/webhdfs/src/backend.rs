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
use std::sync::Arc;

use asyncband::once::OnceCell;
use bytes::Buf;
use http::StatusCode;
use log::debug;

use super::WEBHDFS_SCHEME;
use super::config::WebhdfsConfig;
use super::core::parse_error;
use super::core::{ErrorContext, WebhdfsCore, is_rename_target_parent_not_found};
use super::deleter::WebhdfsDeleter;
use super::lister::WebhdfsLister;
use super::message::BooleanResp;
use super::message::FileStatusType;
use super::message::FileStatusWrapper;
use super::reader::*;
use super::writer::WebhdfsWriter;
use super::writer::WebhdfsWriters;
use opendal_core::raw::oio;
use opendal_core::raw::*;
use opendal_core::*;

const WEBHDFS_DEFAULT_ENDPOINT: &str = "http://127.0.0.1:9870";

/// [WebHDFS](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/WebHDFS.html)'s REST API support.
#[doc = include_str!("docs.md")]
#[derive(Debug, Default)]
pub struct WebhdfsBuilder {
    pub(super) config: WebhdfsConfig,
}

impl WebhdfsBuilder {
    /// Set the working directory of this backend
    ///
    /// All operations will happen under this root
    ///
    /// # Note
    ///
    /// The root will be automatically created if not exists.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }

    /// Set the remote address of this backend
    /// default to `http://127.0.0.1:9870`
    ///
    /// Endpoints should be full uri, e.g.
    ///
    /// - `https://webhdfs.example.com:9870`
    /// - `http://192.168.66.88:9870`
    ///
    /// If user inputs endpoint without scheme, we will
    /// prepend `http://` to it.
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        if !endpoint.is_empty() {
            self.config.endpoint = Some(endpoint.to_string());
        }
        self
    }

    /// Set the username of this backend,
    /// used for authentication
    pub fn user_name(mut self, user_name: &str) -> Self {
        if !user_name.is_empty() {
            self.config.user_name = Some(user_name.to_string());
        }
        self
    }

    /// Set the delegation token for authentication.
    ///
    /// If a username is also configured, NameNode requests include both query parameters.
    pub fn delegation(mut self, delegation: &str) -> Self {
        if !delegation.is_empty() {
            self.config.delegation = Some(delegation.to_string());
        }
        self
    }

    /// Disable batch listing
    ///
    /// # Note
    ///
    /// When listing a directory, the backend will default to use batch listing.
    /// If disabled, the backend will list all files/directories in one request.
    pub fn disable_list_batch(mut self) -> Self {
        self.config.disable_list_batch = true;
        self
    }

    /// Set temp dir for atomic write.
    ///
    /// # Notes
    ///
    /// If not set, write multi not support, eg: `.opendal_tmp/`.
    pub fn atomic_write_dir(mut self, dir: &str) -> Self {
        self.config.atomic_write_dir = if dir.is_empty() {
            None
        } else {
            Some(String::from(dir))
        };
        self
    }
}

impl Builder for WebhdfsBuilder {
    type Config = WebhdfsConfig;

    /// build the backend
    ///
    /// # Note
    ///
    /// when building backend, the built backend will check if the root directory
    /// exits.
    /// if the directory does not exit, the directory will be automatically created
    fn build(self) -> Result<impl Service> {
        debug!("start building backend: {self:?}");

        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        let endpoint = normalize_endpoint(self.config.endpoint)?;
        debug!("backend use endpoint {endpoint}");

        let atomic_write_dir = normalize_atomic_write_dir(self.config.atomic_write_dir)?;
        let user_name = self.config.user_name.filter(|v| !v.is_empty());
        let delegation = self.config.delegation.filter(|v| !v.is_empty());

        let info = ServiceInfo::new(WEBHDFS_SCHEME, &root, "");
        let capability = Capability::new()
            .with_stat(true)
            .with_read(true)
            .with_write(true)
            .with_write_can_append(true)
            .with_write_can_multi(atomic_write_dir.is_some())
            .with_create_dir(true)
            .with_delete(true)
            .with_delete_with_recursive(true)
            .with_list(true)
            .with_rename(true)
            .with_rename_with_if_not_exists(true);

        let accessor_info = info;
        let core = Arc::new(WebhdfsCore {
            info: accessor_info,
            capability,
            root,
            endpoint,
            user_name,
            delegation,
            root_checker: OnceCell::new(),
            atomic_write_dir,
            disable_list_batch: self.config.disable_list_batch,
        });

        Ok(WebhdfsBackend { core })
    }
}

fn normalize_endpoint(endpoint: Option<String>) -> Result<String> {
    let Some(endpoint) = endpoint else {
        return Ok(WEBHDFS_DEFAULT_ENDPOINT.to_string());
    };

    validate_http_endpoint(&endpoint)?;
    let endpoint = endpoint.trim_end_matches('/');
    Ok(if let Some((scheme, rest)) = endpoint.split_once("://") {
        if scheme.contains('/') {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "invalid WebHDFS endpoint scheme",
            ));
        }
        format!("{}://{rest}", scheme.to_ascii_lowercase())
    } else {
        format!("http://{endpoint}")
    })
}

fn normalize_atomic_write_dir(dir: Option<String>) -> Result<Option<String>> {
    let Some(dir) = dir else {
        return Ok(None);
    };
    if dir.is_empty() {
        return Ok(None);
    }

    let normalized = normalize_path(&dir);
    if normalized == "/" {
        return Err(Error::new(
            ErrorKind::ConfigInvalid,
            "atomic_write_dir must be a subdirectory, not root",
        ));
    }

    if normalized.ends_with('/') {
        Ok(Some(normalized))
    } else {
        Ok(Some(format!("{normalized}/")))
    }
}

/// Backend for WebHDFS service
#[derive(Debug, Clone)]
pub struct WebhdfsBackend {
    pub(crate) core: Arc<WebhdfsCore>,
}

impl WebhdfsBackend {
    async fn check_root(&self, ctx: &OperationContext) -> Result<()> {
        let resp = self.core.webhdfs_get_file_status(ctx, "/").await?;
        match resp.status() {
            StatusCode::OK => {
                let bs = resp.into_body();

                let file_status = serde_json::from_reader::<_, FileStatusWrapper>(bs.reader())
                    .map_err(new_json_deserialize_error)?
                    .file_status;

                if file_status.ty == FileStatusType::File {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "root path must be dir",
                    ));
                }
            }
            StatusCode::NOT_FOUND => {
                self.create_dir(ctx, "/", OpCreateDir::new()).await?;
            }
            _ => {
                return Err(parse_error(
                    ErrorContext::new(ServiceOperation("GetFileStatus")),
                    resp,
                ));
            }
        }
        Ok(())
    }
}

impl Service for WebhdfsBackend {
    type Reader = oio::StreamReader<WebhdfsReader>;
    type Writer = WebhdfsWriters;
    type Lister = oio::PageLister<WebhdfsLister>;
    type Deleter = oio::OneShotDeleter<WebhdfsDeleter>;
    type Copier = ();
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

    /// Create a file or directory
    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let resp = self.core.webhdfs_create_dir(ctx, path).await?;

        let status = resp.status();
        match status {
            StatusCode::CREATED | StatusCode::OK => {
                let bs = resp.into_body();

                let resp = serde_json::from_reader::<_, BooleanResp>(bs.reader())
                    .map_err(new_json_deserialize_error)?;

                if resp.boolean {
                    Ok(RpCreateDir::default())
                } else {
                    Err(Error::new(
                        ErrorKind::Unexpected,
                        "webhdfs create dir failed",
                    ))
                }
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("Mkdirs")),
                resp,
            )),
        }
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, _: OpStat) -> Result<RpStat> {
        // if root exists and is a directory, stat will be ok
        self.core
            .root_checker
            .get_or_try_init(|| async { self.check_root(ctx).await })
            .await?;

        let resp = self.core.webhdfs_get_file_status(ctx, path).await?;
        let status = resp.status();
        match status {
            StatusCode::OK => {
                let bs = resp.into_body();

                let file_status = serde_json::from_reader::<_, FileStatusWrapper>(bs.reader())
                    .map_err(new_json_deserialize_error)?
                    .file_status;

                let meta = match file_status.ty {
                    FileStatusType::Directory => MetadataBuilder::dir().build(),
                    FileStatusType::File => {
                        let mut metadata = MetadataBuilder::file(file_status.length);
                        metadata.last_modified(Timestamp::from_millisecond(
                            file_status.modification_time,
                        )?);
                        metadata.build()
                    }
                    FileStatusType::Symlink => MetadataBuilder::unknown().build(),
                };

                Ok(RpStat::new(meta))
            }

            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("GetFileStatus")),
                resp,
            )),
        }
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(WebhdfsReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let w = WebhdfsWriter::new(
            self.core.clone(),
            ctx.clone(),
            args.clone(),
            path.to_string(),
        );

        let w = if args.append() {
            WebhdfsWriters::Two(oio::AppendWriter::new(w))
        } else {
            WebhdfsWriters::One(oio::BlockWriter::new(
                ctx.executor().clone(),
                w,
                args.concurrent(),
            ))
        };

        Ok(w)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(WebhdfsDeleter::new(
            self.core.clone(),
            ctx.clone(),
        )))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        if args.recursive() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "WebHDFS doesn't support list with recursive",
            ));
        }

        let l = WebhdfsLister::new(self.core.clone(), ctx.clone(), path);
        Ok(oio::PageLister::new(l))
    }

    fn copy(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpCopy,
    ) -> Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        let renameoptions = if args.if_not_exists() {
            "NONE"
        } else {
            "OVERWRITE"
        };

        let mut resp = self
            .core
            .webhdfs_rename_object(ctx, from, to, Some(renameoptions))
            .await?;

        if is_rename_target_parent_not_found(&resp) {
            self.create_dir(ctx, get_parent(to), OpCreateDir::new())
                .await?;
            resp = self
                .core
                .webhdfs_rename_object(ctx, from, to, Some(renameoptions))
                .await?;
        }

        match resp.status() {
            StatusCode::OK if resp.body().is_empty() => Ok(RpRename::default()),
            // HttpFS ignores `renameoptions`. It does a plain rename and returns a boolean.
            StatusCode::OK => {
                let renamed = serde_json::from_reader::<_, BooleanResp>(resp.into_body().reader())
                    .map_err(new_json_deserialize_error)?
                    .boolean;

                if !renamed {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "the server ignored renameoptions and did not rename the source",
                    ));
                }

                // A plain rename moves the source into a target that is a directory.
                let target = self.stat(ctx, to, OpStat::new()).await?.into_metadata();
                if target.is_dir() {
                    return Err(Error::new(
                        ErrorKind::IsADirectory,
                        "the server ignored renameoptions and renamed the source to or into the target directory",
                    ));
                }
                Ok(RpRename::default())
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("Rename"))
                    .with_conditional(args.if_not_exists()),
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

    use http::{Request, Response};

    use super::*;

    #[test]
    fn test_endpoint_normalization_and_validation() {
        // Bare hostname starting with "http" must still get http:// prepended.
        let endpoint = normalize_endpoint(Some("http-hdfs:9870".to_string())).unwrap();
        assert_eq!(endpoint, "http://http-hdfs:9870");

        // Uppercase scheme and trailing slash are normalized.
        let endpoint = normalize_endpoint(Some("HTTPS://host:9870/".to_string())).unwrap();
        assert_eq!(endpoint, "https://host:9870");

        // Trailing slash from config/from_iter is trimmed.
        let cfg = WebhdfsConfig::from_iter(vec![(
            "endpoint".to_string(),
            "http://127.0.0.1:9870/".to_string(),
        )])
        .unwrap();
        assert_eq!(
            normalize_endpoint(cfg.endpoint).unwrap(),
            "http://127.0.0.1:9870"
        );

        WebhdfsBuilder::default().endpoint("").build().unwrap();
        let cfg = WebhdfsConfig::from_iter([("endpoint".to_string(), String::new())]).unwrap();
        cfg.into_builder().build().unwrap();

        // Empty endpoint via WebhdfsConfig or whitespace via from_iter is rejected with ConfigInvalid.
        let cfg = WebhdfsConfig {
            endpoint: Some(String::new()),
            ..Default::default()
        };
        let err = cfg.into_builder().build().err().unwrap();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let cfg =
            WebhdfsConfig::from_iter(vec![("endpoint".to_string(), "   ".to_string())]).unwrap();
        let err = cfg.into_builder().build().err().unwrap();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        // Non-HTTP schemes and missing authority are rejected with ConfigInvalid.
        for invalid in [
            "",
            "   ",
            "ftp://host:9870",
            "proxy.example:9443/route/https://origin.example",
            "http://",
            "http://host:9870?a=1",
        ] {
            let err = normalize_endpoint(Some(invalid.to_string())).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid, "input: {invalid:?}");
        }
    }

    #[test]
    fn test_atomic_write_dir_normalization_and_validation() {
        assert_eq!(
            normalize_atomic_write_dir(Some(".opendal_tmp".to_string())).unwrap(),
            Some(".opendal_tmp/".to_string())
        );
        assert_eq!(
            normalize_atomic_write_dir(Some("/.opendal_tmp/".to_string())).unwrap(),
            Some(".opendal_tmp/".to_string())
        );
        assert_eq!(
            normalize_atomic_write_dir(Some("/.opendal_tmp".to_string())).unwrap(),
            Some(".opendal_tmp/".to_string())
        );
        assert_eq!(
            normalize_atomic_write_dir(Some(String::new())).unwrap(),
            None
        );
        assert_eq!(normalize_atomic_write_dir(None).unwrap(), None);

        // Root cannot be used as atomic_write_dir.
        for invalid in ["/", "///", "."] {
            let err = normalize_atomic_write_dir(Some(invalid.to_string())).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid, "input: {invalid:?}");
        }

        // Verify capability and build_absolute_path safety through Builder / Config::from_iter.
        let cfg = WebhdfsConfig::from_iter(vec![(
            "atomic_write_dir".to_string(),
            "/.opendal_tmp/".to_string(),
        )])
        .unwrap();
        let service = cfg.into_builder().build().unwrap();
        assert!(service.capability().write_can_multi());

        // Empty atomic_write_dir via WebhdfsConfig disables write_can_multi.
        let cfg = WebhdfsConfig {
            atomic_write_dir: Some(String::new()),
            ..Default::default()
        };
        let service = cfg.into_builder().build().unwrap();
        assert!(!service.capability().write_can_multi());

        // Normalized path must work with build_absolute_path without debug_assert panic.
        let dir = normalize_atomic_write_dir(Some("/.opendal_tmp".to_string()))
            .unwrap()
            .unwrap();
        assert_eq!(
            build_absolute_path("/root/", &format!("{dir}block-1")),
            "root/.opendal_tmp/block-1"
        );
    }

    struct SymlinkStatTransport;

    impl HttpTransport for SymlinkStatTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let uri = req.uri().to_string();
            let body = if uri.contains("/webhdfs/v1/?op=GETFILESTATUS") {
                r#"{"FileStatus":{"length":0,"modificationTime":1700000000000,"pathSuffix":"","type":"DIRECTORY"}}"#
            } else {
                r#"{"FileStatus":{"length":0,"modificationTime":1700000000000,"pathSuffix":"link","type":"SYMLINK"}}"#
            };
            let body = Buffer::from(body);
            let size = body.len() as u64;
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(HttpBody::new(futures::stream::iter([Ok(body)]), Some(size)))
                .unwrap())
        }
    }

    // Response bodies of Hadoop 3.5.0, captured with `curl`.
    const NAMENODE_SOURCE_NOT_FOUND: &str = r#"{"RemoteException":{"exception":"FileNotFoundException","javaClassName":"java.io.FileNotFoundException","message":"rename source /opendal/nosuch is not found."}}"#;
    const NAMENODE_TARGET_IS_DIR: &str = r#"{"RemoteException":{"exception":"IOException","javaClassName":"java.io.IOException","message":"Source /opendal/src and destination /opendal/dir must both be directories"}}"#;
    const HTTPFS_RENAMED: &str = r#"{"boolean":true}"#;
    const HTTPFS_NOT_RENAMED: &str = r#"{"boolean":false}"#;
    const HTTPFS_FILE: &str = r#"{"FileStatus":{"pathSuffix":"","type":"FILE","length":3,"owner":"hadoop","group":"supergroup","permission":"644","accessTime":1798432478967,"modificationTime":1798432479209,"blockSize":134217728,"replication":1,"childrenNum":0,"fileId":18514,"storagePolicy":0}}"#;
    const HTTPFS_DIR: &str = r#"{"FileStatus":{"pathSuffix":"","type":"DIRECTORY","length":0,"owner":"hadoop","group":"supergroup","permission":"755","accessTime":0,"modificationTime":1798432477842,"blockSize":0,"replication":0,"childrenNum":0,"fileId":18512,"storagePolicy":0}}"#;

    struct SequenceTransport {
        responses: Mutex<VecDeque<(StatusCode, &'static str)>>,
        requests: Arc<Mutex<Vec<String>>>,
    }

    impl HttpTransport for SequenceTransport {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let target = req.uri().path_and_query().unwrap().as_str();
            self.requests
                .lock()
                .unwrap()
                .push(format!("{} {target}", req.method()));
            let (status, body) = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected request in SequenceTransport");
            let body = Buffer::from(body);
            let size = body.len() as u64;
            Ok(Response::builder()
                .status(status)
                .body(HttpBody::new(futures::stream::iter([Ok(body)]), Some(size)))
                .unwrap())
        }
    }

    async fn rename_with_responses(
        from: &str,
        to: &str,
        if_not_exists: bool,
        responses: &[(StatusCode, &'static str)],
    ) -> (Result<RpRename>, Vec<String>) {
        let backend = WebhdfsBackend {
            core: Arc::new(WebhdfsCore {
                info: ServiceInfo::new(WEBHDFS_SCHEME, "/", ""),
                capability: Capability::default(),
                root: "/".to_string(),
                endpoint: WEBHDFS_DEFAULT_ENDPOINT.to_string(),
                user_name: None,
                delegation: None,
                root_checker: OnceCell::from_value(()),
                atomic_write_dir: None,
                disable_list_batch: false,
            }),
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let ctx = OperationContext::default().with_http_transport(HttpTransporter::new(
            SequenceTransport {
                responses: Mutex::new(responses.iter().copied().collect()),
                requests: requests.clone(),
            },
        ));

        let result = backend
            .rename(
                &ctx,
                from,
                to,
                OpRename::new().with_if_not_exists(if_not_exists),
            )
            .await;
        let requests = requests.lock().unwrap().clone();
        (result, requests)
    }

    #[tokio::test]
    async fn test_rename_maps_namenode_errors_without_more_requests() {
        for (from, to, response, expected) in [
            (
                "opendal/src",
                "opendal/dir",
                (StatusCode::FORBIDDEN, NAMENODE_TARGET_IS_DIR),
                ErrorKind::IsADirectory,
            ),
            (
                "opendal/nosuch",
                "opendal/p/q/dst",
                (StatusCode::NOT_FOUND, NAMENODE_SOURCE_NOT_FOUND),
                ErrorKind::NotFound,
            ),
        ] {
            let (result, requests) = rename_with_responses(from, to, false, &[response]).await;

            assert_eq!(result.unwrap_err().kind(), expected, "{from} -> {to}");
            assert_eq!(
                requests,
                [format!(
                    "PUT /webhdfs/v1/{from}?op=RENAME&destination=/{to}&renameoptions=OVERWRITE"
                )]
            );
        }
    }

    #[tokio::test]
    async fn test_rename_checks_plain_rename_of_httpfs() {
        const RENAME: &str = "PUT /webhdfs/v1/opendal/src?op=RENAME&destination=/opendal/dst&renameoptions=OVERWRITE";
        const STAT_TARGET: &str = "GET /webhdfs/v1/opendal/dst?op=GETFILESTATUS";
        let ok = StatusCode::OK;

        for (case, responses, expected, expected_requests) in [
            (
                "new target",
                vec![(ok, HTTPFS_RENAMED), (ok, HTTPFS_FILE)],
                None,
                vec![RENAME, STAT_TARGET],
            ),
            (
                "target is a directory",
                vec![(ok, HTTPFS_RENAMED), (ok, HTTPFS_DIR)],
                Some(ErrorKind::IsADirectory),
                vec![RENAME, STAT_TARGET],
            ),
            (
                "source is not renamed",
                vec![(ok, HTTPFS_NOT_RENAMED)],
                Some(ErrorKind::Unexpected),
                vec![RENAME],
            ),
        ] {
            let (result, requests) =
                rename_with_responses("opendal/src", "opendal/dst", false, &responses).await;

            assert_eq!(result.err().map(|err| err.kind()), expected, "{case}");
            assert_eq!(requests, expected_requests, "{case}");
        }
    }

    #[tokio::test]
    async fn test_stat_handles_symlink() -> Result<()> {
        let backend = WebhdfsBuilder::default()
            .endpoint("http-hdfs:9870")
            .build()?;
        let ctx = OperationContext::default()
            .with_http_transport(HttpTransporter::new(SymlinkStatTransport));

        let rp = backend.stat(&ctx, "link", OpStat::new()).await?;
        assert_eq!(rp.into_metadata().mode(), EntryMode::Unknown);
        Ok(())
    }
}
