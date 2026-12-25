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

use bytes::Buf;
use http::StatusCode;
use http::Uri;
use log::debug;
use reqsign_core::OsEnv;
use reqsign_file_read_tokio::TokioFileRead;
use reqsign_tencent_cos::DefaultCredentialProvider;
use reqsign_tencent_cos::RequestSigner;
use reqsign_tencent_cos::StaticCredentialProvider;

use super::COS_SCHEME;
use super::config::CosConfig;
use super::copier::{COS_COPY_MAX_PART_SIZE, COS_COPY_MIN_PART_SIZE, CosCopier, CosCopiers};
use super::core::parse_error;
use super::core::*;
use super::deleter::CosDeleter;
use super::lister::CosLister;
use super::lister::CosListers;
use super::lister::CosObjectVersionsLister;
use super::reader::*;
use super::writer::CosWriter;
use super::writer::CosWriters;
use opendal_core::raw::*;
use opendal_core::*;

/// Tencent-Cloud COS services support.
#[doc = include_str!("docs.md")]
#[derive(Default)]
pub struct CosBuilder {
    pub(super) config: CosConfig,
}

impl Debug for CosBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CosBuilder")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl CosBuilder {
    /// Set root of this backend.
    ///
    /// All operations will happen under this root.
    pub fn root(mut self, root: &str) -> Self {
        self.config.root = if root.is_empty() {
            None
        } else {
            Some(root.to_string())
        };

        self
    }

    /// Set endpoint of this backend.
    ///
    /// NOTE: no bucket or account id in endpoint, we will trim them if exists.
    ///
    /// # Examples
    ///
    /// - `https://cos.ap-singapore.myqcloud.com`
    pub fn endpoint(mut self, endpoint: &str) -> Self {
        if !endpoint.is_empty() {
            self.config.endpoint = Some(endpoint.trim_end_matches('/').to_string());
        }

        self
    }

    /// Set secret_id of this backend.
    /// - If it is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    pub fn secret_id(mut self, secret_id: &str) -> Self {
        if !secret_id.is_empty() {
            self.config.secret_id = Some(secret_id.to_string());
        }

        self
    }

    /// Set secret_key of this backend.
    /// - If it is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    pub fn secret_key(mut self, secret_key: &str) -> Self {
        if !secret_key.is_empty() {
            self.config.secret_key = Some(secret_key.to_string());
        }

        self
    }

    /// Set security_token (a.k.a. session token) of this backend.
    ///
    /// This is used when authenticating via Tencent Cloud STS temporary
    /// credentials (e.g. obtained from `GetFederationToken` or
    /// `AssumeRole`). When provided, it will be combined with `secret_id`
    /// and `secret_key` to sign requests, and the `x-cos-security-token`
    /// header will be attached automatically.
    ///
    /// - If this is set along with `secret_id` and `secret_key`, a static
    ///   credential provider with the token will be used.
    /// - If this is not set, the default credential chain in reqsign will
    ///   try to load credentials (including the token) from environment
    ///   variables such as `TENCENTCLOUD_TOKEN`,
    ///   `TENCENTCLOUD_SECURITY_TOKEN`, and `QCLOUD_SECRET_TOKEN`
    ///   (unless `disable_config_load` is enabled).
    pub fn security_token(mut self, security_token: &str) -> Self {
        if !security_token.is_empty() {
            self.config.security_token = Some(security_token.to_string());
        }

        self
    }

    /// Set bucket of this backend.
    /// The param is required.
    pub fn bucket(mut self, bucket: &str) -> Self {
        if !bucket.is_empty() {
            self.config.bucket = Some(bucket.to_string());
        }

        self
    }

    /// Deprecated: COS versioning capability is enabled by default.
    #[deprecated(
        since = "0.57.0",
        note = "COS versioning capability is enabled by default and this option is no longer needed."
    )]
    pub fn enable_versioning(self, _enabled: bool) -> Self {
        self
    }

    /// Disable config load so that opendal will not load config from
    /// environment.
    ///
    /// For examples:
    ///
    /// - envs like `TENCENTCLOUD_SECRET_ID`
    pub fn disable_config_load(mut self) -> Self {
        self.config.disable_config_load = true;
        self
    }
}

impl Builder for CosBuilder {
    type Config = CosConfig;

    fn build(self) -> Result<impl Service> {
        debug!("backend build started: {:?}", self);

        let root = normalize_root(&self.config.root.unwrap_or_default());
        debug!("backend use root {root}");

        let bucket = match &self.config.bucket {
            Some(bucket) => Ok(bucket.to_string()),
            None => Err(
                Error::new(ErrorKind::ConfigInvalid, "The bucket is misconfigured")
                    .with_context("service", COS_SCHEME),
            ),
        }?;
        debug!("backend use bucket {}", bucket);

        let uri = match &self.config.endpoint {
            Some(endpoint) => endpoint.parse::<Uri>().map_err(|err| {
                Error::new(ErrorKind::ConfigInvalid, "endpoint is invalid")
                    .with_context("service", COS_SCHEME)
                    .with_context("endpoint", redact_endpoint(endpoint))
                    .set_source(err)
            }),
            None => Err(Error::new(ErrorKind::ConfigInvalid, "endpoint is empty")
                .with_context("service", COS_SCHEME)),
        }?;

        let endpoint = build_endpoint(&uri, &bucket)?;
        debug!("backend use endpoint {}", endpoint);

        let os_env = OsEnv;
        let ctx = opendal_core::raw::reqsign_context()
            .with_file_read(TokioFileRead)
            .with_env(os_env);

        let mut credential = if self.config.disable_config_load {
            DefaultCredentialProvider::builder()
                .no_env()
                .no_web_identity()
                .build()
        } else {
            DefaultCredentialProvider::new()
        };

        if let (Some(secret_id), Some(secret_key)) = (
            self.config.secret_id.as_deref(),
            self.config.secret_key.as_deref(),
        ) {
            let static_provider = if let Some(token) = self.config.security_token.as_deref() {
                StaticCredentialProvider::with_security_token(secret_id, secret_key, token)
            } else {
                StaticCredentialProvider::new(secret_id, secret_key)
            };

            credential = credential.push_front(static_provider);
        }

        let credential_provider = Arc::new(credential);
        let request_signer = Arc::new(RequestSigner::new());

        let info = ServiceInfo::new(COS_SCHEME, &root, &bucket);
        let capability = Capability::new()
            .with_stat(true)
            .with_stat_with_if_match(true)
            .with_stat_with_if_none_match(true)
            .with_stat_with_if_modified_since(true)
            .with_stat_with_if_unmodified_since(true)
            .with_stat_with_version(true)
            .with_read(true)
            .with_read_with_suffix(true)
            .with_read_with_if_match(true)
            .with_read_with_if_none_match(true)
            .with_read_with_if_modified_since(true)
            .with_read_with_if_unmodified_since(true)
            .with_read_with_version(true)
            .with_write(true)
            .with_create_dir(true)
            .with_write_can_empty(true)
            .with_write_can_append(true)
            .with_write_can_multi(true)
            .with_write_with_checksum(true)
            .with_write_with_if_not_exists(true)
            .with_copy_with_if_not_exists(true)
            .with_copy_with_source_version(true)
            .with_restore(true)
            .with_restore_with_version(true)
            // The min multipart size of COS is 1 MiB.
            //
            // ref: <https://www.tencentcloud.com/document/product/436/14112>
            .with_write_multi_min_size(Some(1024 * 1024))
            // The max multipart size of COS is 5 GiB.
            //
            // ref: <https://www.tencentcloud.com/document/product/436/14112>
            .with_write_multi_max_size(Some(5 * 1024 * 1024 * 1024))
            .with_write_with_user_metadata(true)
            .with_delete(true)
            .with_delete_with_version(true)
            .with_copy(true)
            .with_copy_can_multi(true)
            .with_copy_multi_min_size(Some(COS_COPY_MIN_PART_SIZE))
            .with_copy_multi_max_size(Some(COS_COPY_MAX_PART_SIZE))
            .with_list(true)
            .with_list_with_recursive(true)
            .with_list_with_versions(true)
            .with_list_with_deleted(true)
            .with_presign_stat(true)
            .with_presign_read(true)
            .with_presign_write(true);

        Ok(CosBackend {
            core: Arc::new(CosCore {
                info,
                capability,
                bucket: bucket.clone(),
                root,
                endpoint,
                sign_ctx: ctx,
                credential_provider,
                request_signer,
                signers: HttpTransportCache::new(),
            }),
        })
    }
}

/// Backend for Tencent-Cloud COS services.
#[derive(Debug, Clone)]
pub struct CosBackend {
    pub(crate) core: Arc<CosCore>,
}

impl Service for CosBackend {
    type Reader = oio::StreamReader<CosReader>;
    type Writer = CosWriters;
    type Lister = CosListers;
    type Deleter = oio::OneShotDeleter<CosDeleter>;
    type Copier = CosCopiers;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.core.info.clone()
    }

    fn capability(&self) -> Capability {
        self.core.capability
    }

    fn hints(&self) -> Hints {
        Hints::new()
            .with_shared(true)
            .with_file_and_dir_coexist(true)
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        _: OpCreateDir,
    ) -> Result<RpCreateDir> {
        write_empty_dir_marker(self, ctx, path).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        let resp = self.core.cos_head_object(ctx, path, &args).await?;

        let status = resp.status();

        match status {
            StatusCode::OK => {
                let headers = resp.headers();
                let mut meta = parse_into_metadata(path, headers)?.into_builder();

                let user_meta = parse_prefixed_headers(headers, "x-cos-meta-");
                if !user_meta.is_empty() {
                    meta.user_metadata(user_meta);
                }

                if let Some(v) = parse_header_to_str(headers, constants::X_COS_VERSION_ID)?
                    && v != "null"
                {
                    meta.version(v);
                }

                Ok(RpStat::new(meta.build()))
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("HeadObject"))
                    .with_caller_condition(args.is_conditional()),
                resp,
            )),
        }
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        Ok(oio::StreamReader::new(CosReader::new(
            self.clone(),
            ctx.clone(),
            path,
            args,
        )))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let append = args.append();
        let concurrent = args.concurrent();
        let writer = CosWriter::new(self.core.clone(), ctx.clone(), path, args)?;
        Ok(if append {
            CosWriters::Two(oio::AppendWriter::new(writer))
        } else {
            CosWriters::One(oio::MultipartWriter::new(
                ctx.executor().clone(),
                writer,
                concurrent,
            ))
        })
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(CosDeleter::new(
            self.core.clone(),
            ctx.clone(),
        )))
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let l = if args.versions() || args.deleted() {
            TwoWays::Two(oio::PageLister::new(CosObjectVersionsLister::new(
                self.core.clone(),
                ctx.clone(),
                path,
                args,
            )))
        } else {
            TwoWays::One(oio::PageLister::new(CosLister::new(
                self.core.clone(),
                ctx.clone(),
                path,
                args.recursive(),
                args.limit(),
            )))
        };

        Ok(l)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        Ok(CosCopier::multipart(self.core.clone(), ctx, from, to, args))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpRename,
    ) -> Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        if let Some(version) = args.version() {
            let copy_args = OpCopy::from_options(
                &self.capability(),
                options::CopyOptions {
                    source_version: Some(version.to_owned()),
                    ..Default::default()
                },
            )?;
            self.core
                .cos_copy_object(ctx, path, path, &copy_args)
                .await?;
            return Ok(RpRestore::new());
        }

        let resp = self
            .core
            .cos_list_object_versions(ctx, path, "", Some(1), "", "")
            .await?;
        if resp.status() != StatusCode::OK {
            return Err(parse_error(
                ErrorContext::new(ServiceOperation("ListObjectVersions")),
                resp,
            ));
        }

        let output: ListObjectVersionsOutput =
            quick_xml::de::from_reader(resp.into_body().reader())
                .map_err(new_xml_deserialize_error)
                .map_err(Error::set_temporary)?;
        let abs_path = build_absolute_path(&self.core.root, path);

        if output
            .version
            .iter()
            .any(|version| version.key == abs_path && version.is_latest)
        {
            return Ok(RpRestore::new());
        }

        let Some(marker) = output
            .delete_marker
            .into_iter()
            .find(|marker| marker.key == abs_path && marker.is_latest)
        else {
            return Err(Error::new(
                ErrorKind::NotFound,
                "no live object or current delete marker exists",
            ));
        };

        let delete_args = OpDelete::from_options(
            &self.capability(),
            options::DeleteOptions {
                version: Some(marker.version_id),
                ..Default::default()
            },
        )?;
        let resp = self.core.cos_delete_object(ctx, path, &delete_args).await?;
        match resp.status() {
            StatusCode::NO_CONTENT => {
                // COS can still list a marker after it was deleted. Only a
                // deletion of an existing marker returns this response header.
                if resp
                    .headers()
                    .get("x-cos-delete-marker")
                    .is_some_and(|v| v == "true")
                {
                    Ok(RpRestore::new())
                } else {
                    Err(Error::new(
                        ErrorKind::Unexpected,
                        "the listed delete marker no longer exists; retry after the version listing updates",
                    )
                    .set_temporary())
                }
            }
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("DeleteObject")),
                resp,
            )),
        }
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        let req = match args.operation() {
            PresignOperation::Stat(v) => self.core.cos_head_object_request(path, v),
            PresignOperation::Read(range, v) => self.core.cos_get_object_request(path, *range, v),
            PresignOperation::Write(v) => {
                if v.checksum().is_some() {
                    return Err(Error::new(
                        ErrorKind::Unsupported,
                        "COS cannot verify a checksum for a presigned write",
                    ));
                }
                self.core
                    .cos_put_object_request(path, None, v, Buffer::new())
            }
            PresignOperation::Delete(_) => Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            )),
            _ => Err(Error::new(
                ErrorKind::Unsupported,
                "operation is not supported",
            )),
        };
        let req = req?;
        let req = self.core.sign_query(ctx, req, args.expire()).await?;

        // We don't need this request anymore, consume it directly.
        let (parts, _) = req.into_parts();

        Ok(RpPresign::new(PresignedRequest::new(
            parts.method,
            parts.uri,
            parts.headers,
        )))
    }
}

/// Compose the request endpoint for a bucket, as `scheme://bucket.host[:port]`.
///
/// Extracted so it can be unit tested, mirroring `S3Builder::build_endpoint`.
fn build_endpoint(uri: &Uri, bucket: &str) -> Result<String> {
    let scheme = uri.scheme_str().unwrap_or("https");

    let host = uri.host().ok_or_else(|| {
        Error::new(ErrorKind::ConfigInvalid, "endpoint host is empty")
            .with_context("service", COS_SCHEME)
            .with_context("endpoint", redact_endpoint(&uri.to_string()))
    })?;

    // If the endpoint already carries the bucket as its leftmost label, don't add it twice.
    let host = host.strip_prefix(&format!("{bucket}.")).unwrap_or(host);

    // Keep the port. `Uri::host` omits it, so composing from the host alone silently sent every
    // request to the scheme default.
    Ok(match uri.port_u16() {
        Some(port) => format!("{scheme}://{bucket}.{host}:{port}"),
        None => format!("{scheme}://{bucket}.{host}"),
    })
}

fn redact_endpoint(endpoint: &str) -> String {
    let mut redacted = endpoint.to_string();
    let trimmed_start = redacted
        .find(|c: char| !c.is_ascii_whitespace())
        .unwrap_or(redacted.len());
    let rest = &redacted[trimmed_start..];
    let authority_start = rest
        .split_once("://")
        // Without a valid scheme, "://" can only come from a nested value.
        .filter(|(scheme, _)| {
            !scheme.is_empty()
                && scheme.as_bytes()[0].is_ascii_alphabetic()
                && scheme
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        })
        .map(|(scheme, _)| trimmed_start + scheme.len() + 3)
        .or_else(|| rest.starts_with("//").then_some(trimmed_start + 2))
        .unwrap_or(trimmed_start);
    let end = redacted[authority_start..]
        .find(['/', '?', '#'])
        .map_or(redacted.len(), |offset| authority_start + offset);
    if let Some(offset) = redacted[authority_start..end].rfind('@') {
        redacted.replace_range(authority_start..authority_start + offset, "[REDACTED]");
    }
    HttpUri::new(redacted).redacted_uri().to_string()
}

#[cfg(test)]
mod tests {
    use http::header::CONTENT_ENCODING;

    use super::*;

    #[tokio::test]
    async fn presign_read_signs_optional_response_overrides() {
        let op = Operator::new(
            CosBuilder::default()
                .bucket("test")
                .endpoint("https://cos.example.com")
                .secret_id("test")
                .secret_key("test")
                .disable_config_load(),
        )
        .unwrap();

        let cache_control = Some("private, max-age=42, no-transform");
        let disposition = Some("attachment; filename=\"preview & report.txt\"");
        let content_type = Some("application/json; profile=\"a&b\"");
        for (cache_control, disposition, content_type) in [
            (None, None, None),
            (cache_control, None, None),
            (None, disposition, None),
            (None, None, content_type),
            (cache_control, disposition, content_type),
        ] {
            let request = op
                .presign_read_options(
                    "object.txt",
                    Duration::from_secs(60),
                    options::ReadOptions {
                        override_cache_control: cache_control.map(str::to_owned),
                        override_content_disposition: disposition.map(str::to_owned),
                        override_content_type: content_type.map(str::to_owned),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let query = request.uri().query().unwrap();
            let signed_params = query
                .split('&')
                .find_map(|param| param.strip_prefix("q-url-param-list="))
                .map(percent_decode_path)
                .expect("missing COS signed query parameters");
            for (key, expected) in [
                ("response-cache-control", cache_control),
                ("response-content-disposition", disposition),
                ("response-content-type", content_type),
            ] {
                let values: Vec<_> = query
                    .split('&')
                    .filter_map(|param| param.split_once('='))
                    .filter(|(name, _)| *name == key)
                    .map(|(_, value)| percent_decode_path(value))
                    .collect();
                assert_eq!(values.as_slice(), expected.as_slice(), "{key} query values");
                assert_eq!(
                    signed_params.split(';').filter(|name| *name == key).count(),
                    usize::from(expected.is_some()),
                    "{key} signed query count"
                );
            }
        }
    }

    #[tokio::test]
    async fn presign_write_signs_optional_content_encoding() {
        let op = Operator::new(
            CosBuilder::default()
                .bucket("test")
                .endpoint("https://cos.example.com")
                .secret_id("test")
                .secret_key("test")
                .disable_config_load(),
        )
        .unwrap();

        for encoding in [Some("gzip"), None] {
            let request = op
                .presign_write_options(
                    "object.txt",
                    Duration::from_secs(60),
                    options::WriteOptions {
                        content_type: Some("text/plain".to_owned()),
                        content_encoding: encoding.map(str::to_owned),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let values: Vec<_> = request.header().get_all(CONTENT_ENCODING).iter().collect();
            assert_eq!(values.as_slice(), encoding.as_slice());

            let signed_headers = request
                .uri()
                .query()
                .unwrap()
                .split('&')
                .find_map(|param| param.strip_prefix("q-header-list="))
                .map(percent_decode_path)
                .expect("missing COS signed headers");
            let signed_count = signed_headers
                .split(';')
                .filter(|name| *name == CONTENT_ENCODING.as_str())
                .count();
            assert_eq!(signed_count, usize::from(encoding.is_some()));
        }
    }

    fn endpoint_of(raw: &str, bucket: &str) -> String {
        build_endpoint(&raw.parse::<Uri>().unwrap(), bucket).unwrap()
    }

    #[test]
    fn build_endpoint_keeps_a_custom_port() {
        assert_eq!(
            endpoint_of(
                "https://cos.internal.example.com:8443",
                "examplebucket-1250000000"
            ),
            "https://examplebucket-1250000000.cos.internal.example.com:8443"
        );
    }

    #[test]
    fn build_endpoint_prefixes_the_bucket() {
        assert_eq!(
            endpoint_of(
                "https://cos.ap-guangzhou.myqcloud.com",
                "examplebucket-1250000000"
            ),
            "https://examplebucket-1250000000.cos.ap-guangzhou.myqcloud.com"
        );
    }

    #[test]
    fn build_endpoint_does_not_repeat_a_bucket_already_in_the_host() {
        // The previous `replace("//{bucket}.", "//")` could never match, because Uri::host never
        // contains "//", so this doubled the bucket label.
        assert_eq!(
            endpoint_of(
                "https://examplebucket-1250000000.cos.ap-guangzhou.myqcloud.com",
                "examplebucket-1250000000"
            ),
            "https://examplebucket-1250000000.cos.ap-guangzhou.myqcloud.com"
        );
    }

    #[test]
    fn build_endpoint_defaults_the_scheme_to_https() {
        // A bare host parses with no scheme; "//host" parses with no host at all, which is why
        // the missing-host case below is a real input rather than a contrived one.
        assert_eq!(
            endpoint_of("cos.ap-guangzhou.myqcloud.com", "b"),
            "https://b.cos.ap-guangzhou.myqcloud.com"
        );
    }

    #[test]
    fn build_endpoint_reports_a_missing_host_instead_of_panicking() {
        // Both of these parse to host = None. The previous code called .unwrap() on that.
        for raw in ["/just/a/path", "//cos.ap-guangzhou.myqcloud.com"] {
            let uri = raw.parse::<Uri>().unwrap();
            assert!(
                build_endpoint(&uri, "b").is_err(),
                "expected an error for {raw}"
            );
        }
    }

    #[test]
    fn invalid_endpoint_errors_redact_credentials() {
        let cases = [
            (
                "https://test-user:test-secret@[malformed-ipv6",
                "https://[REDACTED]@[malformed-ipv6",
            ),
            (
                "https://test-user:p@ssword@cos.example.com/bad path?x-cos-security-token=query-secret",
                "https://[REDACTED]@cos.example.com/bad path?x-cos-security-token=[REDACTED]",
            ),
            (
                "cos://test-user:test-secret@[malformed-ipv6?q-signature=query-secret",
                "cos://[REDACTED]@[malformed-ipv6?q-signature=[REDACTED]",
            ),
            (
                " https://test-user:test-secret@[malformed-ipv6",
                " https://[REDACTED]@[malformed-ipv6",
            ),
            (
                "//test-user:test-secret@cos.example.com?token=query-secret",
                "//[REDACTED]@cos.example.com?token=[REDACTED]",
            ),
            (
                "/just/a/path?password=query-secret",
                "/just/a/path?password=[REDACTED]",
            ),
        ];

        for (endpoint, expected) in cases {
            let err = CosBuilder::default()
                .bucket("examplebucket-1250000000")
                .endpoint(endpoint)
                .build()
                .expect_err(&format!("invalid endpoint {endpoint:?} must fail"));
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

            for rendered in [err.to_string(), format!("{err:?}")] {
                assert!(rendered.contains(expected), "{rendered}");
                for secret in ["test-user", "test-secret", "p@ssword", "query-secret"] {
                    assert!(!rendered.contains(secret), "{rendered}");
                }
            }
        }
    }
}
