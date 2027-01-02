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
use std::fmt::Display;
use std::fmt::Write;
use std::sync::Arc;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use constants::X_AMZ_META_PREFIX;
use crc_fast::CrcAlgorithm;
use crc_fast::Digest as CrcDigest;
use http::HeaderValue;
use http::Request;
use http::Response;
use http::StatusCode;
use http::header::CACHE_CONTROL;
use http::header::CONTENT_DISPOSITION;
use http::header::CONTENT_ENCODING;
use http::header::CONTENT_LANGUAGE;
use http::header::CONTENT_LENGTH;
use http::header::CONTENT_TYPE;
use http::header::HOST;
use http::header::HeaderName;
use http::header::IF_MATCH;
use http::header::IF_MODIFIED_SINCE;
use http::header::IF_NONE_MATCH;
use http::header::IF_UNMODIFIED_SINCE;
use quick_xml::de;
use reqsign_aws_v4::AssumeRoleCredentialProvider;
use reqsign_aws_v4::Credential;
use reqsign_aws_v4::RequestSigner as AwsV4Signer;
use reqsign_aws_v4::S3ExpressSessionProvider;
use reqsign_core::{Context, ErrorKind as ReqsignErrorKind, ProvideCredentialDyn, Signer};
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;

use opendal_core::raw::*;
use opendal_core::*;
use opendal_reqsign::WeakHttpSendAdapter;
use opendal_reqsign::new_crypto_provider_missing_error;
use opendal_reqsign::new_request_sign_error;

pub mod constants {
    pub const X_AMZ_COPY_SOURCE: &str = "x-amz-copy-source";
    pub const X_AMZ_COPY_SOURCE_RANGE: &str = "x-amz-copy-source-range";
    pub const X_AMZ_COPY_SOURCE_IF_MATCH: &str = "x-amz-copy-source-if-match";
    pub const X_AMZ_COPY_SOURCE_IF_NONE_MATCH: &str = "x-amz-copy-source-if-none-match";
    pub const X_AMZ_COPY_SOURCE_IF_MODIFIED_SINCE: &str = "x-amz-copy-source-if-modified-since";
    pub const X_AMZ_COPY_SOURCE_IF_UNMODIFIED_SINCE: &str = "x-amz-copy-source-if-unmodified-since";
    pub const X_AMZ_METADATA_DIRECTIVE: &str = "x-amz-metadata-directive";

    pub const X_AMZ_SERVER_SIDE_ENCRYPTION: &str = "x-amz-server-side-encryption";
    pub const X_AMZ_SERVER_REQUEST_PAYER: (&str, &str) = ("x-amz-request-payer", "requester");
    pub const X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM: &str =
        "x-amz-server-side-encryption-customer-algorithm";
    pub const X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY: &str =
        "x-amz-server-side-encryption-customer-key";
    pub const X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5: &str =
        "x-amz-server-side-encryption-customer-key-md5";
    pub const X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID: &str =
        "x-amz-server-side-encryption-aws-kms-key-id";
    pub const X_AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED: &str =
        "x-amz-server-side-encryption-bucket-key-enabled";
    pub const X_AMZ_STORAGE_CLASS: &str = "x-amz-storage-class";

    pub const X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM: &str =
        "x-amz-copy-source-server-side-encryption-customer-algorithm";
    pub const X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY: &str =
        "x-amz-copy-source-server-side-encryption-customer-key";
    pub const X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5: &str =
        "x-amz-copy-source-server-side-encryption-customer-key-md5";

    pub const X_AMZ_WRITE_OFFSET_BYTES: &str = "x-amz-write-offset-bytes";

    pub const X_AMZ_META_PREFIX: &str = "x-amz-meta-";

    pub const X_AMZ_VERSION_ID: &str = "x-amz-version-id";
    pub const X_AMZ_CHECKSUM_MODE: &str = "x-amz-checksum-mode";
    pub const X_AMZ_CHECKSUM_TYPE: &str = "x-amz-checksum-type";
    pub const X_AMZ_OBJECT_SIZE: &str = "x-amz-object-size";

    pub const X_AMZ_ACL: &str = "x-amz-acl";

    pub const RESPONSE_CONTENT_DISPOSITION: &str = "response-content-disposition";
    pub const RESPONSE_CONTENT_TYPE: &str = "response-content-type";
    pub const RESPONSE_CACHE_CONTROL: &str = "response-cache-control";

    pub const S3_QUERY_VERSION_ID: &str = "versionId";
}

pub struct S3Core {
    pub(crate) provider: Option<String>,
    pub info: ServiceInfo,
    pub capability: Capability,
    pub(crate) read_checksum_mode: bool,

    pub bucket: String,
    pub endpoint: String,
    pub root: String,
    pub server_side_encryption: Option<HeaderValue>,
    pub server_side_encryption_aws_kms_key_id: Option<HeaderValue>,
    pub server_side_encryption_bucket_key_enabled: Option<HeaderValue>,
    pub server_side_encryption_customer_algorithm: Option<HeaderValue>,
    pub server_side_encryption_customer_key: Option<HeaderValue>,
    pub server_side_encryption_customer_key_md5: Option<HeaderValue>,
    pub default_storage_class: Option<HeaderValue>,
    pub skip_signature: bool,
    pub disable_list_objects_v2: bool,
    pub enable_request_payer: bool,
    pub default_acl: Option<String>,

    pub(crate) signer_spec: S3SignerSpec,
    pub(crate) signers: HttpTransportCache<S3Signers>,
    pub checksum_algorithm: Option<ChecksumAlgorithm>,
}

pub(crate) struct S3AssumeRoleConfig {
    pub(crate) role_arn: String,
    pub(crate) external_id: Option<String>,
    pub(crate) role_session_name: Option<String>,
    pub(crate) duration_seconds: Option<u32>,
    pub(crate) tags: Option<Vec<(String, String)>>,
}

pub(crate) struct S3SignerSpec {
    pub(crate) sign_ctx: Context,
    pub(crate) base_provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>>,
    pub(crate) assume_role: Option<S3AssumeRoleConfig>,
    pub(crate) region: String,
    pub(crate) bucket: String,
    pub(crate) is_express: bool,
}

impl S3SignerSpec {
    pub(crate) fn build(&self, ctx: Context) -> S3Signers {
        let provider: Arc<dyn ProvideCredentialDyn<Credential = Credential>> =
            if let Some(assume_role) = &self.assume_role {
                let sts_signer = Signer::new(
                    ctx.clone(),
                    self.base_provider.clone(),
                    AwsV4Signer::new("sts", &self.region),
                );
                let mut assume_role_provider =
                    AssumeRoleCredentialProvider::new(assume_role.role_arn.clone(), sts_signer)
                        .with_region(self.region.clone())
                        .with_regional_sts_endpoint();

                if let Some(external_id) = &assume_role.external_id {
                    assume_role_provider =
                        assume_role_provider.with_external_id(external_id.clone());
                }
                if let Some(role_session_name) = &assume_role.role_session_name {
                    assume_role_provider =
                        assume_role_provider.with_role_session_name(role_session_name.clone());
                }
                if let Some(duration_seconds) = assume_role.duration_seconds {
                    assume_role_provider =
                        assume_role_provider.with_duration_seconds(duration_seconds);
                }
                if let Some(tags) = &assume_role.tags {
                    assume_role_provider = assume_role_provider.with_tags(tags.clone());
                }
                // Use AssumeRole directly so its STS error reaches the signer.
                Arc::new(assume_role_provider)
            } else {
                self.base_provider.clone()
            };

        if self.is_express {
            let iam = Signer::new(
                ctx.clone(),
                provider.clone(),
                AwsV4Signer::new("s3express", &self.region).with_standard_session_token(),
            );
            let session_provider =
                S3ExpressSessionProvider::new(&self.bucket, provider).with_region(&self.region);
            let session = Signer::new(
                ctx,
                session_provider,
                AwsV4Signer::new("s3express", &self.region),
            );
            S3Signers::Express { iam, session }
        } else {
            S3Signers::General(Signer::new(
                ctx,
                provider,
                AwsV4Signer::new("s3", &self.region),
            ))
        }
    }
}

#[derive(Clone)]
pub(crate) enum S3Signers {
    General(Signer<Credential>),
    Express {
        iam: Signer<Credential>,
        session: Signer<Credential>,
    },
}

impl S3Signers {
    pub(crate) fn default(&self) -> &Signer<Credential> {
        match self {
            Self::General(signer)
            | Self::Express {
                session: signer, ..
            } => signer,
        }
    }

    pub(crate) fn iam(&self) -> &Signer<Credential> {
        match self {
            Self::General(signer) | Self::Express { iam: signer, .. } => signer,
        }
    }
}

pub(crate) struct S3UploadPartCopyRequest<'a> {
    pub(crate) from: &'a str,
    pub(crate) to: &'a str,
    pub(crate) source_version: Option<&'a str>,
    pub(crate) if_match: Option<&'a str>,
    pub(crate) if_none_match: Option<&'a str>,
    pub(crate) if_modified_since: Option<Timestamp>,
    pub(crate) if_unmodified_since: Option<Timestamp>,
    pub(crate) upload_id: &'a str,
    pub(crate) part_number: usize,
    pub(crate) range: BytesRange,
    pub(crate) operation: Operation,
}

fn format_crc32c_iter(body: Buffer) -> String {
    let mut digest = CrcDigest::new(CrcAlgorithm::Crc32Iscsi);
    body.for_each(|b| digest.update(&b));

    let crc = digest.finalize() as u32;
    BASE64_STANDARD.encode(crc.to_be_bytes())
}

fn format_crc64nvme_iter(body: Buffer) -> String {
    let mut digest = CrcDigest::new(CrcAlgorithm::Crc64Nvme);
    body.for_each(|b| digest.update(&b));

    BASE64_STANDARD.encode(digest.finalize().to_be_bytes())
}

/// Parse a checksum S3 reports for `algo` from a base64 value.
pub fn parse_s3_checksum(algo: ChecksumAlgo, value: &str) -> Option<Checksum> {
    let value = BASE64_STANDARD.decode(value).ok()?;
    (value.len() == algo.digest_len()).then(|| Checksum::new(algo, value))
}

impl Debug for S3Core {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Core")
            .field("bucket", &self.bucket)
            .field("endpoint", &self.endpoint)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl S3Core {
    /// Select an algorithm that verifies the full object before PutObject and
    /// multipart uploads commit. With no requested algorithm, use the service default.
    pub fn write_checksum_algorithm(
        &self,
        requested: Option<ChecksumAlgo>,
    ) -> Result<ChecksumAlgorithm> {
        if self.signer_spec.is_express {
            return match requested {
                None | Some(ChecksumAlgo::Crc32c) => Ok(ChecksumAlgorithm::Crc32c),
                Some(algo) => Err(Error::new(
                    ErrorKind::Unsupported,
                    format!("S3 Express does not support a full-object {algo:?} checksum"),
                )),
            };
        }
        match (self.provider.as_deref(), requested) {
            (_, Some(ChecksumAlgo::Crc32c)) | (Some("ceph-rgw"), None) => {
                Ok(ChecksumAlgorithm::Crc32c)
            }
            // RGW can commit a multipart upload with an incorrect CRC64NVME.
            (Some("ceph-rgw"), Some(ChecksumAlgo::Crc64Nvme)) => Err(Error::new(
                ErrorKind::Unsupported,
                "Ceph RGW does not support full-object CRC64NVME verification",
            )),
            (_, None | Some(ChecksumAlgo::Crc64Nvme)) => Ok(ChecksumAlgorithm::Crc64Nvme),
            (_, Some(algo)) => Err(Error::new(
                ErrorKind::Unsupported,
                format!("S3 does not support a full-object {algo:?} checksum"),
            )),
        }
    }

    pub(crate) fn signers(&self, ctx: &OperationContext) -> S3Signers {
        self.signers.get_or_init(ctx.http_transport(), |transport| {
            self.signer_spec.build(
                self.signer_spec
                    .sign_ctx
                    .clone()
                    .with_http_send(WeakHttpSendAdapter(transport)),
            )
        })
    }

    fn sign_error(&self, err: reqsign_core::Error) -> Error {
        let retryable = err.is_retryable();
        if !self.signer_spec.is_express {
            return new_request_sign_error(err.into()).with_temporary(retryable);
        }

        if let Some(error) = new_crypto_provider_missing_error(&err) {
            return error.with_operation("S3Core::sign").set_source(err);
        }

        let kind = match err.kind() {
            ReqsignErrorKind::CredentialInvalid => ErrorKind::Unexpected,
            ReqsignErrorKind::ConfigInvalid => ErrorKind::ConfigInvalid,
            ReqsignErrorKind::PermissionDenied => ErrorKind::PermissionDenied,
            ReqsignErrorKind::RateLimited => ErrorKind::RateLimited,
            ReqsignErrorKind::RequestInvalid | ReqsignErrorKind::Unexpected => {
                ErrorKind::Unexpected
            }
        };
        Error::new(kind, "failed to sign S3 Express request")
            .with_operation("S3Core::sign")
            .set_source(err)
            .with_temporary(retryable)
    }

    pub async fn sign_query<T>(
        &self,
        ctx: &OperationContext,
        req: Request<T>,
        duration: Duration,
    ) -> Result<Request<T>> {
        if self.skip_signature {
            return Ok(req);
        }

        // Sign the request with presigned URL
        let (mut parts, body) = req.into_parts();

        self.signers(ctx)
            .iam()
            .sign(&mut parts, Some(duration))
            .await
            .map_err(|err| self.sign_error(err))?;

        // Always remove host header, let users' client to set it based on HTTP
        // version.
        //
        // As discussed in <https://github.com/seanmonstar/reqwest/issues/1809>,
        // google server could send RST_STREAM of PROTOCOL_ERROR if our request
        // contains host header.
        parts.headers.remove(HOST);

        Ok(Request::from_parts(parts, body))
    }

    pub(crate) async fn send_source(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<Response<Buffer>> {
        let uri = req.uri().clone();
        send_write_source(
            ctx.http_transport(),
            reader,
            range,
            uri,
            |uri, credentials| {
                let (mut parts, body) = req.clone().into_parts();
                async move {
                    parts.uri = uri;
                    if !credentials {
                        // Do not forward a customer key or silently change encryption policy.
                        if parts.headers.values().any(http::HeaderValue::is_sensitive) {
                            return Err(Error::new(
                                ErrorKind::Unsupported,
                                "cannot redirect sensitive S3 headers across origins",
                            ));
                        }
                    } else if !self.skip_signature {
                        self.signers(ctx)
                            .default()
                            .sign(&mut parts, None)
                            .await
                            .map_err(|err| self.sign_error(err))?;
                        parts.headers.remove(HOST);
                    }
                    Ok(Request::from_parts(parts, body))
                }
            },
        )
        .await
    }

    async fn send_with_signer(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
        signer: &Signer<Credential>,
    ) -> Result<Response<Buffer>> {
        let (mut parts, body) = req.into_parts();

        signer
            .sign(&mut parts, None)
            .await
            .map_err(|err| self.sign_error(err))?;

        // Always remove host header, let users' client to set it based on HTTP
        // version.
        //
        // As discussed in <https://github.com/seanmonstar/reqwest/issues/1809>,
        // google server could send RST_STREAM of PROTOCOL_ERROR if our request
        // contains host header.
        parts.headers.remove(HOST);

        ctx.http_transport()
            .send(Request::from_parts(parts, body))
            .await
    }

    pub async fn send(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
    ) -> Result<Response<Buffer>> {
        if self.skip_signature {
            return ctx.http_transport().send(req).await;
        }

        let signers = self.signers(ctx);
        self.send_with_signer(ctx, req, signers.default()).await
    }

    pub async fn send_iam(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
    ) -> Result<Response<Buffer>> {
        if self.skip_signature {
            return ctx.http_transport().send(req).await;
        }

        let signers = self.signers(ctx);
        self.send_with_signer(ctx, req, signers.iam()).await
    }

    pub async fn fetch(
        &self,
        ctx: &OperationContext,
        req: Request<Buffer>,
    ) -> Result<Response<HttpBody>> {
        if self.skip_signature {
            return ctx.http_transport().fetch(req).await;
        }

        let (mut parts, body) = req.into_parts();

        self.signers(ctx)
            .default()
            .sign(&mut parts, None)
            .await
            .map_err(|err| self.sign_error(err))?;

        // Always remove host header, let users' client to set it based on HTTP
        // version.
        //
        // As discussed in <https://github.com/seanmonstar/reqwest/issues/1809>,
        // google server could send RST_STREAM of PROTOCOL_ERROR if our request
        // contains host header.
        parts.headers.remove(HOST);

        ctx.http_transport()
            .fetch(Request::from_parts(parts, body))
            .await
    }

    /// Adds SSE-C headers and, for object creation, SSE-S3/SSE-KMS configuration.
    ///
    /// Multipart uploads choose SSE-S3/SSE-KMS encryption at initiation.
    pub fn insert_sse_headers(
        &self,
        mut req: http::request::Builder,
        configure_destination_encryption: bool,
    ) -> http::request::Builder {
        if configure_destination_encryption {
            if let Some(v) = &self.server_side_encryption {
                let mut v = v.clone();
                v.set_sensitive(true);

                req = req.header(
                    HeaderName::from_static(constants::X_AMZ_SERVER_SIDE_ENCRYPTION),
                    v,
                )
            }
            if let Some(v) = &self.server_side_encryption_aws_kms_key_id {
                let mut v = v.clone();
                v.set_sensitive(true);

                req = req.header(
                    HeaderName::from_static(constants::X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID),
                    v,
                )
            }
        }

        if let Some(v) = &self.server_side_encryption_customer_algorithm {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(constants::X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM),
                v,
            )
        }
        if let Some(v) = &self.server_side_encryption_customer_key {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(constants::X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY),
                v,
            )
        }
        if let Some(v) = &self.server_side_encryption_customer_key_md5 {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(constants::X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5),
                v,
            )
        }

        req
    }
    pub fn calculate_checksum(&self, body: &Buffer) -> Option<String> {
        self.checksum_algorithm
            .map(|algorithm| algorithm.calculate(body))
    }
    pub fn insert_checksum_header(
        &self,
        mut req: http::request::Builder,
        checksum: &str,
    ) -> http::request::Builder {
        if let Some(checksum_algorithm) = self.checksum_algorithm.as_ref() {
            req = req.header(checksum_algorithm.to_header_name(), checksum);
        }
        req
    }

    pub fn insert_checksum_type_header(
        &self,
        mut req: http::request::Builder,
    ) -> http::request::Builder {
        if let Some(checksum_algorithm) = self.checksum_algorithm.as_ref() {
            req = req.header("x-amz-checksum-algorithm", checksum_algorithm.to_string());
        }
        req
    }

    fn content_encoding_for_bucket<'a>(&self, encoding: Option<&'a str>) -> Option<&'a str> {
        // Directory buckets accept only aws-chunked. Omit other presentation
        // values without changing the body.
        encoding.filter(|encoding| {
            !self.signer_spec.is_express
                || encoding
                    .trim_matches([' ', '\t'])
                    .eq_ignore_ascii_case("aws-chunked")
        })
    }

    pub fn insert_metadata_headers(
        &self,
        mut req: http::request::Builder,
        size: Option<u64>,
        args: &OpWrite,
    ) -> http::request::Builder {
        if let Some(size) = size {
            req = req.header(CONTENT_LENGTH, size.to_string())
        }

        if let Some(mime) = args.content_type() {
            req = req.header(CONTENT_TYPE, mime)
        }

        if let Some(pos) = args.content_disposition() {
            req = req.header(CONTENT_DISPOSITION, pos)
        }

        if let Some(encoding) = self.content_encoding_for_bucket(args.content_encoding()) {
            req = req.header(CONTENT_ENCODING, encoding);
        }

        if let Some(language) = args.content_language() {
            req = req.header(CONTENT_LANGUAGE, language);
        }

        if let Some(cache_control) = args.cache_control() {
            req = req.header(CACHE_CONTROL, cache_control)
        }

        // Set storage class header
        if let Some(v) = &self.default_storage_class {
            req = req.header(HeaderName::from_static(constants::X_AMZ_STORAGE_CLASS), v);
        }

        // Set user metadata headers.
        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                req = req.header(format!("{X_AMZ_META_PREFIX}{key}"), value)
            }
        }

        // Set ACL header.
        if let Some(acl) = &self.default_acl {
            req = req.header(constants::X_AMZ_ACL, acl);
        }
        req
    }

    pub fn insert_request_payer_header(
        &self,
        mut req: http::request::Builder,
    ) -> http::request::Builder {
        if self.enable_request_payer {
            req = req.header(
                HeaderName::from_static(constants::X_AMZ_SERVER_REQUEST_PAYER.0),
                HeaderValue::from_static(constants::X_AMZ_SERVER_REQUEST_PAYER.1),
            );
        }
        req
    }
}

impl S3Core {
    pub fn s3_head_object_request(&self, path: &str, args: OpStat) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let mut url = format!("{}/{}", self.endpoint, percent_encode_path(&p));

        // Add query arguments to the URL based on response overrides
        let mut query_args = Vec::new();
        if let Some(override_content_disposition) = args.override_content_disposition() {
            query_args.push(format!(
                "{}={}",
                constants::RESPONSE_CONTENT_DISPOSITION,
                percent_encode_path(override_content_disposition)
            ))
        }
        if let Some(override_content_type) = args.override_content_type() {
            query_args.push(format!(
                "{}={}",
                constants::RESPONSE_CONTENT_TYPE,
                percent_encode_path(override_content_type)
            ))
        }
        if let Some(override_cache_control) = args.override_cache_control() {
            query_args.push(format!(
                "{}={}",
                constants::RESPONSE_CACHE_CONTROL,
                percent_encode_path(override_cache_control)
            ))
        }
        if let Some(version) = args.version() {
            query_args.push(format!(
                "{}={}",
                constants::S3_QUERY_VERSION_ID,
                percent_encode_path(version)
            ))
        }
        if !query_args.is_empty() {
            url.push_str(&format!("?{}", query_args.join("&")));
        }

        let mut req = Request::head(&url);

        req = self.insert_sse_headers(req, false);

        if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }
        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        if let Some(if_modified_since) = args.if_modified_since() {
            req = req.header(IF_MODIFIED_SINCE, format_http_date(if_modified_since));
        }
        if let Some(if_unmodified_since) = args.if_unmodified_since() {
            req = req.header(IF_UNMODIFIED_SINCE, format_http_date(if_unmodified_since));
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Inject operation to the request.
        req = req
            .extension(Operation::Stat)
            .extension(ServiceOperation("HeadObject"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        Ok(req)
    }

    pub fn s3_get_object_request(
        &self,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        // Construct headers to add to the request
        let mut url = format!("{}/{}", self.endpoint, percent_encode_path(&p));

        // Add query arguments to the URL based on response overrides
        let mut query_args = Vec::new();
        if let Some(override_content_disposition) = args.override_content_disposition() {
            query_args.push(format!(
                "{}={}",
                constants::RESPONSE_CONTENT_DISPOSITION,
                percent_encode_path(override_content_disposition)
            ))
        }
        if let Some(override_content_type) = args.override_content_type() {
            query_args.push(format!(
                "{}={}",
                constants::RESPONSE_CONTENT_TYPE,
                percent_encode_path(override_content_type)
            ))
        }
        if let Some(override_cache_control) = args.override_cache_control() {
            query_args.push(format!(
                "{}={}",
                constants::RESPONSE_CACHE_CONTROL,
                percent_encode_path(override_cache_control)
            ))
        }
        if let Some(version) = args.version() {
            query_args.push(format!(
                "{}={}",
                constants::S3_QUERY_VERSION_ID,
                percent_encode_path(version)
            ))
        }
        if !query_args.is_empty() {
            url.push_str(&format!("?{}", query_args.join("&")));
        }

        let mut req = Request::get(&url);

        if !range.is_full() {
            req = req.header(http::header::RANGE, range.to_header());
        }

        if let Some(if_none_match) = args.if_none_match() {
            req = req.header(IF_NONE_MATCH, if_none_match);
        }

        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        if let Some(if_modified_since) = args.if_modified_since() {
            req = req.header(IF_MODIFIED_SINCE, format_http_date(if_modified_since));
        }

        if let Some(if_unmodified_since) = args.if_unmodified_since() {
            req = req.header(IF_UNMODIFIED_SINCE, format_http_date(if_unmodified_since));
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Set SSE headers.
        // TODO: how will this work with presign?
        req = self.insert_sse_headers(req, false);

        // Inject operation to the request.
        req = req
            .extension(Operation::Read)
            .extension(ServiceOperation("GetObject"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn s3_get_object(
        &self,
        ctx: &OperationContext,
        path: &str,
        range: BytesRange,
        args: &OpRead,
    ) -> Result<Response<HttpBody>> {
        let mut req = self.s3_get_object_request(path, range, args)?;
        if args.checksum() && self.read_checksum_mode {
            req.headers_mut().insert(
                constants::X_AMZ_CHECKSUM_MODE,
                HeaderValue::from_static("ENABLED"),
            );
        }
        self.fetch(ctx, req).await
    }

    pub fn s3_put_object_request(
        &self,
        path: &str,
        size: Option<u64>,
        args: &OpWrite,
        checksum: Option<(ChecksumAlgorithm, &str)>,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!("{}/{}", self.endpoint, percent_encode_path(&p));

        let mut req = Request::put(&url);

        req = self.insert_metadata_headers(req, size, args);

        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }
        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Set SSE headers.
        req = self.insert_sse_headers(req, true);
        if let Some(value) = &self.server_side_encryption_bucket_key_enabled {
            req = req.header(
                constants::X_AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED,
                value,
            );
        }

        // A per-write checksum takes precedence over the configured one.
        if let Some((algorithm, value)) = checksum {
            req = req.header(algorithm.to_header_name(), value);
            if self.provider.as_deref() == Some("ceph-rgw") {
                // RGW 20.2.5 ignores a checksum on PutObject without an algorithm header.
                req = req.header("x-amz-sdk-checksum-algorithm", algorithm.to_string());
            }
        } else if size.is_some()
            // Calculate checksum only when we have an actual payload (`size.is_some()`).
            // Presigned PUT requests pass `size = None` with a placeholder empty buffer
            // and must not sign an empty-body checksum header into the presigned URL.
            && let Some(checksum) = self.calculate_checksum(&body)
        {
            // Set Checksum header.
            req = self.insert_checksum_header(req, &checksum);
        }

        // Inject operation to the request.
        req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("PutObject"));

        // Set body
        let req = req.body(body).map_err(new_request_build_error)?;

        Ok(req)
    }

    pub fn s3_append_object_request(
        &self,
        path: &str,
        position: u64,
        size: u64,
        args: &OpWrite,
        include_conditions: bool,
        body: Buffer,
    ) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path);
        let url = format!("{}/{}", self.endpoint, percent_encode_path(&p));
        let mut req = Request::put(&url);

        // Only include full metadata headers when creating a new object via append (position == 0).
        // For existing objects or subsequent appends, only include content-length.
        if position == 0 {
            req = self.insert_metadata_headers(req, Some(size), args);
        } else {
            req = req.header(CONTENT_LENGTH, size.to_string());
        }

        // Apply caller preconditions on the writer's first append regardless of whether
        // the object already exists (position > 0) or is being created (position == 0).
        // Subsequent chunks from the same writer omit these headers because the first
        // append already created the object or updated its ETag.
        if include_conditions {
            if let Some(if_match) = args.if_match() {
                req = req.header(IF_MATCH, if_match);
            }
            if args.if_not_exists() {
                req = req.header(IF_NONE_MATCH, "*");
            }
        }

        req = req.header(constants::X_AMZ_WRITE_OFFSET_BYTES, position.to_string());

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Set SSE headers.
        req = self.insert_sse_headers(req, true);
        if let Some(value) = &self.server_side_encryption_bucket_key_enabled {
            req = req.header(
                constants::X_AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED,
                value,
            );
        }

        // Calculate Checksum.
        if let Some(checksum) = self.calculate_checksum(&body) {
            // Set Checksum header.
            req = self.insert_checksum_header(req, &checksum);
        }

        // Inject operation to the request.
        req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("PutObject"));

        // Set body
        let req = req.body(body).map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn s3_head_object(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpStat,
    ) -> Result<Response<Buffer>> {
        let checksum = args.checksum() && self.read_checksum_mode;
        let mut req = self.s3_head_object_request(path, args)?;
        if checksum {
            req.headers_mut().insert(
                constants::X_AMZ_CHECKSUM_MODE,
                HeaderValue::from_static("ENABLED"),
            );
        }
        self.send(ctx, req).await
    }

    pub fn s3_delete_object_request(&self, path: &str, args: &OpDelete) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let mut url = format!("{}/{}", self.endpoint, percent_encode_path(&p));

        let mut query_args = Vec::new();

        if let Some(version) = args.version() {
            query_args.push(format!(
                "{}={}",
                constants::S3_QUERY_VERSION_ID,
                percent_encode_path(version)
            ))
        }

        if !query_args.is_empty() {
            url.push_str(&format!("?{}", query_args.join("&")));
        }

        let mut req = Request::delete(&url);

        // Set conditional delete header.
        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        let req = req
            // Inject operation to the request.
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteObject"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn s3_delete_object(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpDelete,
    ) -> Result<Response<Buffer>> {
        let req = self.s3_delete_object_request(path, args)?;
        self.send(ctx, req).await
    }

    pub async fn s3_copy_object(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        source_version: Option<&str>,
        source_if_match: Option<&str>,
        args: &OpCopy,
    ) -> Result<Response<Buffer>> {
        let from = build_absolute_path(&self.root, from);
        let to = build_absolute_path(&self.root, to);

        let source = format!("{}/{}", self.bucket, percent_encode_path(&from));
        let source = if let Some(version) = source_version {
            QueryPairsWriter::new(&source)
                .push(
                    constants::S3_QUERY_VERSION_ID,
                    &percent_encode_path(version),
                )
                .finish()
        } else {
            source
        };
        let target = format!("{}/{}", self.endpoint, percent_encode_path(&to));

        let mut req = Request::put(&target);

        // Set conditional copy headers.
        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        }
        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }
        if let Some(source_if_match) = source_if_match {
            req = req.header(constants::X_AMZ_COPY_SOURCE_IF_MATCH, source_if_match);
        }

        if let Some(storage_class) = &self.default_storage_class {
            req = req.header(
                HeaderName::from_static(constants::X_AMZ_STORAGE_CLASS),
                storage_class,
            );
        }

        // Also set acl header if default_acl is set.
        if let Some(acl) = &self.default_acl {
            req = req.header(constants::X_AMZ_ACL, acl);
        }

        if args.replace_metadata() {
            req = req.header(constants::X_AMZ_METADATA_DIRECTIVE, "REPLACE");
            if let Some(mime) = args.content_type() {
                req = req.header(CONTENT_TYPE, mime);
            }
            if let Some(language) = args.content_language() {
                req = req.header(CONTENT_LANGUAGE, language);
            }
            if let Some(disposition) = args.content_disposition() {
                req = req.header(CONTENT_DISPOSITION, disposition);
            }
            if let Some(encoding) = self.content_encoding_for_bucket(args.content_encoding()) {
                req = req.header(CONTENT_ENCODING, encoding);
            }
            if let Some(cache_control) = args.cache_control() {
                req = req.header(CACHE_CONTROL, cache_control);
            }
            if let Some(user_metadata) = args.user_metadata() {
                for (key, value) in user_metadata {
                    req = req.header(format!("{X_AMZ_META_PREFIX}{key}"), value);
                }
            }
        }

        // Set SSE headers.
        req = self.insert_sse_headers(req, true);
        if let Some(value) = &self.server_side_encryption_bucket_key_enabled {
            req = req.header(
                constants::X_AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED,
                value,
            );
        }

        if let Some(v) = &self.server_side_encryption_customer_algorithm {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(
                    constants::X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM,
                ),
                v,
            )
        }

        if let Some(v) = &self.server_side_encryption_customer_key {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(
                    constants::X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY,
                ),
                v,
            )
        }

        if let Some(v) = &self.server_side_encryption_customer_key_md5 {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(
                    constants::X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5,
                ),
                v,
            )
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        let req = req
            // Inject operation to the request.
            .extension(Operation::Copy)
            .extension(ServiceOperation("CopyObject"))
            .header(constants::X_AMZ_COPY_SOURCE, &source)
            // AWS S3 accepts CopyObject without Content-Length, but some S3-compatible
            // providers, such as NetApp, require `Content-Length: 0` for its empty body.
            .header(CONTENT_LENGTH, 0)
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        self.send_iam(ctx, req).await
    }

    pub async fn s3_list_objects_v1(
        &self,
        ctx: &OperationContext,
        path: &str,
        marker: &str,
        delimiter: &str,
        limit: Option<usize>,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let mut url = QueryPairsWriter::new(&self.endpoint);

        if !p.is_empty() {
            url = url.push("prefix", &percent_encode_path(&p));
        }
        if !delimiter.is_empty() {
            url = url.push("delimiter", delimiter);
        }
        if let Some(limit) = limit {
            url = url.push("max-keys", &limit.to_string());
        }
        if !marker.is_empty() {
            url = url.push("marker", &percent_encode_path(marker));
        }

        let mut req = Request::get(url.finish());

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        let req = req
            // Inject operation to the request.
            .extension(Operation::List)
            .extension(ServiceOperation("ListObjects"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn s3_list_objects_v2(
        &self,
        ctx: &OperationContext,
        path: &str,
        continuation_token: &str,
        delimiter: &str,
        limit: Option<usize>,
        start_after: Option<String>,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let mut url = QueryPairsWriter::new(&self.endpoint);
        url = url.push("list-type", "2");

        if !p.is_empty() {
            url = url.push("prefix", &percent_encode_path(&p));
        }
        if !delimiter.is_empty() {
            url = url.push("delimiter", delimiter);
        }
        if let Some(limit) = limit {
            url = url.push("max-keys", &limit.to_string());
        }
        if let Some(start_after) = start_after {
            url = url.push("start-after", &percent_encode_path(&start_after));
        }
        if !continuation_token.is_empty() {
            // AWS S3 could return continuation-token that contains `=`
            // which could lead `reqsign` parse query wrongly.
            // URL encode continuation-token before starting signing so that
            // our signer will not be confused.
            url = url.push(
                "continuation-token",
                &percent_encode_path(continuation_token),
            );
        }

        let mut req = Request::get(url.finish());

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        let req = req
            // Inject operation to the request.
            .extension(Operation::List)
            .extension(ServiceOperation("ListObjectsV2"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn s3_initiate_multipart_upload(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpWrite,
        full_object_checksum: Option<ChecksumAlgorithm>,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!("{}/{}?uploads", self.endpoint, percent_encode_path(&p));

        let mut req = Request::post(&url);

        if let Some(mime) = args.content_type() {
            req = req.header(CONTENT_TYPE, mime)
        }

        if let Some(content_disposition) = args.content_disposition() {
            req = req.header(CONTENT_DISPOSITION, content_disposition)
        }

        if let Some(cache_control) = args.cache_control() {
            req = req.header(CACHE_CONTROL, cache_control)
        }

        if let Some(content_encoding) = self.content_encoding_for_bucket(args.content_encoding()) {
            req = req.header(CONTENT_ENCODING, content_encoding)
        }

        if let Some(content_language) = args.content_language() {
            req = req.header(CONTENT_LANGUAGE, content_language);
        }

        // Set storage class header
        if let Some(v) = &self.default_storage_class {
            req = req.header(HeaderName::from_static(constants::X_AMZ_STORAGE_CLASS), v);
        }

        // Set user metadata headers.
        if let Some(user_metadata) = args.user_metadata() {
            for (key, value) in user_metadata {
                req = req.header(format!("{X_AMZ_META_PREFIX}{key}"), value)
            }
        }

        // also set acl header if default_acl is set.
        if let Some(acl) = &self.default_acl {
            req = req.header(constants::X_AMZ_ACL, acl);
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Set SSE headers.
        req = self.insert_sse_headers(req, true);
        if let Some(value) = &self.server_side_encryption_bucket_key_enabled {
            req = req.header(
                constants::X_AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED,
                value,
            );
        }

        // Set checksum type headers.
        // For multipart upload creation, only CRC32 | CRC32C | SHA1 | SHA256 | CRC64NVME are accepted.
        // Reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateMultipartUpload.html
        if let Some(algorithm) = full_object_checksum {
            req = req
                .header("x-amz-checksum-algorithm", algorithm.to_string())
                .header("x-amz-checksum-type", "FULL_OBJECT");
        } else {
            if matches!(self.checksum_algorithm, Some(ChecksumAlgorithm::Md5)) {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "checksum_algorithm \"md5\" is not supported for multipart uploads. \
                     S3 CreateMultipartUpload only accepts: CRC32, CRC32C, SHA1, SHA256.",
                ));
            }
            req = self.insert_checksum_type_header(req);
        }

        // Inject operation to the request.
        req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("CreateMultipartUpload"));

        let req = req.body(Buffer::new()).map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn s3_initiate_multipart_copy(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: &OpCopy,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!("{}/{}?uploads", self.endpoint, percent_encode_path(&p));

        let mut req = Request::post(&url);

        // Multipart copies set destination metadata when creating the upload.
        if args.replace_metadata() {
            if let Some(mime) = args.content_type() {
                req = req.header(CONTENT_TYPE, mime);
            }
            if let Some(language) = args.content_language() {
                req = req.header(CONTENT_LANGUAGE, language);
            }
            if let Some(disposition) = args.content_disposition() {
                req = req.header(CONTENT_DISPOSITION, disposition);
            }
            if let Some(encoding) = self.content_encoding_for_bucket(args.content_encoding()) {
                req = req.header(CONTENT_ENCODING, encoding);
            }
            if let Some(cache_control) = args.cache_control() {
                req = req.header(CACHE_CONTROL, cache_control);
            }
            if let Some(user_metadata) = args.user_metadata() {
                for (key, value) in user_metadata {
                    req = req.header(format!("{X_AMZ_META_PREFIX}{key}"), value);
                }
            }
        }

        // Set storage class header.
        if let Some(v) = &self.default_storage_class {
            req = req.header(HeaderName::from_static(constants::X_AMZ_STORAGE_CLASS), v);
        }

        // Also set acl header if default_acl is set.
        if let Some(acl) = &self.default_acl {
            req = req.header(constants::X_AMZ_ACL, acl);
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Set SSE headers.
        req = self.insert_sse_headers(req, true);
        if let Some(value) = &self.server_side_encryption_bucket_key_enabled {
            req = req.header(
                constants::X_AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED,
                value,
            );
        }

        let req = req
            .extension(Operation::Copy)
            .extension(ServiceOperation("CreateMultipartUpload"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub(crate) fn s3_upload_part_copy_request(
        &self,
        input: S3UploadPartCopyRequest<'_>,
    ) -> Result<Request<Buffer>> {
        let from = build_absolute_path(&self.root, input.from);
        let to = build_absolute_path(&self.root, input.to);

        let source = format!("{}/{}", self.bucket, percent_encode_path(&from));
        let source = if let Some(version) = input.source_version {
            QueryPairsWriter::new(&source)
                .push(
                    constants::S3_QUERY_VERSION_ID,
                    &percent_encode_path(version),
                )
                .finish()
        } else {
            source
        };

        let url = format!(
            "{}/{}?partNumber={}&uploadId={}",
            self.endpoint,
            percent_encode_path(&to),
            input.part_number,
            percent_encode_path(input.upload_id)
        );

        let mut req = Request::put(&url);

        if let Some(v) = input.if_match {
            req = req.header(constants::X_AMZ_COPY_SOURCE_IF_MATCH, v);
        }
        if let Some(v) = input.if_none_match {
            req = req.header(constants::X_AMZ_COPY_SOURCE_IF_NONE_MATCH, v);
        }
        if let Some(v) = input.if_modified_since {
            req = req.header(
                constants::X_AMZ_COPY_SOURCE_IF_MODIFIED_SINCE,
                format_http_date(v),
            );
        }
        if let Some(v) = input.if_unmodified_since {
            req = req.header(
                constants::X_AMZ_COPY_SOURCE_IF_UNMODIFIED_SINCE,
                format_http_date(v),
            );
        }

        // Set SSE headers.
        req = self.insert_sse_headers(req, false);

        if let Some(v) = &self.server_side_encryption_customer_algorithm {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(
                    constants::X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM,
                ),
                v,
            )
        }

        if let Some(v) = &self.server_side_encryption_customer_key {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(
                    constants::X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY,
                ),
                v,
            )
        }

        if let Some(v) = &self.server_side_encryption_customer_key_md5 {
            let mut v = v.clone();
            v.set_sensitive(true);

            req = req.header(
                HeaderName::from_static(
                    constants::X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5,
                ),
                v,
            )
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        let req = req
            .extension(input.operation)
            .extension(ServiceOperation("UploadPartCopy"))
            .header(constants::X_AMZ_COPY_SOURCE, source)
            .header(constants::X_AMZ_COPY_SOURCE_RANGE, input.range.to_header())
            .header(CONTENT_LENGTH, 0)
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        Ok(req)
    }

    pub fn s3_upload_part_request(
        &self,
        path: &str,
        upload_id: &str,
        part_number: usize,
        size: u64,
        body: Buffer,
        checksum: Option<(ChecksumAlgorithm, &str)>,
    ) -> Result<Request<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "{}/{}?partNumber={}&uploadId={}",
            self.endpoint,
            percent_encode_path(&p),
            part_number,
            percent_encode_path(upload_id)
        );

        let mut req = Request::put(&url);

        req = req.header(CONTENT_LENGTH, size);

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Set SSE headers.
        req = self.insert_sse_headers(req, false);

        if let Some((algorithm, checksum)) = checksum {
            req = req.header(algorithm.to_header_name(), checksum);
        }

        // Inject operation to the request.
        req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("UploadPart"));

        // Set body
        let req = req.body(body).map_err(new_request_build_error)?;

        Ok(req)
    }

    pub async fn s3_complete_multipart_upload(
        &self,
        ctx: &OperationContext,
        path: &str,
        upload_id: &str,
        parts: Vec<CompleteMultipartUploadRequestPart>,
        args: &OpWrite,
        checksum: Option<(ChecksumAlgorithm, &str)>,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "{}/{}?uploadId={}",
            self.endpoint,
            percent_encode_path(&p),
            percent_encode_path(upload_id)
        );

        let mut req = Request::post(&url);

        // Set SSE headers.
        req = self.insert_sse_headers(req, false);

        let content = quick_xml::se::to_string(&CompleteMultipartUploadRequest { part: parts })
            .map_err(|e| Error::new(ErrorKind::Unexpected, "serialize xml").set_source(e))?;
        // Make sure content length has been set to avoid post with chunked encoding.
        req = req.header(CONTENT_LENGTH, content.len());
        // Set content-type to `application/xml` to avoid mixed with form post.
        req = req.header(CONTENT_TYPE, "application/xml");

        // Set conditional write headers.
        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }
        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        }

        // S3 compares the full-object checksum with the assembled object
        // before committing the upload.
        if let Some((algorithm, value)) = checksum {
            req = req
                .header(algorithm.to_header_name(), value)
                .header("x-amz-checksum-type", "FULL_OBJECT");
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Inject operation to the request.
        req = req
            .extension(Operation::Write)
            .extension(ServiceOperation("CompleteMultipartUpload"));

        let req = req
            .body(Buffer::from(Bytes::from(content)))
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn s3_complete_multipart_copy(
        &self,
        ctx: &OperationContext,
        path: &str,
        upload_id: &str,
        parts: Vec<CompleteMultipartUploadRequestPart>,
        args: &OpCopy,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "{}/{}?uploadId={}",
            self.endpoint,
            percent_encode_path(&p),
            percent_encode_path(upload_id)
        );

        let mut req = Request::post(&url);

        // Set SSE headers.
        req = self.insert_sse_headers(req, false);

        let content = quick_xml::se::to_string(&CompleteMultipartUploadRequest { part: parts })
            .map_err(|e| Error::new(ErrorKind::Unexpected, "serialize xml").set_source(e))?;
        // Make sure content length has been set to avoid post with chunked encoding.
        req = req.header(CONTENT_LENGTH, content.len());
        // Set content-type to `application/xml` to avoid mixed with form post.
        req = req.header(CONTENT_TYPE, "application/xml");

        if args.if_not_exists() {
            req = req.header(IF_NONE_MATCH, "*");
        }
        if let Some(if_match) = args.if_match() {
            req = req.header(IF_MATCH, if_match);
        }

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        let req = req
            .extension(Operation::Copy)
            .extension(ServiceOperation("CompleteMultipartUpload"))
            .body(Buffer::from(Bytes::from(content)))
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    /// Abort the multipart upload of a write or copy.
    pub async fn s3_abort_multipart_upload(
        &self,
        ctx: &OperationContext,
        path: &str,
        upload_id: &str,
        operation: Operation,
    ) -> Result<()> {
        let p = build_absolute_path(&self.root, path);

        let url = format!(
            "{}/{}?uploadId={}",
            self.endpoint,
            percent_encode_path(&p),
            percent_encode_path(upload_id)
        );

        let mut req = Request::delete(&url);

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        let service_operation = ServiceOperation("AbortMultipartUpload");
        let req = req
            .extension(operation)
            .extension(service_operation)
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        let resp = self.send(ctx, req).await?;
        match resp.status() {
            StatusCode::NO_CONTENT => Ok(()),
            // Supabase Storage returns an empty 200 after aborting the upload.
            StatusCode::OK if resp.body().is_empty() => Ok(()),
            _ => Err(parse_error(ErrorContext::new(service_operation), resp)),
        }
    }

    pub async fn s3_delete_objects(
        &self,
        ctx: &OperationContext,
        paths: &[(String, OpDelete)],
    ) -> Result<Response<Buffer>> {
        let url = format!("{}/?delete", self.endpoint);

        let mut req = Request::post(&url);

        let content = quick_xml::se::to_string(&DeleteObjectsRequest {
            quiet: true,
            object: paths
                .iter()
                .map(|(path, op)| DeleteObjectsRequestObject {
                    key: build_absolute_path(&self.root, path),
                    version_id: op.version().map(|v| v.to_owned()),
                    etag: op.if_match().map(|v| v.to_owned()),
                })
                .collect(),
        })
        .map_err(|e| Error::new(ErrorKind::Unexpected, "serialize xml").set_source(e))?;

        // Make sure content length has been set to avoid post with chunked encoding.
        req = req.header(CONTENT_LENGTH, content.len());
        // Set content-type to `application/xml` to avoid mixed with form post.
        req = req.header(CONTENT_TYPE, "application/xml");
        // Set content-md5 as required by API.
        req = req.header("CONTENT-MD5", format_content_md5(content.as_bytes()));

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        // Inject operation to the request.
        req = req
            .extension(Operation::Delete)
            .extension(ServiceOperation("DeleteObjects"));

        let req = req
            .body(Buffer::from(Bytes::from(content)))
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }

    pub async fn s3_list_object_versions(
        &self,
        ctx: &OperationContext,
        prefix: &str,
        delimiter: &str,
        limit: Option<usize>,
        key_marker: &str,
        version_id_marker: &str,
    ) -> Result<Response<Buffer>> {
        let p = build_absolute_path(&self.root, prefix);

        let mut url = format!("{}?versions", self.endpoint);
        if !p.is_empty() {
            write!(url, "&prefix={}", percent_encode_path(p.as_str()))
                .expect("write into string must succeed");
        }
        if !delimiter.is_empty() {
            write!(url, "&delimiter={delimiter}").expect("write into string must succeed");
        }

        if let Some(limit) = limit {
            write!(url, "&max-keys={limit}").expect("write into string must succeed");
        }
        if !key_marker.is_empty() {
            write!(url, "&key-marker={}", percent_encode_path(key_marker))
                .expect("write into string must succeed");
        }
        if !version_id_marker.is_empty() {
            write!(
                url,
                "&version-id-marker={}",
                percent_encode_path(version_id_marker)
            )
            .expect("write into string must succeed");
        }

        let mut req = Request::get(&url);

        // Set request payer header if enabled.
        req = self.insert_request_payer_header(req);

        let req = req
            // Inject operation to the request.
            .extension(Operation::List)
            .extension(ServiceOperation("ListObjectVersions"))
            .body(Buffer::new())
            .map_err(new_request_build_error)?;

        self.send(ctx, req).await
    }
}

/// Result of CreateMultipartUpload
#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct InitiateMultipartUploadResult {
    pub upload_id: String,
}

/// Request of CompleteMultipartUploadRequest
#[derive(Default, Debug, Serialize)]
#[serde(default, rename = "CompleteMultipartUpload", rename_all = "PascalCase")]
pub struct CompleteMultipartUploadRequest {
    pub part: Vec<CompleteMultipartUploadRequestPart>,
}

#[derive(Clone, Default, Debug, Serialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct CompleteMultipartUploadRequestPart {
    #[serde(rename = "PartNumber")]
    pub part_number: usize,
    /// # TODO
    ///
    /// quick-xml will do escape on `"` which leads to our serialized output is
    /// not the same as aws s3's example.
    ///
    /// Ideally, we could use `serialize_with` to address this (buf failed)
    ///
    /// ```ignore
    /// #[derive(Default, Debug, Serialize)]
    /// #[serde(default, rename_all = "PascalCase")]
    /// struct CompleteMultipartUploadRequestPart {
    ///     #[serde(rename = "PartNumber")]
    ///     part_number: usize,
    ///     #[serde(rename = "ETag", serialize_with = "partial_escape")]
    ///     etag: String,
    /// }
    ///
    /// fn partial_escape<S>(s: &str, ser: S) -> Result<S::Ok, S::Error>
    /// where
    ///     S: serde::Serializer,
    /// {
    ///     ser.serialize_str(&String::from_utf8_lossy(
    ///         &quick_xml::escape::partial_escape(s.as_bytes()),
    ///     ))
    /// }
    /// ```
    ///
    /// ref: <https://github.com/tafia/quick-xml/issues/362>
    #[serde(rename = "ETag")]
    pub etag: String,
    #[serde(rename = "ChecksumCRC32C", skip_serializing_if = "Option::is_none")]
    pub checksum_crc32c: Option<String>,
    #[serde(rename = "ChecksumCRC64NVME", skip_serializing_if = "Option::is_none")]
    pub checksum_crc64nvme: Option<String>,
}

/// Output of `CompleteMultipartUpload` operation
#[derive(Debug, Default, Deserialize)]
#[serde[default, rename_all = "PascalCase"]]
pub struct CompleteMultipartUploadResult {
    pub bucket: String,
    pub key: String,
    pub location: String,
    pub checksum_type: Option<String>,
    #[serde(rename = "ETag")]
    pub etag: String,
    #[serde(rename = "ChecksumCRC32C")]
    pub checksum_crc32c: Option<String>,
    #[serde(rename = "ChecksumCRC64NVME")]
    pub checksum_crc64nvme: Option<String>,
    pub code: String,
    pub message: String,
    pub request_id: String,
}

/// Body of a `CopyObject` or `UploadPartCopy` response.
///
/// ref: <https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html#API_CopyObject_ResponseSyntax>
/// ref: <https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html#API_UploadPartCopy_ResponseSyntax>
#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct CopyObjectResult {
    #[serde(rename = "ETag")]
    pub etag: String,
    pub last_modified: String,
    pub code: String,
    pub message: String,
    pub request_id: String,
}

/// Request of DeleteObjects.
#[derive(Default, Debug, Serialize)]
#[serde(default, rename = "Delete", rename_all = "PascalCase")]
pub struct DeleteObjectsRequest {
    pub quiet: bool,
    pub object: Vec<DeleteObjectsRequestObject>,
}

#[derive(Default, Debug, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct DeleteObjectsRequestObject {
    pub key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version_id: Option<String>,
    #[serde(rename = "ETag", skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
}

/// Result of DeleteObjects.
#[derive(Default, Debug, Deserialize)]
#[serde(default, rename = "DeleteResult", rename_all = "PascalCase")]
pub struct DeleteObjectsResult {
    pub error: Vec<DeleteObjectsResultError>,
}

#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct DeleteObjectsResultError {
    pub code: String,
    pub key: String,
    pub message: String,
    #[serde(deserialize_with = "deserialize_delete_error_version_id")]
    pub version_id: Option<String>,
}

fn deserialize_delete_error_version_id<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    // Ceph RGW emits an empty VersionId element for unversioned delete errors.
    Ok(Option::<String>::deserialize(deserializer)?.filter(|version| !version.is_empty()))
}

/// Output of ListBucket/ListObjects (a.k.a ListObjectsV1).
#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct ListObjectsOutputV1 {
    pub is_truncated: Option<bool>,
    /// ## Notes
    ///
    /// `next_marker` is returned only if we have the delimiter request parameter
    /// specified. If the response does not include the NextMarker element and it
    /// is truncated, we should use the value of the last Key element in the
    /// response as the marker parameter in the subsequent request to get the
    /// next set of object keys.
    ///
    /// If the contents is empty, we should find common_prefixes instead.
    pub next_marker: Option<String>,
    pub common_prefixes: Vec<OutputCommonPrefix>,
    pub contents: Vec<ListObjectsOutputContent>,
}

/// Output of ListBucketV2/ListObjectsV2.
///
/// ## Note
///
/// Use `Option` in `is_truncated` and `next_continuation_token` to make
/// the behavior more clear so that we can be compatible to more s3 services.
///
/// And enable `serde(default)` so that we can keep going even when some field
/// is not exist.
#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct ListObjectsOutputV2 {
    pub is_truncated: Option<bool>,
    pub next_continuation_token: Option<String>,
    pub common_prefixes: Vec<OutputCommonPrefix>,
    pub contents: Vec<ListObjectsOutputContent>,
}

#[derive(Default, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ListObjectsOutputContent {
    pub key: String,
    pub size: u64,
    pub last_modified: String,
    #[serde(rename = "ETag")]
    pub etag: Option<String>,
}

#[derive(Default, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct OutputCommonPrefix {
    pub prefix: String,
}

/// Output of ListObjectVersions
#[derive(Default, Debug, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct ListObjectVersionsOutput {
    pub is_truncated: Option<bool>,
    pub next_key_marker: Option<String>,
    pub next_version_id_marker: Option<String>,
    pub common_prefixes: Vec<OutputCommonPrefix>,
    pub version: Vec<ListObjectVersionsOutputVersion>,
    pub delete_marker: Vec<ListObjectVersionsOutputDeleteMarker>,
}

#[derive(Default, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ListObjectVersionsOutputVersion {
    pub key: String,
    pub version_id: String,
    pub is_latest: bool,
    pub size: u64,
    pub last_modified: String,
    #[serde(rename = "ETag")]
    pub etag: Option<String>,
}

#[derive(Default, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ListObjectVersionsOutputDeleteMarker {
    pub key: String,
    pub version_id: String,
    pub is_latest: bool,
    pub last_modified: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChecksumAlgorithm {
    Crc32c,
    /// Used by per-write checksum intents. The builder config does not accept it.
    Crc64Nvme,
    /// Mapping to the `Content-MD5` header from S3.
    Md5,
}
impl ChecksumAlgorithm {
    pub fn checksum_algo(self) -> ChecksumAlgo {
        match self {
            Self::Crc32c => ChecksumAlgo::Crc32c,
            Self::Crc64Nvme => ChecksumAlgo::Crc64Nvme,
            Self::Md5 => ChecksumAlgo::Md5,
        }
    }

    pub fn to_header_name(self) -> HeaderName {
        match self {
            Self::Crc32c => HeaderName::from_static("x-amz-checksum-crc32c"),
            Self::Crc64Nvme => HeaderName::from_static("x-amz-checksum-crc64nvme"),
            Self::Md5 => HeaderName::from_static("content-md5"),
        }
    }

    /// Compute the base64 digest of `body` in the format S3 expects.
    pub fn calculate(self, body: &Buffer) -> String {
        match self {
            Self::Crc32c => format_crc32c_iter(body.clone()),
            Self::Crc64Nvme => format_crc64nvme_iter(body.clone()),
            Self::Md5 => format_content_md5_iter(body.clone()),
        }
    }
}
impl Display for ChecksumAlgorithm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::Crc32c => "CRC32C",
                Self::Crc64Nvme => "CRC64NVME",
                Self::Md5 => "MD5",
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    struct AbortResponse(Option<(StatusCode, &'static str)>);

    struct ResponseBody(Option<Buffer>);

    impl opendal_core::HttpBodyStream for ResponseBody {
        fn poll_next(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<Buffer>>> {
            std::task::Poll::Ready(self.0.take().map(Ok))
        }
    }

    impl HttpTransport for AbortResponse {
        async fn fetch(&self, _: Request<Buffer>) -> Result<Response<HttpBody>> {
            let Some((status, body)) = self.0 else {
                return Err(Error::new(ErrorKind::Unexpected, "connection reset").set_temporary());
            };
            let body = HttpBody::new(ResponseBody(Some(Buffer::from(body))), None);
            Ok(Response::builder().status(status).body(body).unwrap())
        }
    }

    #[tokio::test]
    async fn abort_multipart_upload_checks_status_and_body() {
        let backend = crate::S3::default()
            .bucket("example")
            .region("us-east-1")
            .skip_signature()
            .build_inner(crate::S3_SCHEME)
            .unwrap();
        let cases = [
            (Some((StatusCode::NO_CONTENT, "")), None),
            (
                Some((StatusCode::NO_CONTENT, "custom transport body")),
                None,
            ),
            (Some((StatusCode::OK, "")), None),
            (
                Some((
                    StatusCode::OK,
                    "<Error><Code>SlowDown</Code><Message>Retry later</Message></Error>",
                )),
                Some((ErrorKind::RateLimited, true)),
            ),
            (
                Some((StatusCode::OK, "<html>Proxy error</html>")),
                Some((ErrorKind::Unexpected, false)),
            ),
            (
                Some((StatusCode::OK, " ")),
                Some((ErrorKind::Unexpected, false)),
            ),
            (
                Some((StatusCode::ACCEPTED, "")),
                Some((ErrorKind::Unexpected, false)),
            ),
            (
                Some((StatusCode::FORBIDDEN, "")),
                Some((ErrorKind::PermissionDenied, false)),
            ),
            (None, Some((ErrorKind::Unexpected, true))),
        ];
        for (response, expected) in cases {
            let ctx = OperationContext::new()
                .with_http_transport(HttpTransporter::new(AbortResponse(response)));
            let result = backend
                .core
                .s3_abort_multipart_upload(&ctx, "target", "upload-id", Operation::Write)
                .await;
            if let Some((kind, temporary)) = expected {
                let error = result.expect_err("abort must fail");
                assert_eq!(error.kind(), kind, "{response:?}");
                assert_eq!(error.is_temporary(), temporary, "{response:?}");
            } else {
                result.unwrap();
            }
        }
    }

    /// This example is from https://docs.aws.amazon.com/AmazonS3/latest/API/API_CreateMultipartUpload.html#API_CreateMultipartUpload_Examples
    #[test]
    fn test_deserialize_initiate_multipart_upload_result() {
        let bs = Bytes::from(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <Bucket>example-bucket</Bucket>
              <Key>example-object</Key>
              <UploadId>VXBsb2FkIElEIGZvciA2aWWpbmcncyBteS1tb3ZpZS5tMnRzIHVwbG9hZA</UploadId>
            </InitiateMultipartUploadResult>"#,
        );

        let out: InitiateMultipartUploadResult =
            deserialize_xml(&Buffer::from(bs)).expect("must success");

        assert_eq!(
            out.upload_id,
            "VXBsb2FkIElEIGZvciA2aWWpbmcncyBteS1tb3ZpZS5tMnRzIHVwbG9hZA"
        )
    }

    /// This example is from https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html#API_CompleteMultipartUpload_Examples
    #[test]
    fn test_serialize_complete_multipart_upload_request() {
        let req = CompleteMultipartUploadRequest {
            part: vec![
                CompleteMultipartUploadRequestPart {
                    part_number: 1,
                    etag: "\"a54357aff0632cce46d942af68356b38\"".to_string(),
                    ..Default::default()
                },
                CompleteMultipartUploadRequestPart {
                    part_number: 2,
                    etag: "\"0c78aef83f66abc1fa1e8477f296d394\"".to_string(),
                    ..Default::default()
                },
                CompleteMultipartUploadRequestPart {
                    part_number: 3,
                    etag: "\"acbd18db4cc2f85cedef654fccc4a4d8\"".to_string(),
                    ..Default::default()
                },
            ],
        };

        let actual = quick_xml::se::to_string(&req).expect("must succeed");

        pretty_assertions::assert_eq!(
            actual,
            r#"<CompleteMultipartUpload>
             <Part>
                <PartNumber>1</PartNumber>
               <ETag>"a54357aff0632cce46d942af68356b38"</ETag>
             </Part>
             <Part>
                <PartNumber>2</PartNumber>
               <ETag>"0c78aef83f66abc1fa1e8477f296d394"</ETag>
             </Part>
             <Part>
               <PartNumber>3</PartNumber>
               <ETag>"acbd18db4cc2f85cedef654fccc4a4d8"</ETag>
             </Part>
            </CompleteMultipartUpload>"#
                // Cleanup space and new line
                .replace([' ', '\n'], "")
        )
    }

    /// this example is from: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
    #[test]
    fn test_deserialize_complete_multipart_upload_result() {
        let bs = Bytes::from(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
             <Location>http://Example-Bucket.s3.region.amazonaws.com/Example-Object</Location>
             <Bucket>Example-Bucket</Bucket>
             <Key>Example-Object</Key>
             <ETag>"3858f62230ac3c915f300c664312c11f-9"</ETag>
            </CompleteMultipartUploadResult>"#,
        );

        let out: CompleteMultipartUploadResult =
            deserialize_xml(&Buffer::from(bs)).expect("must success");

        assert_eq!(out.bucket, "Example-Bucket");
        assert_eq!(out.key, "Example-Object");
        assert_eq!(
            out.location,
            "http://Example-Bucket.s3.region.amazonaws.com/Example-Object"
        );
        assert_eq!(out.etag, "\"3858f62230ac3c915f300c664312c11f-9\"");
    }

    #[test]
    fn test_deserialize_complete_multipart_upload_result_when_return_error() {
        let bs = Bytes::from(
            r#"<?xml version="1.0" encoding="UTF-8"?>

                <Error>
                <Code>InternalError</Code>
                <Message>We encountered an internal error. Please try again.</Message>
                <RequestId>656c76696e6727732072657175657374</RequestId>
                <HostId>Uuag1LuByRx9e6j5Onimru9pO4ZVKnJ2Qz7/C1NPcfTWAtRPfTaOFg==</HostId>
                </Error>"#,
        );

        let out: CompleteMultipartUploadResult =
            deserialize_xml(&Buffer::from(bs)).expect("must success");

        assert_eq!(out.code, "InternalError");
        assert_eq!(
            out.message,
            "We encountered an internal error. Please try again."
        );
        assert_eq!(out.request_id, "656c76696e6727732072657175657374");
    }

    /// This example is from https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html#API_DeleteObjects_Examples
    #[test]
    fn test_serialize_delete_objects_request() {
        let req = DeleteObjectsRequest {
            quiet: true,
            object: vec![
                DeleteObjectsRequestObject {
                    key: "sample1.txt".to_string(),
                    version_id: None,
                    etag: None,
                },
                DeleteObjectsRequestObject {
                    key: "sample2.txt".to_string(),
                    version_id: Some("11111".to_owned()),
                    etag: None,
                },
                DeleteObjectsRequestObject {
                    key: "sample3.txt".to_string(),
                    version_id: None,
                    etag: Some("\"d41d8cd98f00b204e9800998ecf8427e\"".to_owned()),
                },
            ],
        };

        let actual = quick_xml::se::to_string(&req).expect("must succeed");

        pretty_assertions::assert_eq!(
            actual,
            r#"<Delete>
             <Quiet>true</Quiet>
             <Object>
             <Key>sample1.txt</Key>
             </Object>
             <Object>
               <Key>sample2.txt</Key>
               <VersionId>11111</VersionId>
             </Object>
             <Object>
               <Key>sample3.txt</Key>
               <ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag>
             </Object>
             </Delete>"#
                // Cleanup space and new line
                .replace([' ', '\n'], "")
        )
    }

    /// This example is from https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html#API_DeleteObjects_Examples
    #[test]
    fn test_deserialize_delete_objects_result() {
        let bs = Bytes::from(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
             <Error>
              <Key>sample2.txt</Key>
              <Code>AccessDenied</Code>
              <Message>Access Denied</Message>
             </Error>
            </DeleteResult>"#,
        );

        let out: DeleteObjectsResult = deserialize_xml(&Buffer::from(bs)).expect("must success");

        assert_eq!(out.error.len(), 1);
        assert_eq!(out.error[0].key, "sample2.txt");
        assert_eq!(out.error[0].code, "AccessDenied");
        assert_eq!(out.error[0].message, "Access Denied");
        assert_eq!(out.error[0].version_id, None);
    }

    #[test]
    fn test_deserialize_delete_objects_error_version_id() {
        for (version_xml, expected) in [
            ("<VersionId></VersionId>", None),
            ("<VersionId/>", None),
            ("<VersionId>null</VersionId>", Some("null")),
            ("<VersionId>abc123</VersionId>", Some("abc123")),
        ] {
            let xml = format!(
                "<DeleteResult><Error><Key>sample.txt</Key>{version_xml}\
                 <Code>PreconditionFailed</Code></Error></DeleteResult>"
            );
            let result: DeleteObjectsResult = quick_xml::de::from_str(&xml).expect("must succeed");
            assert_eq!(
                result.error[0].version_id.as_deref(),
                expected,
                "{version_xml}"
            );
        }
    }

    /// This example is from https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjects.html#API_ListObjects_Examples
    #[test]
    fn test_parse_list_output_v1() {
        let bs = bytes::Bytes::from(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Name>bucket</Name>
                <Prefix/>
                <Marker/>
                <MaxKeys>1000</MaxKeys>
                <IsTruncated>false</IsTruncated>
                <Contents>
                    <Key>my-image.jpg</Key>
                    <LastModified>2009-10-12T17:50:30.000Z</LastModified>
                    <ETag>"fba9dede5f27731c9771645a39863328"</ETag>
                    <Size>434234</Size>
                    <StorageClass>STANDARD</StorageClass>
                    <Owner>
                        <ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID>
                        <DisplayName>mtd@amazon.com</DisplayName>
                    </Owner>
                </Contents>
                <Contents>
                   <Key>my-third-image.jpg</Key>
                     <LastModified>2009-10-12T17:50:30.000Z</LastModified>
                     <ETag>"1b2cf535f27731c974343645a3985328"</ETag>
                     <Size>64994</Size>
                     <StorageClass>STANDARD_IA</StorageClass>
                     <Owner>
                        <ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID>
                        <DisplayName>mtd@amazon.com</DisplayName>
                    </Owner>
                </Contents>
            </ListBucketResult>"#,
        );

        let out: ListObjectsOutputV1 = deserialize_xml(&Buffer::from(bs)).expect("must success");

        assert!(!out.is_truncated.unwrap());
        assert!(out.next_marker.is_none());
        assert!(out.common_prefixes.is_empty());
        assert_eq!(
            out.contents,
            vec![
                ListObjectsOutputContent {
                    key: "my-image.jpg".to_string(),
                    size: 434234,
                    etag: Some("\"fba9dede5f27731c9771645a39863328\"".to_string()),
                    last_modified: "2009-10-12T17:50:30.000Z".to_string(),
                },
                ListObjectsOutputContent {
                    key: "my-third-image.jpg".to_string(),
                    size: 64994,
                    last_modified: "2009-10-12T17:50:30.000Z".to_string(),
                    etag: Some("\"1b2cf535f27731c974343645a3985328\"".to_string()),
                },
            ]
        )
    }

    #[test]
    fn test_parse_list_output_v2() {
        let bs = bytes::Bytes::from(
            r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>example-bucket</Name>
  <Prefix>photos/2006/</Prefix>
  <KeyCount>3</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <Delimiter>/</Delimiter>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>photos/2006</Key>
    <LastModified>2016-04-30T23:51:29.000Z</LastModified>
    <ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag>
    <Size>56</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Key>photos/2007</Key>
    <LastModified>2016-04-30T23:51:29.000Z</LastModified>
    <ETag>"d41d8cd98f00b204e9800998ecf8427e"</ETag>
    <Size>100</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Key>photos/2008</Key>
    <LastModified>2016-05-30T23:51:29.000Z</LastModified>
    <Size>42</Size>
  </Contents>

  <CommonPrefixes>
    <Prefix>photos/2006/February/</Prefix>
  </CommonPrefixes>
  <CommonPrefixes>
    <Prefix>photos/2006/January/</Prefix>
  </CommonPrefixes>
</ListBucketResult>"#,
        );

        let out: ListObjectsOutputV2 = deserialize_xml(&Buffer::from(bs)).expect("must success");

        assert!(!out.is_truncated.unwrap());
        assert!(out.next_continuation_token.is_none());
        assert_eq!(
            out.common_prefixes
                .iter()
                .map(|v| v.prefix.clone())
                .collect::<Vec<String>>(),
            vec!["photos/2006/February/", "photos/2006/January/"]
        );
        assert_eq!(
            out.contents,
            vec![
                ListObjectsOutputContent {
                    key: "photos/2006".to_string(),
                    size: 56,
                    etag: Some("\"d41d8cd98f00b204e9800998ecf8427e\"".to_string()),
                    last_modified: "2016-04-30T23:51:29.000Z".to_string(),
                },
                ListObjectsOutputContent {
                    key: "photos/2007".to_string(),
                    size: 100,
                    last_modified: "2016-04-30T23:51:29.000Z".to_string(),
                    etag: Some("\"d41d8cd98f00b204e9800998ecf8427e\"".to_string()),
                },
                ListObjectsOutputContent {
                    key: "photos/2008".to_string(),
                    size: 42,
                    last_modified: "2016-05-30T23:51:29.000Z".to_string(),
                    etag: None,
                },
            ]
        )
    }

    #[test]
    fn test_parse_list_object_versions() {
        let bs = bytes::Bytes::from(
            r#"<?xml version="1.0" encoding="UTF-8"?>
                <ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Name>mtp-versioning-fresh</Name>
                <Prefix/>
                <KeyMarker>key3</KeyMarker>
                <VersionIdMarker>null</VersionIdMarker>
                <NextKeyMarker>key3</NextKeyMarker>
                <NextVersionIdMarker>d-d309mfjFrUmoQ0DBsVqmcMV15OI.</NextVersionIdMarker>
                <MaxKeys>3</MaxKeys>
                <IsTruncated>true</IsTruncated>
                <Version>
                    <Key>key3</Key>
                    <VersionId>8XECiENpj8pydEDJdd-_VRrvaGKAHOaGMNW7tg6UViI.</VersionId>
                    <IsLatest>true</IsLatest>
                    <LastModified>2009-12-09T00:18:23.000Z</LastModified>
                    <ETag>"396fefef536d5ce46c7537ecf978a360"</ETag>
                    <Size>217</Size>
                    <Owner>
                        <ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID>
                    </Owner>
                    <StorageClass>STANDARD</StorageClass>
                </Version>
                <Version>
                    <Key>key3</Key>
                    <VersionId>d-d309mfjFri40QYukDozqBt3UmoQ0DBsVqmcMV15OI.</VersionId>
                    <IsLatest>false</IsLatest>
                    <LastModified>2009-12-09T00:18:08.000Z</LastModified>
                    <ETag>"396fefef536d5ce46c7537ecf978a360"</ETag>
                    <Size>217</Size>
                    <Owner>
                        <ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID>
                    </Owner>
                    <StorageClass>STANDARD</StorageClass>
                </Version>
                <CommonPrefixes>
                    <Prefix>photos/</Prefix>
                </CommonPrefixes>
                <CommonPrefixes>
                    <Prefix>videos/</Prefix>
                </CommonPrefixes>
                 <DeleteMarker>
                    <Key>my-third-image.jpg</Key>
                    <VersionId>03jpff543dhffds434rfdsFDN943fdsFkdmqnh892</VersionId>
                    <IsLatest>true</IsLatest>
                    <LastModified>2009-10-15T17:50:30.000Z</LastModified>
                    <Owner>
                        <ID>75aa57f09aa0c8caeab4f8c24e99d10f8e7faeebf76c078efc7c6caea54ba06a</ID>
                        <DisplayName>mtd@amazon.com</DisplayName>
                    </Owner>
                </DeleteMarker>
                </ListVersionsResult>"#,
        );

        let output: ListObjectVersionsOutput =
            deserialize_xml(&Buffer::from(bs)).expect("must succeed");

        assert!(output.is_truncated.unwrap());
        assert_eq!(output.next_key_marker, Some("key3".to_owned()));
        assert_eq!(
            output.next_version_id_marker,
            Some("d-d309mfjFrUmoQ0DBsVqmcMV15OI.".to_owned())
        );
        assert_eq!(
            output.common_prefixes,
            vec![
                OutputCommonPrefix {
                    prefix: "photos/".to_owned()
                },
                OutputCommonPrefix {
                    prefix: "videos/".to_owned()
                }
            ]
        );

        assert_eq!(
            output.version,
            vec![
                ListObjectVersionsOutputVersion {
                    key: "key3".to_owned(),
                    version_id: "8XECiENpj8pydEDJdd-_VRrvaGKAHOaGMNW7tg6UViI.".to_owned(),
                    is_latest: true,
                    size: 217,
                    last_modified: "2009-12-09T00:18:23.000Z".to_owned(),
                    etag: Some("\"396fefef536d5ce46c7537ecf978a360\"".to_owned()),
                },
                ListObjectVersionsOutputVersion {
                    key: "key3".to_owned(),
                    version_id: "d-d309mfjFri40QYukDozqBt3UmoQ0DBsVqmcMV15OI.".to_owned(),
                    is_latest: false,
                    size: 217,
                    last_modified: "2009-12-09T00:18:08.000Z".to_owned(),
                    etag: Some("\"396fefef536d5ce46c7537ecf978a360\"".to_owned()),
                }
            ]
        );

        assert_eq!(
            output.delete_marker,
            vec![ListObjectVersionsOutputDeleteMarker {
                key: "my-third-image.jpg".to_owned(),
                version_id: "03jpff543dhffds434rfdsFDN943fdsFkdmqnh892".to_owned(),
                is_latest: true,
                last_modified: "2009-10-15T17:50:30.000Z".to_owned(),
            },]
        );
    }
}

/// S3Error is the error returned by s3 service.
#[derive(Default, Debug, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "PascalCase")]
pub struct S3Error {
    pub code: String,
    pub message: String,
    pub resource: String,
    pub request_id: String,
}

#[derive(Clone, Copy, Debug)]
pub struct ErrorContext {
    service_operation: ServiceOperation,
    caller_condition: bool,
    source_if_match: bool,
    redact_message: bool,
}

impl ErrorContext {
    pub const fn new(service_operation: ServiceOperation) -> Self {
        Self {
            service_operation,
            caller_condition: false,
            source_if_match: false,
            redact_message: false,
        }
    }

    pub fn for_list(operation: ServiceOperation, cursor: &str) -> Self {
        Self {
            redact_message: !cursor.is_empty(),
            ..Self::new(operation)
        }
    }

    pub const fn with_caller_condition(mut self, caller_condition: bool) -> Self {
        self.caller_condition = caller_condition;
        self
    }

    pub const fn with_source_if_match(mut self, source_if_match: bool) -> Self {
        self.source_if_match = source_if_match;
        self
    }
}

pub(crate) fn deserialize_xml<T: serde::de::DeserializeOwned>(body: &Buffer) -> Result<T> {
    let bytes = body.to_bytes();
    let xml = std::str::from_utf8(&bytes)
        .map_err(|e| Error::new(ErrorKind::Unexpected, "deserialize xml").set_source(e))?;
    de::from_str(xml)
        .map_err(|e| Error::new(ErrorKind::Unexpected, "deserialize xml").set_source(e))
}

/// Error codes that object requests can return, from the AWS documentation and
/// the compatible services handled in [`parse_s3_error_code`].
///
/// <https://docs.aws.amazon.com/AmazonS3/latest/API/API_Error.html>
const KNOWN_S3_ERROR_CODES: &[&str] = &[
    "412 Precondition Failed",
    "AccessDenied",
    "AccountProblem",
    "AllAccessDisabled",
    "AuthorizationHeaderMalformed",
    "BadDigest",
    "ConditionalRequestConflict",
    "EntityTooLarge",
    "EntityTooSmall",
    "ExceedAccountQPSLimit",
    "ExceedAccountRateLimit",
    "ExceedBucketQPSLimit",
    "ExceedBucketRateLimit",
    "ExpiredToken",
    "IncompleteBody",
    "InternalError",
    "InvalidAccessKeyId",
    "InvalidArgument",
    "InvalidBucketName",
    "InvalidBucketState",
    "InvalidDigest",
    "InvalidEncryptionAlgorithmError",
    "InvalidObjectState",
    "InvalidPart",
    "InvalidPartOrder",
    "InvalidPayer",
    "InvalidRange",
    "InvalidRequest",
    "InvalidSecurity",
    "InvalidToken",
    "InvalidURI",
    "KeyTooLongError",
    "MalformedXML",
    "MaxMessageLengthExceeded",
    "MethodNotAllowed",
    "MissingContentLength",
    "MissingRequestBodyError",
    "MissingSecurityHeader",
    "NoSuchBucket",
    "NoSuchKey",
    "NoSuchUpload",
    "NoSuchVersion",
    "NotImplemented",
    "NotSignedUp",
    "OperationAborted",
    "PermanentRedirect",
    "PreconditionFailed",
    "Redirect",
    "RequestTimeTooSkewed",
    "RequestTimeout",
    "ServiceUnavailable",
    "SignatureDoesNotMatch",
    "SlowDown",
    "TemporaryRedirect",
    "TokenRefreshRequired",
    "TooManyRequests",
    "UnexpectedContent",
    "XAmzContentChecksumMismatch",
];

/// Returns the static copy of a known error code, never text from the response.
fn known_s3_error_code(code: &str) -> Option<&'static str> {
    KNOWN_S3_ERROR_CODES
        .iter()
        .copied()
        .find(|known| *known == code)
}

/// Parse error response into Error.
pub fn parse_error(ctx: ErrorContext, resp: Response<Buffer>) -> Error {
    let (parts, body) = resp.into_parts();

    let (mut kind, mut retryable) = match parts.status.as_u16() {
        // Some S3-compatible services answer a missing or invalid credential
        // with 401 instead of 403; both mean the request was not authorized.
        401 | 403 => (ErrorKind::PermissionDenied, false),
        404 => (ErrorKind::NotFound, false),
        304 | 412 if ctx.caller_condition => (ErrorKind::ConditionNotMatch, false),
        // Service like R2 could return 499 error with a message like:
        // Client Disconnect, we should retry it.
        499 => (ErrorKind::Unexpected, true),
        500 | 502 | 503 | 504 => (ErrorKind::Unexpected, true),
        429 => (ErrorKind::RateLimited, true),
        _ => (ErrorKind::Unexpected, false),
    };

    let bytes = body.to_bytes();
    let (message, s3_err) = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|xml| de::from_str::<S3Error>(xml).ok())
        .map(|s3_err| (format!("{s3_err:?}"), Some(s3_err)))
        .unwrap_or_else(|| (String::from_utf8_lossy(&bytes).into_owned(), None));

    if let Some(s3_err) = &s3_err
        && !s3_err.code.is_empty()
    {
        if let Some(classification) = parse_s3_error_code(ctx, s3_err.code.as_str()) {
            (kind, retryable) = classification;
        } else if matches!(parts.status.as_u16(), 409 | 412) {
            (kind, retryable) = (ErrorKind::Unexpected, false);
        }
    }

    let message = match ctx.service_operation.0 {
        // This request fails before an upload ID exists, so an S3 error is safe to show.
        "CreateMultipartUpload"
            if s3_err
                .as_ref()
                .is_some_and(|s3_err| !s3_err.code.is_empty()) =>
        {
            message
        }
        // Errors can echo the upload ID in any field, so only a known code is shown.
        "CreateMultipartUpload"
        | "UploadPart"
        | "UploadPartCopy"
        | "CompleteMultipartUpload"
        | "AbortMultipartUpload" => s3_err
            .as_ref()
            .and_then(|s3_err| known_s3_error_code(&s3_err.code))
            .unwrap_or("S3 multipart request failed")
            .to_owned(),
        // Listing errors may echo cursor values in XML or in a non-XML body.
        _ if ctx.redact_message => "S3 listing failed".to_owned(),
        _ => message,
    };
    let mut err =
        Error::new(kind, message).with_context("service_operation", ctx.service_operation.0);

    err = with_error_response_context(err, parts);

    if retryable {
        err = err.set_temporary();
    }

    err
}

/// Returns the `Error kind` of this code and whether the error is retryable.
/// All possible error code: <https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html#ErrorCodeList>
pub fn parse_s3_error_code(ctx: ErrorContext, code: &str) -> Option<(ErrorKind, bool)> {
    match code {
        // > The specified bucket does not exist.
        //
        // Although the status code is 404, NoSuchBucket is
        // a config invalid error, and it's not retryable from OpenDAL.
        "NoSuchBucket" => Some((ErrorKind::ConfigInvalid, false)),
        "NoSuchKey" => Some((ErrorKind::NotFound, false)),
        // During completion the missing session must not be mistaken for a missing target under if_match.
        "NoSuchUpload" if ctx.service_operation == ServiceOperation("CompleteMultipartUpload") => {
            Some((ErrorKind::Unexpected, false))
        }
        // > Your socket connection to the server was not read from
        // > or written to within the timeout period."
        //
        // It's Ok for us to retry it again.
        "RequestTimeout" => Some((ErrorKind::Unexpected, true)),
        // > An internal error occurred. Try again.
        "InternalError" => Some((ErrorKind::Unexpected, true)),
        // > A conflicting conditional operation is currently in progress
        // > against this resource. Try again.
        "OperationAborted" => Some((ErrorKind::Conflict, true)),
        // > Please reduce your request rate.
        //
        // It's Ok to retry since later on the request rate may get reduced.
        "SlowDown" => Some((ErrorKind::RateLimited, true)),
        // > Service is unable to handle request.
        //
        // ServiceUnavailable is considered a retryable error because it typically
        // indicates a temporary issue with the service or server, such as high load,
        // maintenance, or an internal problem.
        "ServiceUnavailable" => Some((ErrorKind::Unexpected, true)),
        // > Too Many Requests - rate limit exceeded.
        //
        // It's Ok to retry since later on the request rate may get reduced.
        "TooManyRequests" => Some((ErrorKind::RateLimited, true)),
        // > Compatibility with Volcengine TOS
        //
        // TOS returns following error codes along with 429 status code, while both
        // of them indicate rate limit exceeded.
        // See https://www.volcengine.com/docs/6349/74874 for more details.
        "ExceedAccountQPSLimit"
        | "ExceedAccountRateLimit"
        | "ExceedBucketQPSLimit"
        | "ExceedBucketRateLimit" => Some((ErrorKind::RateLimited, true)),
        "InvalidRange" => Some((ErrorKind::RangeNotSatisfied, false)),
        // > The Content-MD5 or checksum value that you specified did not
        // > match what the server received.
        //
        // MinIO reports the same failure for `x-amz-checksum-*` headers as
        // XAmzContentChecksumMismatch.
        "BadDigest" | "XAmzContentChecksumMismatch" => Some((ErrorKind::ChecksumMismatch, false)),
        "PreconditionFailed" | "412 Precondition Failed" if ctx.caller_condition => {
            Some((ErrorKind::ConditionNotMatch, false))
        }
        "PreconditionFailed" | "412 Precondition Failed" if ctx.source_if_match => {
            Some((ErrorKind::Conflict, false))
        }
        "ConditionalRequestConflict" => Some((
            ErrorKind::Conflict,
            ctx.service_operation == ServiceOperation("PutObject"),
        )),
        _ => None,
    }
}

#[cfg(test)]
mod error_tests {
    use super::*;

    #[test]
    fn checksum_mismatch_codes() {
        for code in ["BadDigest", "XAmzContentChecksumMismatch"] {
            assert_eq!(
                parse_s3_error_code(ErrorContext::new(ServiceOperation("PutObject")), code),
                Some((ErrorKind::ChecksumMismatch, false))
            );
        }
    }

    #[test]
    fn multipart_errors_only_expose_known_codes() {
        for operation in [
            "UploadPart",
            "UploadPartCopy",
            "CompleteMultipartUpload",
            "AbortMultipartUpload",
        ] {
            for (code, message) in [
                ("AccessDenied", "AccessDenied"),
                ("BadDigest", "BadDigest"),
                ("ExpiredToken", "ExpiredToken"),
                ("InvalidAccessKeyId", "InvalidAccessKeyId"),
                ("NoSuchUpload", "NoSuchUpload"),
                ("SignatureDoesNotMatch", "SignatureDoesNotMatch"),
                ("SlowDown", "SlowDown"),
                ("XAmzContentChecksumMismatch", "XAmzContentChecksumMismatch"),
                ("BadDigest-secret", "S3 multipart request failed"),
                ("", "S3 multipart request failed"),
            ] {
                let body = format!(
                    "<Error><Code>{code}</Code><Message>secret</Message>\
                     <Resource>/key?uploadId=secret</Resource></Error>"
                );
                let resp = Response::builder()
                    .status(400)
                    .body(Buffer::from(body))
                    .unwrap();
                let err = parse_error(ErrorContext::new(ServiceOperation(operation)), resp);
                assert_eq!(err.message(), message, "{operation} {code}");
                assert_eq!(err.is_temporary(), code == "SlowDown", "{operation} {code}");
            }
        }
    }

    #[test]
    fn create_multipart_upload_errors_expose_s3_errors_but_not_raw_bodies() {
        for (body, message) in [
            (
                "<Error><Code>InvalidAccessKeyId</Code><Message>The key does not exist.</Message>\
                 <AWSAccessKeyId>secret</AWSAccessKeyId><RequestId>id</RequestId></Error>",
                r#"S3Error { code: "InvalidAccessKeyId", message: "The key does not exist.", resource: "", request_id: "id" }"#,
            ),
            ("proxy secret", "S3 multipart request failed"),
            (
                "<html><body>proxy secret</body></html>",
                "S3 multipart request failed",
            ),
        ] {
            let resp = Response::builder()
                .status(403)
                .body(Buffer::from(body))
                .unwrap();
            let err = parse_error(
                ErrorContext::new(ServiceOperation("CreateMultipartUpload")),
                resp,
            );
            assert_eq!(err.message(), message);
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
            assert!(!err.is_temporary());
        }
    }

    #[test]
    fn precondition_failed_uses_operation_context() {
        let caller_condition = ErrorContext::new(ServiceOperation("CopyObject"))
            .with_caller_condition(true)
            .with_source_if_match(true);
        assert_eq!(
            parse_s3_error_code(caller_condition, "PreconditionFailed"),
            Some((ErrorKind::ConditionNotMatch, false))
        );

        let internal_source_condition =
            ErrorContext::new(ServiceOperation("CopyObject")).with_source_if_match(true);
        assert_eq!(
            parse_s3_error_code(internal_source_condition, "PreconditionFailed"),
            Some((ErrorKind::Conflict, false))
        );

        let no_condition = ErrorContext::new(ServiceOperation("CopyObject"));
        assert_eq!(
            parse_s3_error_code(no_condition, "PreconditionFailed"),
            None
        );
    }

    #[test]
    fn non_xml_error_preserves_the_full_message_across_chunks() {
        let body = Buffer::from(vec![
            Bytes::from_static(b"proxy \xe2"),
            Bytes::from_static(b"\x80\x94 unavailable"),
        ]);
        let resp = Response::builder().status(503).body(body).unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("GetObject")), resp);
        assert_eq!(err.message(), "proxy — unavailable");
        assert!(err.is_temporary());
    }

    #[test]
    fn unauthorized_and_forbidden_are_permission_denied() {
        for status in [401, 403] {
            let resp = Response::builder()
                .status(status)
                .body(Buffer::new())
                .unwrap();
            let err = parse_error(ErrorContext::new(ServiceOperation("GetObject")), resp);
            assert_eq!(err.kind(), ErrorKind::PermissionDenied, "status {status}");
            assert!(!err.is_temporary(), "status {status}");
        }
    }

    #[test]
    fn complete_multipart_upload_no_such_upload_and_no_such_key() {
        let no_such_upload_xml = "<Error><Code>NoSuchUpload</Code><Message>The specified upload does not exist.</Message></Error>";
        let no_such_key_xml = "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>";

        for caller_condition in [false, true] {
            let complete_ctx = ErrorContext::new(ServiceOperation("CompleteMultipartUpload"))
                .with_caller_condition(caller_condition);

            assert_eq!(
                parse_s3_error_code(complete_ctx, "NoSuchUpload"),
                Some((ErrorKind::Unexpected, false)),
                "caller_condition {caller_condition}"
            );
            for status in [404, 200] {
                let resp = Response::builder()
                    .status(status)
                    .body(Buffer::from(no_such_upload_xml))
                    .unwrap();
                let err = parse_error(complete_ctx, resp);
                assert_eq!(
                    err.kind(),
                    ErrorKind::Unexpected,
                    "status {status}, caller_condition {caller_condition}"
                );
                assert!(
                    !err.is_temporary(),
                    "status {status}, caller_condition {caller_condition}"
                );
            }

            assert_eq!(
                parse_s3_error_code(complete_ctx, "NoSuchKey"),
                Some((ErrorKind::NotFound, false)),
                "caller_condition {caller_condition}"
            );
            for status in [404, 200] {
                let resp = Response::builder()
                    .status(status)
                    .body(Buffer::from(no_such_key_xml))
                    .unwrap();
                let err = parse_error(complete_ctx, resp);
                assert_eq!(
                    err.kind(),
                    ErrorKind::NotFound,
                    "status {status}, caller_condition {caller_condition}"
                );
                assert!(
                    !err.is_temporary(),
                    "status {status}, caller_condition {caller_condition}"
                );
            }
        }

        for operation in ["UploadPart", "UploadPartCopy", "AbortMultipartUpload"] {
            let ctx = ErrorContext::new(ServiceOperation(operation));
            assert_eq!(
                parse_s3_error_code(ctx, "NoSuchUpload"),
                None,
                "{operation} must leave NoSuchUpload unclassified"
            );
            let resp = Response::builder()
                .status(404)
                .body(Buffer::from(no_such_upload_xml))
                .unwrap();
            let err = parse_error(ctx, resp);
            assert_eq!(err.kind(), ErrorKind::NotFound, "{operation}");
            assert!(!err.is_temporary(), "{operation}");
        }
    }

    #[test]
    fn deserialize_xml_handles_segmented_utf8_bom_and_invalid_utf8() {
        // Split the 3-byte UTF-8 euro sign (0xE2, 0x82, 0xAC) across chunks.
        let segmented = Buffer::from(vec![
            Bytes::from_static(
                b"<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult><UploadId>up-\xe2",
            ),
            Bytes::from_static(b"\x82\xac-id</UploadId></InitiateMultipartUploadResult>"),
        ]);
        let out: InitiateMultipartUploadResult =
            deserialize_xml(&segmented).expect("segmented UTF-8 XML must deserialize");
        assert_eq!(out.upload_id, "up-\u{20ac}-id");

        // Leading UTF-8 BOM must be accepted by SliceReader just like IoReader.
        let with_bom = Buffer::from(
            "\u{feff}<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult><UploadId>bom-id</UploadId></InitiateMultipartUploadResult>",
        );
        let out: InitiateMultipartUploadResult =
            deserialize_xml(&with_bom).expect("UTF-8 BOM XML must deserialize");
        assert_eq!(out.upload_id, "bom-id");

        // Invalid UTF-8 bytes fail with Unexpected ("deserialize xml") and preserve source error.
        let invalid = Buffer::from(Bytes::from_static(
            b"<InitiateMultipartUploadResult><UploadId>\xff\xfe</UploadId></InitiateMultipartUploadResult>",
        ));
        let err = deserialize_xml::<InitiateMultipartUploadResult>(&invalid)
            .expect_err("invalid UTF-8 must fail");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert!(std::error::Error::source(&err).is_some());
    }

    #[test]
    fn parse_error_handles_segmented_xml_and_invalid_utf8() {
        let segmented_xml = Buffer::from(vec![
            Bytes::from_static(b"<Error><Code>NoSuchKey</Code><Message>missing \xe2"),
            Bytes::from_static(b"\x82\xac key</Message></Error>"),
        ]);
        let resp = Response::builder().status(404).body(segmented_xml).unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("GetObject")), resp);
        assert_eq!(err.kind(), ErrorKind::NotFound);
        assert!(!err.is_temporary());
        assert!(err.to_string().contains("missing \u{20ac} key"), "{err}");

        let invalid_utf8 = Buffer::from(Bytes::from_static(b"gateway error \xff\xfe"));
        let resp = Response::builder().status(502).body(invalid_utf8).unwrap();
        let err = parse_error(ErrorContext::new(ServiceOperation("GetObject")), resp);
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_temporary());
        assert!(err.to_string().contains("gateway error"), "{err}");
    }
}
