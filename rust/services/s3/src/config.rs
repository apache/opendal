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

use std::collections::HashMap;
use std::fmt::Debug;

use opendal_core::Configurator;
use opendal_core::OperatorUri;
use opendal_core::Result;
use opendal_core::raw::RedactedEndpoint;
use serde::Deserialize;
use serde::Serialize;

use crate::backend::S3Builder;

/// Config for Aws S3 and compatible services (including minio, digitalocean space,
/// Tencent Cloud Object Storage(COS) and so on) support.
#[derive(Default, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(default)]
#[non_exhaustive]
pub struct S3Config {
    /// S3-compatible provider. Omit for AWS, or use `custom` with an explicit endpoint and region.
    ///
    /// Regional providers: `b2`, `cos`, `exoscale`, `hetzner`, `ionos`, `obs`, `oss`,
    /// `ovhcloud`, `qingstor`, `scaleway`, `spaces`, `wasabi`.
    /// Protocol-specific providers (explicit endpoint required): `minio`, `ceph-rgw`,
    /// `garage`, `rustfs`, `seaweedfs`, `swift`.
    /// Provider credentials use direct keys, environment keys and shared profile keys only.
    /// For Cloudflare R2, Oracle Cloud Infrastructure, and Supabase Storage, use the
    /// `r2`, `oci`, and `supabase` schemes (included in `services-s3`).
    ///
    /// <!-- @group General -->
    pub provider: Option<String>,

    /// root of this backend.
    ///
    /// All operations will happen under this root.
    ///
    /// default to `/` if not set.
    ///
    /// <!-- @group General -->
    /// <!-- @default / -->
    pub root: Option<String>,
    /// bucket name of this backend.
    ///
    /// required.
    ///
    /// <!-- @group General -->
    /// <!-- @example my-bucket -->
    #[serde(alias = "aws_bucket", alias = "aws_bucket_name", alias = "bucket_name")]
    pub bucket: String,
    /// HTTP(S) base URL without a bucket, query, credentials or fragment.
    /// A provider uses this URL or its regional endpoint and ignores AWS endpoint variables.
    /// Without a provider, a bare host implies HTTPS and AWS endpoint discovery applies.
    ///
    /// <!-- @group General -->
    /// <!-- @default https://s3.amazonaws.com -->
    #[serde(
        alias = "aws_endpoint",
        alias = "aws_endpoint_url",
        alias = "endpoint_url"
    )]
    pub endpoint: Option<String>,
    /// Signing region. Providers ignore AWS region variables. For Spaces without an
    /// explicit endpoint, this selects the datacenter and requests sign in us-east-1.
    ///
    /// <!-- @group General -->
    /// <!-- @example us-east-1 -->
    #[serde(alias = "aws_region")]
    pub region: Option<String>,
    /// Fallback signing region when neither `region`, `AWS_REGION`, nor
    /// `AWS_DEFAULT_REGION` supplies one.
    ///
    /// <!-- @group General -->
    #[serde(alias = "aws_default_region")]
    pub default_region: Option<String>,

    /// AWS profile.
    ///
    /// By default, reqsign which is the default credential provider, supplies profile in order:
    /// - explicit option
    /// - `AWS_PROFILE` environment variable, from which reqsign reads profile from:
    ///    - `~/.aws/credentials` (or the path specified by `AWS_SHARED_CREDENTIALS_FILE`)
    ///    - `~/.aws/config` (or the path specified by `AWS_CONFIG_FILE`)
    /// <!-- @group Credentials -->
    /// <!-- @example development -->
    #[serde(alias = "aws_profile")]
    pub profile: Option<String>,

    /// access_key_id of this backend.
    ///
    /// - If access_key_id is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    ///
    /// <!-- @group Credentials -->
    #[serde(alias = "aws_access_key_id")]
    pub access_key_id: Option<String>,
    /// secret_access_key of this backend.
    ///
    /// - If secret_access_key is set, we will take user's input first.
    /// - If not, we will try to load it from environment.
    ///
    /// <!-- @group Credentials -->
    #[serde(alias = "aws_secret_access_key")]
    pub secret_access_key: Option<String>,
    /// session_token (aka, security token) of this backend.
    ///
    /// This token will expire after sometime, it's recommended to set session_token
    /// by hand.
    ///
    /// <!-- @group Credentials -->
    #[serde(alias = "aws_session_token", alias = "aws_token", alias = "token")]
    pub session_token: Option<String>,
    /// Relative URI for AWS container credential metadata.
    ///
    /// An explicit full endpoint takes precedence over this value. This value
    /// takes precedence over the ambient full and relative container credential
    /// URIs. OpenDAL joins it to `container_metadata_uri_override` when set,
    /// otherwise to `http://169.254.170.2`.
    ///
    /// Setting any container credential field replaces the ECS slot in the
    /// default credential chain. It does not move that slot ahead of earlier
    /// default providers.
    ///
    /// <!-- @group Credentials -->
    #[serde(alias = "aws_container_credentials_relative_uri")]
    pub container_credentials_relative_uri: Option<String>,
    /// Full URI for AWS container credential metadata.
    ///
    /// This endpoint takes precedence over the relative container credential
    /// URI and both ambient container credential URI forms. It does not change
    /// the position or priority of the default ECS credential provider.
    ///
    /// <!-- @group Credentials -->
    #[serde(
        alias = "container_credentials_full_uri",
        alias = "aws_container_credentials_full_uri"
    )]
    pub container_credentials_endpoint: Option<String>,
    /// Authorization token sent to the AWS container credential endpoint.
    ///
    /// This token takes precedence over the configured token file and the
    /// ambient direct and file token forms.
    ///
    /// <!-- @group Credentials -->
    #[serde(alias = "aws_container_authorization_token")]
    pub container_authorization_token: Option<String>,
    /// File containing the authorization token sent to the AWS container
    /// credential endpoint.
    ///
    /// This file takes precedence over both ambient token forms. The credential
    /// provider trims surrounding whitespace after reading the file.
    ///
    /// <!-- @group Credentials -->
    #[serde(alias = "aws_container_authorization_token_file")]
    pub container_authorization_token_file: Option<String>,
    /// Base URI used to resolve a relative AWS container credential URI.
    ///
    /// This override affects relative URIs only. It does not alter a configured
    /// or ambient full URI. The override alone does not select an endpoint.
    ///
    /// <!-- @group Credentials -->
    #[serde(alias = "aws_container_metadata_uri_override")]
    pub container_metadata_uri_override: Option<String>,
    /// role_arn for this backend.
    ///
    /// If `role_arn` is set, we will use already known config as source
    /// credential to assume role with `role_arn`.
    ///
    /// <!-- @group Assume role -->
    pub role_arn: Option<String>,
    /// external_id for this backend.
    ///
    /// <!-- @group Assume role -->
    pub external_id: Option<String>,
    /// role_session_name for this backend.
    ///
    /// <!-- @group Assume role -->
    pub role_session_name: Option<String>,
    /// assume_role_duration_seconds for this backend.
    ///
    /// <!-- @group Assume role -->
    pub assume_role_duration_seconds: Option<u32>,
    /// assume_role_session_tags for this backend.
    ///
    /// <!-- @group Assume role -->
    pub assume_role_session_tags: Option<HashMap<String, String>>,
    /// Disable automatic endpoint loading and ambient environment/profile
    /// credential providers.
    ///
    /// This skips endpoint environment variables and removes the static
    /// environment, shared-profile, SSO, web-identity, and external process
    /// credential slots. Region environment lookup and compute metadata
    /// credential providers, including AWS container credentials and EC2
    /// instance metadata, remain enabled.
    ///
    /// <!-- @group Credentials -->
    pub disable_config_load: bool,
    /// Disable load credential from ec2 metadata.
    ///
    /// This option is used to disable the default behavior of opendal
    /// to load credential from ec2 metadata, a.k.a., IMDSv2
    ///
    /// <!-- @group Credentials -->
    pub disable_ec2_metadata: bool,
    /// Skip signature will skip loading credentials and signing requests.
    ///
    /// <!-- @group Credentials -->
    #[serde(alias = "aws_skip_signature")]
    pub skip_signature: bool,
    /// Allow anonymous will allow opendal to send request without signing
    /// when credential is not loaded.
    ///
    /// <!-- @group Deprecated -->
    #[deprecated(
        since = "0.57.0",
        note = "Please use `skip_signature` instead of `allow_anonymous`"
    )]
    pub allow_anonymous: bool,
    /// server_side_encryption for this backend.
    ///
    /// Available values: `AES256`, `aws:kms`.
    ///
    /// <!-- @group Encryption -->
    #[serde(alias = "aws_server_side_encryption")]
    pub server_side_encryption: Option<String>,
    /// server_side_encryption_aws_kms_key_id for this backend
    ///
    /// - If `server_side_encryption` set to `aws:kms`, and `server_side_encryption_aws_kms_key_id`
    ///   is not set, S3 will use aws managed kms key to encrypt data.
    /// - If `server_side_encryption` set to `aws:kms`, and `server_side_encryption_aws_kms_key_id`
    ///   is a valid kms key id, S3 will use the provided kms key to encrypt data.
    /// - If the `server_side_encryption_aws_kms_key_id` is invalid or not found, an error will be
    ///   returned.
    /// - If `server_side_encryption` is not `aws:kms`, setting `server_side_encryption_aws_kms_key_id`
    ///   is a noop.
    ///
    /// <!-- @group Encryption -->
    #[serde(alias = "aws_sse_kms_key_id")]
    pub server_side_encryption_aws_kms_key_id: Option<String>,
    /// Control S3 Bucket Keys for SSE-KMS writes and copies.
    ///
    /// Omit this option to inherit the bucket setting. `false` disables Bucket
    /// Keys for destination objects, and `true` enables them.
    ///
    /// <!-- @group Encryption -->
    #[serde(alias = "aws_sse_bucket_key_enabled")]
    pub server_side_encryption_bucket_key_enabled: Option<bool>,
    /// server_side_encryption_customer_algorithm for this backend.
    ///
    /// Available values: `AES256`.
    ///
    /// <!-- @group Encryption -->
    pub server_side_encryption_customer_algorithm: Option<String>,
    /// server_side_encryption_customer_key for this backend.
    ///
    /// Value: BASE64-encoded key that matches algorithm specified in
    /// `server_side_encryption_customer_algorithm`.
    ///
    /// <!-- @group Encryption -->
    #[serde(alias = "aws_sse_customer_key_base64")]
    pub server_side_encryption_customer_key: Option<String>,
    /// Set server_side_encryption_customer_key_md5 for this backend.
    ///
    /// Value: MD5 digest of key specified in `server_side_encryption_customer_key`.
    ///
    /// <!-- @group Encryption -->
    pub server_side_encryption_customer_key_md5: Option<String>,
    /// Default storage class for objects created by writes and copies.
    ///
    /// Available values:
    /// - `DEEP_ARCHIVE`
    /// - `GLACIER`
    /// - `GLACIER_IR`
    /// - `INTELLIGENT_TIERING`
    /// - `ONEZONE_IA`
    /// - `EXPRESS_ONEZONE`
    /// - `OUTPOSTS`
    /// - `REDUCED_REDUNDANCY`
    /// - `STANDARD`
    /// - `STANDARD_IA`
    ///
    /// S3 compatible services don't support all of them
    ///
    /// <!-- @group Behavior -->
    pub default_storage_class: Option<String>,
    /// Use virtual-hosted addressing when true and path-style addressing when false.
    /// Omit to use the provider default or path style for generic S3.
    ///
    /// <!-- @group Behavior -->
    #[serde(
        alias = "aws_virtual_hosted_style_request",
        alias = "virtual_hosted_style_request"
    )]
    pub enable_virtual_host_style: Option<bool>,
    /// Checksum Algorithm to use when sending checksums in HTTP headers.
    /// This is necessary when writing to AWS S3 Buckets with Object Lock enabled for example.
    ///
    /// Available options:
    /// - "crc32c"
    /// - "md5"
    ///
    /// <!-- @group Behavior -->
    #[serde(alias = "aws_checksum_algorithm")]
    pub checksum_algorithm: Option<String>,
    /// OpenDAL uses List Objects V2 by default to list objects.
    /// However, some legacy services do not yet support V2.
    /// This option allows users to switch back to the older List Objects V1.
    ///
    /// <!-- @group Behavior -->
    pub disable_list_objects_v2: bool,

    /// Indicates whether the client agrees to pay for the requests made to the S3 bucket.
    ///
    /// <!-- @group Behavior -->
    #[serde(alias = "aws_request_payer", alias = "request_payer")]
    pub enable_request_payer: bool,

    /// Default ACL for new objects.
    /// Note that some s3 services like minio do not support this option.
    ///
    /// <!-- @group Behavior -->
    pub default_acl: Option<String>,
}

impl Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("S3Config");
        if self.provider.is_none() {
            debug.field("endpoint", &self.endpoint.as_deref().map(RedactedEndpoint));
        }
        debug
            .field("provider", &self.provider)
            .field("root", &self.root)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .finish_non_exhaustive()
    }
}

impl Configurator for S3Config {
    type Builder = S3Builder;

    fn from_uri(uri: &OperatorUri) -> Result<Self> {
        let mut map = uri.options().clone();

        if let Some(name) = uri.name() {
            // The URI host wins over the legacy aliases accepted by `S3Config`.
            for alias in ["aws_bucket", "aws_bucket_name", "bucket_name"] {
                map.remove(alias);
            }
            map.insert("bucket".to_string(), name.to_string());
        }

        if let Some(root) = uri.root() {
            map.insert("root".to_string(), root.to_string());
        }

        Self::from_iter(map)
    }

    fn from_iter(iter: impl IntoIterator<Item = (String, String)>) -> Result<Self> {
        let map: HashMap<_, _> = iter
            .into_iter()
            .map(|(key, value)| (key.to_ascii_lowercase(), value))
            .collect();
        // Empty optional strings normally deserialize as None. An explicit provider
        // must never fall back to AWS discovery.
        if map.get("provider").is_some_and(String::is_empty) {
            return Err(crate::preset::config_error(
                crate::S3_SCHEME,
                "provider must not be empty",
            ));
        }
        Self::deserialize(opendal_core::raw::ConfigDeserializer::new(map)).map_err(|err| {
            opendal_core::Error::new(
                opendal_core::ErrorKind::ConfigInvalid,
                "failed to deserialize config",
            )
            .set_source(err)
        })
    }

    fn into_builder(self) -> Self::Builder {
        S3Builder {
            config: self,
            credential_provider: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::iter;

    use super::*;
    use opendal_core::Configurator;
    use opendal_core::OperatorUri;

    #[test]
    fn removed_deprecated_keys_are_ignored_and_replacements_still_apply() {
        let stale = serde_json::json!({
            "bucket": "test-bucket",
            "enable_versioning": true,
            "batch_max_operations": 7,
            "delete_max_size": 9,
            "disable_stat_with_override": true,
            "disable_write_with_if_match": true,
            "enable_write_with_append": true,
            "skip_signature": true
        });
        let config: S3Config = serde_json::from_value(stale).unwrap();
        assert_eq!(config.bucket, "test-bucket");
        assert!(config.skip_signature);
        let serialized = serde_json::to_value(&config).unwrap();
        for key in [
            "enable_versioning",
            "batch_max_operations",
            "delete_max_size",
            "disable_stat_with_override",
            "disable_write_with_if_match",
            "enable_write_with_append",
        ] {
            assert!(
                serialized.get(key).is_none(),
                "stale key {key} is serialized"
            );
        }

        let uri = OperatorUri::new(
            "s3://test-bucket/path/to/root",
            vec![("skip_signature".to_string(), "true".to_string())],
        )
        .unwrap();
        let config = S3Config::from_uri(&uri).unwrap();
        assert_eq!(config.bucket, "test-bucket");
        assert!(config.skip_signature);
    }

    #[test]
    fn removed_deprecated_uri_options_are_ignored() {
        // Hostile stale-key inputs must still produce a usable config.
        let uri = OperatorUri::new(
            "s3://test-bucket/path/to/root",
            vec![
                ("enable_versioning".to_string(), "true".to_string()),
                ("batch_max_operations".to_string(), "7".to_string()),
                ("delete_max_size".to_string(), "-1".to_string()),
                ("disable_stat_with_override".to_string(), "true".to_string()),
                (
                    "disable_write_with_if_match".to_string(),
                    "true".to_string(),
                ),
                ("enable_write_with_append".to_string(), "true".to_string()),
                ("skip_signature".to_string(), "true".to_string()),
            ],
        )
        .unwrap();
        let config = S3Config::from_uri(&uri).unwrap();
        assert_eq!(config.bucket, "test-bucket");
        assert!(config.skip_signature);
        let serialized = serde_json::to_value(&config).unwrap();
        for key in [
            "enable_versioning",
            "batch_max_operations",
            "delete_max_size",
            "disable_stat_with_override",
            "disable_write_with_if_match",
            "enable_write_with_append",
        ] {
            assert!(
                serialized.get(key).is_none(),
                "stale key {key} is serialized"
            );
        }
    }

    #[test]
    fn removed_deprecated_options_are_ignored_by_configurator() {
        // `Operator::from_iter` delegates to `B::Config::from_iter`; exercise that
        // entry point with stale keys and hostile values before building anything.
        let config = S3Config::from_iter(vec![
            ("bucket".to_string(), "test-bucket".to_string()),
            ("ENABLE_VERSIONING".to_string(), "true".to_string()),
            (
                "batch_max_operations".to_string(),
                "not-a-number".to_string(),
            ),
            ("delete_max_size".to_string(), "-1".to_string()),
            ("disable_stat_with_override".to_string(), "true".to_string()),
            (
                "disable_write_with_if_match".to_string(),
                "true".to_string(),
            ),
            ("enable_write_with_append".to_string(), "true".to_string()),
            ("skip_signature".to_string(), "true".to_string()),
        ])
        .unwrap();
        assert_eq!(config.bucket, "test-bucket");
        assert!(config.skip_signature);
        let serialized = serde_json::to_value(&config).unwrap();
        for key in [
            "enable_versioning",
            "batch_max_operations",
            "delete_max_size",
            "disable_stat_with_override",
            "disable_write_with_if_match",
            "enable_write_with_append",
        ] {
            assert!(
                serialized.get(key).is_none(),
                "stale key {key} is serialized"
            );
        }
    }

    #[test]
    fn removed_options_do_not_change_capabilities() {
        // `Operator::from_iter` delegates to `B::Config::from_iter`, so this builds
        // the real backend from a config map that still carries the removed keys.
        let op = opendal_core::Operator::from_iter::<S3Builder>(vec![
            ("bucket".to_string(), "test-bucket".to_string()),
            ("region".to_string(), "us-east-1".to_string()),
            ("skip_signature".to_string(), "true".to_string()),
            ("enable_versioning".to_string(), "true".to_string()),
            ("batch_max_operations".to_string(), "1".to_string()),
            ("delete_max_size".to_string(), "1".to_string()),
            ("disable_stat_with_override".to_string(), "true".to_string()),
            (
                "disable_write_with_if_match".to_string(),
                "true".to_string(),
            ),
            ("enable_write_with_append".to_string(), "true".to_string()),
        ])
        .unwrap();
        let capability = op.info().capability();
        assert!(capability.write_can_append());
        assert!(capability.write_with_if_match());
        assert!(capability.stat_with_if_match());
        assert_eq!(capability.delete_max_size(), Some(1000));
    }

    #[test]
    fn test_s3_config_original_field_names() {
        let json = r#"{
            "bucket": "test-bucket",
            "access_key_id": "test-key",
            "secret_access_key": "test-secret",
            "region": "us-west-2",
            "endpoint": "https://s3.amazonaws.com",
            "profile": "development",
            "session_token": "test-token"
        }"#;

        let config: S3Config = serde_json::from_str(json).unwrap();
        assert_eq!(config.bucket, "test-bucket");
        assert_eq!(config.access_key_id, Some("test-key".to_string()));
        assert_eq!(config.secret_access_key, Some("test-secret".to_string()));
        assert_eq!(config.region, Some("us-west-2".to_string()));
        assert_eq!(
            config.endpoint,
            Some("https://s3.amazonaws.com".to_string())
        );
        assert_eq!(config.profile, Some("development".to_string()));
        assert_eq!(config.session_token, Some("test-token".to_string()));
    }

    #[test]
    fn test_s3_config_aws_prefixed_aliases() {
        let json = r#"{
            "aws_bucket": "test-bucket",
            "aws_access_key_id": "test-key",
            "aws_secret_access_key": "test-secret",
            "aws_region": "us-west-2",
            "aws_endpoint": "https://s3.amazonaws.com",
            "aws_profile": "staging",
            "aws_session_token": "test-token"
        }"#;

        let config: S3Config = serde_json::from_str(json).unwrap();
        assert_eq!(config.bucket, "test-bucket");
        assert_eq!(config.access_key_id, Some("test-key".to_string()));
        assert_eq!(config.secret_access_key, Some("test-secret".to_string()));
        assert_eq!(config.region, Some("us-west-2".to_string()));
        assert_eq!(
            config.endpoint,
            Some("https://s3.amazonaws.com".to_string())
        );
        assert_eq!(config.profile, Some("staging".to_string()));
        assert_eq!(config.session_token, Some("test-token".to_string()));
    }

    #[test]
    fn test_s3_config_additional_aliases() {
        let json = r#"{
            "bucket_name": "test-bucket",
            "token": "test-token",
            "endpoint_url": "https://s3.amazonaws.com",
            "virtual_hosted_style_request": true,
            "aws_checksum_algorithm": "crc32c",
            "request_payer": true
        }"#;

        let config: S3Config = serde_json::from_str(json).unwrap();
        assert_eq!(config.bucket, "test-bucket");
        assert_eq!(config.session_token, Some("test-token".to_string()));
        assert_eq!(
            config.endpoint,
            Some("https://s3.amazonaws.com".to_string())
        );
        assert_eq!(config.enable_virtual_host_style, Some(true));
        assert_eq!(config.checksum_algorithm, Some("crc32c".to_string()));
        assert!(config.enable_request_payer);
    }

    #[test]
    fn test_s3_config_encryption_aliases() {
        let json = r#"{
            "bucket": "test-bucket",
            "aws_server_side_encryption": "aws:kms",
            "aws_sse_kms_key_id": "test-kms-key",
            "aws_sse_customer_key_base64": "dGVzdC1jdXN0b21lci1rZXk="
        }"#;

        let config: S3Config = serde_json::from_str(json).unwrap();
        assert_eq!(config.bucket, "test-bucket");
        assert_eq!(config.server_side_encryption, Some("aws:kms".to_string()));
        assert_eq!(
            config.server_side_encryption_aws_kms_key_id,
            Some("test-kms-key".to_string())
        );
        assert_eq!(
            config.server_side_encryption_customer_key,
            Some("dGVzdC1jdXN0b21lci1rZXk=".to_string())
        );
    }

    #[test]
    fn from_uri_extracts_bucket_and_root() {
        let uri = OperatorUri::new("s3://example-bucket/path/to/root", iter::empty()).unwrap();
        let cfg = S3Config::from_uri(&uri).unwrap();
        assert_eq!(cfg.bucket, "example-bucket");
        assert_eq!(cfg.root.as_deref(), Some("path/to/root"));
    }

    #[test]
    fn from_uri_bucket_alias_does_not_clash_with_host() {
        for key in ["aws_bucket", "aws_bucket_name", "bucket_name"] {
            let uri = OperatorUri::new(
                "s3://example-bucket/root",
                vec![(key.to_string(), "legacy".to_string())],
            )
            .unwrap();
            let cfg = S3Config::from_uri(&uri).unwrap();
            assert_eq!(cfg.bucket, "example-bucket", "{key}");
        }
    }

    #[test]
    fn from_uri_extracts_endpoint() {
        let uri = OperatorUri::new(
            "s3://example-bucket/path/to/root?provider=minio&enable_virtual_host_style=false&endpoint=https%3A%2F%2Fcustom-s3-endpoint.com",
            iter::empty(),
        )
        .unwrap();
        let cfg = S3Config::from_uri(&uri).unwrap();
        assert_eq!(cfg.bucket, "example-bucket");
        assert_eq!(cfg.root.as_deref(), Some("path/to/root"));
        assert_eq!(
            cfg.endpoint.as_deref(),
            Some("https://custom-s3-endpoint.com")
        );
        assert_eq!(cfg.provider.as_deref(), Some("minio"));
        assert_eq!(cfg.enable_virtual_host_style, Some(false));
    }

    fn assert_container_credentials(config: &S3Config) {
        assert_eq!(
            config.container_credentials_relative_uri.as_deref(),
            Some("/relative/credentials")
        );
        assert_eq!(
            config.container_credentials_endpoint.as_deref(),
            Some("http://127.0.0.1:8080/credentials")
        );
        assert_eq!(
            config.container_authorization_token.as_deref(),
            Some("direct-token")
        );
        assert_eq!(
            config.container_authorization_token_file.as_deref(),
            Some("/run/secrets/container-token")
        );
        assert_eq!(
            config.container_metadata_uri_override.as_deref(),
            Some("http://127.0.0.1:8080")
        );
    }

    #[test]
    fn test_s3_config_container_credentials_names() {
        let canonical: S3Config = serde_json::from_str(
            r#"{
                "bucket": "test-bucket",
                "container_credentials_relative_uri": "/relative/credentials",
                "container_credentials_endpoint": "http://127.0.0.1:8080/credentials",
                "container_authorization_token": "direct-token",
                "container_authorization_token_file": "/run/secrets/container-token",
                "container_metadata_uri_override": "http://127.0.0.1:8080"
            }"#,
        )
        .unwrap();
        assert_container_credentials(&canonical);

        let aws_aliases: S3Config = serde_json::from_str(
            r#"{
                "bucket": "test-bucket",
                "aws_container_credentials_relative_uri": "/relative/credentials",
                "aws_container_credentials_full_uri": "http://127.0.0.1:8080/credentials",
                "aws_container_authorization_token": "direct-token",
                "aws_container_authorization_token_file": "/run/secrets/container-token",
                "aws_container_metadata_uri_override": "http://127.0.0.1:8080"
            }"#,
        )
        .unwrap();
        assert_container_credentials(&aws_aliases);
    }

    #[test]
    fn test_s3_config_container_credentials_full_uri_alias() {
        let config: S3Config = serde_json::from_str(
            r#"{
                "bucket": "test-bucket",
                "container_credentials_full_uri": "http://127.0.0.1:8080/credentials"
            }"#,
        )
        .unwrap();

        assert_eq!(
            config.container_credentials_endpoint.as_deref(),
            Some("http://127.0.0.1:8080/credentials")
        );
    }

    #[test]
    fn test_s3_config_does_not_map_ec2_metadata_aliases() {
        for alias in ["aws_metadata_endpoint", "metadata_endpoint"] {
            let json = format!(r#"{{"bucket":"test-bucket","{alias}":"http://127.0.0.1:1338"}}"#);
            let config: S3Config = serde_json::from_str(&json).unwrap();

            assert_eq!(config.container_metadata_uri_override, None, "{alias}");
        }
    }

    #[test]
    fn from_uri_extracts_container_credentials() {
        let uri = OperatorUri::new(
            concat!(
                "s3://example-bucket/root?",
                "container_credentials_relative_uri=%2Frelative%2Fcredentials",
                "&container_credentials_full_uri=",
                "http%3A%2F%2F127.0.0.1%3A8080%2Fcredentials",
                "&aws_container_authorization_token=direct-token",
                "&aws_container_authorization_token_file=%2Frun%2Fsecrets%2Fcontainer-token",
                "&aws_container_metadata_uri_override=http%3A%2F%2F127.0.0.1%3A8080"
            ),
            iter::empty(),
        )
        .unwrap();
        let config = S3Config::from_uri(&uri).unwrap();

        assert_container_credentials(&config);
    }

    #[test]
    fn test_s3_config_and_builder_debug_omit_container_secrets() {
        let config: S3Config = serde_json::from_str(
            r#"{
                "bucket": "test-bucket",
                "provider": "minio",
                "endpoint": "https://private-endpoint.example.test?token=endpoint-token",
                "access_key_id": "direct-access",
                "secret_access_key": "direct-secret",
                "session_token": "direct-token",
                "container_credentials_endpoint": "http://metadata.example/container-secret-endpoint",
                "container_authorization_token": "configured-container-token",
                "container_authorization_token_file": "/run/secrets/container-secret-token"
            }"#,
        )
        .unwrap();

        let config_debug = format!("{config:?}");
        let builder_debug = format!("{:?}", config.clone().into_builder());
        for debug in [&config_debug, &builder_debug] {
            for secret in [
                "direct-access",
                "direct-secret",
                "direct-token",
                "private-endpoint",
                "endpoint-token",
            ] {
                assert!(!debug.contains(secret));
            }
            assert!(!debug.contains("container-secret-endpoint"));
            assert!(!debug.contains("configured-container-token"));
            assert!(!debug.contains("container-secret-token"));
        }
    }
}
