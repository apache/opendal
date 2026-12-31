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

use opendal_core::Configurator;
use opendal_core::Error;
use opendal_core::ErrorKind;
use opendal_core::OperatorUri;
use opendal_core::Result;
use opendal_core::raw::{format_http_endpoint, parse_http_endpoint, percent_encode_path};
use reqsign_aws_v4::Credential;
use reqsign_aws_v4::EnvCredentialProvider;
use reqsign_aws_v4::ProfileCredentialProvider;
use reqsign_aws_v4::StaticCredentialProvider;
use reqsign_core::ProvideCredentialChain;

use crate::backend::S3Backend;
use crate::backend::S3Builder;
use crate::config::S3Config;

pub(crate) fn from_uri<C: Configurator>(uri: &OperatorUri) -> Result<C> {
    let mut map = uri.options().clone();

    if let Some(name) = uri.name() {
        map.insert("bucket".to_string(), name.to_string());
    }

    if let Some(root) = uri.root() {
        map.insert("root".to_string(), root.to_string());
    }

    C::from_iter(map)
}

pub(crate) fn config_error(service: &'static str, message: &'static str) -> Error {
    Error::new(ErrorKind::ConfigInvalid, message)
        .with_operation("Builder::build")
        .with_context("service", service)
}

pub(crate) fn validate_required(
    value: &str,
    service: &'static str,
    message: &'static str,
) -> Result<()> {
    if value.trim().is_empty() {
        return Err(config_error(service, message));
    }
    Ok(())
}

pub(crate) fn validate_optional(
    value: Option<&str>,
    service: &'static str,
    message: &'static str,
) -> Result<()> {
    if value.is_some_and(|value| value.trim().is_empty()) {
        return Err(config_error(service, message));
    }
    Ok(())
}

pub(crate) fn credential_chain(
    config: &S3Config,
    service: &'static str,
) -> Result<ProvideCredentialChain<Credential>> {
    let access_key_id = config.access_key_id.as_deref();
    let secret_access_key = config.secret_access_key.as_deref();
    let session_token = config.session_token.as_deref();
    validate_optional(
        access_key_id,
        service,
        "access_key_id must not be empty when set",
    )?;
    validate_optional(
        secret_access_key,
        service,
        "secret_access_key must not be empty when set",
    )?;
    validate_optional(
        session_token,
        service,
        "session_token must not be empty when set",
    )?;

    let mut chain = ProvideCredentialChain::new();
    match (access_key_id, secret_access_key, session_token) {
        (Some(access_key_id), Some(secret_access_key), session_token) => {
            let mut provider = StaticCredentialProvider::new(access_key_id, secret_access_key);
            if let Some(session_token) = session_token {
                provider = provider.with_session_token(session_token);
            }
            chain = chain.push(provider);
        }
        (None, None, None) if config.disable_config_load && !config.skip_signature => {
            return Err(config_error(
                service,
                "access_key_id and secret_access_key are required when disable_config_load is true",
            ));
        }
        (None, None, None) => {}
        _ => {
            return Err(config_error(
                service,
                "access_key_id and secret_access_key must be provided together; session_token requires both",
            ));
        }
    }

    if !config.disable_config_load {
        chain = chain
            .push(EnvCredentialProvider::new())
            .push(ProfileCredentialProvider::new());
    }
    Ok(chain)
}

pub(crate) fn dns_label<'a>(
    value: &'a str,
    scheme: &'static str,
    field: &'static str,
) -> Result<&'a str> {
    let value_bytes = value.as_bytes();
    if value_bytes.len() <= 63
        && value_bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && value_bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && value_bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
    {
        return Ok(value);
    }
    Err(config_error(scheme, "expected a lowercase DNS label").with_context("field", field))
}

pub(crate) struct Connection {
    pub(crate) endpoint: String,
    pub(crate) region: String,
    pub(crate) virtual_host_style: bool,
}

impl Connection {
    pub(crate) fn for_provider(provider: &str, config: &S3Config) -> Result<Self> {
        let service = crate::S3_SCHEME;
        let (default_region, virtual_host_style) = match provider {
            "minio" => ("auto", false),
            "ceph-rgw" | "rustfs" | "seaweedfs" | "swift" => ("us-east-1", false),
            "cos" | "obs" | "oss" | "ovhcloud" | "hetzner" | "spaces" => ("", true),
            "b2" | "exoscale" | "ionos" | "qingstor" | "scaleway" | "wasabi" | "garage"
            | "custom" => ("", false),
            _ => return Err(config_error(service, "unknown S3 provider")),
        };
        if config.role_arn.is_some()
            || config.profile.is_some()
            || config.default_region.is_some()
            || config.external_id.is_some()
            || config.role_session_name.is_some()
            || config.assume_role_duration_seconds.is_some()
            || config.assume_role_session_tags.is_some()
            || config.container_credentials_relative_uri.is_some()
            || config.container_credentials_endpoint.is_some()
            || config.container_authorization_token.is_some()
            || config.container_authorization_token_file.is_some()
            || config.container_metadata_uri_override.is_some()
        {
            return Err(config_error(
                service,
                "AWS profile, default_region, role_arn and container options cannot be used with an S3 provider",
            ));
        }
        if config.skip_signature
            && (config.access_key_id.is_some()
                || config.secret_access_key.is_some()
                || config.session_token.is_some())
        {
            return Err(config_error(
                service,
                "skip_signature cannot be combined with direct credentials",
            ));
        }
        if provider == "cos"
            && !config.bucket.rsplit_once('-').is_some_and(|(name, appid)| {
                !name.is_empty()
                    && !appid.is_empty()
                    && appid.bytes().all(|byte| byte.is_ascii_digit())
            })
        {
            return Err(config_error(
                service,
                "bucket must include its numeric APPID suffix",
            ));
        }
        let region = config.region.as_deref().unwrap_or(default_region);
        validate_required(region, service, "region must not be empty")?;
        let endpoint = if let Some(endpoint) = &config.endpoint {
            endpoint.clone()
        } else {
            let region = dns_label(region, service, "region")?;
            match provider {
                "b2" => format!("https://s3.{region}.backblazeb2.com"),
                "cos" => format!("https://cos.{region}.myqcloud.com"),
                "exoscale" => format!("https://sos-{region}.exo.io"),
                "hetzner" => format!("https://{region}.your-objectstorage.com"),
                "ionos" => {
                    let location = match region {
                        "de" => "eu-central-1",
                        "eu-central-2" | "eu-central-3" | "eu-central-4" | "eu-south-2"
                        | "us-central-1" => region,
                        _ => {
                            return Err(config_error(
                                service,
                                "region has no documented default endpoint; set endpoint explicitly",
                            ));
                        }
                    };
                    format!("https://s3.{location}.ionoscloud.com")
                }
                "obs" => format!("https://obs.{region}.myhuaweicloud.com"),
                "oss" => format!("https://s3.oss-{region}.aliyuncs.com"),
                "ovhcloud" => format!("https://s3.{region}.io.cloud.ovh.net"),
                "qingstor" => format!("https://s3.{region}.qsstor.com"),
                "scaleway" => format!("https://s3.{region}.scw.cloud"),
                "spaces" => format!("https://{region}.digitaloceanspaces.com"),
                "wasabi" => match region {
                    "us-east-1" | "us-east-2" | "us-central-1" | "us-west-1" | "us-west-2"
                    | "ca-central-1" | "eu-central-1" | "eu-central-2" | "eu-west-1"
                    | "eu-west-2" | "eu-west-3" | "eu-south-1" | "ap-northeast-1"
                    | "ap-northeast-2" | "ap-southeast-1" | "ap-southeast-2" => {
                        format!("https://s3.{region}.wasabisys.com")
                    }
                    _ => {
                        return Err(config_error(
                            service,
                            "region has no documented default endpoint; set endpoint explicitly",
                        ));
                    }
                },
                _ => {
                    return Err(config_error(
                        service,
                        "endpoint is required for this provider",
                    ));
                }
            }
        };
        Ok(Self {
            endpoint,
            // Spaces signs requests to a derived datacenter endpoint in us-east-1.
            region: if provider == "spaces" && config.endpoint.is_none() {
                "us-east-1"
            } else {
                region
            }
            .to_owned(),
            virtual_host_style: config
                .enable_virtual_host_style
                .unwrap_or(virtual_host_style),
        })
    }

    pub(crate) fn build(self, mut builder: S3Builder, scheme: &'static str) -> Result<S3Backend> {
        let config = &mut builder.config;
        validate_required(&config.bucket, scheme, "bucket must not be empty")?;
        validate_required(&self.region, scheme, "region must not be empty")?;
        if builder.credential_provider.is_none() {
            builder.credential_provider =
                Some(std::sync::Arc::new(credential_chain(config, scheme)?));
        }

        let invalid_endpoint = || {
            config_error(
                scheme,
                "endpoint must be an HTTP(S) base URL without credentials, a query, or a fragment",
            )
        };
        let endpoint = parse_http_endpoint(&self.endpoint, None).map_err(|_| invalid_endpoint())?;

        // Preset endpoints are base URLs. The first host label can be a location
        // or namespace that happens to match the bucket name.
        let endpoint = if self.virtual_host_style {
            let host = endpoint.host().unwrap();
            if host.starts_with('[') || host.parse::<std::net::Ipv4Addr>().is_ok() {
                return Err(config_error(
                    scheme,
                    "virtual-hosted-style requests require a DNS endpoint",
                ));
            };
            let bucket = dns_label(&config.bucket, scheme, "bucket")?;
            format!(
                "{}://{bucket}.{}{}",
                endpoint.scheme_str().unwrap(),
                endpoint.authority().unwrap(),
                endpoint.path().trim_end_matches('/')
            )
        } else {
            if matches!(config.bucket.as_str(), "." | "..") {
                return Err(config_error(scheme, "bucket cannot be a dot segment"));
            }
            let bucket = percent_encode_path(&config.bucket).replace('/', "%2F");
            format!("{}/{bucket}", format_http_endpoint(&endpoint))
        };

        config.region = Some(self.region);
        config.enable_virtual_host_style = Some(self.virtual_host_style);
        builder.build_backend(scheme, Some(endpoint))
    }
}

// Each config declares its own fields and resolves its own connection. The
// builder and registry implement the same OpenDAL contracts for every preset.
macro_rules! provider_preset {
    (
        $config:ident, $builder:ident, $scheme:ident = $name:literal, $register:ident, $guide:literal;
        required { $( $required:ident : $required_doc:literal ),+ $(,)? }
        optional { $( $optional:ident : $optional_doc:literal ),+ $(,)? }
        flags { $( $flag:ident : $flag_doc:literal ),* $(,)? }
        $( token: $session_token:ident; )?
    ) => {
        #[doc = concat!("URI scheme for the `", $name, "` preset.")]
        pub const $scheme: &str = $name;

        #[doc = concat!("Register the `", $name, "` URI scheme with an operator registry.")]
        pub fn $register(registry: &opendal_core::OperatorRegistry) {
            registry.register::<$builder>($scheme);
        }

        #[doc = include_str!($guide)]
        #[derive(Debug, Default)]
        pub struct $builder {
            config: $config,
        }

        impl $builder {
            $(
                #[doc = $required_doc]
                pub fn $required(mut self, value: &str) -> Self {
                    self.config.$required = value.to_owned();
                    self
                }
            )+
            $(
                #[doc = $optional_doc]
                pub fn $optional(mut self, value: &str) -> Self {
                    self.config.$optional = Some(value.to_owned());
                    self
                }
            )+
            $(
                #[doc = $flag_doc]
                pub fn $flag(mut self, value: bool) -> Self {
                    self.config.$flag = Some(value);
                    self
                }
            )*

            /// Disable loading credentials from AWS environment variables and shared profile files.
            ///
            /// Set both [`Self::access_key_id`] and [`Self::secret_access_key`] when enabled.
            pub fn disable_config_load(mut self) -> Self {
                self.config.disable_config_load = true;
                self
            }
        }

        impl opendal_core::Builder for $builder {
            type Config = $config;

            fn build(self) -> opendal_core::Result<impl opendal_core::raw::Service> {
                let connection = self.config.connection()?;
                let config = crate::config::S3Config {
                    root: self.config.root.into(),
                    bucket: self.config.bucket,
                    access_key_id: self.config.access_key_id,
                    secret_access_key: self.config.secret_access_key,
                    $( session_token: self.config.$session_token, )?
                    disable_config_load: self.config.disable_config_load,
                    ..Default::default()
                };
                connection.build(opendal_core::Configurator::into_builder(config), $scheme)
            }
        }

        impl opendal_core::Configurator for $config {
            type Builder = $builder;

            fn from_uri(uri: &opendal_core::OperatorUri) -> opendal_core::Result<Self> {
                $crate::preset::from_uri(uri)
            }

            fn into_builder(self) -> Self::Builder {
                $builder { config: self }
            }
        }

        impl std::fmt::Debug for $config {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter
                    .debug_struct(stringify!($config))
                    .field("root", &self.root)
                    .field("bucket", &self.bucket)
                    .finish_non_exhaustive()
            }
        }
    };
}

pub(crate) use provider_preset;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use reqsign_core::ProvideCredential;
    use reqsign_core::StaticEnv;

    use super::*;

    #[test]
    fn credential_chain_contains_only_declared_sources() {
        let mut config = S3Config::default();
        assert_eq!(credential_chain(&config, "test").unwrap().len(), 2);

        config.access_key_id = Some("access".to_owned());
        config.secret_access_key = Some("secret".to_owned());
        config.session_token = Some("token".to_owned());
        assert_eq!(credential_chain(&config, "test").unwrap().len(), 3);

        config.disable_config_load = true;
        assert_eq!(credential_chain(&config, "test").unwrap().len(), 1);
    }

    #[tokio::test]
    async fn direct_credentials_take_priority_over_environment() {
        let context = opendal_reqsign::context().with_env(StaticEnv {
            home_dir: None,
            envs: HashMap::from([
                ("AWS_ACCESS_KEY_ID".to_string(), "env-access".to_string()),
                (
                    "AWS_SECRET_ACCESS_KEY".to_string(),
                    "env-secret".to_string(),
                ),
            ]),
        });
        let config = S3Config {
            access_key_id: Some("direct-access".to_owned()),
            secret_access_key: Some("direct-secret".to_owned()),
            ..Default::default()
        };
        let chain = credential_chain(&config, "test").unwrap();

        let credential = chain.provide_credential(&context).await.unwrap().unwrap();
        assert_eq!(credential.access_key_id, "direct-access");
        assert_eq!(credential.secret_access_key, "direct-secret");
    }

    #[tokio::test]
    async fn loads_credentials_from_standard_environment() {
        let context = opendal_reqsign::context().with_env(StaticEnv {
            home_dir: None,
            envs: HashMap::from([
                ("AWS_ACCESS_KEY_ID".to_string(), "env-access".to_string()),
                (
                    "AWS_SECRET_ACCESS_KEY".to_string(),
                    "env-secret".to_string(),
                ),
            ]),
        });
        let chain = credential_chain(&S3Config::default(), "test").unwrap();

        let credential = chain.provide_credential(&context).await.unwrap().unwrap();
        assert_eq!(credential.access_key_id, "env-access");
        assert_eq!(credential.secret_access_key, "env-secret");
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[derive(Debug)]
    struct SharedCredentialsFile;

    #[cfg(not(target_arch = "wasm32"))]
    impl reqsign_core::FileRead for SharedCredentialsFile {
        async fn file_read(&self, path: &str) -> reqsign_core::Result<Vec<u8>> {
            assert_eq!(path, "test-credentials");
            Ok(b"[default]\naws_access_key_id = profile-access\naws_secret_access_key = profile-secret\n".to_vec())
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn ambient_credentials_follow_preset_config_loading_policy() {
        let disabled = S3Config {
            disable_config_load: true,
            skip_signature: true,
            ..Default::default()
        };
        let default_chain = credential_chain(&S3Config::default(), "test").unwrap();
        let disabled_chain = credential_chain(&disabled, "test").unwrap();

        for (has_env_credentials, expected_key) in [(true, "env-access"), (false, "profile-access")]
        {
            let mut envs = HashMap::from([(
                "AWS_SHARED_CREDENTIALS_FILE".to_owned(),
                "test-credentials".to_owned(),
            )]);
            if has_env_credentials {
                envs.insert("AWS_ACCESS_KEY_ID".to_owned(), "env-access".to_owned());
                envs.insert("AWS_SECRET_ACCESS_KEY".to_owned(), "env-secret".to_owned());
            }
            let context = opendal_reqsign::context()
                .with_env(StaticEnv {
                    home_dir: None,
                    envs,
                })
                .with_file_read(SharedCredentialsFile);

            let credential = default_chain
                .provide_credential(&context)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(credential.access_key_id, expected_key);
            assert!(
                disabled_chain
                    .provide_credential(&context)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }
}
