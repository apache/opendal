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
use std::fmt;
#[cfg(not(target_arch = "wasm32"))]
use std::time::Duration;

use http::HeaderValue;
use opendal_core::raw::ConfigDeserializer;
#[cfg(not(target_arch = "wasm32"))]
use opendal_core::raw::signed_to_duration;
use opendal_core::{Error, ErrorKind, HttpTransporter, OperationContext, OperatorRegistry, Result};
use serde::Deserialize;

use crate::ReqwestTransport;

/// Register the reqwest factory for `context.http.*` operator options.
///
/// This replaces any existing `http` context factory in the registry. When
/// [`OperatorRegistry::load`] supplies at least one recognized option and
/// validation succeeds, the factory builds a client for the base context. The
/// client uses reqwest's defaults for omitted fields, including TLS selection.
/// If the scope is omitted or contains only unknown options, the operator
/// keeps its incoming HTTP transport.
///
/// | Option under `context.http.` | Value |
/// | --- | --- |
/// | `ca_path` | Path to a PEM file containing one or more CA certificates. This operator trusts them in addition to the system roots and any extra default roots. |
/// | `proxy` | Absolute HTTP or HTTPS proxy URL with a host. An explicit proxy disables reqwest's automatic system proxy selection. |
/// | `no_proxy` | Comma-separated bypass list for the explicit proxy. Requires `proxy` and at least one nonblank entry. |
/// | `connect_timeout` | Deadline for the connection phase. |
/// | `read_timeout` | Deadline for each read, reset after a successful read. |
/// | `timeout` | Total request deadline through the end of the response body. |
/// | `user_agent` | Default `User-Agent` header value. On Wasm, the host Fetch API controls whether it is sent. |
///
/// All three timeout fields require a positive duration such as `500ms` or
/// `PT5S`.
///
/// # Errors
///
/// Errors surface when loading an operator. Empty strings for recognized
/// options and invalid values for supported options return
/// [`ErrorKind::ConfigInvalid`]. If reqwest panics because a required Rustls
/// provider is missing, the configured panic hook runs first. OpenDAL returns
/// [`ErrorKind::ConfigInvalid`] if the panic unwinds. With `panic = "abort"`, the
/// process aborts.
/// A SOCKS proxy URL returns [`ErrorKind::Unsupported`]. On Wasm, nonempty
/// CA, proxy, bypass, and timeout options return [`ErrorKind::Unsupported`].
/// A TLS backend or target without extra root support returns
/// [`ErrorKind::Unsupported`] for `ca_path`. An unreadable or invalid certificate
/// bundle returns [`ErrorKind::ConfigInvalid`].
/// Other reqwest client build failures return [`ErrorKind::Unexpected`].
pub fn register_http_context(registry: &OperatorRegistry) {
    registry.register_context("http", |ctx, options| {
        ReqwestConfig::parse(options)?.apply(ctx)
    });
}

#[derive(Deserialize)]
struct ReqwestConfig {
    ca_path: Option<String>,
    proxy: Option<String>,
    no_proxy: Option<String>,
    connect_timeout: Option<String>,
    read_timeout: Option<String>,
    timeout: Option<String>,
    user_agent: Option<String>,
}

impl fmt::Debug for ReqwestConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReqwestConfig")
            .field("proxy", &self.proxy.as_ref().map(|_| "[REDACTED]"))
            .finish_non_exhaustive()
    }
}

impl ReqwestConfig {
    fn parse(options: HashMap<String, String>) -> Result<Self> {
        // ConfigDeserializer treats an empty string as an absent Option.
        for key in [
            "ca_path",
            "proxy",
            "no_proxy",
            "connect_timeout",
            "read_timeout",
            "timeout",
            "user_agent",
        ] {
            if options.get(key).is_some_and(String::is_empty) {
                return Err(invalid_option(key, "HTTP context option must not be empty"));
            }
        }

        Self::deserialize(ConfigDeserializer::new(options)).map_err(|_| {
            Error::new(
                ErrorKind::ConfigInvalid,
                "invalid HTTP context configuration",
            )
        })
    }

    fn apply(self, ctx: OperationContext) -> Result<OperationContext> {
        let Self {
            ca_path,
            proxy,
            no_proxy,
            connect_timeout,
            read_timeout,
            timeout,
            user_agent,
        } = self;
        let has_native_options = ca_path.is_some()
            || proxy.is_some()
            || no_proxy.is_some()
            || connect_timeout.is_some()
            || read_timeout.is_some()
            || timeout.is_some();
        if !has_native_options && user_agent.is_none() {
            return Ok(ctx);
        }
        #[cfg(target_arch = "wasm32")]
        if has_native_options {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "HTTP context ca_path, proxy and timeout options are unavailable on Wasm",
            ));
        }

        let mut builder = reqwest::Client::builder();
        #[cfg(not(target_arch = "wasm32"))]
        {
            #[cfg(any(
                feature = "rustls",
                feature = "rustls-no-provider",
                feature = "native-tls"
            ))]
            {
                if let Some(default) = crate::DEFAULT_CLIENT.get() {
                    builder = builder.tls_certs_merge(default.extra_roots.iter().cloned());
                }
                if let Some(path) = &ca_path {
                    builder =
                        builder.tls_certs_merge(ReqwestTransport::read_ca_bundle(path.as_ref())?);
                }
            }
            #[cfg(not(any(
                feature = "rustls",
                feature = "rustls-no-provider",
                feature = "native-tls"
            )))]
            if ca_path.is_some() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "HTTP context ca_path requires TLS",
                ));
            }
            if let Some(proxy) = proxy {
                builder = builder.proxy(http_proxy(&proxy, no_proxy.as_deref())?);
            } else if no_proxy.is_some() {
                return Err(invalid_option(
                    "no_proxy",
                    "HTTP context no_proxy requires a proxy",
                ));
            }
            if let Some(value) = connect_timeout {
                builder = builder.connect_timeout(positive_duration("connect_timeout", &value)?);
            }
            if let Some(value) = read_timeout {
                builder = builder.read_timeout(positive_duration("read_timeout", &value)?);
            }
            if let Some(value) = timeout {
                builder = builder.timeout(positive_duration("timeout", &value)?);
            }
        }
        if let Some(value) = user_agent {
            let header = HeaderValue::try_from(value).map_err(|_| {
                invalid_option(
                    "user_agent",
                    "HTTP context user_agent must be a valid header value",
                )
            })?;
            builder = builder.user_agent(header);
        }

        let client =
            crate::build_client(builder, "failed to build reqwest client for HTTP context")?;
        Ok(ctx.with_http_transport(HttpTransporter::new(ReqwestTransport::new(client))))
    }
}

#[cfg(all(
    not(target_arch = "wasm32"),
    any(
        feature = "rustls",
        feature = "rustls-no-provider",
        feature = "native-tls"
    )
))]
impl ReqwestTransport {
    fn read_ca_bundle(path: &std::path::Path) -> Result<Vec<reqwest::Certificate>> {
        let metadata = std::fs::metadata(path).map_err(|err| {
            if err.kind() == std::io::ErrorKind::NotFound {
                invalid_option("ca_path", "HTTP CA bundle does not exist")
            } else {
                invalid_option("ca_path", "failed to read HTTP CA bundle")
            }
        })?;
        if !metadata.is_file() {
            return Err(invalid_option("ca_path", "HTTP CA bundle must be a file"));
        }
        let pem = std::fs::read(path)
            .map_err(|_| invalid_option("ca_path", "failed to read HTTP CA bundle"))?;
        let pem = pem.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&pem);
        let certs = reqwest::Certificate::from_pem_bundle(pem)
            .map_err(|_| invalid_option("ca_path", "invalid HTTP CA bundle"))?;
        if certs.is_empty() {
            return Err(invalid_option(
                "ca_path",
                "HTTP CA bundle contains no certificates",
            ));
        }
        Ok(certs)
    }

    /// Initialize the shared default client with additional trusted CA certificates.
    ///
    /// Call once at startup, before constructing operators or using the default
    /// client. Both the default transport and [`register_http_context`] clients
    /// add these certificates to the platform roots. Explicit clients passed
    /// to [`Self::new`] are unaffected.
    ///
    /// # Errors
    ///
    /// Returns an error if the PEM bundle cannot be loaded, the client cannot
    /// be built, or the shared client has already been initialized.
    pub fn install_default_ca(path: &std::path::Path) -> Result<()> {
        let extra_roots = Self::read_ca_bundle(path)?;
        let client = crate::build_client(
            reqwest::Client::builder().tls_certs_merge(extra_roots.iter().cloned()),
            "failed to build default reqwest client with CA bundle",
        )?;
        crate::DEFAULT_CLIENT
            .set(crate::DefaultClient {
                client,
                extra_roots,
            })
            .map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "default reqwest client already initialized",
                )
            })
    }
}

fn invalid_option(option: &'static str, message: &'static str) -> Error {
    Error::new(ErrorKind::ConfigInvalid, message).with_context("option", option)
}

#[cfg(not(target_arch = "wasm32"))]
fn http_proxy(value: &str, no_proxy: Option<&str>) -> Result<reqwest::Proxy> {
    let url = reqwest::Url::parse(value)
        .map_err(|_| invalid_option("proxy", "HTTP context proxy must be an absolute URL"))?;
    if !url.has_host() {
        return Err(invalid_option(
            "proxy",
            "HTTP context proxy URL must include a host",
        ));
    }
    match url.scheme() {
        "http" | "https" => {}
        scheme if scheme.starts_with("socks") => {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "SOCKS proxies are unavailable in HTTP context configuration",
            )
            .with_context("option", "proxy"));
        }
        _ => {
            return Err(invalid_option(
                "proxy",
                "HTTP context proxy URL must use http or https",
            ));
        }
    }

    let proxy = reqwest::Proxy::all(url)
        .map_err(|_| invalid_option("proxy", "invalid HTTP context proxy URL"))?;
    match no_proxy {
        Some(list) if list.split(',').all(|entry| entry.trim().is_empty()) => Err(invalid_option(
            "no_proxy",
            "HTTP context no_proxy must contain a bypass entry",
        )),
        Some(list) => Ok(proxy.no_proxy(reqwest::NoProxy::from_string(list))),
        None => Ok(proxy),
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn positive_duration(option: &'static str, value: &str) -> Result<Duration> {
    let invalid = || invalid_option(option, "HTTP context timeout must be a positive duration");
    let duration = signed_to_duration(value).map_err(|_| invalid())?;
    if duration.is_zero() {
        return Err(invalid());
    }
    Ok(duration)
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn empty_recognized_values_are_invalid() {
        for option in [
            "ca_path",
            "proxy",
            "no_proxy",
            "connect_timeout",
            "read_timeout",
            "timeout",
            "user_agent",
        ] {
            let error = ReqwestConfig::parse(HashMap::from([(option.to_owned(), String::new())]))
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
            assert!(error.to_string().contains(option));
        }
    }

    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "rustls", feature = "native-tls")
    ))]
    #[test]
    fn ca_bundle_accepts_a_utf8_bom_before_one_or_more_certificates() {
        use std::io::Write;

        let path = std::env::temp_dir().join(format!("bom-ca-{}.pem", std::process::id()));
        let mut pem = String::from("\u{feff}");
        for (index, cert) in [
            include_str!("../tests/fixtures/ca.pem"),
            include_str!("../tests/fixtures/other-ca.pem"),
        ]
        .iter()
        .enumerate()
        {
            pem.push_str(cert);
            std::fs::File::create_new(&path)
                .unwrap()
                .write_all(pem.as_bytes())
                .unwrap();
            let certs = ReqwestTransport::read_ca_bundle(&path);
            std::fs::remove_file(&path).unwrap();
            assert_eq!(certs.unwrap().len(), index + 1);
        }
    }

    #[cfg(all(
        not(target_arch = "wasm32"),
        any(feature = "rustls", feature = "native-tls")
    ))]
    #[test]
    fn invalid_ca_bundles_have_safe_diagnostics() {
        use std::io::Write;

        let path = std::env::temp_dir().join(format!("dummy-ca-{}.pem", std::process::id()));
        let name = path.to_str().unwrap();
        assert_rejected("ca_path", name, ErrorKind::ConfigInvalid);
        assert_eq!(
            ReqwestTransport::read_ca_bundle(&path)
                .unwrap_err()
                .message(),
            "HTTP CA bundle does not exist"
        );
        assert_eq!(
            ReqwestTransport::read_ca_bundle(path.parent().unwrap())
                .unwrap_err()
                .message(),
            "HTTP CA bundle must be a file"
        );
        for contents in [
            "",
            "dummy-not-a-certificate",
            "-----BEGIN CERTIFICATE-----\ndummy-invalid-base64\n-----END CERTIFICATE-----",
            "-----BEGIN CERTIFICATE-----\nZHVtbXktZGVy\n-----END CERTIFICATE-----",
        ] {
            std::fs::File::create_new(&path)
                .unwrap()
                .write_all(contents.as_bytes())
                .unwrap();
            assert_rejected("ca_path", name, ErrorKind::ConfigInvalid);
            std::fs::remove_file(&path).unwrap();
        }
    }

    #[cfg(any(
        target_arch = "wasm32",
        not(any(
            feature = "rustls",
            feature = "rustls-no-provider",
            feature = "native-tls"
        ))
    ))]
    #[test]
    fn ca_path_is_unsupported_on_wasm_or_without_tls() {
        assert_rejected("ca_path", "dummy-ca", ErrorKind::Unsupported);
    }

    #[test]
    fn invalid_user_agent_has_safe_diagnostics() {
        assert_rejected(
            "user_agent",
            "dummy-user-agent\r\n",
            ErrorKind::ConfigInvalid,
        );
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn rejects_invalid_proxy_urls_and_unsupported_socks() {
        for value in [
            "http://",
            "http://:4317",
            "proxy.invalid:4317",
            "http://dummy-user:dummy-pass@[malformed-ipv6",
            "ftp://dummy-user:dummy-pass@proxy.invalid:4317",
        ] {
            assert_rejected("proxy", value, ErrorKind::ConfigInvalid);
        }
        assert_rejected(
            "proxy",
            "socks5h://dummy-user:dummy-pass@proxy.invalid:4317",
            ErrorKind::Unsupported,
        );
        assert_rejected("no_proxy", "localhost", ErrorKind::ConfigInvalid);
        assert!(http_proxy("https://localhost:4317", None).is_ok());
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn rejects_invalid_or_nonpositive_timeouts() {
        for option in ["connect_timeout", "read_timeout", "timeout"] {
            for value in ["dummy-timeout", "0s", "-1s", "P1M"] {
                assert_rejected(option, value, ErrorKind::ConfigInvalid);
            }
        }
    }

    #[test]
    fn config_debug_redacts_ca_paths_and_malformed_proxy_credentials() -> Result<()> {
        let config = ReqwestConfig::parse(HashMap::from([
            ("ca_path".to_owned(), "dummy-path".to_owned()),
            (
                "proxy".to_owned(),
                "http://dummy-user:dummy-pass@[malformed-ipv6".to_owned(),
            ),
        ]))?;
        assert_eq!(config.ca_path.as_deref(), Some("dummy-path"));
        for diagnostic in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(!diagnostic.contains("ca_path"));
            assert!(!diagnostic.contains("dummy-path"));
            assert!(diagnostic.contains("[REDACTED]"));
            assert!(!diagnostic.contains("dummy-"));
        }
        Ok(())
    }

    fn assert_rejected(option: &str, value: &str, kind: ErrorKind) {
        let error = ReqwestConfig::parse(HashMap::from([(option.to_owned(), value.to_owned())]))
            .and_then(|config| config.apply(OperationContext::default()))
            .unwrap_err();
        assert_eq!(error.kind(), kind, "{error}");
        for diagnostic in [
            error.to_string(),
            format!("{error:?}"),
            format!("{error:#?}"),
        ] {
            assert!(diagnostic.contains(option), "{diagnostic}");
            assert!(!diagnostic.contains(value.trim_end()), "{diagnostic}");
            assert!(!diagnostic.contains("dummy-"), "{diagnostic}");
        }
        assert!(error.source().is_none());
    }
}
