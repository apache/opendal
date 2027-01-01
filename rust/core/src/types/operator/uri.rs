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

use http::Uri;
use percent_encoding::percent_decode_str;

use crate::raw::{parse_host_port, valid_scheme};
use crate::{Error, ErrorKind, Result};

/// Parsed representation of an operator URI with normalized components.
#[derive(Clone, Eq, PartialEq)]
pub struct OperatorUri {
    scheme: String,
    authority: Option<String>,
    name: Option<String>,
    username: Option<String>,
    password: Option<String>,
    root: Option<String>,
    options: HashMap<String, String>,
}

impl fmt::Debug for OperatorUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut option_keys: Vec<_> = self.options.keys().collect();
        option_keys.sort_unstable();
        f.debug_struct("OperatorUri")
            .field("scheme", &self.scheme)
            .field("authority", &self.authority)
            .field("name", &self.name)
            .field("root", &self.root)
            .field("option_keys", &option_keys)
            .finish_non_exhaustive()
    }
}

impl OperatorUri {
    /// Build [`OperatorUri`] from a URI string plus additional options.
    ///
    /// Use an ASCII host or its Punycode spelling. Invalid schemes in full
    /// URIs, malformed hosts and invalid ports return [`ErrorKind::ConfigInvalid`].
    /// Query parameters use form encoding. Extra options override query values.
    pub fn new(
        base: &str,
        extra_options: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self> {
        let extra_options = extra_options.into_iter().map(|(mut key, value)| {
            key.make_ascii_lowercase();
            (key, value)
        });

        // A fixed-size comparison lets the compiler fold this check for literal schemes on Wasm.
        if !base.as_bytes().windows(3).any(|window| window == b"://") {
            return Ok(Self {
                scheme: base.to_ascii_lowercase(),
                authority: None,
                name: None,
                username: None,
                password: None,
                root: None,
                options: extra_options.collect(),
            });
        }

        let mut uri = Self::parse_url(base)?;
        uri.options.extend(extra_options);
        Ok(uri)
    }

    fn parse_url(base: &str) -> Result<Self> {
        let invalid = || Error::new(ErrorKind::ConfigInvalid, "failed to parse uri");
        let (scheme, rest) = base.split_once("://").ok_or_else(invalid)?;
        if !valid_scheme(scheme) {
            return Err(invalid());
        }
        let scheme = scheme.to_ascii_lowercase();
        let rest = rest.split_once('#').map_or(rest, |(s, _)| s);
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        let mut username = None;
        let mut password = None;
        let (authority, name) = if authority.is_empty() {
            (None, None)
        } else {
            let mut host_port = authority;
            if let Some((userinfo, host)) = authority.rsplit_once('@') {
                host_port = host;
                let (user, pass) = userinfo.split_once(':').unwrap_or((userinfo, ""));
                let decode = |s: &str| {
                    (!s.is_empty()).then(|| percent_decode_str(s).decode_utf8_lossy().into_owned())
                };
                username = decode(user);
                password = decode(pass);
            }
            let (host, port) = parse_host_port(host_port).ok_or_else(invalid)?;
            // Non-special schemes can use an opaque, case-sensitive name.
            let host = match scheme.as_str() {
                "http" | "https" | "ws" | "wss" | "ftp" | "file" => host.to_ascii_lowercase(),
                _ => host.to_owned(),
            };
            let authority = match (scheme.as_str(), port) {
                (_, None) | ("http", Some(80)) | ("https", Some(443)) => host.clone(),
                (_, Some(port)) => format!("{host}:{port}"),
            };
            (Some(authority), Some(host))
        };

        // Split before decoding so an escaped slash stays in its segment.
        let has_drive = scheme == "file"
            && matches!(path.as_bytes(), [drive, b':'] | [drive, b':', b'/', ..] if drive.is_ascii_alphabetic());
        let mut segments = Vec::new();
        for segment in path.split('/') {
            let segment = percent_decode_str(segment).decode_utf8_lossy();
            match segment.as_ref() {
                "." => {}
                ".." => {
                    if !has_drive || segments.len() > 1 {
                        segments.pop();
                    }
                }
                _ => segments.push(segment),
            }
        }
        let path = segments.join("/");
        let trimmed = path.trim_matches('/');
        let root = (!trimmed.is_empty()).then(|| trimmed.to_owned());

        let mut options = HashMap::new();
        let decode_form = |s: &str| {
            percent_decode_str(&s.replace('+', " "))
                .decode_utf8_lossy()
                .into_owned()
        };
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let mut key = decode_form(key);
            key.make_ascii_lowercase();
            options.insert(key, decode_form(value));
        }

        Ok(Self {
            scheme,
            authority,
            name,
            username,
            password,
            root,
            options,
        })
    }

    /// Normalized scheme in lowercase.
    pub fn scheme(&self) -> &str {
        self.scheme.as_str()
    }

    /// Name extracted from the URI authority, if present.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// Authority extracted from the URI, if present (host with optional port).
    pub fn authority(&self) -> Option<&str> {
        self.authority.as_deref()
    }

    /// Username extracted from the URI, if present.
    pub fn username(&self) -> Option<&str> {
        self.username.as_deref()
    }

    /// Password extracted from the URI, if present.
    pub fn password(&self) -> Option<&str> {
        self.password.as_deref()
    }

    /// Root path (without leading slash) extracted from the URI path, if present.
    pub fn root(&self) -> Option<&str> {
        self.root.as_deref()
    }

    /// Normalized options merged from the query string and extra options.
    pub fn options(&self) -> &HashMap<String, String> {
        &self.options
    }

    /// Remove matching options while preserving the URI components.
    pub(crate) fn extract_options(
        &mut self,
        mut matches: impl FnMut(&str) -> bool,
    ) -> impl Iterator<Item = (String, String)> {
        self.options.extract_if(move |key, _| matches(key))
    }

    /// Retrieve a specific option by key (case-insensitive).
    pub fn option(&self, key: &str) -> Option<&str> {
        self.options
            .get(&key.to_ascii_lowercase())
            .map(String::as_str)
    }
}

/// Conversion trait that builds [`OperatorUri`] from various inputs.
pub trait IntoOperatorUri {
    /// Convert the input into an [`OperatorUri`].
    fn into_operator_uri(self) -> Result<OperatorUri>;
}

impl IntoOperatorUri for OperatorUri {
    fn into_operator_uri(self) -> Result<OperatorUri> {
        Ok(self)
    }
}

impl IntoOperatorUri for &OperatorUri {
    fn into_operator_uri(self) -> Result<OperatorUri> {
        Ok(self.clone())
    }
}

impl IntoOperatorUri for Uri {
    fn into_operator_uri(self) -> Result<OperatorUri> {
        let serialized = self.to_string();
        OperatorUri::new(&serialized, Vec::<(String, String)>::new())
    }
}

impl IntoOperatorUri for &Uri {
    fn into_operator_uri(self) -> Result<OperatorUri> {
        let serialized = self.to_string();
        OperatorUri::new(&serialized, Vec::<(String, String)>::new())
    }
}

impl IntoOperatorUri for &str {
    fn into_operator_uri(self) -> Result<OperatorUri> {
        OperatorUri::new(self, Vec::<(String, String)>::new())
    }
}

impl IntoOperatorUri for String {
    fn into_operator_uri(self) -> Result<OperatorUri> {
        OperatorUri::new(&self, Vec::<(String, String)>::new())
    }
}

impl<O, K, V> IntoOperatorUri for (Uri, O)
where
    O: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
{
    fn into_operator_uri(self) -> Result<OperatorUri> {
        let (uri, extra) = self;
        let serialized = uri.to_string();
        (serialized, extra).into_operator_uri()
    }
}

impl<O, K, V> IntoOperatorUri for (&Uri, O)
where
    O: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
{
    fn into_operator_uri(self) -> Result<OperatorUri> {
        let (uri, extra) = self;
        let serialized = uri.to_string();
        (serialized, extra).into_operator_uri()
    }
}

impl<O, K, V> IntoOperatorUri for (&str, O)
where
    O: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
{
    fn into_operator_uri(self) -> Result<OperatorUri> {
        let (base, extra) = self;
        let opts = extra.into_iter().map(|(k, v)| (k.into(), v.into()));
        OperatorUri::new(base, opts)
    }
}

impl<O, K, V> IntoOperatorUri for (String, O)
where
    O: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
{
    fn into_operator_uri(self) -> Result<OperatorUri> {
        let (base, extra) = self;
        (&base[..], extra).into_operator_uri()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::IntoOperatorUri;

    #[test]
    fn debug_omits_userinfo_and_all_option_values() -> Result<()> {
        let uri = (
            "demo://dummy-user:dummy%2Dpass@example.com:8080/sample",
            [
                ("master_key", "dummy-master-key"),
                (
                    "context.http.proxy",
                    "http://dummy-proxy-user:dummy-proxy-pass@proxy.test",
                ),
                ("custom_option", "dummy-custom-value"),
            ],
        )
            .into_operator_uri()?;

        for output in [format!("{uri:?}"), format!("{uri:#?}")] {
            assert!(output.contains("example.com:8080"));
            for key in ["master_key", "context.http.proxy", "custom_option"] {
                assert!(output.contains(key));
            }
            assert!(!output.contains("dummy-"), "{output}");
        }
        Ok(())
    }

    #[test]
    fn parse_uri_with_name_and_root() {
        let uri = OperatorUri::new(
            "s3://example-bucket/photos/2024",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        assert_eq!(uri.scheme(), "s3");
        assert_eq!(uri.authority(), Some("example-bucket"));
        assert_eq!(uri.name(), Some("example-bucket"));
        assert_eq!(uri.root(), Some("photos/2024"));
        assert!(uri.options().is_empty());
    }

    #[test]
    fn scheme_and_uri_apply_extra_options_in_order() -> Result<()> {
        for base in ["MeMory", "memory:///", "memory:///?root=query"] {
            let uri = (base, [("ROOT", "first"), ("Root", "a+b%20")]).into_operator_uri()?;
            assert_eq!(uri.scheme(), "memory");
            assert_eq!(uri.authority(), None);
            assert_eq!(uri.root(), None);
            assert_eq!(uri.option("root"), Some("a+b%20"));
        }
        Ok(())
    }

    #[test]
    fn parse_uri_without_authority_decodes_path_and_query() -> Result<()> {
        let uri = "fs:///tmp/data%2Bset?key=first&%4Bey=a+b%2Bc&flag".into_operator_uri()?;
        assert_eq!(uri.authority(), None);
        assert_eq!(uri.name(), None);
        assert_eq!(uri.root(), Some("tmp/data+set"));
        assert_eq!(uri.option("key"), Some("a b+c"));
        assert_eq!(uri.option("flag"), Some(""));
        Ok(())
    }

    #[test]
    fn parse_uri_normalizes_host_and_port_by_scheme() -> Result<()> {
        let https = "https://XN--BCHER-KVA.example:443/".into_operator_uri()?;
        assert_eq!(https.name(), Some("xn--bcher-kva.example"));
        assert_eq!(https.authority(), Some("xn--bcher-kva.example"));

        let s3 = "s3://xn--bcher-kva.example:443/".into_operator_uri()?;
        assert_eq!(s3.name(), Some("xn--bcher-kva.example"));
        assert_eq!(s3.authority(), Some("xn--bcher-kva.example:443"));
        Ok(())
    }

    #[test]
    fn opaque_authority_preserves_case() -> Result<()> {
        let uri = "sqlite://Orders.db/kv".into_operator_uri()?;
        assert_eq!(uri.name(), Some("Orders.db"));
        assert_eq!(uri.authority(), Some("Orders.db"));
        Ok(())
    }

    #[test]
    fn file_parent_segments_stop_at_drive_root() -> Result<()> {
        for input in [
            "file:///D:/../data",
            "file:///D:/dir/../data",
            "file:///D:/a%2Fb/%2E./data",
        ] {
            assert_eq!(
                input.into_operator_uri()?.root(),
                Some("D:/data"),
                "{input}"
            );
        }
        Ok(())
    }

    #[test]
    fn invalid_uri_authorities_and_schemes() {
        for input in [
            "https://bücher.example",
            "s3://bücher.example",
            "s3://b%C3%BCcher.example",
            "s3://host:",
            "s3://host:65536",
            "s3://host:a",
            "http://[bad]",
            "s3://user@",
            "s3://bad host",
            "1s3://host",
            "s_3://host",
        ] {
            assert_eq!(
                input.into_operator_uri().unwrap_err().kind(),
                ErrorKind::ConfigInvalid,
                "{input}"
            );
        }
    }

    #[test]
    fn uri_decodes_components_after_splitting() -> Result<()> {
        let uri =
            "Demo+X://a@b:c+d@[::1]:8080/a/b%2Fc/%2E././d+e///?KEY=first&&k%65y=a+b%2Bc=d#ignored"
                .into_operator_uri()?;
        assert_eq!(uri.scheme(), "demo+x");
        assert_eq!(uri.authority(), Some("[::1]:8080"));
        assert_eq!(uri.username(), Some("a@b"));
        assert_eq!(uri.password(), Some("c+d"));
        assert_eq!(uri.root(), Some("a/d+e"));
        assert_eq!(uri.options().len(), 1);
        assert_eq!(uri.option("key"), Some("a b+c=d"));
        Ok(())
    }

    #[test]
    fn into_operator_uri_merges_extra_options() {
        let uri = (
            "s3://bucket/path?region=us-east-1",
            vec![("region", "override"), ("endpoint", "https://custom")],
        )
            .into_operator_uri()
            .unwrap();

        assert_eq!(uri.scheme(), "s3");
        assert_eq!(uri.name(), Some("bucket"));
        assert_eq!(uri.root(), Some("path"));
        assert_eq!(
            uri.options().get("region").map(String::as_str),
            Some("override")
        );
        assert_eq!(
            uri.options().get("endpoint").map(String::as_str),
            Some("https://custom")
        );
    }

    #[test]
    fn parse_uri_with_port_preserves_authority() {
        let uri = OperatorUri::new(
            "http://example.com:8080/root",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        assert_eq!(uri.scheme(), "http");
        assert_eq!(uri.authority(), Some("example.com:8080"));
        assert_eq!(uri.name(), Some("example.com"));
        assert_eq!(uri.root(), Some("root"));
    }

    #[test]
    fn parse_uri_with_credentials_splits_authority() {
        let uri = OperatorUri::new(
            "https://alice:secret@example.com:8443/path",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        assert_eq!(uri.scheme(), "https");
        assert_eq!(uri.authority(), Some("example.com:8443"));
        assert_eq!(uri.username(), Some("alice"));
        assert_eq!(uri.password(), Some("secret"));
        assert_eq!(uri.root(), Some("path"));
    }

    #[test]
    fn parse_uri_decodes_percent_encoded_userinfo() {
        let uri = OperatorUri::new(
            "https://alice%40corp.com:p%40ss%2Fw%3Ard%251@example.com:8443/path%20dir",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        assert_eq!(uri.authority(), Some("example.com:8443"));
        assert_eq!(uri.username(), Some("alice@corp.com"));
        assert_eq!(uri.password(), Some("p@ss/w:rd%1"));
        assert_eq!(uri.root(), Some("path dir"));
    }

    #[test]
    fn parse_uri_with_password_only_keeps_username_none() {
        let uri = OperatorUri::new(
            "https://:only%23pass@example.com/",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        assert_eq!(uri.username(), None);
        assert_eq!(uri.password(), Some("only#pass"));
        assert_eq!(uri.root(), None);
    }

    #[test]
    fn parse_uri_with_empty_password_keeps_username() {
        let uri = OperatorUri::new(
            "https://alice:@example.com/",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        assert_eq!(uri.username(), Some("alice"));
        assert_eq!(uri.password(), None);
    }

    #[test]
    fn parse_uri_keeps_plain_userinfo_unchanged() {
        let uri = OperatorUri::new(
            "https://alice:pl+ain-pass@example.com/share",
            Vec::<(String, String)>::new(),
        )
        .unwrap();

        assert_eq!(uri.username(), Some("alice"));
        assert_eq!(uri.password(), Some("pl+ain-pass"));
        assert_eq!(uri.root(), Some("share"));
    }
}
