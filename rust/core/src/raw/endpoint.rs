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

use std::fmt::{self, Debug};

use url::Url;

use crate::{Error, ErrorKind, Result};

/// Formats an unvalidated endpoint in a service configuration's `Debug` output.
///
/// Plain values pass through without allocation. For URLs, hide userinfo,
/// the entire query and the fragment. Hide ambiguous inputs in full. Absolute
/// Unix socket paths may contain literal @ signs. Paths and hosts otherwise
/// remain visible, so never use this for opaque credentials or connection strings.
/// Validate endpoints before using them in a service.
pub struct RedactedEndpoint<'a>(pub &'a str);

impl Debug for RedactedEndpoint<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let input = self.0;
        if input.contains(|c: char| c.is_control() || c.is_whitespace()) {
            return Debug::fmt("[REDACTED]", f);
        }
        if !input.contains(['?', '#']) {
            if !input.contains('@') {
                return Debug::fmt(input, f);
            }
            if let Some(path) = input
                .strip_prefix("unix:")
                .or_else(|| input.strip_prefix("redis+unix:"))
                && path.starts_with('/')
                && (!path.starts_with("//") || path.starts_with("///"))
                && !path.contains([',', '\\'])
                && !path.contains("://")
            {
                return Debug::fmt(input, f);
            }
        }
        Debug::fmt(&redact_url(input).unwrap_or_else(|| "[REDACTED]".into()), f)
    }
}

fn redact_url(input: &str) -> Option<String> {
    // Check boundaries before URL parsing can normalize slashes or dot segments.
    let (base, fragment) = input
        .split_once('#')
        .map_or((input, ""), |(s, _)| (s, "#[REDACTED]"));
    let (base, query) = base
        .split_once('?')
        .map_or((base, ""), |(s, _)| (s, "?[REDACTED]"));
    let (prefix, rest, url) = if let Some(rest) = base.strip_prefix("//") {
        ("//", rest, Url::parse(&format!("http:{input}")))
    } else if let Some((scheme, rest)) = base.split_once("://") {
        (&base[..scheme.len() + 3], rest, Url::parse(input))
    } else {
        ("", base, Url::parse(&format!("http://{input}")))
    };
    let url = url.ok()?;
    let authority = rest.split('/').next()?;
    if !url.has_host()
        || authority.is_empty()
        || rest.contains([',', '\\'])
        || rest.contains("://")
        || input[prefix.len() + authority.len()..].contains('@')
    {
        return None;
    }
    let credentials = if authority.contains('@') {
        "[REDACTED]@"
    } else {
        ""
    };
    let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    let path = if rest.contains('/') { url.path() } else { "" };
    Some(format!(
        "{prefix}{credentials}{}{port}{path}{query}{fragment}",
        url.host_str()?
    ))
}

/// Checks an HTTP service base endpoint without changing its spelling.
///
/// Accepts a host with optional port and base path, optionally prefixed by
/// http:// or https://. The service chooses its own default scheme. Rejects
/// userinfo, queries, fragments, whitespace, controls and backslashes with
/// `ConfigInvalid`. Errors never include the input or parser diagnostics.
pub fn validate_http_endpoint(endpoint: &str) -> Result<()> {
    if endpoint
        .split_once("://")
        .is_some_and(|(scheme, _)| !scheme.contains('/'))
    {
        parse_http_endpoint(endpoint)?;
    } else {
        parse_http_endpoint(&format!("http://{endpoint}"))?;
    }
    Ok(())
}

/// Parses an HTTP base URL for services that require an explicit scheme.
///
/// Applies the same checks as [`validate_http_endpoint`] and preserves the
/// original port and path. A missing scheme yields `ConfigInvalid`.
pub fn parse_http_endpoint(endpoint: &str) -> Result<http::Uri> {
    checked_http_url(endpoint)?;
    let invalid = || Error::new(ErrorKind::ConfigInvalid, "invalid HTTP endpoint");
    let uri = endpoint.parse::<http::Uri>().map_err(|_| invalid())?;
    if uri
        .authority()
        .is_some_and(|authority| authority.as_str().contains('%'))
    {
        return Err(invalid());
    }
    Ok(uri)
}

/// Validates an absolute HTTP base URL before applying URL normalization.
///
/// Use this only for services that construct requests from a normalized URL,
/// including IDNA conversion of internationalized hosts. Use [`parse_http_endpoint`]
/// when the service forwards the original URI spelling.
pub fn parse_http_endpoint_url(endpoint: &str) -> Result<Url> {
    let url = checked_http_url(endpoint)?;
    // URL parsing can leave characters such as braces in a host that HTTP rejects.
    url.as_str()
        .parse::<http::Uri>()
        .map_err(|_| Error::new(ErrorKind::ConfigInvalid, "invalid HTTP endpoint"))?;
    Ok(url)
}

fn checked_http_url(endpoint: &str) -> Result<Url> {
    let invalid = || Error::new(ErrorKind::ConfigInvalid, "invalid HTTP endpoint");
    let (scheme, rest) = endpoint.split_once("://").ok_or_else(invalid)?;
    let authority = rest.split('/').next().unwrap_or_default();
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
        || endpoint.contains(['?', '#', '\\'])
        || endpoint.contains(|c: char| c.is_control() || c.is_whitespace())
        || authority.is_empty()
        || authority.ends_with(':')
        || authority.contains(['@', ','])
    {
        return Err(invalid());
    }
    // Allow RFC 3986 unreserved ASCII and leave UTF-8 validation and IDNA
    // normalization to the URL parser. Escaped delimiters must stay invalid.
    for escape in authority.split('%').skip(1) {
        let hex = escape.get(..2).ok_or_else(invalid)?;
        let byte = u8::from_str_radix(hex, 16).map_err(|_| invalid())?;
        if byte.is_ascii()
            && !byte.is_ascii_alphanumeric()
            && !matches!(byte, b'-' | b'.' | b'_' | b'~')
        {
            return Err(invalid());
        }
    }
    let url = Url::parse(endpoint).map_err(|_| invalid())?;
    if !url.has_host() {
        return Err(invalid());
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalized_endpoint_must_be_usable_as_an_http_uri() {
        let input = "https://例子.example/base";
        assert!(parse_http_endpoint(input).is_err());
        assert!(parse_http_endpoint("https://%E4%BE%8B%E5%AD%90.example").is_err());
        assert_eq!(
            parse_http_endpoint_url(input).unwrap().host_str(),
            Some("xn--fsqu00a.example")
        );
        let encoded = "https://%61%31%2d%5F%7e%2Eexample";
        assert_eq!(
            parse_http_endpoint_url(encoded).unwrap().host_str(),
            Some("a1-_~.example")
        );
        assert_eq!(
            parse_http_endpoint(encoded).unwrap_err().kind(),
            ErrorKind::ConfigInvalid
        );
        for invalid in [
            "https://{bad}.example",
            "https://bad%00.example",
            "https://bad%20.example",
            "https://bad%25.example",
            "https://bad%3B.example",
            "https://user%40example.org",
            "https://bad%2Fhost.example",
            "https://bad%2Chost.example",
            "https://bad%FF.example",
            "https://bad%E4.example",
            "https://bad%ZZ.example",
            "ftp://例子.example",
            "https://user@例子.example",
            "https://例子.example\n",
            "https://例子.example?query",
            "https://例子.example#fragment",
            "https://例子.example\\path",
        ] {
            assert_eq!(
                parse_http_endpoint_url(invalid).unwrap_err().kind(),
                ErrorKind::ConfigInvalid
            );
        }
    }

    #[test]
    fn endpoint_debug_preserves_plain_values_and_socket_paths() {
        for input in [
            "https://host:443/path",
            "redis://127.0.0.1:6379/0",
            "unix:/tmp/a@b",
            "unix:///tmp/a@b",
            "redis+unix:/tmp/a@b",
            "redis+unix:///tmp/a@b",
        ] {
            assert_eq!(
                format!("{:?}", Some(RedactedEndpoint(input))),
                format!("{:?}", Some(input))
            );
        }
    }

    #[test]
    fn endpoint_debug_hides_credentials_and_entire_parameters() {
        for (input, expected) in [
            (
                "https://test-user:{{PASSWORD_5pjqqgs9}}@example.com/static?token=secret#secret",
                "https://[REDACTED]@example.com/static?[REDACTED]#[REDACTED]",
            ),
            (
                "//test-user:{{PASSWORD_5pjqqgs9}}@host?secret",
                "//[REDACTED]@host?[REDACTED]",
            ),
            (
                "test-user:{{PASSWORD_5pjqqgs9}}@[::1]:123",
                "[REDACTED]@[::1]:123",
            ),
            (
                "tcp://test-user:{{PASSWORD_5pjqqgs9}}@127.0.0.1?password=secret",
                "tcp://[REDACTED]@127.0.0.1?[REDACTED]",
            ),
            ("host#secret", "host#[REDACTED]"),
            (
                "unix://test-user:{{PASSWORD_5pjqqgs9}}@host",
                "unix://[REDACTED]@host",
            ),
        ] {
            assert_eq!(
                format!("{:?}", RedactedEndpoint(input)),
                format!("{expected:?}")
            );
        }
    }

    #[test]
    fn endpoint_debug_hides_ambiguous_values_in_full() {
        for input in [
            "test-user:{{PASSWORD_5pjqqgs9}}@[malformed-ipv6?url=https://example.invalid",
            "redis://test-user:{{PASSWORD_5pjqqgs9}}@:6379?password=secret",
            "redis+unix://test-user:{{PASSWORD_5pjqqgs9}}@",
            "unix://test-user:{{PASSWORD_5pjqqgs9}}@",
            "unix:///tmp/a@b?secret",
            "unix:///tmp/a@b,test-user:{{PASSWORD_5pjqqgs9}}@host",
            "redis+unix:///tmp/a@b,redis://test-user:{{PASSWORD_5pjqqgs9}}@host",
            "https://test-user:{{PASSWORD_5pjqqgs9}}@host/bad path?security-token=secret",
            "https://test-user:{{PASSWORD_5pjqqgs9}}@host/bad path?x-cos-security-token=secret",
            " https://test-user:{{PASSWORD_5pjqqgs9}}@[malformed-ipv6",
            "\thttps://test-user:{{PASSWORD_5pjqqgs9}}@host?token=secret",
            "https://host/dav/alice@example.org/",
            "redis+unix:run/a@b.sock",
            "https://secret?part@host",
            "https://secret#part@host",
            " redis://test-user:{{PASSWORD_5pjqqgs9}}@host",
            "\u{1}t\tcp:/\n/test-user:se\rcret@host",
            "re dis://test-user:{{PASSWORD_5pjqqgs9}}@host",
            "redis:/ /test-user:{{PASSWORD_5pjqqgs9}}@host",
            "re_dis://test-user:{{PASSWORD_5pjqqgs9}}@host",
            "redis://:/secret@host",
            "redis://test-user:{{PASSWORD_zjq4zlw3}}?secret@host",
            "redis://test-user:{{PASSWORD_zjq4zlw3}}#secret@host",
            "redis://test-user:p@ss/secret@host/..",
            "redis://[malformed-ipv6?x=secret@a&token=secret",
            "redis://test-user:{{PASSWORD_5pjqqgs9}},rest://x@host",
            "redis://one,redis://test-user:{{PASSWORD_5pjqqgs9}}@two",
            "https://one/path,test-user:{{PASSWORD_5pjqqgs9}}@two",
            "host/path://secret?x",
            "https:///test-user:{{PASSWORD_5pjqqgs9}}@host",
            "https://test-user:{{PASSWORD_5pjqqgs9}}\\@host",
            "/just/a/path?password=secret",
            "bad host",
            "host\0",
        ] {
            assert_eq!(
                format!("{:?}", RedactedEndpoint(input)),
                r#""[REDACTED]""#,
                "{input:?}"
            );
        }
    }

    #[test]
    fn http_endpoint_accepts_optional_scheme_port_and_path() {
        let endpoint = "https://host:443/dav%3Fpart%23name/alice@example.org/";
        assert_eq!(parse_http_endpoint(endpoint).unwrap().to_string(), endpoint);
        for input in [
            "host",
            "localhost:9000/base",
            "proxy.example:9443/route/https://origin.example",
            "[::1]:9000",
            "http://host:80",
            "https://host:443/base/%2F/",
            "https://host/remote.php/dav/files/alice@example.org/",
        ] {
            validate_http_endpoint(input).unwrap();
        }
    }

    #[test]
    fn http_endpoint_errors_never_echo_input() {
        for input in [
            "",
            " secret",
            "host/secret path",
            "host\n",
            "host\\secret",
            "/secret",
            "//host",
            "http:///host",
            "https://",
            "ftp://host",
            "https://:443",
            "host:",
            "host:65536",
            "https://@host",
            "https://user:secret/part@host",
            "test-user:{{PASSWORD_5pjqqgs9}}@host",
            "host?secret",
            "host#secret",
            "https://test-user:{{PASSWORD_5pjqqgs9}}@[malformed-ipv6",
            "oss://test-user:{{PASSWORD_5pjqqgs9}}@[malformed-ipv6?x-oss-security-token=secret",
            "cos://test-user:{{PASSWORD_5pjqqgs9}}@[malformed-ipv6?q-signature=secret",
            "not_a_scheme://test-user:{{PASSWORD_5pjqqgs9}}@host?token=secret",
        ] {
            let err = validate_http_endpoint(input).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert!(!format!("{err} {err:?}").contains("secret"));
        }
    }
}
