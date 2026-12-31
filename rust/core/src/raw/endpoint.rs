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

use std::borrow::Cow;
use std::fmt::{self, Debug};
use std::net::Ipv6Addr;

use http::Uri;
use http::uri::Scheme;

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
        if input.contains([',', '\\'])
            || input.contains(|c: char| c.is_control() || c.is_whitespace())
        {
            return Debug::fmt("[REDACTED]", f);
        }
        if let Some(path) = input
            .strip_prefix("unix:")
            .or_else(|| input.strip_prefix("redis+unix:"))
            && path.starts_with('/')
            && (!path.starts_with("//") || path.starts_with("///"))
            && !path.contains(['?', '#'])
            && !path.contains("://")
        {
            return Debug::fmt(input, f);
        }
        Debug::fmt(
            &redact_endpoint(input).as_deref().unwrap_or("[REDACTED]"),
            f,
        )
    }
}

fn redact_endpoint(input: &str) -> Option<Cow<'_, str>> {
    let (base, fragment) = input
        .split_once('#')
        .map_or((input, ""), |(s, _)| (s, "#[REDACTED]"));
    let (base, query) = base
        .split_once('?')
        .map_or((base, ""), |(s, _)| (s, "?[REDACTED]"));
    let (prefix, rest) = if let Some(rest) = base.strip_prefix("//") {
        ("//", rest)
    } else if let Some((scheme, rest)) = base.split_once("://") {
        if !valid_scheme(scheme) {
            return None;
        }
        (&base[..scheme.len() + 3], rest)
    } else {
        ("", base)
    };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    if rest.contains("://") || input[prefix.len() + authority.len()..].contains('@') {
        return None;
    }
    let (credentials, host) = authority
        .split_once('@')
        .map_or(("", authority), |(_, host)| ("[REDACTED]@", host));
    parse_host_port(host)?;
    if credentials.is_empty() && query.is_empty() && fragment.is_empty() {
        return Some(input.into());
    }
    Some(format!("{prefix}{credentials}{host}{path}{query}{fragment}").into())
}

pub(crate) fn valid_scheme(scheme: &str) -> bool {
    scheme
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphabetic)
        && scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

// http::Uri accepts opaque authorities, including ports it cannot return as u16.
pub(crate) fn parse_host_port(authority: &str) -> Option<(&str, Option<u16>)> {
    let (host, suffix) = if let Some(literal) = authority.strip_prefix('[') {
        let (ip, suffix) = literal.split_once(']')?;
        ip.parse::<Ipv6Addr>().ok()?;
        (&authority[..ip.len() + 2], suffix)
    } else {
        let (host, suffix) = authority.split_at(authority.find(':').unwrap_or(authority.len()));
        if host.is_empty()
            || !host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~'))
        {
            return None;
        }
        (host, suffix)
    };
    let port = if suffix.is_empty() {
        None
    } else {
        let digits = suffix.strip_prefix(':')?;
        if !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        Some(digits.parse().ok()?)
    };
    Some((host, port))
}

/// Parse an HTTP(S) base endpoint with an optional default for bare authorities.
///
/// Hosts must be ASCII. Encode internationalized names as Punycode first.
/// Reject userinfo, queries, fragments and malformed authorities with
/// `ConfigInvalid` without exposing the input. Remove trailing slashes from
/// base paths and keep `/` for the root.
pub fn parse_http_endpoint(input: &str, default_scheme: Option<Scheme>) -> Result<Uri> {
    let invalid = || Error::new(ErrorKind::ConfigInvalid, "invalid HTTP endpoint");
    if input.contains(['?', '#', '\\'])
        || input.contains(|c: char| c.is_control() || c.is_whitespace())
    {
        return Err(invalid());
    }
    let (scheme, rest) = match input.split_once("://") {
        Some((scheme, rest)) if !scheme.contains('/') => (scheme, rest),
        _ => (default_scheme.as_ref().ok_or_else(invalid)?.as_str(), input),
    };
    let scheme = if scheme.eq_ignore_ascii_case("https") {
        Scheme::HTTPS
    } else if scheme.eq_ignore_ascii_case("http") {
        Scheme::HTTP
    } else {
        return Err(invalid());
    };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    parse_host_port(authority).ok_or_else(invalid)?;
    let path = path.trim_end_matches('/');
    Uri::builder()
        .scheme(scheme)
        .authority(authority.to_ascii_lowercase())
        .path_and_query(if path.is_empty() { "/" } else { path })
        .build()
        .map_err(|_| invalid())
}

/// Format a base URI returned by [`parse_http_endpoint`] without a trailing slash.
///
/// # Panics
///
/// Panics if the URI lacks a scheme or authority.
pub fn format_http_endpoint(uri: &Uri) -> String {
    format!(
        "{}://{}{}",
        uri.scheme_str().unwrap(),
        uri.authority().unwrap(),
        uri.path().trim_end_matches('/')
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalized_endpoint_must_be_usable_as_an_http_uri() {
        let uri = parse_http_endpoint("HTTPS://xn--fsqu00a.example:9443/base/", None).unwrap();
        assert_eq!(uri.path(), "/base");
        assert_eq!(
            format_http_endpoint(&uri),
            "https://xn--fsqu00a.example:9443/base"
        );
        for invalid in [
            "https://例子.example/base",
            "https://%E4%BE%8B%E5%AD%90.example",
            "https://%61%31%2d%5F%7e%2Eexample",
            "https://[abcd]",
            "https://[::1]extra",
            "https://host:+80",
            "https://host:abc",
            "https://host,other",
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
                parse_http_endpoint(invalid, None).unwrap_err().kind(),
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
        assert_eq!(
            format_http_endpoint(&parse_http_endpoint(endpoint, None).unwrap()),
            endpoint.trim_end_matches('/')
        );
        let uri = parse_http_endpoint("https://example.org/dav/Smith,Jane/", None).unwrap();
        assert_eq!(uri.path(), "/dav/Smith,Jane");
        assert!(parse_http_endpoint("host", None).is_err());
        assert!(parse_http_endpoint("host", Some("ftp".parse().unwrap())).is_err());
        for input in ["host", "https://host", "https://host/"] {
            let uri = parse_http_endpoint(input, Some(Scheme::HTTPS)).unwrap();
            assert_eq!(uri.path(), "/");
            assert_eq!(format_http_endpoint(&uri), "https://host");
        }
        for input in [
            "host",
            "localhost:9000/base",
            "proxy.example:9443/route/https://origin.example",
            "[::1]:9000",
            "http://host:80",
            "https://host:443/base/%2F/",
            "https://host/path,other",
            "https://host/remote.php/dav/files/alice@example.org/",
        ] {
            parse_http_endpoint(input, Some(Scheme::HTTP)).unwrap();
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
            let err = parse_http_endpoint(input, Some(Scheme::HTTP)).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
            assert!(!format!("{err} {err:?}").contains("secret"));
        }
    }
}
