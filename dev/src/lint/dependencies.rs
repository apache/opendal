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

use anyhow::{Context, Result, ensure};
use std::path::Path;
use std::process::Command;

use super::{Check, Lint, Violation};

pub(super) const NON_SIGNING: Lint = Lint {
    name: "deps_non_signing_no_reqsign",
    summary: "Keep non-signing builds free of Reqsign.",
    why: "Core and filesystem users do not need request signing.",
    how_to_fix: "Follow the reverse dependency chain and gate signing behind the service feature that uses it.",
    check: Check::Single(non_signing),
};

pub(super) const PROVIDER_FREE: Lint = Lint {
    name: "deps_provider_free_tls_no_crypto",
    summary: "Keep provider-free TLS builds free of bundled crypto providers.",
    why: "Applications using provider-free TLS choose their own crypto implementation.",
    how_to_fix: "Disable provider defaults on the dependency that pulls in the unwanted crate.",
    check: Check::Single(provider_free),
};

pub(super) const NATIVE: Lint = Lint {
    name: "deps_native_signing_single_crypto",
    summary: "Use only the default AWS-LC signing provider in native builds.",
    why: "Multiple signing providers duplicate crypto code and increase build cost.",
    how_to_fix: "Enable reqsign-crypto-aws-lc-rs, disable reqsign-crypto-rustcrypto, and remove direct dependencies on md-5 and sha2.",
    check: Check::Single(native),
};

pub(super) const EXCLUDE_URL: Lint = Lint {
    name: "deps_exclude_url",
    summary: "Keep opendal-core and HTTP services free of url and idna.",
    why: "Core and HTTP services parse ASCII/Punycode endpoints with opendal_core::raw::parse_http_endpoint over http::Uri to avoid pulling url and idna into dependency trees.",
    how_to_fix: "Use opendal_core::raw::parse_http_endpoint and format_http_endpoint instead of url::Url, and remove the dependency chain pulling in url or idna.",
    check: Check::Single(exclude_url),
};

// All HTTP services whose dependency graphs are free of `url` and `idna`.
// `services-dropbox` still depends on `url` directly and `services-hf` pulls
// `url` transitively through `hf-xet`.
const URL_FREE_HTTP_SERVICES: &str = concat!(
    "services-aliyun-drive,",
    "services-azblob,",
    "services-azdls,",
    "services-azfile,",
    "services-b2,",
    "services-baidu-netdisk,",
    "services-cloudflare-kv,",
    "services-cos,",
    "services-d1,",
    "services-dbfs,",
    "services-etcd,",
    "services-gcs,",
    "services-gcs-grpc,",
    "services-gdrive,",
    "services-ghac,",
    "services-github,",
    "services-http,",
    "services-koofr,",
    "services-lakefs,",
    "services-obs,",
    "services-onedrive,",
    "services-oss,",
    "services-pcloud,",
    "services-remotestorage,",
    "services-s3,",
    "services-seafile,",
    "services-swift,",
    "services-tos,",
    "services-upyun,",
    "services-vercel-artifacts,",
    "services-vercel-blob,",
    "services-webdav,",
    "services-webhdfs,",
    "services-yandex-disk"
);

fn non_signing(root: &Path) -> Result<Vec<Violation>> {
    let mut violations = graph(
        root,
        &["-p", "opendal-core", "--all-features"],
        &["reqsign-core"],
        None,
    )?;
    violations.extend(graph(
        root,
        &["-p", "opendal", "--features", "services-fs"],
        &["reqsign-core"],
        None,
    )?);
    Ok(violations)
}

fn provider_free(root: &Path) -> Result<Vec<Violation>> {
    graph(
        root,
        &[
            "-p",
            "opendal",
            "--no-default-features",
            "--features",
            "services-s3,services-azblob,services-gcs,services-upyun,http-transport-reqwest-rustls-no-provider",
            "--edges",
            "normal,build",
        ],
        &[
            "ring",
            "aws-lc-rs",
            "aws-lc-sys",
            "reqsign-crypto-aws-lc-rs",
            "reqsign-crypto-rustcrypto",
        ],
        None,
    )
}

fn native(root: &Path) -> Result<Vec<Violation>> {
    graph(
        root,
        &[
            "-p",
            "opendal",
            "--features",
            "services-s3,services-azblob,services-gcs,services-upyun",
            "--target",
            "x86_64-unknown-linux-gnu",
            "--edges",
            "normal,build",
        ],
        &["reqsign-crypto-rustcrypto", "md-5", "sha2"],
        Some("reqsign-crypto-aws-lc-rs"),
    )
}

fn exclude_url(root: &Path) -> Result<Vec<Violation>> {
    let mut violations = graph(
        root,
        &[
            "-p",
            "opendal-core",
            "--all-features",
            "--edges",
            "normal,build",
        ],
        &["url", "idna"],
        None,
    )?;
    violations.extend(graph(
        root,
        &[
            "-p",
            "opendal",
            "--no-default-features",
            "--features",
            URL_FREE_HTTP_SERVICES,
            "--edges",
            "normal,build",
        ],
        &["url", "idna"],
        None,
    )?);
    Ok(violations)
}

fn tree(root: &Path, args: &[&str], extra: &[&str]) -> Result<String> {
    let output = Command::new("cargo")
        .current_dir(root)
        .args(["tree", "--locked", "--manifest-path"])
        .arg(root.join("rust/Cargo.toml"))
        .args(args)
        .args(extra)
        .output()
        .context("failed to run cargo tree")?;
    ensure!(
        output.status.success(),
        "cargo tree {} {} failed: {}",
        args.join(" "),
        extra.join(" "),
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(String::from_utf8(output.stdout)?)
}

fn contains(tree: &str, name: &str) -> bool {
    tree.lines()
        .any(|line| line.split_whitespace().next() == Some(name))
}

fn chain(name: &str, tree: &str) -> String {
    format!(
        "   | cargo tree -i {name}\n{}",
        tree.lines()
            .map(|line| format!("   | {line}"))
            .collect::<Vec<_>>()
            .join("\n")
    )
}

fn graph(
    root: &Path,
    args: &[&str],
    forbidden: &[&str],
    required: Option<&str>,
) -> Result<Vec<Violation>> {
    let target = format!("cargo tree {}", args.join(" "));
    let graph = tree(root, args, &["--prefix", "none"])?;
    let mut violations = Vec::new();
    for &name in forbidden {
        if contains(&graph, name) {
            let mut violation = Violation::new(&target, format!("unexpected dependency `{name}`"));
            let reverse = tree(root, args, &["-i", name]).unwrap_or_else(|err| format!("{err:#}"));
            violation.snippet = chain(name, &reverse);
            violations.push(violation);
        }
    }
    if let Some(name) = required
        && !contains(&graph, name)
    {
        violations.push(Violation::new(
            target,
            format!("missing dependency `{name}`"),
        ));
    }
    Ok(violations)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_only_package_names() {
        let tree = "ring-buffer v1.0.0\nother v1.2.3 (/tmp/ring)\nmd-5 v0.10.0 (*)\n";
        assert!(contains(tree, "md-5"));
        assert!(!contains(tree, "ring"));
        assert!(!contains(tree, "v1.0.0"));
    }

    #[test]
    fn retains_reverse_edges() {
        assert_eq!(
            chain("ring", "ring v1\n└── client v2\n"),
            "   | cargo tree -i ring\n   | ring v1\n   | └── client v2"
        );
    }
}
