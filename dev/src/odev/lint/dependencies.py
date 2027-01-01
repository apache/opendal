# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from . import Lint, Violation, cargo

NON_SIGNING = Lint(
    "deps_non_signing_no_reqsign",
    "Keep non-signing builds free of Reqsign.",
    "Core and filesystem users do not need request signing.",
    "Follow the reverse dependency chain and gate signing behind the service feature that uses it.",
)
PROVIDER_FREE = Lint(
    "deps_provider_free_tls_no_crypto",
    "Keep provider-free TLS builds free of bundled crypto providers.",
    "Applications using provider-free TLS choose their own crypto implementation.",
    "Disable provider defaults on the dependency that pulls in the unwanted crate.",
)
NATIVE = Lint(
    "deps_native_signing_single_crypto",
    "Use only the default AWS-LC signing provider in native builds.",
    "Multiple signing providers duplicate crypto code and increase build cost.",
    "Enable reqsign-crypto-aws-lc-rs, disable reqsign-crypto-rustcrypto, and remove direct dependencies on md-5 and sha2.",
)
EXCLUDE_URL = Lint(
    "deps_exclude_url",
    "Keep opendal-core and HTTP services free of url and idna.",
    "Core and HTTP services parse ASCII/Punycode endpoints with opendal_core::raw::parse_http_endpoint over http::Uri to avoid pulling url and idna into dependency trees.",
    "Use opendal_core::raw::parse_http_endpoint and format_http_endpoint instead of url::Url, and remove the dependency chain pulling in url or idna.",
)

LINTS = [NON_SIGNING, PROVIDER_FREE, NATIVE, EXCLUDE_URL]

SIGNING = "services-s3,services-azblob,services-gcs,services-ghac,services-upyun"
# Dropbox uses url directly and hf-xet pulls it in transitively.
HTTP = ",".join(
    f"services-{name}"
    for name in [
        "aliyun-drive",
        "azblob",
        "azdls",
        "azfile",
        "b2",
        "baidu-netdisk",
        "cos",
        "gcs",
        "gcs-grpc",
        "gdrive",
        "ghac",
        "github",
        "http",
        "koofr",
        "obs",
        "onedrive",
        "oss",
        "pcloud",
        "remotestorage",
        "s3",
        "seafile",
        "swift",
        "tos",
        "upyun",
        "webdav",
        "webhdfs",
        "yandex-disk",
    ]
)


def graph(args, forbidden, required=None):
    command = ["tree", "--locked", "--manifest-path", "rust/Cargo.toml", *args.split()]
    packages = {}
    for row in cargo(*command, "--prefix", "none").splitlines():
        match row.split():
            case [name, version, *_] if version.startswith("v"):
                packages.setdefault(name, set()).add(version[1:])
    for name in forbidden:
        for version in sorted(packages.get(name, ())):
            spec = name if len(packages[name]) == 1 else f"{name}@{version}"
            reverse = cargo(*command, "-i", spec)
            chain = "\n".join(f"   | {line}" for line in reverse.splitlines())
            yield Violation(
                f"unexpected dependency `{name}`",
                f"cargo tree {args}",
                f"   | cargo tree -i {spec}\n{chain}",
            )
    if required and required not in packages:
        yield Violation(
            f"missing dependency `{required}`",
            f"cargo tree {args}",
            f"   | expected {required}",
        )


def check(rules):
    core = "-p opendal-core --all-features"
    if NON_SIGNING in rules:
        for args in [core, "-p opendal --features services-fs"]:
            for violation in graph(args, ["reqsign-core"]):
                yield NON_SIGNING, violation
    if PROVIDER_FREE in rules:
        args = f"-p opendal --no-default-features --features {SIGNING},http-transport-reqwest-rustls-no-provider --edges normal,build"
        for violation in graph(
            args,
            [
                "ring",
                "aws-lc-rs",
                "aws-lc-sys",
                "reqsign-crypto-aws-lc-rs",
                "reqsign-crypto-rustcrypto",
            ],
        ):
            yield PROVIDER_FREE, violation
    if NATIVE in rules:
        args = f"-p opendal --features {SIGNING} --target x86_64-unknown-linux-gnu --edges normal,build"
        for violation in graph(
            args,
            ["reqsign-crypto-rustcrypto", "md-5", "sha2"],
            "reqsign-crypto-aws-lc-rs",
        ):
            yield NATIVE, violation
    if EXCLUDE_URL in rules:
        for args in [core, f"-p opendal --no-default-features --features {HTTP}"]:
            for violation in graph(f"{args} --edges normal,build", ["url", "idna"]):
                yield EXCLUDE_URL, violation
