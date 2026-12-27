#!/usr/bin/env python3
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

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

GREEN = "\033[32;1m"
ENDCOLOR = "\033[0m"


def verify_archive(archive):
    signature = archive.with_name(archive.name + ".asc")
    checksum = archive.with_name(archive.name + ".sha512")
    for sidecar in (signature, checksum):
        if not sidecar.is_file():
            raise ValueError(f"missing required sidecar: {sidecar.name}")

    print(f"> Checking {archive.name}", flush=True)
    subprocess.run(["gpg", "--batch", "--verify", signature, archive], check=True)
    print(f"{GREEN}> Verified the signature for {archive.name}{ENDCOLOR}")

    expected = re.fullmatch(
        r"([0-9a-fA-F]{128}) [ *]" + re.escape(archive.name),
        checksum.read_text(encoding="ascii").rstrip("\n"),
    )
    if expected is None:
        raise ValueError(f"{checksum.name} must contain a SHA-512 for {archive.name}")
    with archive.open("rb") as data:
        actual = hashlib.file_digest(data, "sha512").hexdigest()
    if actual != expected[1].lower():
        raise ValueError(f"SHA-512 mismatch for {archive.name}")
    print(f"{GREEN}> Verified the SHA-512 for {archive.name}{ENDCOLOR}")


def extract_archive(archive, directory):
    subprocess.run(["tar", "-xzf", archive, "-C", directory], check=True)
    return directory / archive.name.removesuffix(".tar.gz")


def check_license_files(directory):
    for name in ("LICENSE", "NOTICE"):
        if not (directory / name).is_file():
            raise ValueError(f"{directory.name} is missing {name}")
        print(f"{GREEN}> {name} exists in {directory}{ENDCOLOR}")


def build_core(dir):
    print("Start building opendal core", flush=True)

    subprocess.run(
        ["cargo", "build", "--release"],
        cwd=dir / ("rust" if dir.name.startswith("apache-opendal-rust-") else "core"),
        check=True,
    )
    print(f"{GREEN}Success to build opendal core{ENDCOLOR}")


def build_java_binding(dir):
    print("Start building opendal java binding", flush=True)

    subprocess.run(
        [
            "./mvnw",
            "clean",
            "install",
            "-DskipTests=true",
            "-Dcargo-build.profile=release",
        ],
        check=True,
        cwd=dir / "bindings/java",
    )
    print(f"> {GREEN}Success to build opendal java binding{ENDCOLOR}")


def build_go_binding(directory):
    print("Start building extracted OpenDAL Go binding", flush=True)
    build = subprocess.run(
        [
            "cargo",
            "build",
            "--release",
            "--locked",
            "--lib",
            "--features",
            "opendal/services-fs",
            "--message-format=json-render-diagnostics",
        ],
        cwd=directory / "bindings/c",
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    libraries = set()
    for line in build.stdout.splitlines():
        event = json.loads(line)
        if (
            event["reason"] == "compiler-artifact"
            and event["target"]["name"] == "opendal_c"
        ):
            libraries.update(
                path
                for path in event["filenames"]
                if Path(path).name
                in {"libopendal_c.so", "libopendal_c.dylib", "opendal_c.dll"}
            )
    if len(libraries) != 1:
        raise ValueError(f"expected one OpenDAL C shared library, got {libraries}")
    subprocess.run(
        ["go", "test", "-tags=opendal_external_lib", "./..."],
        cwd=directory / "bindings/go",
        env=os.environ
        | {"CGO_ENABLED": "0", "GOWORK": "off", "OPENDAL_C_LIB_PATH": libraries.pop()},
        check=True,
    )
    print(f"{GREEN}Success to build and test extracted OpenDAL Go binding{ENDCOLOR}")


def main(downloads):
    archives = sorted(downloads.glob("apache-opendal-*-src.tar.gz"))
    if not archives:
        raise ValueError("no OpenDAL source archives found")
    rust_prefixes = ("apache-opendal-core-", "apache-opendal-rust-")
    if sum(p.name.startswith(rust_prefixes) for p in archives) > 1:
        raise ValueError("multiple Rust source archives")
    # Authenticate all downloads before extracting or executing any of them.
    for archive in archives:
        verify_archive(archive)

    with tempfile.TemporaryDirectory(prefix="opendal-verify-") as temporary:
        for archive in archives:
            directory = extract_archive(archive, Path(temporary))
            check_license_files(directory)
            if directory.name.startswith(rust_prefixes):
                build_core(directory)
            if directory.name.startswith("apache-opendal-bindings-go-"):
                build_go_binding(directory)
            if directory.name.startswith("apache-opendal-bindings-java-"):
                if shutil.which("java"):
                    build_java_binding(directory)
                else:
                    print("Java is not found, skipped building java binding")


if __name__ == "__main__":
    try:
        main(Path.cwd())
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
