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

"""Shared with the release scripts, which run with the standard library alone."""

import re
import subprocess
import tomllib
from pathlib import Path

INVENTORY_PATH = "dev/release.toml"
LEGACY_PATH = "dev/src/release/package.rs"
FINAL_VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


def current_package_name(name):
    return "rust" if name == "core" else name


def parse_version(value):
    match = FINAL_VERSION.fullmatch(value)
    if not match or any(int(n) >= 2**64 for n in match.groups()):
        raise ValueError(f"expected a final semantic version: {value}")
    return tuple(map(int, match.groups()))


def next_incompatible_version(version):
    major, minor, patch = version
    if major:
        return major + 1, 0, 0
    if minor:
        return 0, minor + 1, 0
    return 0, 0, patch + 1


def package_versions(packages):
    # Preserve historical archive names but reject ambiguous core/rust pairs.
    versions = {}
    seen = set()
    for package in packages:
        path = package["path"]
        name = current_package_name(path)
        if name in seen:
            raise ValueError(f"duplicate release package: {path}")
        seen.add(name)
        parse_version(package["version"])
        versions[path] = package["version"]
    return versions


def read_packages(root):
    packages = tomllib.loads((root / INVENTORY_PATH).read_text(encoding="utf-8"))["packages"]
    versions = package_versions(packages)
    for package in packages:
        for dependency in package["dependencies"]:
            if dependency not in versions:
                raise ValueError(f"unknown release dependency: {dependency}")
    return [{"path": p["path"], "version": p["version"], "dependencies": p["dependencies"]} for p in packages]


def parse_package_versions(source, path):
    if path == LEGACY_PATH:
        entries = re.findall(r'make_package\(\s*"([^"\n]+)",\s*"([^"\n]+)"', source)
        return package_versions({"path": name, "version": version} for name, version in entries)
    return package_versions(tomllib.loads(source)["packages"])


def versions_at(ref, root=Path(".")):
    # Only the absence of the TOML file permits falling back to a Rust inventory.
    exists = subprocess.check_output(["git", "ls-tree", "--name-only", ref, INVENTORY_PATH], cwd=root)
    path = INVENTORY_PATH if exists else LEGACY_PATH
    source = subprocess.check_output(["git", "show", f"{ref}:{path}"], cwd=root, encoding="utf-8")
    return parse_package_versions(source, path)
