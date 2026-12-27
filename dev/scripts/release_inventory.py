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

"""Read package paths and versions from the Rust release inventory."""

import re


def current_package_name(name):
    return "rust" if name == "core" else name


def parse_package_versions(inventory: str) -> dict[str, str]:
    # Archive names belong to the candidate, even when a newer workflow reads it.
    versions = {}
    seen = set()
    for name, version in re.findall(r'make_package\(\s*"([^"\n]+)",\s*"([^"\n]+)"', inventory):
        if current_package_name(name) in seen:
            raise ValueError(f"duplicate release package: {name}")
        seen.add(current_package_name(name))
        versions[name] = version
    return versions


def rust_package(versions):
    for name in ("rust", "core"):
        if name in versions:
            return name
    raise ValueError("missing Rust source package")
