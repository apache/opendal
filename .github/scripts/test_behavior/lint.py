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

"""Keep service-specific exceptions out of the shared Rust behavior suite."""

import re
import sys
from collections import Counter
from pathlib import Path

SUITE = Path("rust/opendal/tests/behavior")
ALLOWLIST = Path(__file__).with_name("rust-allowlist.txt")
# Track occurrences by function so unrelated edits don't shift the baseline.
SITE = re.compile(
    r"\bfn\s+(?P<function>\w+)"
    r"|\bscheme\s*\(\s*\)"
    r"|\b\w+_SCHEME\b"
    r"|\bOPENDAL_TEST_\w+"
    r"|\breturn\s+Ok\s*\(\s*\(\s*\)\s*\)"
)
ISSUE = re.compile(r"https://github\.com/[\w.-]+/[\w.-]+/issues/[1-9]\d*(?=\s|$)")
CASE = r"(?:behavior::)?[a-zA-Z_]\w*"
SKIP = re.compile(rf"OPENDAL_TEST_SKIP={CASE}(?:,{CASE})*")


def sites(source):
    function = "<module>"
    # Preserve string literals (including URLs and glob patterns) when stripping comments.
    source = re.sub(
        r'("(?:\\.|[^"\\])*")|//[^\n]*|/\*.*?\*/',
        lambda match: match[1] or " ",
        source,
        flags=re.S,
    )
    for match in SITE.finditer(source):
        if match["function"]:
            function = match["function"]
        else:
            kind = re.sub(r"\s+", "", match[0])
            yield function, "return Ok(())" if kind == "returnOk(())" else kind


def check_suite():
    allowed = Counter(
        line for line in ALLOWLIST.read_text().splitlines() if line and not line.startswith("#")
    )
    for path in sorted(SUITE.rglob("*.rs")):
        for function, kind in sites(path.read_text()):
            site = f"{path.relative_to(SUITE)}:{function} {kind}"
            if allowed[site]:
                allowed[site] -= 1
            else:
                yield f"{path}: new non-portable occurrence in {function}: {kind}"
    for site in allowed.elements():
        yield f"{ALLOWLIST}: remove stale entry: {site}"


def check_setup(lines):
    for index, line in enumerate(lines):
        line = line.strip()
        if "OPENDAL_TEST_SKIP" not in line or line.startswith("#"):
            continue
        comment = lines[index - 1].strip() if index else ""
        if not (
            comment.startswith("#")
            and ISSUE.search(comment)
            and re.search(r"[a-zA-Z]", ISSUE.sub("", comment))
        ):
            yield f"{index + 1}: explain OPENDAL_TEST_SKIP and link a GitHub issue on the preceding comment line"
        if line.startswith("echo "):
            line = line[5:].split(">>", 1)[0].strip().strip("\"'")
        if not SKIP.fullmatch(line) or lines[index].count("OPENDAL_TEST_SKIP") != 1:
            yield f"{index + 1}: expected OPENDAL_TEST_SKIP with comma-separated exact case names"


def main():
    errors = list(check_suite())
    for path in sorted(Path(".github/services").glob("*/*/action.yml")):
        for error in check_setup(path.read_text().splitlines()):
            errors.append(f"{path}:{error}")
    for error in errors:
        print(error, file=sys.stderr)
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
