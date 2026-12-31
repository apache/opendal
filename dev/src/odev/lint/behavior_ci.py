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

import re
from pathlib import Path

from . import Lint, Violation

HARNESS = Lint(
    "behavior_ci_requires_harness_env",
    "Require explicit harness selection on service setup steps.",
    "Setup exceptions depend on the selected test harness.",
    "Set env.TEST_HARNESS directly below each service action's uses line.",
)
ISSUE = Lint(
    "behavior_ci_skip_requires_issue",
    "Scope setup skips to a known harness and a documented issue.",
    "A broad or undocumented skip can silently disable portable coverage.",
    "Use exact case names and a TEST_HARNESS guard with an adjacent explanation and issue URL as in rust/opendal/tests/behavior/README.md.",
)

LINTS = [HARNESS, ISSUE]
GUARD = re.compile(r'^if \[ "\$\{TEST_HARNESS:-rust\}" = (\w+) \]; then$')
URL = re.compile(r"https://github\.com/[\w.-]+/[\w.-]+/issues/[1-9]\d*(?:\s|$)")
CASE = r"(?:behavior::)?[a-zA-Z_]\w*"
SKIP = re.compile(rf'echo "OPENDAL_TEST_SKIP={CASE}(?:,{CASE})*" >> "\$GITHUB_ENV"')


def check(rules):
    actions = Path(".github/actions")
    harnesses = {"fuzz": actions / "fuzz_test"}
    for action in actions.iterdir():
        if action.is_dir() and action.name.startswith("test_behavior_binding_"):
            harnesses[action.name.removeprefix("test_behavior_binding_")] = action

    if HARNESS in rules:
        for name, action in sorted(harnesses.items()):
            for path in sorted(action.glob("action.y*ml")):
                lines = [s.strip() for s in path.read_text(encoding="utf-8").splitlines()]
                selector = f"TEST_HARNESS: {name}"
                for i, line in enumerate(lines):
                    if line.removeprefix("- ").startswith("uses: ./.github/services/") and lines[
                        i + 1 : i + 3
                    ] != ["env:", selector]:
                        yield (
                            HARNESS,
                            Violation.source(path, i + 1, f"set {selector} on the service setup step"),
                        )

    if ISSUE in rules:
        for path in sorted(Path(".github/services").glob("*/*/action.y*ml")):
            lines = [s.strip() for s in path.read_text(encoding="utf-8").splitlines()]
            for i, line in enumerate(lines):
                if "OPENDAL_TEST_SKIP" not in line or line.startswith("#"):
                    continue
                guard = GUARD.fullmatch(lines[i - 2]) if i >= 2 else None
                if not guard or lines[i + 1 : i + 2] != ["fi"]:
                    yield (
                        ISSUE,
                        Violation.source(
                            path,
                            i + 1,
                            "scope OPENDAL_TEST_SKIP to a TEST_HARNESS block",
                        ),
                    )
                elif guard[1] != "rust" and guard[1] not in harnesses:
                    yield (
                        ISSUE,
                        Violation.source(path, i + 1, f"unknown TEST_HARNESS: {guard[1]}"),
                    )
                reason = lines[i - 1] if i else ""
                if not (
                    reason.startswith("#")
                    and URL.search(reason)
                    and re.search("[a-zA-Z]", URL.sub("", reason))
                ):
                    yield (
                        ISSUE,
                        Violation.source(
                            path,
                            i + 1,
                            "explain the skip and link a GitHub issue on the preceding line",
                        ),
                    )
                if not SKIP.fullmatch(line):
                    yield (
                        ISSUE,
                        Violation.source(path, i + 1, "expected comma-separated exact case names"),
                    )
