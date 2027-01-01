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

"""Plan which reusable CI workflows should run for a fork branch."""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
GITHUB_DIR = SCRIPT_DIR.parent.parent
WORKFLOWS_DIR = GITHUB_DIR / "workflows"


def _load_behavior_plan():
    behavior_plan_path = GITHUB_DIR / "scripts" / "test_behavior" / "plan.py"
    spec = importlib.util.spec_from_file_location(
        "_opendal_test_behavior_plan", behavior_plan_path
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


behavior_plan = _load_behavior_plan()

PATH_FILTERED_WORKFLOWS: dict[str, str] = {
    "core": "ci_core.yml",
    "docsrs": "ci_docsrs.yml",
    "odev": "ci_odev.yml",
    "website": "ci_website.yml",
    "edge": "test_edge.yml",
    "binding_c": "ci_bindings_c.yml",
    "binding_cpp": "ci_bindings_cpp.yml",
    "binding_d": "ci_bindings_d.yml",
    "binding_dart": "ci_bindings_dart.yml",
    "binding_dotnet": "ci_bindings_dotnet.yml",
    "binding_go": "ci_bindings_go.yml",
    "binding_haskell": "ci_bindings_haskell.yml",
    "binding_java": "ci_bindings_java.yml",
    "binding_lua": "ci_bindings_lua.yml",
    "binding_moonbit": "ci_bindings_moonbit.yml",
    "binding_nodejs": "ci_bindings_nodejs.yml",
    "binding_ocaml": "ci_bindings_ocaml.yml",
    "binding_php": "ci_bindings_php.yml",
    "binding_python": "ci_bindings_python.yml",
    "binding_ruby": "ci_bindings_ruby.yml",
    "binding_swift": "ci_bindings_swift.yml",
    "binding_web": "ci_bindings_web.yml",
    "binding_zig": "ci_bindings_zig.yml",
}


def _strip_yaml_scalar(raw: str) -> str:
    value = raw.strip()
    if not value:
        return ""
    if value[0] in ("'", '"'):
        quote = value[0]
        end = value.find(quote, 1)
        if end != -1:
            return value[1:end]
        return value[1:]
    # Strip trailing inline comment from unquoted scalar.
    comment_idx = value.find(" #")
    if comment_idx != -1:
        value = value[:comment_idx].rstrip()
    return value


def _parse_inline_list(raw: str) -> list[str]:
    inner = raw.strip()[1:-1].strip()
    if not inner:
        return []
    return [_strip_yaml_scalar(part) for part in inner.split(",") if part.strip()]


def extract_pr_paths(workflow_text: str) -> list[str] | None:
    """Extract `on.pull_request.paths` from a GitHub Actions workflow YAML."""
    lines = workflow_text.splitlines()

    def find_section(
        start: int, end: int, parent_indent: int, key: str
    ) -> tuple[int, int, str] | None:
        key_re = re.compile(rf"^( *)['\"]?{re.escape(key)}['\"]?\s*:(.*)$")
        idx = start
        while idx < end:
            line = lines[idx]
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                idx += 1
                continue
            indent = len(line) - len(line.lstrip(" "))
            if indent <= parent_indent:
                break
            match = key_re.match(line)
            if match:
                section_indent = len(match.group(1))
                # Only match direct children of the parent block.
                if section_indent > parent_indent:
                    sec_end = idx + 1
                    while sec_end < end:
                        next_line = lines[sec_end]
                        next_stripped = next_line.strip()
                        if next_stripped and not next_stripped.startswith("#"):
                            next_indent = len(next_line) - len(next_line.lstrip(" "))
                            if next_indent <= section_indent:
                                break
                        sec_end += 1
                    return idx, sec_end, match.group(2).strip()
            idx += 1
        return None

    # Find top-level `on:` section (indent == 0).
    on_section = find_section(0, len(lines), -1, "on")
    if on_section is None:
        return None
    on_start, on_end, _ = on_section
    on_indent = len(lines[on_start]) - len(lines[on_start].lstrip(" "))

    pr_section = find_section(on_start + 1, on_end, on_indent, "pull_request")
    if pr_section is None:
        return None
    pr_start, pr_end, _ = pr_section
    pr_indent = len(lines[pr_start]) - len(lines[pr_start].lstrip(" "))

    paths_section = find_section(pr_start + 1, pr_end, pr_indent, "paths")
    if paths_section is None:
        return None
    paths_start, paths_end, inline = paths_section
    if inline.startswith("[") and inline.endswith("]"):
        return _parse_inline_list(inline)

    patterns: list[str] = []
    for idx in range(paths_start + 1, paths_end):
        stripped = lines[idx].strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("-"):
            item = _strip_yaml_scalar(stripped[1:])
            if item:
                patterns.append(item)
    return patterns


def glob_to_regex(pattern: str) -> re.Pattern[str]:
    """Convert a GitHub Actions path filter glob into a full-match regex."""
    pattern = pattern.removeprefix("./")
    out: list[str] = ["^"]
    i = 0
    n = len(pattern)
    while i < n:
        if pattern[i : i + 3] == "**/":
            out.append("(?:.*/)?")
            i += 3
        elif pattern[i : i + 2] == "**":
            out.append(".*")
            i += 2
        elif pattern[i] == "*":
            out.append("[^/]*")
            i += 1
        elif pattern[i] == "?":
            out.append("[^/]")
            i += 1
        else:
            out.append(re.escape(pattern[i]))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def matches_paths(changed_files: list[str], patterns: list[str]) -> bool:
    """Evaluate GitHub Actions `paths` patterns against changed repository paths."""
    compiled: list[tuple[bool, re.Pattern[str]]] = []
    for raw in patterns:
        negated = raw.startswith("!")
        pat = raw[1:] if negated else raw
        compiled.append((negated, glob_to_regex(pat)))

    for path in changed_files:
        normalized = path.removeprefix("./")
        matched = False
        for negated, regex in compiled:
            if regex.match(normalized):
                matched = not negated
        if matched:
            return True
    return False


def load_workflow_paths(workflows_dir: Path = WORKFLOWS_DIR) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for key, filename in PATH_FILTERED_WORKFLOWS.items():
        wf_path = workflows_dir / filename
        patterns = extract_pr_paths(wf_path.read_text(encoding="utf-8"))
        if patterns is None:
            raise ValueError(f"Missing on.pull_request.paths in {wf_path}")
        result[key] = patterns
    return result


def needs_reproduction(files: list[str]) -> bool:
    # Check the archive builder, files shared by every archive, and release tooling.
    return matches_paths(
        files,
        [
            "dev/release.toml",
            "dev/pyproject.toml",
            "dev/uv.lock",
            "dev/src/odev/__init__.py",
            "dev/src/odev/cli.py",
            "dev/src/odev/release/**",
            "dev/scripts/verify_source_reproducibility.py",
            "dev/scripts/sign_source_release.py",
            "dev/scripts/compose_atr.py",
            "dev/scripts/dependencies.py",
            "dev/scripts/release_*.py",
            "dev/scripts/release_go/**",
            "LICENSE",
            "NOTICE",
            "CHANGELOG.md",
            "justfile",
            ".github/workflows/ci_odev.yml",
            ".github/workflows/release_go*.yml",
            ".github/workflows/weekly_release.yml",
            ".github/workflows/release_lifecycle.yml",
            ".github/workflows/release_publish.yml",
            ".github/workflows/release-compose.yml",
        ],
    )


def plan_fork_ci(
    changed_files: list[str],
    *,
    workflows_dir: Path = WORKFLOWS_DIR,
    always_check: bool = False,
) -> dict[str, Any]:
    normalized_files = [f.strip() for f in changed_files if f.strip()]
    workflow_paths = load_workflow_paths(workflows_dir)

    result: dict[str, Any] = {
        "check": bool(normalized_files) or always_check,
    }
    selected: list[str] = []
    if result["check"]:
        selected.append("check")

    for key, patterns in workflow_paths.items():
        hit = matches_paths(normalized_files, patterns)
        result[key] = hit
        if hit:
            selected.append(key)

    behavior_result = behavior_plan.plan(normalized_files, "pr")
    behavior_hit = any(behavior_result["components"].values())
    result["behavior"] = behavior_hit
    if behavior_hit:
        selected.append("behavior")

    result["java_full"] = any(
        f.startswith("bindings/java/") or f == ".github/workflows/ci_bindings_java.yml"
        for f in normalized_files
    )
    result["odev_reproduce"] = needs_reproduction(normalized_files)
    result["selected"] = selected
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Select reusable CI workflows to run for a fork branch."
    )
    parser.add_argument(
        "--files-stdin",
        action="store_true",
        help="Read newline-separated changed files from stdin.",
    )
    parser.add_argument(
        "--reproduce-only",
        action="store_true",
        help="Print only the source reproducibility decision for odev CI.",
    )
    parser.add_argument(
        "--always-check",
        action="store_true",
        help="Run the lightweight Check workflow even when no changed files are detected.",
    )
    parser.add_argument(
        "files",
        nargs="*",
        help="Changed file paths relative to repository root.",
    )
    args = parser.parse_args(argv)

    files = list(args.files)
    if args.files_stdin:
        files.extend(line.strip() for line in sys.stdin if line.strip())

    if args.reproduce_only:
        print(json.dumps(needs_reproduction(files)))
        return 0

    output = plan_fork_ci(files, always_check=args.always_check)
    print(json.dumps(output))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
