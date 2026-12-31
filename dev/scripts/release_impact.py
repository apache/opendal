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

"""Validate optional breaking declarations and freeze weekly version decisions."""

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from release_inventory import current_package_name, parse_package_versions

PLAN_PATH = ".release/plan.json"
INVENTORY_PATH = "dev/src/release/package.rs"
NON_STANDALONE_COMPONENTS = {"bindings/haskell", "bindings/ocaml", "bindings/zig"}
PENDING_BREAKING_ISSUE = "#9753"
# cargo-semver-checks 0.52.0 reserves this exit code for deny-level lint violations.
SEMVER_LINT_FAILURE_EXIT_CODE = 100
SEMVER_FACADE_PACKAGE = "opendal"
SEMVER_CORE_PACKAGE = "opendal-core"
SEMVER_WASM_PACKAGE = "opendal-service-opfs"
SEMVER_ROCKSDB_PACKAGES = {"opendal-service-rocksdb"}
SEMVER_FOUNDATIONDB_PACKAGES = {"opendal-service-foundationdb"}
SEMVER_PROTOC_PACKAGES = {
    "opendal-service-etcd",
    "opendal-service-gcs-grpc",
}
SEMVER_JAVA_PACKAGES = {"opendal-service-hdfs"}

# GitHub no longer returns these associations. The archived records identify
# the exact main commits and support their compatible release impact.
ARCHIVED_COMPATIBLE_PULLS = {
    # Frozen RC plan, ASF merge notification, and main push for #8480.
    # https://github.com/apache/opendal/blob/bc19f8e435b2eb0ab55b20b54f14bc725c40f220/.release/plan.json
    # https://lists.apache.org/thread/1vh8sxz9o1rz9k6gv4t3m5vf6c7p5mdm
    # https://lists.apache.org/thread/19phr0dnm8psrnl0dh7oby5twldw57k9
    "a003150b7a0f71ba40539eee5f29d2856c84f066": 8480,
    # ASF PR body, merge notification, main push, and declaration CI for #8521.
    # https://lists.apache.org/thread/5zl2fg2px19ytrjv60rtt8b78gtd1cl3
    # https://lists.apache.org/thread/0lo54pxsj2gt7hb6bgj0oonzlboy6jkx
    # https://lists.apache.org/thread/9bjsq1d99tmz6zvpbk8ycpo0t87lwrpx
    # https://github.com/apache/opendal/actions/runs/43728726540/job/132856236062
    "3b18186340324927e8fac7f5f8495297b55ab9ff": 8521,
}


def package_versions(ref=None):
    if ref:
        from release_lifecycle import command

        inventory = command("git", "show", f"{ref}:{INVENTORY_PATH}")
    else:
        inventory = Path(INVENTORY_PATH).read_text(encoding="utf-8")
    return {
        current_package_name(name): version
        for name, version in parse_package_versions(inventory).items()
    }


def parse_version(value):
    match = re.fullmatch(r"v?(\d+)\.(\d+)\.(\d+)", value.strip())
    if not match:
        raise ValueError(f"unsupported version: {value}")
    return tuple(int(part) for part in match.groups())


def next_incompatible_version(version):
    major, minor, patch = version
    if major != 0:
        return (major + 1, 0, 0)
    if minor != 0:
        return (0, minor + 1, 0)
    return (0, 0, patch + 1)


def format_version(version):
    return ".".join(str(part) for part in version)


def core_breaking_allowed(configured, baseline):
    return parse_version(configured) >= next_incompatible_version(
        parse_version(baseline)
    )


def ensure_core_breaking_allowed(configured, baseline):
    if core_breaking_allowed(configured, baseline):
        return
    base = parse_version(baseline)
    next_breaking = format_version(next_incompatible_version(base))
    line = f"{base[0]}.x" if base[0] != 0 else f"0.{base[1]}.x"
    raise ValueError(
        f"core breaking changes are closed on the {line} release line "
        f"(baseline {baseline}, configured core {configured}). "
        f"Make this change backwards-compatible, or defer it to the pending breaking changes tracking issue ({PENDING_BREAKING_ISSUE}). "
        f"To open the next core breaking window, first bump rust to {next_breaking} in {INVENTORY_PATH} on main."
    )


def resolve_baseline(baseline=None):
    if baseline:
        return baseline
    from release_lifecycle import latest_final_release_tag

    return latest_final_release_tag()


def breaking_declaration(pull, packages):
    body = re.sub(
        r"<!--.*?-->",
        "",
        (pull.get("body") or "").replace("\r\n", "\n"),
        flags=re.DOTALL,
    )
    # Headings in fenced migration examples are content, not section boundaries.
    heading_text = re.sub(
        r"(?ms)^(`{3,}|~{3,})[^\n]*\n.*?^\1[ \t]*$",
        lambda match: "".join("\n" if c == "\n" else " " for c in match[0]),
        body,
    )
    headings = list(re.finditer(r"^(#{1,6}) +(.+?)[ \t]*$", heading_text, re.MULTILINE))
    sections = []
    for index, heading in enumerate(headings):
        if heading[2].strip().lower() != "breaking changes":
            continue
        end = next(
            (h.start() for h in headings[index + 1 :] if len(h[1]) <= len(heading[1])),
            len(body),
        )
        sections.append(body[heading.end() : end].strip())
    if len(sections) > 1:
        raise ValueError("keep only one Breaking changes section")
    section = sections[0] if sections else ""
    labeled = any(
        label["name"] == "breaking-changes" for label in pull.get("labels", [])
    )
    if section.lower().rstrip(".").strip() in {
        "",
        "none",
        "n/a",
        "no breaking changes",
    }:
        if labeled:
            raise ValueError(
                "breaking-changes requires affected packages and migration instructions"
            )
        return None
    if not labeled:
        raise ValueError(
            "add the breaking-changes label or leave Breaking changes empty"
        )
    match = re.fullmatch(
        r"Affected packages: *([^\n]+)\n+Migration: *\n?([\s\S]+)",
        section,
        re.IGNORECASE,
    )
    if not match:
        raise ValueError(
            "expected Affected packages: <comma-separated names> followed by Migration: <instructions>"
        )
    affected = [current_package_name(name.strip().strip("`")) for name in match[1].split(",")]
    allowed = packages | NON_STANDALONE_COMPONENTS
    if not affected or len(affected) != len(set(affected)) or set(affected) - allowed:
        raise ValueError(
            f"invalid affected packages: {match[1]}; allowed: {', '.join(sorted(allowed))}"
        )
    migration = match[2].strip()
    if not re.search(r"[a-zA-Z0-9]", migration) or migration.lower().strip(" .-") in {
        "none",
        "n/a",
        "todo",
        "tbd",
    }:
        raise ValueError("provide migration instructions for the breaking change")
    return {"packages": sorted(affected), "migration": migration}


def source_commits(baseline, source):
    from release_lifecycle import command

    source = command("git", "rev-parse", f"{source}^{{commit}}")
    exists = command("git", "ls-tree", "--name-only", baseline, PLAN_PATH)
    if exists:
        previous = json.loads(command("git", "show", f"{baseline}:{PLAN_PATH}"))[
            "source"
        ]
    else:
        # Older candidates have a mechanical release commit off main, without a plan.
        previous = command("git", "merge-base", baseline, source)
    command("git", "merge-base", "--is-ancestor", previous, source)
    commits = command(
        "git", "rev-list", "--first-parent", "--reverse", f"{previous}..{source}"
    ).splitlines()
    return source, commits


def collect_plan(baseline, source, packages):
    from release_lifecycle import REPO, pages

    source, commits = source_commits(baseline, source)
    pulls = []
    for sha in commits:
        associated_pulls = pages(f"repos/{REPO}/commits/{sha}/pulls?per_page=100")
        if not associated_pulls and sha in ARCHIVED_COMPATIBLE_PULLS:
            number = ARCHIVED_COMPATIBLE_PULLS[sha]
            pulls.append(
                {
                    "number": number,
                    "url": f"https://github.com/{REPO}/pull/{number}",
                    "commit": sha,
                    "breaking": None,
                }
            )
            continue

        matches = [
            pull
            for pull in associated_pulls
            if pull.get("merged_at")
            and pull["merge_commit_sha"] == sha
            and pull["base"]["ref"] == "main"
            and pull["base"]["repo"]["full_name"] == REPO
        ]
        if len(matches) != 1:
            raise ValueError(
                f"expected one merged main PR for {sha}; found {len(matches)}"
            )
        pull = matches[0]
        try:
            declaration = breaking_declaration(pull, packages)
        except ValueError as error:
            raise ValueError(f"PR #{pull['number']}: {error}") from error
        pulls.append(
            {
                "number": pull["number"],
                "url": pull["html_url"],
                "commit": sha,
                "breaking": declaration,
            }
        )
    return {"baseline": baseline, "source": source, "pulls": pulls}


def prepare(baseline, source):
    from release_lifecycle import command

    path = Path(PLAN_PATH)
    source = command("git", "rev-parse", f"{source}^{{commit}}")
    current = package_versions()
    packages = set(current)
    plan = json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
    if plan is None or (plan["baseline"], plan["source"]) != (baseline, source):
        # Removed packages still need migration notes for this release range.
        allowed = packages | package_versions(baseline).keys()
        plan = collect_plan(baseline, source, allowed)
    breaking = set()
    for pull in plan["pulls"]:
        if pull["breaking"]:
            names = [current_package_name(p) for p in pull["breaking"]["packages"]]
            if len(names) != len(set(names)):
                raise ValueError("duplicate affected packages in frozen plan")
            breaking.update(packages.intersection(names))
    if "rust" in breaking:
        ensure_core_breaking_allowed(current["rust"], baseline)
    with tempfile.TemporaryDirectory(prefix="opendal-release-plan-") as directory:
        report = Path(directory) / "versions.json"
        args = [
            "cargo",
            "run",
            "--quiet",
            "--manifest-path",
            "dev/Cargo.toml",
            "--",
            "update-version",
            "--baseline",
            baseline,
            "--patch",
            "--report",
            str(report),
        ]
        for package in sorted(breaking):
            args += ["--breaking", package]
        subprocess.run(args, check=True)
        versions = json.loads(report.read_text(encoding="utf-8"))
        if "versions" in plan:
            frozen = {current_package_name(v["package"]): v["target"] for v in plan["versions"]}
            if len(frozen) != len(plan["versions"]):
                raise ValueError("duplicate version targets in frozen plan")
            if frozen != {v["package"]: v["target"] for v in versions}:
                raise ValueError(
                    "version targets differ from the existing plan; prepare from the fixed source commit"
                )
        else:
            plan["versions"] = versions
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(plan, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    rendered = render_plan(plan)
    try:
        print(rendered)
    except UnicodeEncodeError:
        encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
        print(rendered.encode(encoding, errors="replace").decode(encoding))


def render_plan(plan):
    lines = [
        "### Package versions",
        "",
        "| Package | Previous | Target | Reason |",
        "| --- | --- | --- | --- |",
    ]
    for version in plan["versions"]:
        reasons = []
        if version["breaking"]:
            reasons.append("Declared breaking change")
        if version.get("public_dependency_reason"):
            reasons.append("Public dependency compatibility")
        if version["target"] == version["configured"]:
            reasons.append("Configured version retained")
        if not reasons:
            reasons.append("Weekly patch")
        lines.append(
            f"| {version['package']} | {version['previous'] or 'New package'} | {version['target']} | {'; '.join(reasons)} |"
        )
    lines += ["", "### Breaking changes and migration", ""]
    released = {current_package_name(version["package"]) for version in plan["versions"]}
    for pull in plan["pulls"]:
        if pull["breaking"]:
            names = []
            for package in pull["breaking"]["packages"]:
                name = f"`{package}`"
                if current_package_name(package) not in released:
                    name += " (no standalone artifact in this release)"
                names.append(name)
            lines += [
                f"#### [#{pull['number']}]({pull['url']}) — {', '.join(names)}",
                "",
                pull["breaking"]["migration"],
                "",
            ]
    if not any(pull["breaking"] for pull in plan["pulls"]):
        lines.append("No breaking changes declared in this release range.")
    for version in plan["versions"]:
        if version.get("public_dependency_reason"):
            lines += [
                "",
                f"Public dependency adjustment for `{version['package']}`:",
                "",
                "```text",
                version["public_dependency_reason"],
                "```",
            ]
    return "\n".join(lines) + "\n"


def core_packages(root):
    from release_lifecycle import command

    workspace = "rust" if (root / "rust/Cargo.toml").is_file() else "core"
    metadata = json.loads(
        command(
            "cargo",
            "metadata",
            "--manifest-path",
            f"{workspace}/Cargo.toml",
            "--no-deps",
            "--format-version",
            "1",
            cwd=root,
        )
    )
    owners = {Path(workspace): SEMVER_FACADE_PACKAGE}
    publishable_libraries = set()
    for package in metadata["packages"]:
        directory = Path(package["manifest_path"]).resolve().parent.relative_to(root)
        owners[directory] = package["name"]
        if package.get("publish") != [] and any(
            {"lib", "rlib"}.intersection(target["kind"]) for target in package["targets"]
        ):
            publishable_libraries.add(package["name"])
    return owners, publishable_libraries


def semver_targets(base_ref, baseline=None, pull=None):
    from release_lifecycle import command

    # Use each revision's package layout, including both sides of directory moves.
    diff = command(
        "git", "diff", "--name-status", "--no-renames", "-z", base_ref, "HEAD", "--", "core/", "rust/"
    )
    if not diff:
        return {
            "baseline": baseline or "",
            "configured": "",
            "allowed": False,
            "core_declared": False,
            "packages": [],
            "should_run": False,
            "need_rocksdb": False,
            "need_foundationdb": False,
            "need_protoc": False,
            "need_java": False,
            "need_wasm": False,
        }

    base = package_versions(base_ref)
    configured = base["rust"]
    resolved_baseline = resolve_baseline(baseline)
    allowed = core_breaking_allowed(configured, resolved_baseline)
    core_declared = False
    if pull is not None:
        try:
            declaration = breaking_declaration(pull, package_versions().keys() | base.keys())
        except ValueError:
            declaration = None
        core_declared = bool(declaration and "rust" in declaration["packages"])

    head_owners, head_libraries = core_packages(Path.cwd().resolve())
    with tempfile.TemporaryDirectory() as directory:
        base_root = Path(directory).resolve()
        command("git", "worktree", "add", "--detach", base_root, base_ref)
        try:
            base_owners, base_libraries = core_packages(base_root)
        finally:
            command("git", "worktree", "remove", "--force", base_root)

    fields = diff.removesuffix("\0").split("\0")
    changes = list(zip(fields[::2], fields[1::2], strict=True))
    selected = set()
    for owners, absent_status in ((base_owners, "A"), (head_owners, "D")):
        for status, path in changes:
            if status == absent_status:
                continue
            for directory in Path(path).parents:
                if directory in owners:
                    selected.add(owners[directory])
                    break
    # Facade re-exports opendal-core; check both when core or facade changes.
    if SEMVER_CORE_PACKAGE in selected:
        selected.add(SEMVER_FACADE_PACKAGE)
    if SEMVER_FACADE_PACKAGE in selected and any(
        path in {"core/Cargo.toml", "rust/Cargo.toml", "rust/opendal/Cargo.toml"}
        or path.startswith(("core/src/", "rust/opendal/src/"))
        for _, path in changes
    ):
        selected.add(SEMVER_CORE_PACKAGE)
    selected &= base_libraries & head_libraries

    ordered = sorted(selected)
    should_run = bool(ordered) and not (allowed and core_declared)
    return {
        "baseline": resolved_baseline,
        "configured": configured,
        "allowed": allowed,
        "core_declared": core_declared,
        "packages": ordered,
        "should_run": should_run,
        "need_rocksdb": bool(selected & SEMVER_ROCKSDB_PACKAGES),
        "need_foundationdb": bool(selected & SEMVER_FOUNDATIONDB_PACKAGES),
        "need_protoc": bool(selected & SEMVER_PROTOC_PACKAGES),
        "need_java": bool(selected & SEMVER_JAVA_PACKAGES),
        "need_wasm": SEMVER_WASM_PACKAGE in selected,
    }


def semver_command(package, base_ref):
    cmd = [
        "cargo",
        "semver-checks",
        "--manifest-path",
        "rust/Cargo.toml",
        "-p",
        package,
        "--baseline-rev",
        base_ref,
        "--release-type",
        "minor",
    ]
    if package == SEMVER_FACADE_PACKAGE:
        # rust/opendal/Cargo.toml enables all-features for docs.rs; keep facade checks on default + blocking.
        cmd += ["--default-features", "--features", "blocking"]
    elif package == SEMVER_WASM_PACKAGE:
        cmd += ["--all-features", "--target", "wasm32-unknown-unknown"]
    else:
        cmd += ["--all-features"]
    return cmd


def run_semver(base_ref, packages, allowed=False, core_declared=False):
    incompatible = []
    incomplete = []
    for package in packages:
        cmd = semver_command(package, base_ref)
        print(f"Running: {' '.join(cmd)}", flush=True)
        result = subprocess.run(cmd, check=False)
        if result.returncode == SEMVER_LINT_FAILURE_EXIT_CODE:
            incompatible.append(package)
        elif result.returncode:
            incomplete.append(f"{package} (exit {result.returncode})")

    errors = []
    if incompatible:
        message = (
            "cargo-semver-checks detected breaking Rust API changes in: "
            f"{', '.join(incompatible)}."
        )
        if allowed and not core_declared:
            message += (
                " The core breaking window is open, so add the breaking-changes label and declare "
                "`Affected packages: rust` with migration instructions in the PR description."
            )
        elif not allowed:
            message += (
                " Core breaking changes are closed on the current patch release line. "
                f"Make this change backwards-compatible, or defer it to the pending breaking changes tracking issue ({PENDING_BREAKING_ISSUE})."
            )
        errors.append(message)
    if incomplete:
        errors.append(
            f"cargo-semver-checks could not complete for: {', '.join(incomplete)}. "
            "See the tool and build diagnostics above."
        )
    if errors:
        raise ValueError("\n".join(errors))
    print(f"cargo-semver-checks passed for: {', '.join(packages)}")


def check_pull(pull, baseline=None, base_ref=None):
    current = package_versions()
    base = package_versions(base_ref) if base_ref else current
    declaration = breaking_declaration(pull, current.keys() | base.keys())
    if declaration and "rust" in declaration["packages"]:
        resolved_baseline = resolve_baseline(baseline)
        configured = base["rust"]
        print(
            f"Core breaking window uses final release {resolved_baseline} and configured core {configured}.",
            flush=True,
        )
        ensure_core_breaking_allowed(configured, resolved_baseline)
    return declaration


def write_github_outputs(values, output_path=None):
    lines = []
    for key, value in values.items():
        if isinstance(value, bool):
            formatted = "true" if value else "false"
        elif isinstance(value, list):
            formatted = " ".join(value)
        else:
            formatted = str(value)
        lines.append(f"{key}={formatted}")
    rendered = "\n".join(lines) + "\n"
    if output_path:
        with Path(output_path).open("a", encoding="utf-8") as handle:
            handle.write(rendered)
    else:
        print(rendered, end="")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="action", required=True)

    check_parser = subparsers.add_parser("check")
    check_parser.add_argument("--baseline")
    check_parser.add_argument("--base-ref")

    prepare_parser = subparsers.add_parser("prepare")
    prepare_parser.add_argument("--baseline", required=True)
    prepare_parser.add_argument("--source", required=True)

    targets_parser = subparsers.add_parser("semver-targets")
    targets_parser.add_argument("--base-ref", required=True)
    targets_parser.add_argument("--baseline")
    targets_parser.add_argument("--github-output")

    semver_parser = subparsers.add_parser("run-semver")
    semver_parser.add_argument("--base-ref", required=True)
    semver_parser.add_argument("--packages", nargs="+", required=True)
    semver_parser.add_argument("--allowed", choices=("true", "false"), default="false")
    semver_parser.add_argument(
        "--core-declared", choices=("true", "false"), default="false"
    )

    args = parser.parse_args()
    if args.action == "check":
        pull = json.loads(
            Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8")
        )["pull_request"]
        check_pull(pull, baseline=args.baseline, base_ref=args.base_ref)
        print("Breaking change declaration is consistent.")
    elif args.action == "prepare":
        prepare(args.baseline, args.source)
    elif args.action == "semver-targets":
        pull = None
        event_path = os.environ.get("GITHUB_EVENT_PATH")
        if event_path and Path(event_path).exists():
            pull = json.loads(Path(event_path).read_text(encoding="utf-8")).get(
                "pull_request"
            )
        outputs = semver_targets(args.base_ref, baseline=args.baseline, pull=pull)
        write_github_outputs(outputs, args.github_output)
    else:
        run_semver(
            args.base_ref,
            args.packages,
            allowed=args.allowed == "true",
            core_declared=args.core_declared == "true",
        )


if __name__ == "__main__":
    main()
