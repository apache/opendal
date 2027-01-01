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

import argparse
import json
import subprocess
import sys
from pathlib import Path

from .lint import (
    Violation,
    behavior_ci,
    behavior_coverage,
    behavior_portability,
    core,
    dependencies,
    generated,
    service,
)


def main():
    parser = argparse.ArgumentParser(prog="odev")
    commands = parser.add_subparsers(dest="command", required=True)
    update = commands.add_parser("update-version", help="apply source package versions")
    update.add_argument("--baseline", metavar="TAG", help="default to the latest reachable final release")
    mode = update.add_mutually_exclusive_group()
    mode.add_argument("--patch", action="store_true", help="prepare at least a patch from the baseline")
    mode.add_argument("--sync", action="store_true", help="raise versions to the baseline without a bump")
    update.add_argument(
        "--breaking", action="append", default=[], metavar="PKG", help="declare a breaking change"
    )
    update.add_argument("--report", type=Path, metavar="PATH", help="write version decisions as JSON")
    archive = commands.add_parser("release", help="build and sign source archives")
    archive.add_argument("--unsigned", action="store_true", help="skip GPG signing and verification")
    commands.add_parser("release-packages", help="print the source package inventory as JSON")
    generate = commands.add_parser("generate", help="generate bindings or website data")
    generate.add_argument("-l", "--language", required=True)
    lint = commands.add_parser("lint")
    lint.add_argument(
        "targets",
        nargs="*",
        metavar="NAME",
        help="lint names, or service [PATH ...] for standalone crates",
    )
    lint.add_argument(
        "--only",
        nargs="+",
        metavar="NAME",
        help="select portable rules in service mode",
    )
    lint.add_argument("--list", action="store_true", help="list available lints")
    lint.add_argument("--verbose", action="store_true", help="print each passing lint")
    args = parser.parse_args()

    if args.command == "lint":
        return run_lint(lint, args)

    root = Path.cwd()
    try:
        if args.command == "generate":
            from .generate import Output, run

            run(args.language, Output())
        elif args.command == "release-packages":
            from .release.inventory import read_packages

            print(json.dumps(read_packages(root), indent=2))
        elif args.command == "release":
            from .release.archive import release

            release(root, args.unsigned)
        else:
            from .release.update import update_version

            if not args.patch and (args.breaking or args.report):
                update.error("--breaking and --report require --patch")
            update_version(root, args.baseline, args.patch, args.sync, args.breaking, args.report)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"error: {error}\n")
    return 0


def run_lint(lint, args):
    portable = args.targets[:1] == ["service"]
    if args.only and not portable:
        lint.error("--only requires lint service")
    modules = [service]
    if not portable:
        modules.extend(
            [
                core,
                dependencies,
                behavior_portability,
                behavior_coverage,
                behavior_ci,
                generated,
            ]
        )
    names = set((args.only or []) if portable else args.targets)
    available = [rule for module in modules for rule in module.LINTS]
    if unknown := names.difference(rule.name for rule in available):
        lint.error(f"unknown lint: {', '.join(sorted(unknown))}")
    selected = [rule for rule in available if not names or rule.name in names]
    if args.list:
        for rule in selected:
            print(f"{rule.name}  {rule.summary}")
        return 0

    errors = {rule: [] for rule in selected}
    for module in modules:
        rules = [rule for rule in module.LINTS if rule in errors]
        if not rules:
            continue
        try:
            if module is service:
                paths = (args.targets[1:] or ["."]) if portable else ["rust/services"]
                findings = service.check([Path(path) for path in paths])
            else:
                findings = module.check(rules)
            for rule, violation in findings:
                if rule in errors:
                    errors[rule].append(violation)
        except (OSError, ValueError, SyntaxError) as error:
            for rule in rules:
                errors[rule].append(Violation("could not run lint", rule.name, f"   | {error}"))

    for rule, violations in errors.items():
        if violations:
            for v in violations:
                print(
                    f"error[{rule.name}]: {v.headline}\n  --> {v.location}\n{v.snippet}",
                    file=sys.stderr,
                )
            print(f"   = note: {rule.why}\n   = help: {rule.how_to_fix}", file=sys.stderr)
        elif args.verbose:
            print(f"PASS {rule.name}")
    if any(errors.values()):
        return 1
    print(f"ok: {len(selected)} lints passed")
    return 0
