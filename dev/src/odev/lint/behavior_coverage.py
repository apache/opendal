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

"""Count only explicit covers(...) groups on directly registered cases."""

import re
from pathlib import Path

from . import Lint, Violation
from .rust_ast import children, parse, text, walk

COVERAGE = Lint(
    "behavior_capability_coverage",
    "Require declared positive coverage for direct capabilities.",
    "A requirement or rejection test alone cannot prove a successful operation.",
    "Declare covers(...) on a registered success case and remove resolved gaps from dev/src/odev/lint/behavior_coverage.py.",
)

LINTS = [COVERAGE]
CAPABILITY = Path("rust/core/src/types/capability.rs")
SUITE = Path("rust/opendal/tests/behavior")
GAPS = [
    ("write_with_if_none_match", "Both write and writer only reject an equal ETag"),
    ("copy_with_if_match", "The success case silently returns when the ETag is absent"),
    ("compose_with_user_metadata", "Content type does not exercise user metadata"),
    ("compose_with_if_match", "if_not_changed can select a version instead of an ETag"),
    ("compose_with_if_none_match", "No composition requests an ETag non-match"),
    (
        "compose_with_if_version_not_match",
        "No composition requests a version non-match",
    ),
    ("compose_with_if_not_exists", "Only an existing destination is tested"),
    (
        "compose_with_source_if_match",
        "Source if_not_changed can select a version instead of an ETag",
    ),
]


def flags():
    result = {}
    for item in children(parse(CAPABILITY)):
        if (
            item.type != "macro_invocation"
            or text(item.child_by_field_name("macro")) != "capability_manifest"
        ):
            continue
        for block in walk(item):
            if block.type != "token_tree":
                continue
            prev = block.prev_named_sibling
            if prev and prev.type == "token_tree":
                prev = prev.prev_named_sibling
            if not prev or prev.type != "identifier" or text(prev) not in {"bits", "dir"}:
                continue
            for field in children(block):
                if field.type == "identifier" and field.prev_sibling.type == ":":
                    result[text(field)] = field.start_point.row + 1
    if not result:
        raise ValueError(f"{CAPABILITY}: no direct capabilities found")
    return result


def calls(path, function):
    for item in children(parse(path)):
        if item.type == "function_item" and text(item.child_by_field_name("name")) == function:
            for stmt in children(item.child_by_field_name("body")):
                if stmt.type == "expression_statement":
                    stmt = stmt.named_children[0]
                if stmt.type == "call_expression":
                    yield (
                        text(stmt.child_by_field_name("function")),
                        list(children(stmt.child_by_field_name("arguments"))),
                        stmt,
                    )
            return
    raise ValueError(f"{path}: missing function {function}")


def covers(case):
    if case.type != "macro_invocation" or text(case.child_by_field_name("macro")) != "case":
        raise ValueError("expected case!")
    # Inspect the top-level macro arguments without expanding the macro.
    tokens = list(children(case.named_children[-1]))
    if len(tokens) < 2 or text(tokens[1]) != "covers":
        return []
    if len(tokens) < 4 or tokens[2].type != "token_tree":
        raise ValueError("missing coverage group or case requirements")
    if text(tokens[3]) == "covers":
        raise ValueError("use a single covers(...) group per case")
    if text(tokens[3]) == "false":
        raise ValueError("disabled case cannot declare coverage")
    names = list(children(tokens[2]))
    if not names or any(n.type != "identifier" for n in names):
        raise ValueError("expected direct capability names")
    return names


def check(rules):
    direct = flags()
    covered = set()
    main = SUITE / "main.rs"
    for name, args, call in calls(main, "main"):
        if name != "register":
            continue
        if len(args) != 2 or not (module := re.fullmatch(r"(\w+)::tests", text(args[1]))):
            yield (
                COVERAGE,
                Violation.source(
                    main,
                    call.start_point.row + 1,
                    "expected register(operation, module::tests)",
                ),
            )
            continue
        path = SUITE / f"{module[1]}.rs"
        for method, args, registration in calls(path, "tests"):
            if not method.startswith("tests."):
                continue
            if method == "tests.extend" and args and args[0].type == "array_expression":
                cases = children(args[0])
            elif method == "tests.push" and args:
                cases = args
            else:
                yield (
                    COVERAGE,
                    Violation.source(
                        path,
                        registration.start_point.row + 1,
                        "unrecognized case registration",
                    ),
                )
                continue
            for case in cases:
                try:
                    for target in covers(case):
                        if text(target) not in direct:
                            yield (
                                COVERAGE,
                                Violation.source(
                                    path,
                                    target.start_point.row + 1,
                                    f"unknown direct capability target: {text(target)}",
                                ),
                            )
                        covered.add(text(target))
                except ValueError as error:
                    yield (
                        COVERAGE,
                        Violation.source(path, case.start_point.row + 1, str(error)),
                    )
    missing = direct.keys() - covered
    for flag, reason in GAPS:
        if flag not in missing:
            yield (
                COVERAGE,
                Violation(
                    f"stale or duplicate gap: {flag}",
                    "dev/src/odev/lint/behavior_coverage.py",
                    f"   | {flag}: {reason}",
                ),
            )
        missing.discard(flag)
    for flag in sorted(missing):
        yield (
            COVERAGE,
            Violation.source(CAPABILITY, direct[flag], f"unclassified direct capability: {flag}"),
        )
