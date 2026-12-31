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

import ast
import re
from pathlib import Path

from tree_sitter import Node

from ..lint.rust_ast import text
from . import rust


def doc_lines(item: Node, *, nested_lists=False) -> list[str]:
    lines = []
    for attr in rust.attributes(item):
        if doc := attr.child_by_field_name("doc"):
            line = text(doc).rstrip("\n")
        elif match := re.fullmatch(r'#?\[\s*doc\s*=\s*(".*")\s*\]', text(attr), re.DOTALL):
            line = ast.literal_eval(match[1])
        elif match := re.fullmatch(r'#?\[\s*doc\s*=\s*r(#*)"(.*)"\1\s*\]', text(attr), re.DOTALL):
            line = match[2]
        else:
            continue
        if nested_lists and line.lstrip().startswith(("- ", "* ")):
            lines.append(line.removeprefix(" ").rstrip())
        else:
            lines.append(line.strip())
    return lines


def error_kind_variants(path: Path) -> list[str]:
    variants = rust.variants(rust.parse(path), "ErrorKind")
    if not variants:
        raise ValueError(f"enum ErrorKind has no variants in {path}")
    return variants


def drop_rust_builder_sentences(value: str) -> str:
    kept = []
    for line in value.splitlines():
        parts = re.split(r"(?<=\.) (?=[A-Z`])", line)
        remaining = " ".join(p for p in parts if "HfBuilder::" not in p).rstrip()
        if remaining or not line.strip():
            kept.append(remaining)
    return "\n".join(kept)


def strip_rust_path_links(line: str) -> str:
    return re.sub(r"\[([^\[\]]*)\](?:\[crate::[^\]]*\]|\(crate::[^)]*\))", r"\1", line)


def rewrite_code_spans(line: str, rewrite) -> str:
    line = re.sub(r"\[(`[^`]*`)\](?:\([^)]*\))?", r"\1", strip_rust_path_links(line))
    return re.sub(r"`([^`]*)`", lambda m: f"`{rewrite(m[1]) or m[1]}`", line)


def rewrite_service_doc(value: str, escape_plain, rewrite_code) -> str:
    value = strip_rust_path_links(drop_rust_builder_sentences(value))
    parts = []
    start = 0
    for match in re.finditer(r"\[[^\]]*\]\(https?://[^)]*\)|\[`([^`]*)`\](?!\[)|`([^`]*)`", value):
        parts.append(escape_plain(value[start : match.start()]))
        code = match[1] if match[1] is not None else match[2]
        if code is None:
            parts.append(escape_plain(match[0]))
        else:
            parts.append(rewrite_code(code) or f"`{escape_plain(code)}`")
        start = match.end()
    return "".join(parts) + escape_plain(value[start:])


def resolve_service_code_span(code: str, error_kinds: list[str]) -> str | None:
    path = code.removeprefix("crate::")
    if path == "Operator::new":
        return "Operator"
    kind = path.removeprefix("ErrorKind::") if path.startswith("ErrorKind::") else code
    return kind if kind in error_kinds else None
