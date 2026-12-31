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

from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from tree_sitter import Node

from ..lint.rust_ast import COMMENTS, text
from . import rust
from .rustdoc import doc_lines


@dataclass
class CapabilityField:
    name: str
    is_bool: bool
    doc: str


class ManifestKind(StrEnum):
    BIT = "bit"
    LIMIT = "limit"
    DERIVED = "derived"


@dataclass
class ManifestEntry:
    name: str
    doc: str
    domain: str
    kind: ManifestKind
    index: int
    inputs: list[str] = field(default_factory=list)

    def as_field(self):
        return CapabilityField(self.name, self.kind != ManifestKind.LIMIT, self.doc)


@dataclass
class CapabilityManifest:
    fields: list[ManifestEntry]
    hints: list[ManifestEntry]


def parse(path: Path) -> list[CapabilityField]:
    return [entry.as_field() for entry in parse_manifest(path).fields]


def parse_manifest(path: Path) -> CapabilityManifest:
    manifest = parse_core_manifest(path)
    manifest.fields = [
        e for e in manifest.fields if e.name not in ("list_with_resume_token", "write_with_resume_token")
    ]
    return manifest


def parse_core_manifest(path: Path) -> CapabilityManifest:
    for macro in rust.items(rust.parse(path), "macro_invocation"):
        if text(macro.child_by_field_name("macro")) == "capability_manifest":
            try:
                return _manifest(Tokens(macro.named_children[-1]))
            except ValueError as error:
                raise ValueError(f"invalid capability manifest in {path}: {error}") from error
    raise ValueError(f"capability manifest not found in {path}")


class Tokens:
    """Each brace or parenthesis group is a single tree-sitter token tree."""

    def __init__(self, group: Node, delimiter="{"):
        if group.children[0].type != delimiter:
            raise ValueError(f"expected {delimiter}")
        self.tokens = deque(c for c in group.children[1:-1] if c.type not in COMMENTS)

    def take(self, expected: str) -> Node:
        if not self.tokens:
            raise ValueError(f"expected {expected} at end of section")
        token = self.tokens.popleft()
        if token.type != expected and text(token) != expected:
            raise ValueError(
                f"expected {expected} at line {token.start_point.row + 1}, got {text(token)[:40]}"
            )
        return token

    def skip_attributes(self):
        while self.tokens and self.tokens[0].type == "#":
            self.take("#")
            attr = self.take("token_tree")
            if attr.children[0].type != "[":
                raise ValueError("expected an outer attribute")

    def section(self, name: str):
        self.take(name)
        return Tokens(self.take("token_tree"))

    def ranged_section(self):
        bounds = Tokens(self.take("token_tree"), "(")
        bounds.take("integer_literal")
        bounds.take("..")
        bounds.take("integer_literal")
        if bounds.tokens:
            raise ValueError("expected a single bit range")
        return Tokens(self.take("token_tree"))

    def entries(self, domain: str, kind=ManifestKind.BIT):
        while self.tokens:
            self.skip_attributes()
            number = self.take("integer_literal")
            index = int(text(number))
            if index > 65535 or (kind == ManifestKind.LIMIT and index > 255):
                raise ValueError(f"{kind} index out of range: {index}")
            self.take(":")
            name = text(self.take("identifier"))
            inputs = []
            if kind == ManifestKind.DERIVED:
                self.take("=")
                inputs.append(text(self.take("identifier")))
                while self.tokens and self.tokens[0].type == "|":
                    self.take("|")
                    inputs.append(text(self.take("identifier")))
            else:
                self.take(",")
                self.take("with_" + name)
            self.take(";")
            yield ManifestEntry(name, " ".join(doc_lines(number)).strip(), domain, kind, index, inputs)


def _manifest(body: Tokens) -> CapabilityManifest:
    fields = []
    domains = body.section("domains")
    while domains.tokens:
        domains.skip_attributes()
        mask = text(domains.take("identifier"))
        if not mask.startswith("without_"):
            raise ValueError("expected a domain mask method")
        domain = mask.removeprefix("without_")
        declarations = domains.ranged_section()
        fields.extend(declarations.section("bits").entries(domain))
        if declarations.tokens:
            fields.extend(declarations.section("limits").entries(domain, ManifestKind.LIMIT))
        if declarations.tokens:
            raise ValueError("unexpected capability declarations")
    body.take("dir")
    fields.extend(body.ranged_section().entries("dir"))
    fields.extend(body.section("derived").entries("presign", ManifestKind.DERIVED))
    hints = list(body.section("hints").entries("hints"))
    if body.tokens:
        raise ValueError("unexpected capability sections")
    return CapabilityManifest(fields, hints)
