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

from dataclasses import dataclass
from enum import StrEnum
from itertools import takewhile
from pathlib import Path

from ..lint.rust_ast import text
from . import rust
from .rustdoc import doc_lines


class MetadataKind(StrEnum):
    MODE = "mode"
    BOOL = "bool"
    U64 = "u64"
    OPTION_BOOL = "option_bool"
    OPTION_STR = "option_str"
    OPTION_TIMESTAMP = "option_timestamp"
    OPTION_USER_METADATA = "option_user_metadata"


KINDS = {
    "EntryMode": MetadataKind.MODE,
    "bool": MetadataKind.BOOL,
    "u64": MetadataKind.U64,
    "Option<bool>": MetadataKind.OPTION_BOOL,
    "Option<&str>": MetadataKind.OPTION_STR,
    "Option<Timestamp>": MetadataKind.OPTION_TIMESTAMP,
    "Option<UserMetadata<'_>>": MetadataKind.OPTION_USER_METADATA,
    "Option<UserMetadata>": MetadataKind.OPTION_USER_METADATA,
}


@dataclass
class MetadataField:
    name: str
    kind: MetadataKind
    doc: str


@dataclass
class MetadataAccessor:
    name: str
    output: str
    doc: str

    def into_field(self) -> MetadataField:
        output = rust.type_name(self.output)
        if output not in KINDS:
            raise ValueError(f"metadata accessor {self.name} returns an unsupported type {self.output}")
        return MetadataField(self.name, KINDS[output], self.doc)


def parse(path: Path) -> list[MetadataField]:
    return [a.into_field() for a in parse_accessors(path) if a.name != "checksum"]


def _methods(path: Path, target: str):
    for impl in rust.items(rust.parse(path), "impl_item"):
        if impl.child_by_field_name("trait") or text(impl.child_by_field_name("type")) != target:
            continue
        for method in rust.items(impl.child_by_field_name("body"), "function_item"):
            if not rust.public(method):
                continue
            args = [a for a in method.child_by_field_name("parameters").named_children if not a.is_extra]
            if not args or args[0].type != "self_parameter" or not text(args[0]).startswith("&"):
                continue
            mutable = any(rust.items(args[0], "mutable_specifier"))
            if target == "MetadataBuilder":
                if mutable:
                    yield method
            elif not mutable and len(args) == 1:
                yield method


def parse_accessors(path: Path) -> list[MetadataAccessor]:
    accessors = []
    for method in _methods(path, "Metadata"):
        name = rust.name(method)
        if name not in ("is_file", "is_dir"):
            doc = " ".join(takewhile(bool, doc_lines(method)))
            ty = method.child_by_field_name("return_type")
            accessors.append(MetadataAccessor(name, "".join(text(ty).split()) if ty else "", doc))
    if not accessors:
        raise ValueError(f"impl Metadata not found in {path}")
    return accessors


def parse_builder_setters(path: Path) -> list[str]:
    setters = [rust.name(m) for m in _methods(path, "MetadataBuilder")]
    if not setters:
        raise ValueError(f"impl MetadataBuilder not found in {path}")
    return setters
