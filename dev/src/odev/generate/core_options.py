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
from pathlib import Path

from ..lint.rust_ast import text
from . import rust
from .rustdoc import doc_lines


class OptionKind(StrEnum):
    BOOL = "bool"
    USIZE = "usize"
    OPTION_USIZE = "Option<usize>"
    OPTION_U64 = "Option<u64>"
    OPTION_STRING = "Option<String>"
    OPTION_TIMESTAMP = "Option<Timestamp>"
    OPTION_DURATION = "Option<Duration>"
    OPTION_STRING_MAP = "Option<HashMap<String,String>>"
    OPTION_METADATA = "Option<Metadata>"
    BYTES_RANGE = "BytesRange"


@dataclass
class OptionField:
    name: str
    kind: OptionKind
    doc: list[str]


@dataclass
class UnmirroredField:
    name: str
    doc: list[str]


@dataclass
class OptionsStruct:
    name: str
    doc: list[str]
    fields: list[OptionField]
    unmirrored: list[UnmirroredField]

    @property
    def has_unmirrored_fields(self):
        return bool(self.unmirrored)


NOT_MIRRORED = {("WriteOptions", "checksum")}


def parse(path: Path) -> list[OptionsStruct]:
    result = []
    for item in rust.items(rust.parse(path), "struct_item"):
        name = rust.name(item)
        if not rust.public(item) or not name.endswith("Options"):
            continue
        options = OptionsStruct(name, doc_lines(item, nested_lists=True), [], [])
        for field in rust.fields(item):
            key = rust.name(field)
            if name in ("ListOptions", "WriteOptions") and key == "resume_token":
                continue
            doc = doc_lines(field, nested_lists=True)
            if (name, key) in NOT_MIRRORED:
                options.unmirrored.append(UnmirroredField(key, doc))
                continue
            ty = rust.type_name(text(field.child_by_field_name("type")))
            try:
                kind = OptionKind(ty)
            except ValueError as error:
                raise ValueError(f"option field {name}::{key} has an unsupported type {ty}") from error
            options.fields.append(OptionField(key, kind, doc))
        result.append(options)
    return result
