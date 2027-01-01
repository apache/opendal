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
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from tree_sitter import Node

from ..lint.rust_ast import text
from . import rust
from .rustdoc import doc_lines


class ConfigType(StrEnum):
    BOOL = "bool"
    STRING = "String"
    DURATION = "Duration"
    USIZE = "usize"
    U64 = "u64"
    I64 = "i64"
    U32 = "u32"
    U16 = "u16"
    VEC = "Vec"
    HASH_MAP = "HashMap"


@dataclass
class AttrDeprecated:
    since: str = ""
    note: str = ""


@dataclass
class Config:
    name: str
    value: ConfigType
    optional: bool
    deprecated: AttrDeprecated | None = None
    comments: str = ""
    group: str | None = None
    default_value: str | None = None
    example: str | None = None
    minimal: bool = False


@dataclass
class Service:
    source_dir: Path
    config: list[Config]


def service_feature(service: str) -> str | None:
    if service == "memory":
        return None
    if service in ("r2", "oci", "supabase"):
        return "services-s3"
    return "services-" + service.replace("_", "-")


def sorted_services(services: dict[str, Service], test) -> dict[str, Service]:
    return {
        name: Service(s.source_dir, sorted(s.config, key=lambda f: f.name))
        for name, s in sorted(services.items())
        if test(name)
    }


def parse(path: Path) -> dict[str, Service]:
    services = {}

    def insert(name, source):
        if name in services:
            raise ValueError(f"duplicate config for service {name}")
        try:
            services[name] = Service(source.parent, parse_fields(rust.parse(source)))
        except ValueError as error:
            raise ValueError(f"{source}: {error}") from error

    for directory in sorted(path.iterdir()):
        if not directory.is_dir():
            continue
        source = directory / "config.rs"
        if not source.exists():
            source = directory / "src/config.rs"
        if source.exists():
            insert(directory.name, source)
        for extra in sorted((directory / "src").glob("?*_config.rs")):
            if extra.is_file():
                insert(extra.name.removesuffix("_config.rs").replace("_", "-"), extra)
    return services


def parse_fields(root: Node) -> list[Config]:
    custom_types = set()
    for use in rust.items(root, "use_declaration"):
        arg = use.child_by_field_name("argument")
        if arg.type in ("identifier", "scoped_identifier"):
            custom_types.add(text(arg).split("::")[-1])
    for item in rust.items(root, "struct_item"):
        if "Config" in rust.name(item):
            if not item.child_by_field_name("body"):
                return []
            return [parse_field(f, custom_types) for f in rust.fields(item)]
    raise ValueError("there is no Config struct")


def parse_field(field: Node, custom_types: set[str]) -> Config:
    ty = rust.type_name(text(field.child_by_field_name("type")))
    optional = ty.startswith("Option<")
    name = (ty[7:-1] if optional else ty).partition("<")[0]
    if name == "SignedDuration":
        name = "Duration"
    try:
        kind = ConfigType(name)
    except ValueError as error:
        if name not in custom_types:
            raise ValueError(f"unsupported config type {name}") from error
        kind = ConfigType.STRING

    markers = {}
    comments = []
    for line in doc_lines(field):
        inner = line[4:-3].strip() if line.startswith("<!--") and line.endswith("-->") else line
        if marker := re.fullmatch(r"@(group|default|example|minimal|required)\s+(.+)", inner):
            markers[marker[1]] = marker[2]
        else:
            comments.append(line)
    return Config(
        name=rust.name(field),
        value=kind,
        optional=(optional or kind == ConfigType.BOOL) and markers.get("required") != "true",
        deprecated=deprecated(field),
        comments="\n".join(comments).strip(),
        group=markers.get("group"),
        default_value=markers.get("default"),
        example=markers.get("example"),
        minimal=markers.get("minimal") == "true",
    )


def deprecated(field: Node) -> AttrDeprecated | None:
    result = None
    for node in rust.attributes(field):
        if node.type != "attribute_item":
            continue
        attr = node.named_children[0]
        if text(attr.named_children[0]) != "deprecated":
            continue
        if result is not None:
            raise ValueError("only one deprecated attribute is allowed")
        result = AttrDeprecated()
        args = attr.child_by_field_name("arguments")
        if not args:
            if field.type in ("struct_item", "function_item"):
                continue
            raise ValueError("expected deprecated(since=..., note=...)")
        tokens = [t for t in args.children[1:-1] if not t.is_extra]
        while tokens:
            if (
                len(tokens) < 3
                or text(tokens[0]) not in ("since", "note")
                or tokens[1].type != "="
                or tokens[2].type != "string_literal"
            ):
                raise ValueError(f"invalid deprecated attribute: {text(attr)}")
            setattr(result, text(tokens[0]), ast.literal_eval(text(tokens[2])))
            if len(tokens) > 3 and tokens[3].type != ",":
                raise ValueError(f"invalid deprecated attribute: {text(attr)}")
            tokens = tokens[4:]
    return result
