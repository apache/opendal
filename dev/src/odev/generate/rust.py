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

"""Structural queries shared by the Rust source readers."""

import re
from pathlib import Path

from tree_sitter import Node

from ..lint.rust_ast import COMMENTS, PARSER, text


def parse(path: Path) -> Node:
    return parse_source(path.read_bytes(), str(path))


def parse_source(source: bytes, label: str) -> Node:
    root = PARSER.parse(source).root_node
    if root.has_error:
        node = root
        while child := next((c for c in node.children if c.has_error), None):
            node = child
        raise ValueError(f"{label}:{node.start_point.row + 1}: invalid Rust syntax near {text(node)[:80]!r}")
    return root


def name(item: Node) -> str:
    return text(item.child_by_field_name("name"))


def public(item: Node) -> bool:
    return any(c.type == "visibility_modifier" and text(c) == "pub" for c in item.named_children)


def attributes(item: Node):
    nodes = []
    node = item.prev_named_sibling
    while node and (
        node.type in COMMENTS | {"attribute_item"}
        or (node.type == "token_tree" and node.prev_sibling and node.prev_sibling.type == "#")
    ):
        nodes.append(node)
        node = node.prev_named_sibling
    return reversed(nodes)


def items(node: Node, kind: str):
    return (child for child in node.named_children if child.type == kind)


def fields(item: Node):
    body = item.child_by_field_name("body")
    if not body or body.type != "field_declaration_list":
        raise ValueError(f"struct {name(item)} must have named fields")
    return items(body, "field_declaration")


def variants(root: Node, enum: str) -> list[str]:
    for item in items(root, "enum_item"):
        if name(item) == enum:
            return [name(v) for v in items(item.child_by_field_name("body"), "enum_variant")]
    raise ValueError(f"core has no enum {enum!r}")


def type_name(value: str) -> str:
    return re.sub(r"(?:\w+::)+", "", "".join(value.split()))
