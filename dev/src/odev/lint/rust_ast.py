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

"""Single-file Rust syntax. Attribute nodes precede the item they annotate."""

import re
from pathlib import Path

import tree_sitter_rust
from tree_sitter import Language, Node, Parser

PARSER = Parser(Language(tree_sitter_rust.language()))
TEST = re.compile(r"#!?\[(?:cfg\(test\)|(?:\w+::)*test(?:\(.*\))?)\]")
COMMENTS = {"line_comment", "block_comment"}


def parse(path: Path) -> Node:
    return PARSER.parse(path.read_bytes()).root_node


def text(node: Node) -> str:
    return node.text.decode("utf-8")


def attributed_items(node: Node):
    """Keep attributes with their item so stacked test attributes skip it as a unit."""
    attributes = []
    for child in node.named_children:
        if child.type in COMMENTS:
            continue
        if child.type in {"attribute_item", "inner_attribute_item"}:
            if child.type == "inner_attribute_item":
                if TEST.fullmatch("".join(text(child).split())):
                    return
            else:
                attributes.append(child)
            continue
        yield attributes, child
        attributes = []


def children(node: Node):
    for attributes, child in attributed_items(node):
        if not any(TEST.fullmatch("".join(text(a).split())) for a in attributes):
            yield from attributes
            yield child


def macro_tokens(node: Node):
    """Macro arguments expose punctuation and keywords as unnamed children."""
    return [child for child in node.children if child.type not in COMMENTS]


def walk(node: Node):
    if node.type.endswith("_literal") or node.type in COMMENTS:
        return
    yield node
    for child in children(node):
        yield from walk(child)
