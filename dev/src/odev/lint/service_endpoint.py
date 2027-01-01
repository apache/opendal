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

from dataclasses import dataclass, field
from pathlib import Path

from . import Lint, Violation
from .rust_ast import children, text, walk

HTTP_ENDPOINT = Lint(
    "service_http_endpoint_via_core",
    "Parse HTTP service endpoints through opendal_core::raw::parse_http_endpoint and redact them in Debug.",
    "Hand-rolled endpoint string manipulation diverges on schemes, ports, userinfo, queries, fragments and host validation, while unredacted Debug impls leak credentials.",
    "Parse HTTP endpoints with opendal_core::raw::parse_http_endpoint (and format_http_endpoint) instead of manual string splitting/replacement, and format Config::Debug endpoint fields with opendal_core::raw::RedactedEndpoint.",
)

HTTP_MARKERS = {"http_client", "HttpClient", "parse_http_endpoint"}
ENDPOINT_FIELDS = {"endpoint", "endpoints", "cluster_endpoints"}


@dataclass
class Endpoints:
    """A config and its builder often live in separate files in one crate."""

    service: str
    endpoint_field: tuple[Path, int] | None = None
    parsed: bool = False
    is_http: bool = False
    http_rewrites: list[Violation] = field(default_factory=list)

    def inspect(self, path, node):
        if (
            node.type in {"identifier", "field_identifier", "type_identifier"}
            and text(node) in HTTP_MARKERS
            or node.type in {"scoped_identifier", "scoped_type_identifier"}
            and text(node).startswith(
                ("http::Request", "http::Response", "http::response::", "tonic::transport")
            )
        ):
            self.is_http = True
        if node.type == "struct_item" and text(node.child_by_field_name("name")).endswith("Config"):
            body = node.child_by_field_name("body")
            if body:
                for item in children(body):
                    if (
                        item.type == "field_declaration"
                        and text(item.child_by_field_name("name")) in ENDPOINT_FIELDS
                    ):
                        self.endpoint_field = path, item.start_point.row + 1
        if node.type != "call_expression":
            return
        function = node.child_by_field_name("function")
        if function.type in {"identifier", "scoped_identifier"}:
            if text(function).split("::")[-1] == "parse_http_endpoint":
                self.parsed = True
                self.is_http = True
            return
        if function.type != "field_expression":
            return
        member = function.child_by_field_name("field")
        method = text(member)
        if method not in {
            "field",
            "replace",
            "split_once",
            "starts_with",
            "strip_prefix",
        }:
            return
        args = list(children(node.child_by_field_name("arguments")))
        if not args or args[0].type not in {"string_literal", "raw_string_literal"}:
            return
        literal = text(args[0]).split('"', 1)[1].rsplit('"', 1)[0]
        line = member.start_point.row + 1
        if method == "field":
            if len(args) != 2 or literal not in ENDPOINT_FIELDS:
                return
            parent = node.parent
            while parent and parent.type != "impl_item":
                parent = parent.parent
            if not parent or not (trait := parent.child_by_field_name("trait")):
                return
            if text(trait).split("::")[-1] != "Debug" or not text(
                parent.child_by_field_name("type")
            ).endswith("Config"):
                return
            if not any(
                n.type in {"identifier", "type_identifier"} and text(n) == "RedactedEndpoint"
                for n in walk(args[1])
            ):
                yield Violation.source(
                    path,
                    line,
                    f"Config::Debug field `{literal}` must use RedactedEndpoint",
                )
            return
        receiver = function.child_by_field_name("value")
        endpoint = any(
            n.type in {"identifier", "field_identifier"} and "endpoint" in text(n).lower()
            for n in walk(receiver)
        )
        if (
            endpoint
            and method in {"starts_with", "strip_prefix"}
            and literal.lower()
            in {
                "http",
                "https",
                "http://",
                "https://",
            }
        ):
            yield Violation.source(
                path,
                line,
                f"manual endpoint rewrite via `.{method}()` bypasses parse_http_endpoint",
            )
        elif endpoint and (
            (method == "replace" and len(args) == 2 and literal == "//")
            or (method == "split_once" and literal == "://")
        ):
            self.http_rewrites.append(
                Violation.source(
                    path,
                    line,
                    f"manual endpoint rewrite via `.{method}()` bypasses parse_http_endpoint",
                )
            )

    def finish(self):
        if not self.is_http:
            return
        yield from self.http_rewrites
        if self.endpoint_field and not self.parsed:
            yield Violation.source(
                *self.endpoint_field,
                f"`{self.service}` declares Config::endpoint without calling parse_http_endpoint",
            )
