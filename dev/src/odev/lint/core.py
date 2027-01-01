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

import re
from pathlib import Path

from . import Lint, Violation
from .rust_ast import children, parse, text, walk

NO_THREAD_LOCAL = Lint(
    "core_no_thread_local",
    "Keep thread_local! state out of opendal-core production code.",
    "Thread-local coordination hides cross-layer state across async task polls and breaks layer composability.",
    "Pass explicit inputs in Op* or runtime resources in OperationContext instead of using thread_local!.",
)
OPS_NO_SYNC = Lint(
    "core_ops_no_sync_primitives",
    "Keep Op* arguments pure value inputs without locks or interior mutability.",
    "Mutable back-channels inside Op* turn downward operation inputs into cross-layer side channels.",
    "Keep Op* immutable value types; return results via Rp* or plan at the Operator boundary using Capability.",
)
OIO_NO_PUBLIC_HANDLES = Lint(
    "core_oio_no_public_handles",
    "Keep high-level public handles out of raw::oio.",
    "raw::oio is the composable low-level I/O layer below Operator and public handles.",
    "Accept raw::oio traits (such as Arc<dyn oio::ReadDyn>), Buffer, Op*, or Metadata instead of public handles.",
)
NO_VENDOR_NAMES = Lint(
    "core_no_vendor_protocol_names",
    "Keep vendor-specific protocol identifiers out of opendal-core raw and types.",
    "opendal-core defines portable abstractions shared across services rather than provider wire protocols.",
    "Name core types, enum variants, and raw helpers after the portable protocol model and keep vendor details in rust/services/<service>/.",
)

LINTS = [NO_THREAD_LOCAL, OPS_NO_SYNC, OIO_NO_PUBLIC_HANDLES, NO_VENDOR_NAMES]

SYNC_PRIMITIVES = {"Mutex", "RwLock", "OnceLock", "LazyLock", "RefCell", "Cell"}
PUBLIC_HANDLES = {
    "Reader",
    "Writer",
    "Lister",
    "Deleter",
    "Copier",
    "Composer",
    "Operator",
    "OperatorBuilder",
    "BufferStream",
    "BufferSink",
    "FuturesAsyncReader",
    "FuturesAsyncWriter",
    "FuturesBytesStream",
    "FuturesBytesSink",
    "FuturesDeleteSink",
    "ReadContext",
    "WriteContext",
}
PUBLIC_HANDLE_MODULES = {"read", "write", "delete", "copy", "compose", "list", "operator"}
VENDOR_TOKENS = {
    "s3",
    "gcs",
    "azblob",
    "azdls",
    "azfile",
    "azure",
    "oss",
    "cos",
    "obs",
    "tos",
    "b2",
    "onedrive",
    "gdrive",
    "dropbox",
    "seafile",
    "webhdfs",
    "hdfs",
    "ghac",
    "aliyun",
    "pcloud",
    "koofr",
    "yandex",
    "dbfs",
    "upyun",
    "cloudflare",
    "vercel",
    "supabase",
    "huggingface",
}
ITEM_NODES = {
    "function_item",
    "function_signature_item",
    "struct_item",
    "enum_item",
    "trait_item",
    "type_item",
    "associated_type",
    "const_item",
    "static_item",
    "mod_item",
    "enum_variant",
}
WORD_SPLIT = re.compile(r"[A-Z]?[a-z0-9]+|[A-Z]+(?=[A-Z][a-z]|$)")


def _use_paths(node, prefix=""):
    if node.type == "scoped_use_list":
        if (path := node.child_by_field_name("path")) is not None:
            prefix += text(path) + "::"
        node = node.child_by_field_name("list")
    if node.type == "use_list":
        for part in children(node):
            yield from _use_paths(part, prefix)
    elif node.type == "use_as_clause":
        path = text(node.child_by_field_name("path"))
        yield prefix.removesuffix("::") if path == "self" else prefix + path
    else:
        yield prefix + text(node)


def _is_sync_primitive(name: str) -> bool:
    return name in SYNC_PRIMITIVES or (name.startswith("Atomic") and len(name) > len("Atomic"))


def _is_public_handle_path(path: str) -> bool:
    parts = [part for part in path.removeprefix("::").split("::") if part]
    if len(parts) < 2 or parts[0] != "crate":
        return False
    if parts[1] in PUBLIC_HANDLES:
        return True
    if parts[1] == "types" and len(parts) >= 3:
        if parts[2] in PUBLIC_HANDLES or parts[2] in PUBLIC_HANDLE_MODULES:
            return True
        if parts[2] == "context" and len(parts) >= 4 and parts[3] in {"read", "write"}:
            return True
    return False


def _vendor_token(name: str) -> str | None:
    tokens = [word.lower() for part in name.split("_") if part for word in WORD_SPLIT.findall(part)]
    for token in tokens:
        if token in VENDOR_TOKENS:
            return token
    for i in range(len(tokens) - 1):
        combined = tokens[i] + tokens[i + 1]
        if combined in VENDOR_TOKENS:
            return combined
    return None


def _check_thread_local(path: Path, root):
    for node in walk(root):
        if node.type == "macro_invocation":
            macro = text(node.child_by_field_name("macro")).split("::")[-1]
            if macro == "thread_local":
                yield (
                    NO_THREAD_LOCAL,
                    Violation.source(path, node.start_point[0] + 1, "thread_local! used in opendal-core"),
                )


def _in_use_declaration(node) -> bool:
    parent = node.parent
    while parent is not None:
        if parent.type == "use_declaration":
            return True
        parent = parent.parent
    return False


def _check_ops_sync(path: Path, root):
    reported = set()
    for node in walk(root):
        line = node.start_point[0] + 1
        if node.type == "use_declaration":
            for used in _use_paths(node.child_by_field_name("argument")):
                leaf = used.split("::")[-1]
                if _is_sync_primitive(leaf) and (line, leaf) not in reported:
                    reported.add((line, leaf))
                    yield (
                        OPS_NO_SYNC,
                        Violation.source(
                            path,
                            line,
                            f"sync primitive `{leaf}` imported in raw/ops.rs",
                        ),
                    )
        elif node.type == "type_identifier":
            name = text(node)
            if _is_sync_primitive(name) and (line, name) not in reported:
                reported.add((line, name))
                yield (
                    OPS_NO_SYNC,
                    Violation.source(path, line, f"sync primitive `{name}` used in raw/ops.rs"),
                )
        elif node.type == "scoped_identifier":
            if _in_use_declaration(node):
                continue
            for part in text(node).split("::"):
                if _is_sync_primitive(part):
                    if (line, part) not in reported:
                        reported.add((line, part))
                        yield (
                            OPS_NO_SYNC,
                            Violation.source(
                                path,
                                line,
                                f"sync primitive `{part}` used in raw/ops.rs",
                            ),
                        )
                    break


def _check_oio_handles(path: Path, root):
    reported = set()
    for node in walk(root):
        line = node.start_point[0] + 1
        if node.type == "use_declaration":
            for used in _use_paths(node.child_by_field_name("argument")):
                if _is_public_handle_path(used) and (line, used) not in reported:
                    reported.add((line, used))
                    yield (
                        OIO_NO_PUBLIC_HANDLES,
                        Violation.source(
                            path,
                            line,
                            f"public handle path `{used}` imported in raw/oio",
                        ),
                    )
        elif node.type in {"scoped_type_identifier", "scoped_identifier"}:
            if _in_use_declaration(node):
                continue
            target = text(node)
            if _is_public_handle_path(target) and line not in reported:
                reported.add(line)
                yield (
                    OIO_NO_PUBLIC_HANDLES,
                    Violation.source(
                        path,
                        line,
                        f"public handle path `{target}` referenced in raw/oio",
                    ),
                )


def _check_vendor_names(path: Path, root):
    for node in walk(root):
        if node.type in ITEM_NODES:
            name_node = node.child_by_field_name("name")
            if name_node is None:
                continue
            name = text(name_node)
            if vendor := _vendor_token(name):
                yield (
                    NO_VENDOR_NAMES,
                    Violation.source(
                        path,
                        name_node.start_point[0] + 1,
                        f"vendor-specific identifier `{name}` (matches `{vendor}`) in opendal-core",
                    ),
                )


def check(rules, root: Path = Path("rust/core/src")):
    selected = set(rules)
    if not root.is_dir():
        raise ValueError(f"expected core source directory: {root}")

    for path in sorted(root.rglob("*.rs")):
        rel = path.relative_to(root).as_posix()
        need_thread_local = NO_THREAD_LOCAL in selected
        need_ops_sync = OPS_NO_SYNC in selected and rel == "raw/ops.rs"
        need_oio_handles = OIO_NO_PUBLIC_HANDLES in selected and rel.startswith("raw/oio/")
        need_vendor_names = NO_VENDOR_NAMES in selected and rel.startswith(("raw/", "types/"))
        if not (need_thread_local or need_ops_sync or need_oio_handles or need_vendor_names):
            continue

        tree = parse(path)
        if need_thread_local:
            yield from _check_thread_local(path, tree)
        if need_ops_sync:
            yield from _check_ops_sync(path, tree)
        if need_oio_handles:
            yield from _check_oio_handles(path, tree)
        if need_vendor_names:
            yield from _check_vendor_names(path, tree)
