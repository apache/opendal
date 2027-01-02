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

"""Extract the native capability declarations used by the website."""

import json
import re
from pathlib import Path

from tree_sitter import Node

from ..lint.rust_ast import PARSER, text
from . import capability, rust
from .capability import ManifestEntry, ManifestKind
from .output import TYPES, Output
from .parser import Service

SUMMARY_FIELDS = {
    "stat",
    "read",
    "write",
    "create_dir",
    "delete",
    "copy",
    "compose",
    "restore",
    "rename",
    "list",
    "presign",
    "shared",
}
GROUPS = [
    {
        "id": "summary",
        "label": "Summary",
        "description": "Core storage operations and shared storage declared by each service.",
    },
    {"id": "stat", "label": "Stat", "description": "Metadata retrieval and conditional stat checks."},
    {
        "id": "read",
        "label": "Read",
        "description": "Object reads, suffix ranges, conditional reads, and versioning.",
    },
    {
        "id": "write",
        "label": "Write",
        "description": "Single and multipart writes, append, conditional writes, and size limits.",
    },
    {
        "id": "list",
        "label": "List",
        "description": "Directory and prefix listing, start-after, native recursion, versions, deleted entries, and native glob.",
    },
    {
        "id": "delete",
        "label": "Delete",
        "description": "Object deletion, native recursive deletion, conditional deletes, versioning, and batch size limits.",
    },
    {
        "id": "copy",
        "label": "Copy",
        "description": "Server-side copy, segmented multipart copy, conditional copy, and metadata replacement.",
    },
    {
        "id": "compose",
        "label": "Compose",
        "description": "Server-side object composition from existing source objects.",
    },
    {
        "id": "presign",
        "label": "Presign",
        "description": "Presigned HTTP URL generation for client-side stat, read, write, and delete.",
    },
    {
        "id": "hints",
        "label": "Hints",
        "description": "Native directory stat, shared storage, and whether a file and directory can coexist.",
    },
    {"id": "other", "label": "Other", "description": "Directory creation, rename, and object restoration."},
]

STANDARD_S3_BUCKETS = "Standard S3 buckets (not S3 Express One Zone)"
CONDITIONS = {
    "is_bucket": "Hugging Face buckets",
    "oss_can_checksum": "Standard OSS regional HTTPS endpoints for signed, non-append Any and Fast writes",
    "azblob_can_checksum": "Standard Azure Blob endpoints (`https://<account>.blob.core.windows.net`)",
    "azblob_can_presign_read": "Requires `sas_token`, a host-style endpoint with Shared Key, or explicit service principal credentials on a matching HTTPS Blob endpoint for reads, with `skip_signature` disabled",
    "azblob_can_presign": "Requires `sas_token` or a host-style endpoint with `account_key` (and `account_name`), with `skip_signature` disabled",
    "gcs_can_restore": "Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled",
    "gcs_can_checksum": "Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled",
    "gcs_grpc_can_checksum": "Requires authenticated writes to the default gRPC endpoint (`https://storage.googleapis.com`)",
    "gcs_can_list_deleted": "Requires a bucket with a soft-delete policy at the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled. Entries requiring a hierarchical namespace restore token are unsupported",
    "s3_write_can_multi": "When `checksum_algorithm` is not `md5`",
    "s3_can_resume_list": "General-purpose S3 buckets without a provider",
    "s3_can_checksum": "General-purpose S3 buckets without a provider, Ceph RGW, Garage, MinIO, RustFS, SeaweedFS, Swift S3 API, or signed non-append CRC32C writes to S3 Express One Zone directory buckets",
}


def generate(out: Output, services: dict[str, Service]):
    manifest = capability.parse_core_manifest(TYPES / "capability.rs")
    fields = [field_doc(f) for f in manifest.fields + manifest.hints]
    declarations = {
        "Capability": {f.name: f for f in manifest.fields},
        "Hints": {f.name: f for f in manifest.hints},
    }
    docs = []
    for name, service in services.items():
        try:
            docs.append(service_doc(name, service.source_dir, declarations))
        except ValueError as error:
            raise ValueError(f"failed to extract capability for service {name}: {error}") from error
    data = {"groups": GROUPS, "fields": fields, "services": sorted(docs, key=lambda d: d["scheme"])}
    out.write(Path("website/data/capabilities.json"), json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def field_doc(field: ManifestEntry):
    group = field.domain if any(g["id"] == field.domain for g in GROUPS) else "other"
    bound = 6 if field.kind == ManifestKind.LIMIT else 128
    if field.index >= bound:
        raise ValueError(f"{field.name}: {field.kind} index {field.index} exceeds the core layout")
    kind = "bool"
    if field.kind == ManifestKind.LIMIT:
        kind = "count" if field.domain == "delete" else "bytes"
    doc = {"name": field.name, "short": field.name.removeprefix(group + "_"), "group": group, "kind": kind}
    if field.name in SUMMARY_FIELDS:
        doc["summary"] = True
    doc["doc"] = " ".join(s.strip() for s in re.split(r"(?<=\.) ", field.doc) if "::" not in s)
    return doc


def service_doc(name: str, directory: Path, declarations):
    constants = {}
    sources = {}
    for path in sorted(directory.rglob("*.rs")):
        source = path.read_bytes()
        root = PARSER.parse(source).root_node
        if root.has_error:
            # tree-sitter-rust cannot parse cfg attributes on destructured fields.
            source = re.sub(rb"(?m)^[ \t]*#\[cfg\([^\n]*\)\](?=\s*\w+\s*,)", b"", source)
            root = rust.parse_source(source, str(path))
        collect_constants(path, root, constants)
        if path.parent == directory and path.name in ("backend.rs", "core.rs"):
            sources[path] = root
    native, limits = {}, {}
    for ty, fields in declarations.items():
        for path, root in sources.items():
            found = list(find_declarations(root, ty))
            if len(found) > 1:
                raise ValueError(f"{path}: found {len(found)} {ty} declarations; expected 1")
            if found:
                values, sizes = parse_declaration(name, path, found[0], ty, fields, constants)
                native.update(values)
                limits.update(sizes)
                break
        else:
            raise ValueError(f"no {ty} declaration in {directory}/{{backend.rs,core.rs}}")
    doc = {"name": name, "scheme": name.replace("_", "-"), "native": dict(sorted(native.items()))}
    if limits:
        doc["limits"] = dict(sorted(limits.items()))
    return doc


def test_only(item: Node) -> bool:
    def includes_test(tokens):
        previous = None
        for node in tokens.named_children:
            if node.type == "identifier" and text(node) == "test":
                return True
            if node.type == "token_tree" and previous == "all" and includes_test(node):
                return True
            previous = text(node)
        return False

    for node in rust.attributes(item):
        if node.type == "attribute_item":
            attr = node.named_children[0]
            args = attr.child_by_field_name("arguments")
            if text(attr.named_children[0]) == "cfg" and args and includes_test(args):
                return True
    return False


def collect_constants(path, root, constants):
    for item in root.named_children:
        if item.type not in ("mod_item", "const_item") or test_only(item):
            continue
        if item.type == "mod_item":
            if body := item.child_by_field_name("body"):
                collect_constants(path, body, constants)
        elif text(item.child_by_field_name("type")) in ("usize", "u64"):
            constants.setdefault(rust.name(item), []).append((path, item.child_by_field_name("value")))


def strip_parens(expr):
    while expr.type == "parenthesized_expression":
        expr = next(c for c in expr.named_children if not c.is_extra)
    return expr


def arguments(call):
    return [c for c in call.child_by_field_name("arguments").named_children if not c.is_extra]


def constructor(expr, ty):
    return (
        expr.type == "call_expression"
        and text(strip_parens(expr.child_by_field_name("function"))) == f"{ty}::new"
        and not arguments(expr)
    )


def find_declarations(node, ty):
    if node.type.endswith("_item") and test_only(node):
        return
    if node.type == "call_expression" and constructor(node, ty):
        # The constructor starts a single chain. Include every setter on that receiver.
        expr = node
        while parent := expr.parent:
            if parent.type == "parenthesized_expression":
                expr = parent
            elif (
                parent.type == "field_expression"
                and parent.parent.type == "call_expression"
                and parent.parent.child_by_field_name("function") == parent
            ):
                expr = parent.parent
            else:
                break
        yield expr
        return
    for child in node.named_children:
        yield from find_declarations(child, ty)


def location(path, expr):
    return f"{path}:{expr.start_point.row + 1}"


def parse_declaration(service, path, expr, ty, fields, constants):
    seen = set()
    native, limits = {}, {}
    expr = strip_parens(expr)
    while expr.type == "call_expression":
        func = expr.child_by_field_name("function")
        if func.type != "field_expression":
            break
        method = text(func.child_by_field_name("field"))
        loc = location(path, func.child_by_field_name("field"))
        if not method.startswith("with_"):
            raise ValueError(f"{loc}: expected a {ty} setter")
        key = method[5:]
        if key not in fields:
            raise ValueError(f"{loc}: unknown {ty} field {key}")
        args = arguments(expr)
        if len(args) != 1 or key in seen:
            raise ValueError(f"{loc}: expected one call to {method} with one value")
        seen.add(key)
        value = strip_parens(args[0])
        match fields[key].kind:
            case ManifestKind.BIT:
                if condition := bool_field(service, path, key, value):
                    native[key] = condition
            case ManifestKind.LIMIT:
                if limit := eval_limit(key, value, path, constants):
                    limits[key] = limit
            case ManifestKind.DERIVED:
                raise ValueError(f"{loc}: cannot set derived field {key}")
        expr = strip_parens(func.child_by_field_name("value"))
    if not constructor(expr, ty):
        raise ValueError(f"{location(path, expr)}: expected {ty}::new() at the start of the declaration")
    for key, field in fields.items():
        if field.kind == ManifestKind.DERIVED:
            values = [native[k] for k in field.inputs if k in native]
            if values:
                native[key] = True if True in values else " or ".join(dict.fromkeys(values))
    return native, limits


def identifier(expr):
    expr = strip_parens(expr)
    if expr.type in ("identifier", "self"):
        return text(expr)
    if expr.type == "field_expression" and identifier(expr.child_by_field_name("value")):
        field = expr.child_by_field_name("field")
        if field.type == "field_identifier":
            return text(field)
    return None


def bool_field(service, path, key, expr):
    if path.as_posix() == "rust/services/s3/src/backend.rs":
        if identifier(expr) == "s3_can_target_version":
            return "General-purpose S3 buckets except Garage" if service == "s3" else STANDARD_S3_BUCKETS
        if identifier(expr) == "s3_can_append":
            return "When `provider` is not `ceph-rgw`" if service == "s3" else True
        if identifier(expr) == "s3_can_copy_from":
            condition = "When `checksum_algorithm` is not set"
            return f"{condition} and `provider` is not `ceph-rgw`" if service == "s3" else condition
        if service != "s3" and key in ("write_with_checksum", "list_with_resume_token"):
            return None
        if key == "file_and_dir_coexist":
            return "General-purpose S3 buckets except MinIO and SeaweedFS" if service == "s3" else True
    if expr.type == "boolean_literal":
        return text(expr) == "true"
    return describe_bool_condition(expr, path)


def describe_bool_condition(expr, path):
    expr = strip_parens(expr)
    loc = location(path, expr)
    value = text(expr)
    if expr.type == "binary_expression" and text(expr.child_by_field_name("operator")) == "||":
        left = describe_bool_condition(expr.child_by_field_name("left"), path)
        right = describe_bool_condition(expr.child_by_field_name("right"), path)
        return f"{left} or on {right[:-5]}" if right.endswith(" only") else f"{left} or {right}"
    if expr.type == "macro_invocation" and text(expr.child_by_field_name("macro")) == "cfg":
        condition = "".join(text(expr.named_children[-1])[1:-1].split())
        if condition == "unix":
            return "Unix only"
        if condition == 'target_os="linux"':
            return "Linux only"
        raise ValueError(f"{loc}: unsupported {value} in capability boolean field")
    if expr.type == "call_expression" and not arguments(expr):
        func = expr.child_by_field_name("function")
        if func.type == "field_expression":
            method = text(func.child_by_field_name("field"))
            name = identifier(func.child_by_field_name("value"))
            if name and method == "is_some":
                return f"Requires `{name}`"
            if name and method == "is_none":
                return (
                    "Anonymous only (no credentials configured)"
                    if name == "auth"
                    else f"When `{name}` is not set"
                )
    if (
        expr.type == "unary_expression"
        and value.startswith("!")
        and (name := identifier(expr.named_children[-1]))
    ):
        if name == "is_s3_express":
            return STANDARD_S3_BUCKETS
        if name == "is_bucket":
            return "Git-backed Hugging Face repositories"
        return f"When `{name}` is disabled"
    if expr.type == "identifier":
        if value in CONDITIONS:
            return CONDITIONS[value]
        if value.startswith("has_"):
            return f"Requires `{value[4:]}`"
    raise ValueError(
        f"{loc}: unsupported capability boolean expression {value}; add an explicit mapping in capabilities_docs.py"
    )


def eval_limit(field, expr, path, constants):
    expr = strip_parens(expr)
    if text(expr) == "None":
        return None
    condition = None
    if expr.type == "call_expression" and len(args := arguments(expr)) == 1:
        func = strip_parens(expr.child_by_field_name("function"))
        if text(func) == "Some":
            value = args[0]
        elif (
            path.as_posix() == "rust/services/hf/src/backend.rs"
            and field == "delete_max_size"
            and func.type == "field_expression"
            and text(func.child_by_field_name("field")) == "then_some"
            and "".join(text(strip_parens(func.child_by_field_name("value"))).split()) == "repo.is_bucket()"
        ):
            value = args[0]
            condition = "Buckets only. Git-backed repositories delete each path individually."
        else:
            raise ValueError(f"{location(path, expr)}: unsupported capability limit expression {text(expr)}")
    else:
        raise ValueError(f"{location(path, expr)}: unsupported capability limit expression {text(expr)}")
    number = eval_u64(value, path, constants)
    if not number:
        return None
    limit = {"display": f"{number:,}" if field == "delete_max_size" else format_bytes(number)}
    if condition:
        limit["condition"] = condition
    return limit


U64_MAX = 2**64 - 1


def eval_u64(expr, path, constants, visiting=frozenset()):
    expr = strip_parens(expr)
    loc = location(path, expr)
    match expr.type:
        case "integer_literal":
            value = int(re.sub(r"[ui](?:size|\d+)$", "", text(expr)).replace("_", ""), 0)
        case "type_cast_expression":
            if text(expr.child_by_field_name("type")) != "u64":
                raise ValueError(f"{loc}: unsupported cast in constant expression")
            return eval_u64(expr.child_by_field_name("value"), path, constants, visiting)
        case "identifier" | "scoped_identifier":
            key = text(expr)
            if key == "usize::MAX":
                raise ValueError(f"{loc}: use a platform-independent limit")
            if key == "u64::MAX":
                return U64_MAX
            if key == "i64::MAX":
                return 2**63 - 1
            name = key.split("::")[-1]
            if name not in constants:
                raise ValueError(f"{loc}: unknown integer constant {key}")
            if len(constants[name]) != 1:
                raise ValueError(f"{loc}: ambiguous integer constant `{name}`")
            source, node = constants[name][0]
            if name in visiting:
                raise ValueError(f"{location(source, node)}: cyclic integer constant {name}")
            return eval_u64(node, source, constants, visiting | {name})
        case "binary_expression":
            left = eval_u64(expr.child_by_field_name("left"), path, constants, visiting)
            right = eval_u64(expr.child_by_field_name("right"), path, constants, visiting)
            match text(expr.child_by_field_name("operator")):
                case "*":
                    value = left * right
                case "/":
                    if right == 0:
                        raise ValueError(f"{loc}: division by zero in {text(expr)}")
                    value = left // right
                case "+":
                    value = left + right
                case "-":
                    value = left - right
                case "<<":
                    if right >= 64:
                        raise ValueError(f"{loc}: overflow in {text(expr)}")
                    value = (left << right) & U64_MAX
                case _:
                    raise ValueError(f"{loc}: unsupported binary operator in integer expression {text(expr)}")
        case _:
            raise ValueError(f"{loc}: unsupported integer expression {text(expr)}")
    if value < 0:
        raise ValueError(f"{loc}: underflow in {text(expr)}")
    if value > U64_MAX:
        raise ValueError(f"{loc}: overflow in {text(expr)}")
    return value


def format_bytes(size):
    if size >= 2**60 and size % 2**60:
        return f"~{int(size / 2**60 + 0.5)} EiB"
    for base, units in [(1024, ["KiB", "MiB", "GiB", "TiB", "PiB", "EiB"]), (1000, ["KB", "MB", "GB"])]:
        for power in range(len(units), 0, -1):
            unit = base**power
            if size >= unit and size % unit == 0:
                return f"{size // unit:,} {units[power - 1]}"
    return f"{size:,} B"
