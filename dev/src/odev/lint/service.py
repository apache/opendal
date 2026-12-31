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
import tomllib

from . import Lint, Violation
from .rust_ast import attributed_items, children, macro_tokens, parse, text, walk
from .service_endpoint import HTTP_ENDPOINT, Endpoints

RETRY = Lint(
    "service_no_retry",
    "Keep retries, backoff and operation deadlines out of services.",
    "Internal retries can repeat mutations and bypass the caller's retry budget.",
    "Return the protocol error, mark temporary failures and use RetryLayer or TimeoutLayer.",
)
RATE_LIMIT = Lint(
    "service_no_rate_limit",
    "Keep rate limiting in layers.",
    "Service-local limits do not coordinate the caller's request budget.",
    "Move rate limiting to a layer.",
)
CACHE = Lint(
    "service_no_cache",
    "Keep read and metadata caches out of services.",
    "Service-local caches can hide changes made by other clients.",
    "Remove the cache dependency and apply caching above the service.",
)
LOG = Lint(
    "service_no_operational_log",
    "Keep operational logging in layers.",
    "Service logs duplicate reports and bypass the caller's logging policy.",
    "Return errors to the caller and use LoggingLayer. Keep protocol detail at debug or trace level.",
)
TRACING = Lint(
    "service_no_tracing",
    "Keep tracing instrumentation in layers.",
    "Layers own span lifetimes across storage operations.",
    "Remove service tracing imports and attributes and apply TracingLayer.",
)
METRICS = Lint(
    "service_no_metrics",
    "Keep metrics collection in layers.",
    "Service metrics bypass consistent operation labels and recording policy.",
    "Remove metrics instrumentation and use a metrics layer.",
)

LINTS = [RETRY, RATE_LIMIT, CACHE, LOG, TRACING, METRICS, HTTP_ENDPOINT]
PACKAGES = {
    "backon": RETRY,
    "governor": RATE_LIMIT,
    "tracing": TRACING,
    "metrics": METRICS,
    "lru": CACHE,
    "quick_cache": CACHE,
}


def manifests(root):
    if not root.is_dir():
        raise ValueError(f"expected a service directory: {root}")
    path = root / "Cargo.toml"
    if path.is_file():
        doc = tomllib.loads(path.read_text(encoding="utf-8"))
        if "package" in doc:
            yield path
        if "workspace" in doc:
            workspace = doc["workspace"]
            excluded = {p for pattern in workspace.get("exclude", []) for p in root.glob(pattern)}
            for pattern in workspace.get("members", []):
                for member in root.glob(f"{pattern}/Cargo.toml"):
                    if member.parent not in excluded and member != path:
                        yield member
        return
    for child in sorted(root.iterdir()):
        if (
            child.is_dir()
            and not child.is_symlink()
            and not child.name.startswith(".")
            and child.name not in {"target", "node_modules"}
        ):
            yield from manifests(child)


def workspace_deps(path):
    for directory in path.resolve().parents:
        manifest = directory / "Cargo.toml"
        if manifest.is_file():
            doc = tomllib.loads(manifest.read_text(encoding="utf-8"))
            if "workspace" in doc:
                return doc["workspace"].get("dependencies", {})
    return {}


def dependencies(path, doc, aliases):
    inherited = None
    for table in [doc, *doc.get("target", {}).values()]:
        for section in ("dependencies", "build-dependencies"):
            for name, dep in table.get(section, {}).items():
                if isinstance(dep, dict) and dep.get("workspace"):
                    if inherited is None:
                        inherited = workspace_deps(path)
                    if name not in inherited:
                        raise ValueError(f"{path}: missing workspace dependency {name}")
                    dep = inherited[name]
                package = dep.get("package", name) if isinstance(dep, dict) else name
                aliases[name.replace("-", "_")] = package.replace("-", "_")
                if rule := PACKAGES.get(package):
                    lines = path.read_text(encoding="utf-8").splitlines()
                    pattern = rf"""^\s*(?:\[.*{section}\.)?['"]?{re.escape(name)}['"]?\s*[.=\]]"""
                    line = next((i for i, s in enumerate(lines, 1) if re.search(pattern, s)), 1)
                    yield (
                        rule,
                        Violation.source(path, line, f"[{section}] {name} pulls in {package}"),
                    )


def imports(node, prefix=""):
    if node.type == "scoped_use_list":
        prefix += text(node.child_by_field_name("path")) + "::"
        node = node.child_by_field_name("list")
    if node.type == "use_list":
        for part in children(node):
            yield from imports(part, prefix)
    elif node.type == "use_as_clause":
        path = text(node.child_by_field_name("path"))
        yield prefix.removesuffix("::") if path == "self" else prefix + path
    else:
        yield prefix + text(node)


def policy(path, aliases, *, imported=False, macro=False):
    parts = path.removeprefix("::").split("::")
    parts[0] = aliases.get(parts[0], parts[0])
    if (imported or len(parts) > 1) and parts[0] in PACKAGES:
        return PACKAGES[parts[0]]
    if "RateLimiter" in parts:
        return RATE_LIMIT
    if any(p == "MAX_MONITOR_ATTEMPT" or p.startswith("MAX_") and "RETR" in p for p in parts):
        return RETRY
    if parts[:2] == ["tokio", "time"] and parts[-1] in {"sleep", "timeout_at", "*"}:
        return RETRY
    if (macro or imported) and parts[:-1] == ["log"] and parts[-1] in {"warn", "error", "info", "*"}:
        return LOG
    if macro and path in {"warn", "info", "error"}:
        return LOG


def paths_in(node):
    if node.type == "use_declaration":
        for name in imports(node.child_by_field_name("argument")):
            yield node, name
    elif node.type == "macro_invocation":
        yield node, text(node.child_by_field_name("macro"))
    elif node.type == "token_tree":
        tokens = macro_tokens(node)
        for i, token in enumerate(tokens):
            if token.type != "identifier" or i < 2 or tokens[i - 1].type != "::":
                continue
            if text(tokens[i - 2]) != "time":
                continue
            if i >= 4 and tokens[i - 3].type == "::":
                yield token, f"{text(tokens[i - 4])}::time::{text(token)}"
            else:
                yield token, f"time::{text(token)}"
    elif node.type in {"scoped_identifier", "scoped_type_identifier", "identifier", "type_identifier"}:
        yield node, text(node)


def source(path, aliases, endpoints):
    root = parse(path)
    reported = set()
    for node in walk(root):
        for violation in endpoints.inspect(path, node):
            yield HTTP_ENDPOINT, violation
        for site, value in paths_in(node):
            if value in {"time::sleep", "time::timeout_at"} and any(
                item.type == "use_declaration"
                and "tokio::time::self" in imports(item.child_by_field_name("argument"))
                for item in children(root)
            ):
                value = f"tokio::{value}"
            rule = policy(
                value,
                aliases,
                imported=node.type == "use_declaration",
                macro=node.type == "macro_invocation",
            )
            line = site.start_point.row + 1
            if rule and (rule, line) not in reported:
                reported.add((rule, line))
                yield (
                    rule,
                    Violation.source(path, line, f"service uses `{value}`"),
                )


def production_files(src):
    # Only exclude direct, test-only module declarations. A file named tests.rs can ship.
    tests = set()
    production = set()
    for entry in (src / "lib.rs", src / "main.rs"):
        if not entry.is_file():
            continue
        for attributes, item in attributed_items(parse(entry)):
            if item.type != "mod_item" or item.child_by_field_name("body"):
                continue
            name = text(item.child_by_field_name("name"))
            attrs = ["".join(text(attr).split()) for attr in attributes]
            files = tests if attrs == ["#[cfg(test)]"] else production
            files.add(src / f"{name}.rs")
    return sorted(set(src.rglob("*.rs")) - (tests - production))


def check(paths):
    seen = set()
    for root in paths:
        crates = sorted(set(manifests(root)))
        if not crates:
            raise ValueError(f"no service crates found under {root}")
        for manifest in crates:
            if manifest.resolve() in seen:
                continue
            seen.add(manifest.resolve())
            doc = tomllib.loads(manifest.read_text(encoding="utf-8"))
            aliases = {}
            yield from dependencies(manifest, doc, aliases)
            if not doc.get("package", {}).get("name"):
                raise ValueError(f"{manifest}: missing package.name")
            name = doc["package"]["name"].removeprefix("opendal-service-")
            endpoints = Endpoints(name)
            for path in production_files(manifest.parent / "src"):
                yield from source(path, aliases, endpoints)
            for violation in endpoints.finish():
                yield HTTP_ENDPOINT, violation
