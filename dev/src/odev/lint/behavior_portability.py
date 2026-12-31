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

"""One occurrence per allowlist entry, keyed by suite path, function and token."""

import ast
import re
from collections import defaultdict, deque
from pathlib import Path

from . import Lint, Violation
from .rust_ast import children, macro_tokens, parse, text, walk

SERVICE = Lint(
    "behavior_no_service_branch",
    "Keep service selection out of shared behavior cases.",
    "Portable tests must exercise the same contract on every capable service.",
    "Gate on capabilities or hints. Move service-specific cases to the service suite.",
)
ENV = Lint(
    "behavior_no_env_switch",
    "Keep setup and environment switches out of shared cases.",
    "Setup-dependent conditions hide which contracts a case actually exercises.",
    "Read configuration in the harness and use explicit capability gates in shared tests.",
)
SKIP = Lint(
    "behavior_no_silent_skip",
    "Report skips explicitly in shared cases.",
    "Returning early makes a skipped test look like a pass.",
    "Register requirements with the harness or use the test framework's explicit skip API.",
)
POLL = Lint(
    "behavior_no_polling_sleep",
    "Keep polling and sleeps out of shared cases.",
    "Timing-dependent retries hide backend consistency differences.",
    "Assert the portable guarantee directly or move backend timing checks to a service-specific test.",
)

LINTS = [SERVICE, ENV, SKIP, POLL]
SUITES = {
    "rust": ("rust/opendal/tests/behavior", {"rs"}),
    "python": ("bindings/python/tests", {"py"}),
    "java": ("bindings/java/src/test/java/org/apache/opendal/test/behavior", {"java"}),
    "go": ("bindings/go/tests/behavior_tests", {"go"}),
    "c": ("bindings/c/tests", {"cpp", "h", "hpp"}),
    "cpp": ("bindings/cpp/tests/behavior", {"cpp", "cc", "h", "hpp"}),
    "ruby": ("bindings/ruby/test/service", {"rb"}),
    "dotnet": ("bindings/dotnet/OpenDAL.Tests/Behavior", {"cs"}),
    "node": ("bindings/nodejs/tests/suites", {"js", "mjs", "cjs", "ts"}),
}
HARNESS = {
    "conftest.py",
    "BehaviorExtension.java",
    "setup_test.go",
    "BehaviorOperatorFixture.cs",
    "BehaviorSetup.cs",
}
KEY = re.compile(r"\bOPENDAL_\w*")


def python_sites(node, function="<module>"):
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        function = node.name
    elif isinstance(node, ast.Return) and function.startswith("test_"):
        yield SKIP, function, "return", node.lineno
    elif isinstance(node, ast.Constant) and isinstance(node.value, str):
        for key in KEY.findall(node.value):
            yield ENV, function, key, node.lineno
    elif isinstance(node, (ast.Name, ast.Attribute)) and isinstance(node.ctx, ast.Load):
        name = node.id if isinstance(node, ast.Name) else node.attr
        if name in {"scheme", "service_name"} or name.endswith("_SCHEME"):
            yield SERVICE, function, name, node.lineno
    elif isinstance(node, ast.Call):
        name = getattr(node.func, "attr", getattr(node.func, "id", None))
        if name in {"getenv", "sleep"}:
            yield ENV if name == "getenv" else POLL, function, name, node.lineno
        if name in {"getattr", "getfixturevalue", "getenv"}:
            for arg in node.args:
                if isinstance(arg, ast.Constant) and arg.value in {
                    "scheme",
                    "service_name",
                }:
                    yield SERVICE, function, arg.value, arg.lineno
    for child in ast.iter_child_nodes(node):
        yield from python_sites(child, function)


def rust_sites(node, function="<module>", time_based=False):
    line = node.start_point.row + 1
    if node.type == "function_item":
        function = text(node.child_by_field_name("name"))
        # Expiration and modification-time conditions exercise the passage of time.
        time_based = any(
            n.type == "field_identifier"
            and text(n) in {"expires", "if_modified_since", "if_unmodified_since"}
            for n in walk(node)
        )
    elif node.type == "call_expression" and not time_based:
        name = text(node.child_by_field_name("function")).split("::")[-1]
        if name in {"sleep", "sleep_until", "poll_fn"}:
            yield POLL, function, name, line
    elif node.type == "token_tree":
        tokens = macro_tokens(node)
        for i, token in enumerate(tokens[:-1]):
            if token.type != "return":
                continue
            if tokens[i + 1].type == ";":
                yield SKIP, function, "return;", token.start_point.row + 1
            elif (
                i + 3 < len(tokens)
                and text(tokens[i + 1]) == "Ok"
                and "".join(text(tokens[i + 2]).split()) == "(())"
                and tokens[i + 3].type in {";", ",", "}"}
            ):
                yield SKIP, function, "return Ok(())", token.start_point.row + 1
    elif node.type == "return_expression":
        expression = "".join(text(node).split())
        if expression in {"return", "returnOk(())"}:
            yield (
                SKIP,
                function,
                "return;" if expression == "return" else "return Ok(())",
                line,
            )
    elif node.type in {"identifier", "field_identifier"}:
        name = text(node)
        if name.endswith("_SCHEME") or name == "service_name":
            yield SERVICE, function, name, line
        elif name == "scheme" and node.parent.type in {
            "field_expression",
            "token_tree",
            "call_expression",
        }:
            yield SERVICE, function, "scheme()", line
        elif name.startswith("OPENDAL_"):
            yield ENV, function, name, line
    elif node.type == "scoped_identifier":
        path = text(node)
        if re.search(r"\bOperator::(new|via_iter|from_uri)$", path) and not path.endswith(
            "blocking::Operator::new"
        ):
            yield SERVICE, function, path, line
    elif node.type in {"string_literal", "raw_string_literal"}:
        for key in KEY.findall(text(node)):
            yield ENV, function, key, line
        parent = node.parent.parent
        if (
            parent
            and parent.type == "macro_invocation"
            and re.fullmatch(
                r"format(_args)?|e?print(ln)?|write(ln)?|panic|(debug_)?assert(_eq|_ne)?",
                text(parent.child_by_field_name("macro")),
            )
        ):
            for name in re.findall(r"(?<!\{)\{(\w+_SCHEME)\s*[:}]", text(node)):
                yield SERVICE, function, name, line
        return
    for child in children(node):
        yield from rust_sites(child, function, time_based)


# Match declarations and quoted strings before policy tokens. Calls keep their
# delimiters outside the capture so whitespace does not change allowlist keys.
PATTERNS = {
    "java": (
        r"\bvoid\s+(?P<function>\w+)\s*\(",
        r"\b(?P<service>scheme|getScheme|\w+_SCHEME|serviceName|new\s+Operator)\b",
        r"\b(?P<env>getenv|OPENDAL_\w+)\b",
        r"\b(?P<poll>sleep)\b",
        r"\b(?P<skip>return)\s*;",
    ),
    "go": (
        r"\bfunc\s+(?:\([^)]*\)\s*)?(?P<function>\w+)\s*\(",
        r"\b(?P<env>setupValue|serviceOptions|skipKey|parsedOverrides|Getenv|LookupEnv|Environ|OPENDAL_\w*)\b",
        r"\b(?P<service>\w*(?:Scheme|ServiceName)\w*|scheme|service|serviceName|operatorFactory|NewOperator)\b",
        r"\b(?P<predicate>(?:is|uses|requires|skipIf|skipUnless|supports)(?i:s3|b2|gcs|fs|memory|service|backend)\w*)\s*\(",
        r"\b(?P<poll>Sleep|After|NewTicker|Tick|Eventually\w*|Poll\w*)\s*\(",
        r"\b(?P<skip>return)\b",
    ),
    "c": (
        r"^[ \t]*(?:static\s+)?(?:inline\s+)?\w+\s+\**(?P<function>\w+)\s*\([^;{}]*\)\s*\{",
        r"\b(?P<predicate>\w*(?:scheme|service_name)\w*|opendal_operator_new(?:_with_layers)?|(?:is|uses)_(?:SERVICES|service|backend))\s*\(",
        r"(?P<service>(?:->|\.)service\b|\b(?:scheme|service_name|\w+_SCHEME)\b)",
        r"\b(?P<env>getenv|setup_value|OPENDAL_TEST(?:_\w+)?|OPENDAL_\w+_BEHAVIOR)\b",
        r"\b(?P<poll>sleep(?:_for|_until)?|usleep|nanosleep|poll|wait_for)\s*\(",
        r"\b(?P<skip>return)\s*;",
    ),
    "cpp": (
        r"\b(?:OPENDAL_)?TEST(?:_F|_P)?\s*\(\s*(?P<suite>\w+)\s*,\s*(?P<function>\w+)",
        r"\b(?P<skip>(?:co_)?return\s*;)",
        r"\b(?P<env>OPENDAL_\w+|TestConfig|getenv)\b",
        r"\b(?P<predicate>(?i:(?:is|uses|(?:should_?)?skip)_?(?:service|SERVICES)\w*))\s*\(",
        r"\b(?P<service>(?i:\w*(?:scheme|service_?name)\w*|(?:get_?)?service\b))",
        r"\b(?P<poll>\w*(?:[Ss]leep|(?:Poll|poll)|[Vv]isibility|[Ww]ait[Ff]or|wait_for|wait_until)\w*)\s*\(",
    ),
    "ruby": (
        r"""\btest\s+['"](?P<title>[^'"]+)['"]""",
        r"\bdef\s+(?:self\.)?(?P<function>\w+[?!]?)",
        r"\b(?P<predicate>(?:\w+_)?(?:azblob|azdls|azfile|cos|fs|gcs|ghac|http|memory|obs|oss|s3|webdav|webhdfs)\?)",
        r"\b(?P<service>OpenDal::Operator\.new|\w+_SCHEME|SERVICE|SERVICE_NAME|(?:\w+_)?(?:scheme|service|backend)(?:_\w+)?)\b\??",
        r"\b(?P<env>ENV|OPENDAL_\w+)\b",
        r"\b(?P<skip>return|next|break)\b",
        r"\b(?P<poll>sleep|retry|(?:poll|wait_for|wait_until|eventually)(?:_\w+)?)\b\??",
    ),
    "dotnet": (
        r"\b(?:public|private|protected|internal)\s+(?:static\s+)?(?:async\s+)?[\w.<>?\[\]]+\s+(?P<function>\w+)\s*\(",
        r"\b(?P<env>OPENDAL_\w+|BehaviorSetup\s*\.\s*Value|GetEnvironmentVariables?)\b",
        r"\b(?P<service>Scheme|ServiceName|Info\s*\.\s*Name|(?:Is|Uses|For|Get|Has)(?:Service|Scheme|Memory|Fs|Gcs|S3|Azure|Backend|Provider)\w*|new\s+Operator)\b",
        r"\b(?P<poll>Sleep|Delay|SpinUntil|(?:Task|Thread)\s*\.\s*Yield|(?:Poll|WaitFor|RetryUntil)\w*)\b",
        r"\b(?P<skip>return\s*(?:;|(?:Value)?Task\s*\.\s*CompletedTask\s*;))",
    ),
    "node": (
        r"\b(?P<node>test|it|describe)\b",
        r"\b(?P<service>scheme|service_name|serviceName|\w+_SCHEME|new\s+Operator)\b",
        r"\b(?P<env>OPENDAL_\w+|(?:loadTestSchemeFromEnv|loadConfigFromEnv|setupValue|checkRandomRootEnabled)\s*\()",
        r"\b(?P<skip>return)\b",
        r"\b(?P<loop>while)\s*\(\s*(?:true|!?\s*await)\b|\b(?P<busy>for)\s*\(\s*;",
        r"\b(?P<poll>sleep|setTimeout|setInterval|poll|waitFor)\s*\(",
    ),
}
RULES = {
    "service": SERVICE,
    "predicate": SERVICE,
    "env": ENV,
    "skip": SKIP,
    "poll": POLL,
    "loop": POLL,
    "busy": POLL,
}
QUOTED = r""""(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`"""
TITLE = re.compile(rf"\s*(?:\.\s*(?:runIf|skipIf)\s*\([^;]*?\)\s*)?\(\s*({QUOTED})")
CS_STRING = r'''(?:\$@|@\$?)"(?:""|[^"])*"|(?s:\$*"{3,}.*?"{3,})|\$"(?:\\.|[^"\\{]|\{\{|\{(?:[^{}"]|"(?:\\.|[^"\\])*")*\})*"'''


def binding_sites(language, source, services):
    comment = r"#[^\n]*" if language == "ruby" else r"//[^\n]*|(?s:/\*.*?\*/)"
    string = f"{CS_STRING}|{QUOTED}" if language == "dotnet" else QUOTED
    patterns = "|".join(PATTERNS[language]).replace("SERVICES", "|".join(map(re.escape, sorted(services))))
    tokens = re.compile(rf"(?P<string>{string})|(?P<comment>{comment})|{patterns}", re.MULTILINE)
    function = "<class>" if language == "java" else "<module>"
    title = None
    for match in tokens.finditer(source):
        group = match.lastgroup
        value = match[group]
        if group == "comment":
            continue
        if group == "function":
            function = f"{match['suite']}.{value}" if language == "cpp" else value
            continue
        if group == "title":
            function = "test_" + "_".join(value.split())
            continue
        if group == "node":
            if case := TITLE.match(source, match.end()):
                function = case[1][1:-1]
                title = case.start(1)
            continue
        line = source.count("\n", 0, match.start()) + 1
        if group == "string":
            if match.start() == title and "${" not in value:
                continue
            for key in KEY.findall(value):
                yield ENV, function, key, line
            literal = value[1:-1]
            if language in {"go", "cpp"} and literal.lower() in services:
                yield SERVICE, function, literal, line
            if language == "dotnet" and literal.lower() in {
                "memory",
                "fs",
                "gcs",
                "s3",
                "azblob",
                "oss",
                "cos",
                "b2",
                "tos",
            }:
                yield SERVICE, function, value, line
            if language == "node" and value.startswith("`"):
                fields = re.finditer(r"(?<!\\)\$\{([^{}]*)\}", value)
            elif language == "dotnet" and value.startswith(("$", "@$")):
                braces = max(1, len(value) - len(value.lstrip("$")))
                fields = re.finditer(r"(?<!\{)" + r"\{" * braces + r"([^{}]*)\}", value)
            else:
                continue
            for field in fields:
                for part in tokens.finditer(field[1]):
                    if part.lastgroup in {"service", "poll", "env"} and not part[0].startswith("OPENDAL_"):
                        yield (
                            RULES[part.lastgroup],
                            function,
                            part[part.lastgroup].rstrip("( "),
                            line + value.count("\n", 0, field.start()),
                        )
            continue
        if language == "cpp" and value.startswith("OPENDAL_SKIP_IF_UNSUPPORTED_"):
            continue
        if language == "go":
            if value == "After" and not source.endswith("time.", 0, match.start()):
                continue
            if (
                value == "NewOperator"
                and (arg := re.match(r'\s*\(\s*["`](\w+)', source[match.end() :]))
                and arg[1].lower() in services
            ):
                continue
        if language in {"go", "node"} and group == "skip":
            tail = source[match.end() :].partition("\n")[0].strip()
            if (
                tail
                and not tail.startswith((";", "}", "//"))
                and not (language == "node" and re.match(r"(undefined|null|false)\b", tail))
            ):
                continue
        if language == "ruby":
            value = match[0]
        elif language in {"dotnet", "cpp"}:
            value = "".join(value.split())
        yield RULES[group], function, value.rstrip("( "), line


def scan():
    services = {
        "memory",
        *(p.parent.name for p in Path("rust/services").glob("*/Cargo.toml")),
    }
    setups = {p.name for p in Path(".github/services").iterdir() if p.is_dir()}
    for language, (directory, extensions) in SUITES.items():
        root = Path(directory)
        if not root.is_dir():
            raise ValueError(f"missing behavior suite: {root}")
        for path in sorted(root.rglob("*")):
            if path.suffix[1:] not in extensions or path.name in HARNESS:
                continue
            if language == "c" and (path.parent != root or not path.name.startswith("test_suites")):
                continue
            if language == "rust":
                sites = rust_sites(parse(path))
            elif language == "python":
                if root / "live" in path.parents:
                    continue
                sites = python_sites(ast.parse(path.read_bytes(), filename=str(path)))
            else:
                sites = binding_sites(
                    language,
                    path.read_text(encoding="utf-8"),
                    setups if language == "c" else services,
                )
            for rule, function, kind, line in sites:
                yield rule, path, function, kind, line


def check(rules):
    allowed = {}
    for rule in rules:
        path = Path("dev/lint/allowlists") / f"{rule.name}.txt"
        entries = defaultdict(deque)
        for line, key in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if key and not key.startswith("#"):
                entries[key].append((path, line))
        allowed[rule] = entries
    for rule, path, function, kind, line in scan():
        if rule not in allowed:
            continue
        key = f"{path.as_posix()}:{function} {kind}"
        if allowed[rule][key]:
            allowed[rule][key].popleft()
        else:
            yield (
                rule,
                Violation.source(path, line, f"non-portable `{kind}` in `{function}`"),
            )
    for rule, entries in allowed.items():
        for remaining in entries.values():
            for path, line in remaining:
                yield rule, Violation.source(path, line, "remove stale allowlist entry")
