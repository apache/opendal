#!/usr/bin/env python3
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

"""Keep service-specific exceptions out of shared behavior tests."""

import ast
import re
import sys
from collections import Counter
from pathlib import Path

SUITE = Path("rust/opendal/tests/behavior")
ALLOWLIST = Path(__file__).with_name("rust-allowlist.txt")
# Track occurrences by function so unrelated edits don't shift the baseline.
SITE = re.compile(
    r"\bfn\s+(?P<function>\w+)"
    r"|\bscheme\s*\(\s*\)"
    r"|\b\w+_SCHEME\b"
    r"|\bOPENDAL_TEST_\w+"
    r"|\breturn\s+Ok\s*\(\s*\(\s*\)\s*\)"
)
ISSUE = re.compile(r"https://github\.com/[\w.-]+/[\w.-]+/issues/[1-9]\d*(?=\s|$)")
CASE = r"(?:behavior::)?[a-zA-Z_]\w*"
SKIP = re.compile(rf'echo "OPENDAL_TEST_SKIP={CASE}(?:,{CASE})*" >> "\$GITHUB_ENV"')
HARNESS_GUARD = re.compile(r'if \[ "\$\{TEST_HARNESS:-rust\}" = (\w+) \]; then')
ACTIONS = Path(__file__).resolve().parents[2] / "actions"
DISPATCHERS = {"fuzz_test": "fuzz"}
for action in ACTIONS.glob("test_behavior_*"):
    if match := re.fullmatch(r"test_behavior_binding_(\w+)", action.name):
        DISPATCHERS[action.name] = match[1]


def nodejs_sites(source):
    source = re.sub(
        r'''("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`)|//[^\n]*|/\*.*?\*/''',
        lambda match: match[1] or " ",
        source,
        flags=re.S,
    )
    case = "<module>"
    title_start = title_end = 0
    # Look ahead for static titles so guards and template expressions stay visible.
    for match in re.finditer(
        r"\b(?:test|it|describe)(?=\s*(?:\.\s*(?:runIf|skipIf)\s*\([^;{}]*?\)\s*)?"
        r'''\(\s*(?P<case>"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\$]|\$(?!\{))*`))'''
        r"|\b(?:scheme|service_name|serviceName|\w+_SCHEME|OPENDAL_\w+)\b"
        r"|\b(?:loadTestSchemeFromEnv|loadConfigFromEnv|setupValue|checkRandomRootEnabled)\b(?=\s*\()"
        r"|\breturn\b(?=[ \t]*(?:;|}|$|(?:undefined|null|false)\b))"
        r"|\bwhile\b(?=\s*\(\s*(?:true|!?\s*await)\b)|\bfor\b(?=\s*\(\s*;)"
        r"|\b(?:sleep|setTimeout|setInterval|poll|waitFor)\b(?=\s*\()"
        r"|\bnew\s+Operator\b",
        source,
        re.M,
    ):
        if title_start <= match.start() < title_end:
            continue
        if match["case"]:
            case = match["case"][1:-1]
            title_start, title_end = match.span("case")
        else:
            yield case, match[0]


def check_nodejs_suite():
    suite = Path("bindings/nodejs/tests/suites")
    paths = (p for p in suite.rglob("*") if p.suffix in {".js", ".mjs", ".cjs", ".ts"})
    allowlist = ALLOWLIST.with_name("nodejs-allowlist.txt")
    allowed = Counter(
        line for line in allowlist.read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#")
    )
    actual = Counter(
        f"{path.relative_to(suite)}:{case} {kind}"
        for path in sorted(paths)
        for case, kind in nodejs_sites(path.read_text(encoding="utf-8"))
    )
    for site in (actual - allowed).elements():
        yield f"{suite}/{site}: new non-portable occurrence"
    for site in (allowed - actual).elements():
        yield f"{allowlist}: remove stale entry: {site}"


def sites(source):
    function = "<module>"
    # Preserve string literals (including URLs and glob patterns) when stripping comments.
    source = re.sub(
        r'("(?:\\.|[^"\\])*")|//[^\n]*|/\*.*?\*/',
        lambda match: match[1] or " ",
        source,
        flags=re.S,
    )
    for match in SITE.finditer(source):
        if match["function"]:
            function = match["function"]
        else:
            kind = re.sub(r"\s+", "", match[0])
            yield function, "return Ok(())" if kind == "returnOk(())" else kind


def python_sites(source):
    def visit(node, function):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function = node.name
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            if node.id in {"scheme", "service_name"} or node.id.endswith("_SCHEME"):
                yield function, node.id
        if isinstance(node, ast.Attribute) and node.attr in {"scheme", "service_name"}:
            yield function, node.attr
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            for key in re.findall(r"\bOPENDAL_(?:S3_PROVIDER|TEST(?:_\w*)?)\b", node.value):
                yield function, key
        if isinstance(node, ast.Call):
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if name == "sleep":
                yield function, "sleep"
            if name in {"getattr", "getfixturevalue", "getenv"}:
                for arg in node.args:
                    if isinstance(arg, ast.Constant) and arg.value in {"service_name", "scheme"}:
                        yield function, arg.value
        if isinstance(node, ast.Return) and function.startswith("test_"):
            yield function, "return"
        for child in ast.iter_child_nodes(node):
            yield from visit(child, function)

    yield from visit(ast.parse(source), "<module>")


def java_sites(source):
    function = "<class>"
    # Keep environment keys in literals, but ignore examples in comments.
    tokens = re.compile(
        r'//[^\n]*|/\*.*?\*/|"(?P<string>(?:\\.|[^"\\])*)"'
        r'|\bvoid\s+(?P<function>\w+)\s*\('
        r'|\b(?P<site>scheme|getScheme|\w+_SCHEME|getenv|sleep|return(?=\s*;))\b',
        re.S,
    )
    for match in tokens.finditer(source):
        if match["function"]:
            function = match["function"]
        elif match["site"]:
            yield function, match["site"]
        elif match["string"]:
            for key in re.findall(r"\bOPENDAL_\w+", match["string"]):
                yield function, key


def check_java_suite():
    suite = Path("bindings/java/src/test/java/org/apache/opendal/test/behavior")
    paths = (path for path in suite.rglob("*.java") if path != suite / "BehaviorExtension.java")
    yield from check_sites(suite, ALLOWLIST.with_name("java-allowlist.txt"), paths, java_sites)


GO_SERVICES = {p.parent.name for p in (Path(__file__).resolve().parents[3] / "rust/services").glob("*/Cargo.toml")} | {"memory"}
GO_TOKEN = re.compile(
    r'(?P<comment>//[^\n]*|/\*.*?\*/)'
    r'|(?P<string>"(?:\\.|[^"\\])*"|`[^`]*`|\'(?:\\.|[^\'\\])*\')'
    r'|\bfunc\s+(?:\([^)]*\)\s*)?(?P<function>\w+)\s*\('
    r'|\b(?P<selector>\w*(?:Scheme|ServiceName)\w*|scheme|service|serviceName|setupValue|serviceOptions|operatorFactory|skipKey|parsedOverrides)\b'
    r'|\b(?:is|uses|requires|skipIf|skipUnless|supports)(?i:s3|b2|gcs|fs|memory|service|backend)\w*(?=\s*\()'
    r'|\b(?P<call>Getenv|LookupEnv|Environ|Sleep|(?<=time\.)After|NewTicker|Tick|Eventually\w*|Poll\w*)\s*\('
    r'|\b(?P<bare>return)\b(?=[ \t]*(?:[;}]|//|\n|$))',
    re.S,
)


def go_sites(source):
    function = "<module>"
    for match in GO_TOKEN.finditer(source):
        if match["function"]:
            function = match["function"]
        elif match["string"]:
            value = match["string"][1:-1]
            for key in re.findall(r"\bOPENDAL_\w*", value):
                yield function, key
            if value.lower() in GO_SERVICES:
                yield function, value
        elif not match["comment"]:
            yield function, match[0].split("(")[0].strip()


def check_go_suite():
    suite = Path("bindings/go/tests/behavior_tests")
    paths = (path for path in suite.rglob("*.go") if path != suite / "setup_test.go")
    yield from check_sites(suite, ALLOWLIST.with_name("go-allowlist.txt"), paths, go_sites)


C_SERVICES = "|".join(
    sorted(re.escape(path.name) for path in (ACTIONS.parent / "services").iterdir() if path.is_dir())
)
C_SITE = re.compile(
    r"^\s*(?:static\s+)?(?:inline\s+)?\w+\s+\**(?P<function>\w+)\s*\([^;{}]*\)\s*\{"
    r"|\b(?:\w*(?:scheme|service_name)\w*|getenv|setup_value|opendal_operator_new(?:_with_layers)?)\s*(?=\()"
    rf"|\b(?:is|uses)_(?:{C_SERVICES}|service|backend)\s*(?=\()"
    r"|(?:->|\.)service\b"
    r"|\b(?:scheme|service_name|\w+_SCHEME|OPENDAL_TEST(?:_\w+)?|OPENDAL_\w+_BEHAVIOR)\b"
    r'|(?<=")OPENDAL_\w+'
    r"|\b(?:sleep(?:_for|_until)?|usleep|nanosleep|poll|wait_for)\s*(?=\()"
    r"|\breturn\s*;",
    re.M,
)


def c_sites(source):
    source = re.sub(
        r'("(?:\\.|[^"\\])*")|//[^\n]*|/\*.*?\*/',
        lambda match: match[1] or " ",
        source,
        flags=re.S,
    )
    function = "<module>"
    for match in C_SITE.finditer(source):
        if match["function"]:
            function = match["function"]
        else:
            yield function, "return" if match[0].endswith(";") else match[0].strip()


def check_c_suite():
    suite = Path("bindings/c/tests")
    paths = (path for path in suite.glob("test_suites*") if path.suffix in {".cpp", ".h", ".hpp"})
    yield from check_sites(suite, ALLOWLIST.with_name("c-allowlist.txt"), paths, c_sites)


CPP_SERVICES = {"memory"} | {
    path.name for path in (ACTIONS.parents[1] / "rust/services").iterdir() if path.is_dir()
}
CPP_SELECTOR = "|".join(map(re.escape, sorted(CPP_SERVICES)))
CPP_SITE = re.compile(
    r"\b(?:OPENDAL_)?TEST(?:_F|_P)?\s*\(\s*(\w+)\s*,\s*(\w+)"
    r'|"((?:\\.|[^"\\])*)"|//[^\n]*|/\*.*?\*/'
    r"|\b((?:co_)?return\s*;|OPENDAL_(?!SKIP_IF_UNSUPPORTED_)\w+|TestConfig|getenv"
    rf"|(?i:(?:is|uses|(?:should_?)?skip)_?(?:service|{CPP_SELECTOR})\w*)(?=\s*\()"
    r"|(?i:\w*(?:scheme|service_?name)\w*|(?:get_?)?service\b)"
    r"|\w*(?:[Ss]leep|[Pp]oll|[Vv]isibility|[Ww]ait[Ff]or|wait_for|wait_until)\w*(?=\s*\())",
    re.S,
)


def cpp_sites(source):
    case = "<module>"
    for match in CPP_SITE.finditer(source):
        suite, name, literal, kind = match.groups()
        if suite:
            case = f"{suite}.{name}"
        elif literal in CPP_SERVICES or (literal and literal.startswith("OPENDAL_")):
            yield case, literal
        elif kind:
            yield case, re.sub(r"\s+", "", kind)


def check_cpp_suite():
    suite = Path("bindings/cpp/tests/behavior")
    paths = (path for path in suite.rglob("*") if path.suffix in {".cpp", ".cc", ".h", ".hpp"})
    yield from check_sites(suite, ALLOWLIST.with_name("cpp-allowlist.txt"), paths, cpp_sites)


def ruby_sites(source):
    function = "<module>"
    tokens = re.compile(
        r'''\btest\s+['"](?P<test>[^'"]+)['"]|\bdef\s+(?:self\.)?(?P<method>\w+[?!]?)'''
        r'''|(?P<string>"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')|(?P<comment>\#[^\n]*)'''
        r"|\b(?:\w+_)?(?:azblob|azdls|azfile|cos|fs|gcs|ghac|http|memory|obs|oss|s3|webdav|webhdfs)\?"
        r"|\b(?:ENV|OPENDAL_\w+|\w+_SCHEME|SERVICE|SERVICE_NAME"
        r"|(?:\w+_)?(?:scheme|service|backend)(?:_\w+)?"
        r"|return|next|break|sleep|retry|(?:poll|wait_for|wait_until|eventually)(?:_\w+)?)\b\??"
        r"|\bOpenDal::Operator\.new\b"
    )
    for match in tokens.finditer(source):
        if match["test"]:
            function = "test_" + re.sub(r"\s+", "_", match["test"])
        elif match["method"]:
            function = match["method"]
        elif match["string"]:
            for key in re.findall(r"\bOPENDAL_\w+", match[0]):
                yield function, key
        elif not match["comment"]:
            yield function, match[0]


def check_ruby_suite():
    suite = Path("bindings/ruby/test/service")
    yield from check_sites(suite, ALLOWLIST.with_name("ruby-allowlist.txt"), suite.rglob("*.rb"), ruby_sites)


DOTNET_SITE = re.compile(
    r"\b(?:public|private|protected|internal)\s+(?:static\s+)?(?:async\s+)?"
    r"[\w.<>?\[\]]+\s+(?P<method>\w+)\s*\("
    r"|\bOPENDAL_\w+"
    r"|\b(?:Scheme|ServiceName|BehaviorSetup\s*\.\s*Value|Info\s*\.\s*Name|GetEnvironmentVariables?|Sleep|Delay|SpinUntil)\b"
    r"|\b(?:Is|Uses|For|Get|Has)(?:Service|Scheme|Memory|Fs|Gcs|S3|Azure|Backend|Provider)\w*\b"
    r"|\b(?:Task|Thread)\s*\.\s*Yield\s*(?=\()"
    r"|\b(?:Poll|WaitFor|RetryUntil)\w*\s*(?=\()"
    r"|\breturn\s*(?:;|(?:Value)?Task\s*\.\s*CompletedTask\s*;)"
    r"|\bnew\s+Operator\s*(?=\()"
    r'|"(?:memory|fs|gcs|s3|azblob|oss|cos|b2|tos)"',
    re.IGNORECASE,
)


def dotnet_sites(source):
    method = "<module>"
    source = re.sub(
        r'("(?:\\.|[^"\\])*")|//[^\n]*|/\*.*?\*/',
        lambda match: match[1] or " ",
        source,
        flags=re.S,
    )
    for match in DOTNET_SITE.finditer(source):
        if match["method"]:
            method = match["method"]
        else:
            yield method, re.sub(r"\s+", "", match[0])


def check_dotnet_suite():
    suite = Path("bindings/dotnet/OpenDAL.Tests/Behavior")
    setup = {suite / "BehaviorOperatorFixture.cs", suite / "BehaviorSetup.cs"}
    paths = (path for path in suite.rglob("*.cs") if path not in setup)
    yield from check_sites(suite, ALLOWLIST.with_name("dotnet-allowlist.txt"), paths, dotnet_sites)


def check_suite():
    yield from check_sites(SUITE, ALLOWLIST, SUITE.rglob("*.rs"), sites)


def check_python_suite():
    suite = Path("bindings/python/tests")
    paths = (
        path for path in suite.rglob("*.py")
        if path.name != "conftest.py" and suite / "live" not in path.parents
    )
    yield from check_sites(suite, ALLOWLIST.with_name("python-allowlist.txt"), paths, python_sites)


def check_sites(suite, allowlist, paths, scan):
    allowed = Counter(
        line for line in allowlist.read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#")
    )
    for path in sorted(paths):
        for function, kind in scan(path.read_text(encoding="utf-8")):
            site = f"{path.relative_to(suite)}:{function} {kind}"
            if allowed[site]:
                allowed[site] -= 1
            else:
                yield f"{path}: new non-portable occurrence in {function}: {kind}"
    for site in allowed.elements():
        yield f"{allowlist}: remove stale entry: {site}"


def check_dispatch(lines, harness):
    for index, line in enumerate(lines):
        if "uses: ./.github/services/" not in line:
            continue
        selector = f"TEST_HARNESS: {harness}"
        if [s.strip() for s in lines[index + 1:index + 3]] != ["env:", selector]:
            yield f"{index + 1}: set {selector} on the service setup step"


def check_setup(lines):
    for index, line in enumerate(lines):
        line = line.strip()
        if "OPENDAL_TEST_SKIP" not in line or line.startswith("#"):
            continue
        guard = HARNESS_GUARD.fullmatch(lines[index - 2].strip()) if index >= 2 else None
        if not guard or index + 1 == len(lines) or lines[index + 1].strip() != "fi":
            yield f"{index + 1}: scope OPENDAL_TEST_SKIP to a TEST_HARNESS block as in rust/opendal/tests/behavior/README.md"
        elif guard[1] != "rust" and guard[1] not in DISPATCHERS.values():
            yield f"{index + 1}: unknown TEST_HARNESS: {guard[1]}"
        comment = lines[index - 1].strip() if index else ""
        if not (
            comment.startswith("#")
            and ISSUE.search(comment)
            and re.search(r"[a-zA-Z]", ISSUE.sub("", comment))
        ):
            yield f"{index + 1}: explain OPENDAL_TEST_SKIP and link a GitHub issue on the preceding comment line"
        if not SKIP.fullmatch(line):
            yield f"{index + 1}: expected OPENDAL_TEST_SKIP with comma-separated exact case names"


def main():
    errors = [*check_suite(), *check_python_suite(), *check_java_suite(), *check_go_suite(), *check_c_suite(), *check_cpp_suite(), *check_ruby_suite(), *check_dotnet_suite()]
    for name, harness in sorted(DISPATCHERS.items()):
        for path in (ACTIONS / name).glob("action.y*ml"):
            for error in check_dispatch(path.read_text(encoding="utf-8").splitlines(), harness):
                errors.append(f"{path}:{error}")
    for path in sorted(Path(".github/services").glob("*/*/action.yml")):
        for error in check_setup(path.read_text(encoding="utf-8").splitlines()):
            errors.append(f"{path}:{error}")
    errors.extend(check_nodejs_suite())
    for error in errors:
        print(error, file=sys.stderr)
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
