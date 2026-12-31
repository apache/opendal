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

from pathlib import Path

import pytest

from odev.lint import behavior_ci as ci
from odev.lint import behavior_coverage as coverage
from odev.lint import behavior_portability as portability


def write(path, source):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source)
    return path


@pytest.fixture
def suites(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for directory, _ in portability.SUITES.values():
        Path(directory).mkdir(parents=True)
    Path(".github/services/s3").mkdir(parents=True)
    write(Path("rust/services/s3/Cargo.toml"), "")
    for rule in portability.LINTS:
        write(Path("dev/lint/allowlists") / f"{rule.name}.txt", "")


@pytest.mark.usefixtures("suites")
@pytest.mark.parametrize(
    ("language", "file", "source"),
    [
        (
            "rust",
            "read.rs",
            """
fn test_read() {
    // op.scheme(); return Ok(());
    let s = "sleep(delay)";
    if op.info().scheme() == std::env::var("OPENDAL_TEST").unwrap() {
        tokio::time::sleep(delay).await;
        return
            Ok(());
    }
}
#[cfg(test)] fn ignored() { return Ok(()); }
""",
        ),
        (
            "python",
            "test_read.py",
            """
def test_read(service_name):
    def helper():
        return
    if os.getenv(f"SKIP_{service_name}"):
        time.sleep(1)
        return
    assert "scheme"  # return
""",
        ),
        (
            "node",
            "read.mjs",
            """
test.skipIf(process.env.OPENDAL_TEST)("read", () => {
    if (op.scheme()) { setTimeout(f, 10); return false }
    return check(op)
})
""",
        ),
        (
            "ruby",
            "read.rb",
            """
test "read" do
    next if ENV["CI"] && uses_s3?
    sleep(1)
    assert_equal "scheme", "return"
end
""",
        ),
        (
            "java",
            "Read.java",
            "void testRead() { if (getenv(key) == op.getScheme()) return; Thread.sleep(1); }",
        ),
        (
            "dotnet",
            "Read.cs",
            'public void Read() { if ($"{Op.Info.Scheme}" == BehaviorSetup.Value(key)) return; Task.Delay(1); }',
        ),
        (
            "go",
            "read_test.go",
            'func read() { if isS3(op) && os.Getenv(key) != "" { return }; time.Sleep(d); return result }',
        ),
        (
            "cpp",
            "read.cpp",
            "TEST(Read, Case) { if (IsS3() && std::getenv(key)) co_return; WaitForVisibility(); }",
        ),
        ("c", "test_suites_read.cpp", "void read() { if (is_s3(ctx) && getenv(key)) return; usleep(10); }"),
    ],
)
def test_portability_in_each_suite(language, file, source):
    root = Path(portability.SUITES[language][0])
    write(root / file, source)
    write(Path("bindings/python/tests/live/test_local.py"), "def test_local(): return")
    write(Path("bindings/go/tests/behavior_tests/setup_test.go"), "func setup() { return }")
    findings = list(portability.check(portability.LINTS))
    assert sorted(rule.name for rule, _ in findings) == [
        "behavior_no_env_switch",
        "behavior_no_polling_sleep",
        "behavior_no_service_branch",
        "behavior_no_silent_skip",
    ]
    assert all(file in hit.location for _, hit in findings)


@pytest.mark.usefixtures("suites")
def test_rust_select_return():
    case = Path(portability.SUITES["rust"][0]) / "read.rs"
    write(
        case,
        """async fn read() {
    tokio::select! {
        _ = done => { return Ok(()); }
        _ = failed => return Err(error),
        _ = other => println!("return Ok(())"),
    }
}""",
    )
    [(rule, hit)] = portability.check([portability.SKIP])
    assert rule == portability.SKIP
    assert hit.location == f"{case}:3"


@pytest.mark.usefixtures("suites")
def test_allowlist_consumes_one_entry_per_site():
    case = Path("bindings/python/tests/test_read.py")
    allowlist = Path("dev/lint/allowlists/behavior_no_silent_skip.txt")
    entry = f"{case}:test_read return\n"
    write(case, "def test_read():\n    if condition: return\n    return\n")
    write(allowlist, entry)
    [(_, extra)] = portability.check([portability.SKIP])
    assert extra.location == f"{case}:3"
    write(allowlist, entry * 2)
    assert not list(portability.check(portability.LINTS))
    write(case, "def test_read(): return")
    [(_, stale)] = portability.check([portability.SKIP])
    assert stale.location == f"{allowlist}:2"
    assert "stale" in stale.headline and entry.strip() in stale.snippet


def test_template_expressions_and_inert_text():
    sites = portability.binding_sites(
        "node",
        """
// `${loadTestSchemeFromEnv()}`
test.runIf(cap.read)("scheme", () => "return")
test.skipIf(process.env[`SKIP_${loadTestSchemeFromEnv()}`])("read", () => {})
""",
        set(),
    )
    assert list(sites) == [(portability.ENV, "read", "loadTestSchemeFromEnv", 4)]
    sites = portability.binding_sites(
        "dotnet",
        '''
public void Read() {
    var raw = $$"""{Op.Info.Scheme} {{Op.Info.Name}}""";
    var escaped = $"{{Op.Info.Name}}";
}''',
        set(),
    )
    assert list(sites) == [(portability.SERVICE, "Read", "Info.Name", 3)]


def test_registered_positive_coverage(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(coverage, "GAPS", [])
    write(
        coverage.CAPABILITY,
        """
capability_manifest! {
    domains { without_read(0..12) {
        bits { 0: read, with_read; }
        limits { 1: limit, with_limit; }
    } }
    dir(120..128) { 120: create_dir, with_create_dir; }
    derived { 121: combined = read | create_dir; }
    hints { 0: dir_stat, with_dir_stat; }
}
""",
    )
    write(coverage.SUITE / "main.rs", 'fn main() { register("read", read::tests); }')
    path = coverage.SUITE / "read.rs"
    write(
        path,
        """
fn tests() {
    tests.push(case!(example, covers(read), cap.read()));
    tests.extend([case!(another, covers(create_dir), cap.create_dir())]);
}
""",
    )
    assert not list(coverage.check(coverage.LINTS))
    write(
        path,
        """
fn tests() {
    // tests.push(case!(example, covers(read), true));
    tests.extend([
        case!(example, cap.read()),
        case!(another, covers(create_dir), false),
        case!(other, covers(limit), true),
        case!(bad, covers(read), covers(create_dir), true),
    ]);
}
fn helper() { tests.push(case!(example, covers(read), true)); }
""",
    )
    messages = [v.headline for _, v in coverage.check(coverage.LINTS)]
    assert "unclassified direct capability: read" in messages
    assert "unclassified direct capability: create_dir" in messages
    assert "unknown direct capability target: limit" in messages
    assert any("disabled" in msg for msg in messages)
    assert any("single covers" in msg for msg in messages)
    monkeypatch.setattr(coverage, "GAPS", [("read", "reason"), ("read", "duplicate")])
    assert any("stale or duplicate gap: read" in v.headline for _, v in coverage.check(coverage.LINTS))


def test_harness_dispatch(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    path = Path(".github/actions/test_behavior_binding_python/action.yml")
    step = "  - uses: ./.github/services/s3/minio\n    env:\n      TEST_HARNESS: "
    write(path, step + "rust")
    [(_, hit)] = ci.check([ci.HARNESS])
    assert hit.location == f"{path}:1" and "TEST_HARNESS: python" in hit.headline
    write(path, step + "python")
    write(Path(".github/actions/fuzz_test/action.yaml"), step + "fuzz")
    assert not list(ci.check([ci.HARNESS]))


def test_issue_and_harness_guard(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    Path(".github/actions").mkdir(parents=True)
    path = Path(".github/services/s3/minio/action.yml")
    valid = """if [ "${TEST_HARNESS:-rust}" = rust ]; then
# Listing lags behind deletes https://github.com/apache/opendal/issues/7502
echo "OPENDAL_TEST_SKIP=one,behavior::two" >> "$GITHUB_ENV"
fi"""
    write(path, valid)
    assert not list(ci.check([ci.ISSUE]))
    for old, new in [
        ("= rust", "= unknown"),
        ("= rust", "!= rust"),
        ("issues", "pull"),
        ("Listing lags behind deletes", ""),
        ("one,", "*,"),
        ("\nfi", ""),
    ]:
        write(path, valid.replace(old, new))
        [(_, hit)] = ci.check([ci.ISSUE])
        assert hit.location == f"{path}:3"
