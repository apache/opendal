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

import subprocess
from pathlib import Path

import pytest

from odev import generate as generators
from odev.lint import dependencies, generated


def test_list_and_filter(tmp_path):
    def names(*args):
        output = subprocess.check_output(["odev", "lint", *args, "--list"], cwd=tmp_path, text=True)
        return {line.split(maxsplit=1)[0] for line in output.splitlines()}

    all_rules = names()
    assert len(all_rules) == 24
    assert names("service") == {name for name in all_rules if name.startswith("service_")}
    assert names("deps_exclude_url", "behavior_no_silent_skip") == {
        "deps_exclude_url",
        "behavior_no_silent_skip",
    }


@pytest.mark.parametrize(
    ("rule", "package"),
    [
        (dependencies.NON_SIGNING, "reqsign-core"),
        (dependencies.PROVIDER_FREE, "ring"),
        (dependencies.NATIVE, "sha2"),
        (dependencies.EXCLUDE_URL, "idna"),
    ],
)
def test_dependency_chain(monkeypatch, rule, package):
    def tree(*args):
        assert args[:2] == ("tree", "--locked")
        if "-i" in args:
            assert args[-1] == package
            return f"{package} v1.0.0\n└── client v2.0.0\n"
        wanted = "reqsign-crypto-aws-lc-rs v1.0.0\n" if rule == dependencies.NATIVE else ""
        return wanted + f"{package}-other v1.0.0\nclient v2.0.0 (/{package})\n{package} v1.0.0 (*)\n"

    monkeypatch.setattr(dependencies, "cargo", tree)
    findings = list(dependencies.check([rule]))
    assert len(findings) == (2 if rule in (dependencies.NON_SIGNING, dependencies.EXCLUDE_URL) else 1)
    for lint, violation in findings:
        assert lint == rule
        assert f"cargo tree -i {package}\n" in violation.snippet
        assert "└── client v2.0.0" in violation.snippet


def test_missing_native_provider(monkeypatch):
    monkeypatch.setattr(dependencies, "cargo", lambda *args: "sha2-extra v1.0.0\n")
    [(_, violation)] = dependencies.check([dependencies.NATIVE])
    assert "missing dependency" in violation.headline
    assert "reqsign-crypto-aws-lc-rs" in violation.headline


def test_missing_cargo(monkeypatch):
    monkeypatch.setenv("PATH", "")
    with pytest.raises(ValueError, match="install cargo"):
        list(dependencies.check([dependencies.NON_SIGNING]))


def test_generated_bindings(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    target = Path("bindings/python/config.py")
    target.parent.mkdir(parents=True)
    target.write_text("old\n")
    expected = "old\n"

    def fake_run(language, out):
        assert language == "python"
        out.files[target] = expected

    monkeypatch.setattr(generators, "TARGETS", ("python",))
    monkeypatch.setattr(generators, "run", fake_run)
    assert not list(generated.check(generated.LINTS))
    expected = "new\n"
    [(_, error)] = generated.check(generated.LINTS)
    assert error.location == f"{target.as_posix()}:1"
    assert "just generate python" in error.headline
    assert "1 | new" in error.snippet
    assert target.read_text() == "old\n"
    target.unlink()
    [(_, missing)] = generated.check(generated.LINTS)
    assert missing.location == f"{target.as_posix()}:1"
    assert "missing" in missing.headline
    assert not target.exists()
