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

import hashlib
import json
import os
import subprocess
import tarfile
import tomllib
from pathlib import Path

import pytest

from odev.release.archive import archive_entries
from odev.release.inventory import (
    INVENTORY_PATH,
    LEGACY_PATH,
    current_package_name,
    next_incompatible_version,
    parse_package_versions,
    versions_at,
)
from odev.release.update import (
    final_release_tag,
    prepare_versions,
    update_cargo,
    update_go_version,
    update_rust,
)

ROOT = Path(__file__).resolve().parents[2]


def write(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content.encode())
    return path


def git(root, *args):
    subprocess.run(["git", *args], cwd=root, check=True)


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    git(tmp_path, "init", "-q")
    git(tmp_path, "config", "user.name", "Test")
    git(tmp_path, "config", "user.email", "test@example.org")
    return tmp_path


def inventory(root, packages):
    return write(
        root / INVENTORY_PATH,
        "".join(
            f'[[packages]]\npath = "{path}"\nversion = "{version}"\ndependencies = {json.dumps(deps)}\n'
            for path, version, deps in packages
        ),
    )


def test_release_packages_and_manifests():
    packages = tomllib.loads((ROOT / INVENTORY_PATH).read_text())["packages"]
    expected = [
        {"path": p["path"], "version": p["version"], "dependencies": p["dependencies"]} for p in packages
    ]
    output = subprocess.check_output(["odev", "release-packages"], cwd=ROOT, text=True)
    assert output == json.dumps(expected, indent=2) + "\n"
    versions = {p["path"]: p["version"] for p in packages}
    assert list(versions) == [
        "rust",
        "bindings/c",
        "bindings/cpp",
        "bindings/java",
        "bindings/nodejs",
        "bindings/python",
        "bindings/ruby",
        "bindings/dotnet",
        "bindings/go",
    ]
    assert [p["dependencies"] for p in packages] == [[], *[["rust"]] * 7, ["rust", "bindings/c"]]
    for name in ("bindings/ruby", "bindings/python"):
        assert versions[name] == tomllib.loads((ROOT / name / "Cargo.toml").read_text())["package"]["version"]
    project = (ROOT / "bindings/dotnet/OpenDAL/OpenDAL.csproj").read_text()
    assert f"<VersionPrefix>{versions['bindings/dotnet']}</VersionPrefix>" in project


def test_reproducible_archives_use_index_modes_and_working_tree_contents(repo):
    inventory(
        repo,
        [
            ("rust", "0.59.6", []),
            ("bindings/c", "0.48.0", ["rust"]),
            ("bindings/go", "0.2.0", ["rust", "bindings/c"]),
        ],
    )
    for name in ("LICENSE", "NOTICE", "CHANGELOG.md", "bindings/go/go.mod", "bindings/c/header.h"):
        write(repo / name, name)
    script = write(repo / "rust/script", "staged")
    os.symlink("../missing//target", repo / "rust/link")
    git(repo, "add", ".")
    git(repo, "update-index", "--chmod=+x", "rust/script")
    write(script, "working tree")
    write(repo / "rust/untracked", "omit")
    prefix = "apache-opendal-bindings-go-0.2.0-src"
    archive = repo / "dist" / f"{prefix}.tar.gz"
    runs = []
    for tz, mode, mtime in [("UTC", 0o600, 1700000000), ("Asia/Shanghai", 0o755, 1800000000)]:
        script.chmod(mode)
        os.utime(script, (mtime, mtime))
        subprocess.run(["odev", "release", "--unsigned"], cwd=repo, env=os.environ | {"TZ": tz}, check=True)
        runs.append(archive.read_bytes())
    assert runs[0] == runs[1]
    assert runs[0][3:8] == bytes(5)  # No gzip filename flag or timestamp.
    assert not list(archive.parent.glob("*.asc"))
    assert Path(f"{archive}.sha512").read_text() == f"{hashlib.sha512(runs[0]).hexdigest()}  {archive.name}"
    with tarfile.open(archive) as tar:
        assert tar.getnames() == [
            f"{prefix}/{name}"
            for name in (
                "CHANGELOG.md",
                "LICENSE",
                "NOTICE",
                "bindings/c/header.h",
                "bindings/go/go.mod",
                "rust/link",
                "rust/script",
            )
        ]
        for member in tar:
            assert (member.uid, member.gid, member.mtime, member.uname, member.gname) == (0, 0, 0, "", "")
        assert tar.getmember(f"{prefix}/LICENSE").mode == 0o644
        assert tar.getmember(f"{prefix}/rust/script").mode == 0o755
        assert tar.extractfile(f"{prefix}/rust/script").read() == b"working tree"
        link = tar.getmember(f"{prefix}/rust/link")
        assert link.issym()
        assert (link.linkname, link.mode, link.size) == ("../missing//target", 0o777, 0)


def test_index_paths_are_sorted_and_invalid_entries_rejected():
    assert archive_entries(b"100644 a 0\tz\x00100755 b 0\ta\tname\0") == [
        ("a\tname", 0o100755),
        ("z", 0o100644),
    ]
    with pytest.raises(ValueError, match="unmerged Git index entry: conflict"):
        archive_entries(b"100644 a 1\tconflict\0")
    with pytest.raises(ValueError, match="unsupported Git mode for submodule"):
        archive_entries(b"160000 a 0\tsubmodule\0")


@pytest.mark.parametrize(
    ("version", "expected"), [((0, 58, 1), (0, 59, 0)), ((0, 0, 1), (0, 0, 2)), ((1, 2, 3), (2, 0, 0))]
)
def test_next_incompatible_version(version, expected):
    assert next_incompatible_version(version) == expected


@pytest.mark.parametrize("tag", ["v1.0.0-rc.1", "v1.0.0+build", "v01.0.0", "1.2", "HEAD"])
def test_baseline_must_be_final(tmp_path, tag):
    with pytest.raises(ValueError, match="final semantic version"):
        final_release_tag(tmp_path, tag)


@pytest.mark.parametrize("args", [["--breaking", "rust"], ["--report", "plan"], ["--patch", "--sync"]])
def test_invalid_update_options(tmp_path, args):
    result = subprocess.run(
        ["odev", "update-version", *args], cwd=tmp_path, capture_output=True, text=True, check=False
    )
    assert result.returncode == 2
    assert args[-2] in result.stderr


def test_legacy_names_and_duplicate_declarations():
    assert current_package_name("core") == "rust"
    versions = {"rust": "1.2.3"}
    with pytest.raises(ValueError, match="duplicate release package"):
        parse_package_versions('make_package("core", "0.59.0")\nmake_package("rust", "0.60.0")', LEGACY_PATH)
    with pytest.raises(ValueError, match="duplicate breaking package: rust"):
        prepare_versions(versions, versions, True, ["core", "rust"])
    with pytest.raises(ValueError, match="unknown breaking package"):
        prepare_versions(versions, versions, True, ["bindings/unknown"])
    with pytest.raises(ValueError, match="final semantic version"):
        prepare_versions(versions, {"rust": "1.2.3-alpha"}, True, [])
    assert prepare_versions(versions, versions, True, ["core"])[0]["target"] == "2.0.0"


def go_files(root):
    manifest = write(
        root / "go.mod", "module example.org/go\n\nrequire (\n\texample.org/dependency v1.2.3\n)\n"
    )
    template = Path("internal/bundled/companion.go.tmpl")
    write(root / template, (ROOT / "bindings/go" / template).read_text())
    return manifest


def test_patch_retry_from_legacy_tag_and_sync_from_toml(repo):
    write(
        repo / LEGACY_PATH,
        'make_package("core", "0.59.5")\nmake_package("bindings/c", "0.9.0")\n'
        'make_package("bindings/cpp", "0.46.0")\nmake_package("bindings/java", "0.50.0")\n',
    )
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "Legacy inventory")
    git(repo, "tag", "v0.59.5")
    inventory(
        repo,
        [
            ("rust", "0.59.5", []),
            ("bindings/c", "1.0.0", ["rust"]),
            ("bindings/cpp", "0.46.0", ["rust"]),
            ("bindings/java", "0.50.0", ["rust"]),
            ("bindings/go", "0.2.0", ["rust", "bindings/c"]),
        ],
    )
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "First Go release")
    git(repo, "tag", "v0.59.6-rc.1")
    assert final_release_tag(repo, None) == "v0.59.5"
    write(repo / "rust/Cargo.toml", '[workspace.package]\nversion = "0.59.5"\n')
    write(repo / "rust/opendal/LLMS.md", "# Apache OpenDAL for Rust · 0.59.5\n")
    write(repo / "bindings/java/src/main/resources/META-INF/LLMS.md", "# Apache OpenDAL for Java · 0.50.0\n")
    pom = write(
        repo / "bindings/java/pom.xml",
        "<version>0.50.0</version> <!-- update version number -->\n<version>0.50.0</version>\n",
    )
    guide = write(repo / "bindings/go/LLMS.md", "# Apache OpenDAL for Go · v0.1.0\n\nSince v0.1.0\n")
    go = go_files(repo / "bindings/go")
    report = repo / "report.json"
    args = ["odev", "update-version", "--patch", "--breaking", "bindings/java", "--breaking", "bindings/go"]
    subprocess.run([*args, "--report", report], cwd=repo, check=True)
    decisions = json.loads(report.read_text())
    assert [d["target"] for d in decisions] == ["0.59.6", "1.0.0", "0.46.1", "0.51.0", "0.2.0"]
    assert decisions[-1] == {
        "package": "bindings/go",
        "configured": "0.2.0",
        "previous": None,
        "target": "0.2.0",
        "breaking": True,
    }
    assert decisions[0] == {
        "package": "rust",
        "configured": "0.59.5",
        "previous": "0.59.5",
        "target": "0.59.6",
        "breaking": False,
    }
    assert guide.read_text() == "# Apache OpenDAL for Go · v0.2.0\n\nSince v0.1.0\n"
    assert (repo / "rust/opendal/LLMS.md").read_text().endswith(" · 0.59.6\n")
    assert (repo / "bindings/java/src/main/resources/META-INF/LLMS.md").read_text().endswith(" · 0.51.0\n")
    assert (
        pom.read_text()
        == "<version>0.51.0</version> <!-- update version number -->\n<version>0.50.0</version>\n"
    )
    assert go.read_text().count(" v0.59.6\n") == 5
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "Published")
    git(repo, "tag", "v0.59.6")
    subprocess.run([*args, "--baseline", "v0.59.5"], cwd=repo, check=True)
    git(repo, "diff", "--exit-code")
    assert versions_at("v0.59.6", repo)["rust"] == "0.59.6"
    configured = (repo / INVENTORY_PATH).read_text().replace("0.59.6", "0.59.4").replace("1.0.0", "1.1.0")
    write(repo / INVENTORY_PATH, configured)
    go.write_text("development checkout\n")
    for _ in range(2):
        subprocess.run(["odev", "update-version", "--baseline", "v0.59.6", "--sync"], cwd=repo, check=True)
        assert (repo / INVENTORY_PATH).read_text() == configured.replace("0.59.4", "0.59.6")
        assert go.read_text() == "development checkout\n"


def test_go_companions_and_crlf(tmp_path):
    manifest = go_files(tmp_path)
    bundled = tmp_path / "internal/bundled"
    assert update_go_version(tmp_path, "0.59.6")
    assert not update_go_version(tmp_path, "0.59.6")
    assert "example.org/dependency v1.2.3" in manifest.read_text()
    for system, arch, constraint in (
        ("darwin", "arm64", " && !ios"),
        ("linux", "amd64", " && !android"),
        ("linux", "arm64", " && !android"),
        ("windows", "amd64", ""),
        ("windows", "arm64", ""),
    ):
        module = f"opendal.apache.org/go/artifacts/{system}-{arch}"
        assert f"\t{module} v0.59.6\n" in manifest.read_text()
        source = (bundled / f"companion_{system}_{arch}.go").read_text()
        assert f"//go:build !opendal_external_lib && {system}{constraint} && {arch}\n" in source
        assert f'import artifact "{module}"\n' in source
        assert (
            "\tCurrent = Artifact{\n\t\tData:               artifact.Data,\n"
            "\t\tCompressedSHA256:   artifact.CompressedSHA256,\n"
            "\t\tUncompressedSHA256: artifact.UncompressedSHA256,\n"
            "\t\tUncompressedSize:   artifact.UncompressedSize,\n\t}\n"
        ) in source
    assert update_go_version(tmp_path, "0.60.0")
    assert manifest.read_text().count(" v0.60.0\n") == 5
    for file in (manifest, bundled / "companion.go.tmpl", bundled / "companion_darwin_arm64.go"):
        file.write_bytes(file.read_text().replace("\n", "\r\n").encode())
    assert not update_go_version(tmp_path, "0.60.0")
    assert update_go_version(tmp_path, "0.60.1")
    assert manifest.read_bytes().count(b" v0.60.1\n") == 5
    assert b"\r" not in manifest.read_bytes()


@pytest.mark.parametrize("package", ["", '[package]\nname = "opendal"\nversion = { workspace = true }\n'])
def test_cargo_workspace_and_members(repo, package):
    root = repo / "rust"
    write(repo / ".gitignore", "target/\n")
    source = (
        '[workspace.package]\nversion = "0.55.0" # keep\n[workspace.dependencies]\n'
        'local = { path = "local", version = "0.55.0" }\n' + package
    )
    manifest = write(root / "Cargo.toml", source)
    member = write(root / "local/Cargo.toml", '[package]\nname="opendal-local"\nversion="0.55.0"\n')
    other = write(
        root / "other/Cargo.toml",
        '[package]\nname="other"\nversion="0.55.0"\n'
        '[dependencies]\nlocal = { path = "../local", version = "0.55.0" }\nserde = "1"\n',
    )
    standalone = '[workspace]\n[package]\nname = "opendal-standalone"\nversion = "0.1.0"\n'
    separate = write(root / "standalone/Cargo.toml", standalone)
    write(root / "standalone/A/Cargo.toml", "invalid")
    write(root / "target/build/Cargo.toml", "invalid")
    bins = '[[bin]]\nname="a"\n[lib]\nname="lib"\n[[bin]]\nname="b"\n'
    untouched = write(root / "fuzz/Cargo.toml", bins)
    assert update_rust(root, "0.56.0")
    assert manifest.read_text() == source.replace("0.55.0", "0.56.0")
    assert member.read_text().endswith('version="0.56.0"\n')
    assert tomllib.loads(other.read_text()) == {
        "package": {"name": "other", "version": "0.55.0"},
        "dependencies": {"local": {"path": "../local", "version": "0.56.0"}, "serde": "1"},
    }
    assert separate.read_text() == standalone
    assert untouched.read_text() == bins
    assert not update_rust(root, "0.56.0")


def test_cargo_constraints_preserve_format_and_scope(tmp_path):
    source = """[package]
name = "demo"
version = "0.8.0"

[dependencies]
opendal = { version = "0.55.0", path = "../../rust/opendal" } # local
opendal-core = { version = "0.55.0", path = "../../rust/core" }
serde = "1"
external = "0.55.0"

[dev-dependencies]
opendal = { version = "0.55.0", path = "../../rust/opendal", features = ["services-fs"] }

[build-dependencies]
opendal = { version = ">=0", path = "../../rust/opendal" }

[target.'cfg(unix)'.dependencies.opendal]
version = '0.55.0' # retain this comment
path = "../../rust/opendal"

[target.'cfg(windows)'.dependencies]
opendal = { version = "0.55.0", path = "../rust" }
"""
    file = write(tmp_path / "bindings/ruby/Cargo.toml", source)
    assert update_cargo(file, "0.8.0", {tmp_path / "rust": "0.56.0"})
    expected = source.replace('version = "0.55.0"', 'version = "0.56.0"', 3).replace("'0.55.0'", "'0.56.0'")
    assert file.read_text() == expected


def test_apply_configured_binding_versions(repo):
    inventory(
        repo,
        [
            (name, "1.2.4", [])
            for name in ("bindings/nodejs", "bindings/dotnet", "bindings/ruby", "bindings/python")
        ],
    )
    node = repo / "bindings/nodejs"
    for path in ("package.json", "npm/linux/package.json", "theme/package.json"):
        write(node / path, '{"version":"1.2.3"}')
    loader = write(node / "generated.js", "expectedVersion = '1.2.3'")
    project = write(
        repo / "bindings/dotnet/OpenDAL/OpenDAL.csproj",
        "<VersionPrefix>1.2.3</VersionPrefix>\n<AssemblyVersion>$(VersionPrefix)</AssemblyVersion>\n"
        "<FileVersion>$(VersionPrefix)</FileVersion>\n",
    )
    for binding in ("python", "ruby"):
        write(repo / f"bindings/{binding}/Cargo.toml", '[package]\nversion = "1.2.3"\n')
    for guide in ("nodejs/LLMS.md", "python/python/opendal/LLMS.md"):
        write(repo / "bindings" / guide, "# Apache OpenDAL for Examples · 1.2.3\n")
    cmd = ["odev", "update-version", "--baseline", "v1.0.0"]
    subprocess.run(cmd, cwd=repo, check=True)
    assert loader.read_text() == "expectedVersion = '1.2.4'"
    for guide in ("nodejs/LLMS.md", "python/python/opendal/LLMS.md"):
        assert (repo / "bindings" / guide).read_text().endswith(" · 1.2.4\n")
    for path in ("package.json", "npm/linux/package.json"):
        assert json.loads((node / path).read_text())["version"] == "1.2.4"
    assert json.loads((node / "theme/package.json").read_text())["version"] == "1.2.3"
    assert project.read_text() == (
        "<VersionPrefix>1.2.4</VersionPrefix>\n<AssemblyVersion>$(VersionPrefix)</AssemblyVersion>\n"
        "<FileVersion>$(VersionPrefix)</FileVersion>\n"
    )
    for binding in ("python", "ruby"):
        assert 'version = "1.2.4"' in (repo / f"bindings/{binding}/Cargo.toml").read_text()
    assert "all package versions are up-to-date" in subprocess.check_output(cmd, cwd=repo, text=True)
