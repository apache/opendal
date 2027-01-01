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

"""Derive release versions from the published baseline and apply them to source files."""

import json
import re
import subprocess
import tomllib

import tomlkit

from .inventory import (
    FINAL_VERSION,
    INVENTORY_PATH,
    current_package_name,
    next_incompatible_version,
    parse_version,
    read_packages,
    versions_at,
)

GUIDES = {
    "rust": "opendal/LLMS.md",
    "bindings/python": "python/opendal/LLMS.md",
    "bindings/java": "src/main/resources/META-INF/LLMS.md",
    "bindings/go": "LLMS.md",
    "bindings/nodejs": "LLMS.md",
}


def final_release_tag(root, baseline):
    if baseline is None:
        try:
            baseline = subprocess.check_output(
                ["git", "describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", "--exclude", "*-*", "HEAD"],
                cwd=root,
                encoding="utf-8",
            ).strip()
        except subprocess.CalledProcessError as error:
            raise ValueError(
                "failed to find the latest final release tag; fetch the repository tags before running update-version"
            ) from error
    parse_version(baseline.removeprefix("v"))
    return baseline


def prepare_versions(configured, previous, patch, breaking):
    declared = set()
    for name in breaking:
        name = current_package_name(name)
        if name in declared:
            raise ValueError(f"duplicate breaking package: {name}")
        if name not in configured:
            raise ValueError(f"unknown breaking package: {name}")
        declared.add(name)

    decisions = []
    for name, version in configured.items():
        old = previous.get(name)
        target = version
        if old is not None:
            minimum = parse_version(old)
            if name in declared:
                minimum = next_incompatible_version(minimum)
            elif patch:
                major, minor, micro = minimum
                minimum = major, minor, micro + 1
            if minimum > parse_version(version):
                target = ".".join(map(str, minimum))
                parse_version(target)
        decisions.append(
            {
                "package": name,
                "previous": old,
                "configured": version,
                "target": target,
                "breaking": name in declared,
            }
        )
    return decisions


def update_version(root, baseline, patch, sync, breaking, report):
    baseline = final_release_tag(root, baseline)
    packages = read_packages(root)
    versions = {p["path"]: p["version"] for p in packages}
    if patch or sync:
        previous = {current_package_name(k): v for k, v in versions_at(baseline, root).items()}
        decisions = prepare_versions(versions, previous, patch, breaking)
        if report is not None:
            report.write_text(json.dumps(decisions, indent=2), encoding="utf-8", newline="\n")
        versions = {d["package"]: d["target"] for d in decisions}
        path = root / INVENTORY_PATH
        inventory = tomlkit.parse(path.read_bytes().decode("utf-8"))
        for package in inventory["packages"]:
            package["version"] = versions[package["path"]]
        write_changed(path, tomlkit.dumps(inventory))

    updated = False
    for package in packages:
        name = package["path"]
        path = root / name
        version = versions[name]
        if name == "rust":
            updated |= update_rust(path, version)
        elif name in ("bindings/python", "bindings/ruby"):
            # Python always uses a local Rust dependency, even at release time.
            deps = (
                {root / dep: versions[dep] for dep in package["dependencies"]}
                if name == "bindings/ruby"
                else {}
            )
            updated |= update_cargo(path / "Cargo.toml", version, deps)
        elif name == "bindings/java":
            pom = path / "pom.xml"
            source = pom.read_bytes().decode("utf-8")
            updated |= write_changed(
                pom,
                re.sub(
                    r"<version>\d+\.\d+\.\d+</version> <!-- update version number -->",
                    f"<version>{version}</version> <!-- update version number -->",
                    source,
                ),
            )
        elif name == "bindings/nodejs":
            updated |= update_nodejs(path, version)
        elif name == "bindings/dotnet":
            project = path / "OpenDAL/OpenDAL.csproj"
            source = project.read_bytes().decode("utf-8")
            changed, count = re.subn(
                r"<VersionPrefix>\d+\.\d+\.\d+</VersionPrefix>",
                f"<VersionPrefix>{version}</VersionPrefix>",
                source,
                count=1,
            )
            if not count:
                raise ValueError(f"missing VersionPrefix for package: {project}")
            updated |= write_changed(project, changed)
        elif name == "bindings/go":
            # Development checkouts build against the local C library.
            if not sync:
                updated |= update_go_version(path, versions["rust"])
        elif name not in ("bindings/c", "bindings/cpp"):
            raise ValueError(f"unknown package: {name}")

        if name in GUIDES:
            guide = path / GUIDES[name]
            source = guide.read_bytes().decode("utf-8")
            updated |= write_changed(
                guide,
                re.sub(
                    r"\A(# Apache OpenDAL for [^\r\n]+ · v?)\d+\.\d+\.\d+",
                    rf"\g<1>{version}",
                    source,
                ),
            )
    if not updated:
        print("all package versions are up-to-date")


def write_changed(path, content):
    data = content.encode("utf-8")
    if path.exists() and path.read_bytes() == data:
        return False
    path.write_bytes(data)
    print(f"updated {path}")
    return True


def manifests(path, name):
    files = subprocess.check_output(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", name, f"**/{name}"],
        cwd=path,
        encoding="utf-8",
    )
    candidates = (path / file for file in files.split("\0") if file and (path / file).is_file())
    return sorted(candidates, key=lambda file: (len(file.parts), file))


def update_rust(path, version):
    updated = update_cargo(path / "Cargo.toml", version, {path: version})
    standalone = set()
    for manifest in manifests(path, "Cargo.toml"):
        if manifest.parent == path or standalone.intersection(manifest.parents):
            continue
        if "workspace" in tomllib.loads(manifest.read_text(encoding="utf-8")):
            standalone.add(manifest.parent)
            continue
        updated |= update_cargo(manifest, version, {path: version}, member=True)
    return updated


def update_cargo(path, version, dependencies, *, member=False):
    manifest = tomlkit.parse(path.read_bytes().decode("utf-8"))
    changed = False
    package = manifest.get("package", {})
    workspace = manifest.get("workspace", {})
    if not member and not isinstance(package.get("version"), str):
        package = workspace.get("package", {})
    if not member or package.get("name", "").startswith("opendal"):
        old = package.get("version")
        if isinstance(old, str):
            parse_version(old)
            if old != version:
                package["version"] = version
                changed = True
        elif not member:
            raise ValueError(f"missing version for package: {path}")

    for table in (manifest, workspace, *manifest.get("target", {}).values()):
        for kind in ("dependencies", "dev-dependencies", "build-dependencies"):
            for dep in table.get(kind, {}).values():
                if not isinstance(dep, dict) or "path" not in dep:
                    continue
                old = dep.get("version")
                if not isinstance(old, str) or not FINAL_VERSION.fullmatch(old):
                    continue
                directory = (path.parent / dep["path"]).resolve()
                for root, target in dependencies.items():
                    if directory.is_relative_to(root.resolve()) and old != target:
                        dep["version"] = target
                        changed = True
    # Serializing an untouched document can regroup interleaved [[bin]] tables.
    return changed and write_changed(path, tomlkit.dumps(manifest))


def update_nodejs(path, version):
    previous = json.loads((path / "package.json").read_bytes())["version"]
    loader = path / "generated.js"
    updated = write_changed(loader, loader.read_bytes().decode("utf-8").replace(previous, version))
    for file in manifests(path, "package.json"):
        if "theme" in file.relative_to(path).parts:
            continue
        manifest = json.loads(file.read_bytes())
        parse_version(manifest["version"])
        if manifest["version"] != version:
            manifest["version"] = version
            updated |= write_changed(file, json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
    return updated


def update_go_version(path, rust_version):
    manifest = path / "go.mod"
    previous = source = manifest.read_text(encoding="utf-8")
    bundled = path / "internal/bundled"
    template = (bundled / "companion.go.tmpl").read_text(encoding="utf-8")
    new_requirements = []
    updated = False
    for goos, goarch, constraint in (
        ("darwin", "arm64", " && !ios"),
        ("linux", "amd64", " && !android"),
        ("linux", "arm64", " && !android"),
        ("windows", "amd64", ""),
        ("windows", "arm64", ""),
    ):
        module = f"opendal.apache.org/go/artifacts/{goos}-{goarch}"
        requirement = f"\t{module} v{rust_version}"
        source, count = re.subn(rf"(?m)^[ \t]*{re.escape(module)}[ \t]+v\S+$", requirement, source, count=1)
        if not count:
            new_requirements.append(requirement + "\n")
        wrapper = bundled / f"companion_{goos}_{goarch}.go"
        rendered = (
            template.replace("{{ goos }}", goos)
            .replace("{{ goarch }}", goarch)
            .replace("{{ extra_constraint }}", constraint)
            .replace("{{ module }}", module)
        )
        if not wrapper.exists() or wrapper.read_text(encoding="utf-8") != rendered:
            updated |= write_changed(wrapper, rendered)

    if new_requirements:
        start = source.index("\nrequire (\n")
        end = source.index("\n)", start) + 1
        source = source[:end] + "".join(new_requirements) + source[end:]
    if source != previous:
        updated |= write_changed(manifest, source)
    return updated
