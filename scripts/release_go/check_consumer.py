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

"""Verify the frozen bundle through an external Go module and a file proxy."""

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import zstandard
from native import (
    C_BINDING,
    GO_BINDING,
    PLATFORMS,
    ROOT,
    SCRIPTS,
    compiler,
    output,
    pack,
    run,
    run_on_glibc_228,
)

sys.path.insert(0, str(SCRIPTS.parent))
from release_go import (
    COMPANIONS,
    EXTENSIONS,
    LICENSES,
    MODULE,
    TARGETS,
    GoRelease,
    asset_name,
    check_root_zip,
    consumer_module,
    file_hash,
    go_env,
    proxy_path,
    run_go,
    validate_bundle,
    verify_companion_sums,
)


def local_proxy(release, bundle, work):
    proxy = work / "proxy"
    for target in TARGETS:
        directory = proxy / proxy_path(target)
        directory.mkdir(parents=True)
        for extension in EXTENSIONS:
            shutil.copyfile(
                bundle / asset_name(target, release.core_tag, extension),
                directory / f"{release.core_tag}.{extension}",
            )
        shutil.copyfile(
            bundle / asset_name(target, release.core_tag, "list"), directory / "list"
        )

    root = proxy / MODULE / "@v"
    root.mkdir(parents=True)
    root_zip = root / f"{release.module_version}.zip"
    # cmd/go disables export-ignore and export-subst in its private VCS cache.
    # The repository's source-distribution attributes otherwise omit the Go tree.
    vcs = work / "vcs"
    run("git", "init", "--quiet", vcs)
    common = Path(
        output("git", "rev-parse", "--path-format=absolute", "--git-common-dir").strip()
    )
    # Git treats a carriage return here as part of the object directory path.
    (vcs / ".git/objects/info/alternates").write_text(
        (common / "objects").as_posix() + "\n", encoding="utf-8", newline="\n"
    )
    (vcs / ".git/info/attributes").write_text(
        "* -export-subst -export-ignore\n", encoding="utf-8", newline="\n"
    )
    upstream = go_env("direct", work / "seed-modcache", "sum.golang.org")
    run_go(
        GO_BINDING,
        upstream,
        "run",
        "-mod=readonly",
        str(SCRIPTS / "root_zip.go"),
        str(vcs),
        release.sha,
        release.module_version,
        str(root_zip),
    )
    check_root_zip(root_zip, release)
    shutil.copyfile(GO_BINDING / "go.mod", root / f"{release.module_version}.mod")
    commit_time = output("git", "show", "-s", "--format=%cI", release.sha).strip()
    (root / f"{release.module_version}.info").write_text(
        json.dumps({"Version": release.module_version, "Time": commit_time}),
        encoding="utf-8",
        newline="\n",
    )
    (root / "list").write_bytes(f"{release.module_version}\n".encode())

    manifest = json.loads(run_go(GO_BINDING, upstream, "mod", "edit", "-json"))
    pins = {req["Path"]: req["Version"] for req in manifest["Require"]}
    if {
        module: version
        for module, version in pins.items()
        if module.startswith(COMPANIONS + "/")
    } != {f"{COMPANIONS}/{target}": release.core_tag for target in TARGETS}:
        raise ValueError(
            "root module must pin all five companions to the candidate core version"
        )
    dependencies = [
        f"{module}@{version}"
        for module, version in pins.items()
        if not module.startswith(COMPANIONS + "/")
    ]
    for ref in dependencies:
        module, version = ref.split("@")
        downloaded = json.loads(run_go(work, upstream, "mod", "download", "-json", ref))
        base = proxy / module / "@v"
        base.mkdir(parents=True)
        for key, ext in (("Zip", "zip"), ("Info", "info"), ("GoMod", "mod")):
            shutil.copyfile(downloaded[key], base / f"{version}.{ext}")
    return proxy, dependencies


def unpack_library(release, target, bundle, identity, work):
    archive = bundle / asset_name(target, release.core_tag, "zip")
    prefix = f"{COMPANIONS}/{target}@{release.core_tag}/"
    library = work / PLATFORMS[target][3]
    licenses = work / "licenses"
    licenses.mkdir()
    with zipfile.ZipFile(archive) as zip_file:
        if set(zip_file.namelist()) != {
            prefix + name
            for name in (*LICENSES, "go.mod", "artifact.go", "library.zst")
        }:
            raise ValueError(f"unexpected module contents for {target}")
        module = bundle / asset_name(target, release.core_tag, "mod")
        if zip_file.read(prefix + "go.mod") != module.read_bytes():
            raise ValueError(
                f"Go module declaration differs from companion zip for {target}"
            )
        for name in LICENSES:
            data = zip_file.read(prefix + name)
            if not data.strip():
                raise ValueError(f"empty {name} for {target}")
            (licenses / name).write_bytes(data)
        for name, expected in (
            ("LICENSE", ROOT / "LICENSE"),
            ("NOTICE", C_BINDING / "NOTICE"),
            ("LICENSE-MPL-2.0.txt", C_BINDING / "LICENSE-MPL-2.0.txt"),
        ):
            if (licenses / name).read_bytes() != expected.read_bytes():
                raise ValueError(f"incorrect {name} for {target}")
        with zip_file.open(prefix + "library.zst") as compressed:
            if (
                hashlib.file_digest(compressed, "sha256").hexdigest()
                != identity["CompressedSHA256"]
            ):
                raise ValueError(f"compressed library hash differs for {target}")
        with (
            zip_file.open(prefix + "library.zst") as compressed,
            library.open("wb") as native,
        ):
            zstandard.ZstdDecompressor().copy_stream(compressed, native)
    if (
        library.stat().st_size != identity["UncompressedSize"]
        or file_hash(library) != identity["UncompressedSHA256"]
    ):
        raise ValueError(f"native library hash or length differs for {target}")
    return library, licenses


def concurrent_consumers(exe, env):
    processes = []
    try:
        for _ in range(2):
            processes.append(
                subprocess.Popen(
                    [exe],
                    env=env | {"OPENDAL_RELEASE_START_GATE": "1"},
                    stdin=subprocess.PIPE,
                )
            )
        for process in processes:
            process.stdin.close()
        for process in processes:
            if process.wait(timeout=60):
                raise RuntimeError("concurrent bundled Go consumer failed")
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait()


def downloaded_companions(cache, release):
    return {
        target
        for target in TARGETS
        if (
            cache / "cache/download" / proxy_path(target) / f"{release.core_tag}.zip"
        ).is_file()
    }


def check(release, target, bundle, work):
    identity = validate_bundle(release, bundle)
    proxy, dependencies = local_proxy(release, bundle, work)
    module = identity["modules"][target]
    library, licenses = unpack_library(release, target, bundle, module, work)
    cache = work / "modcache"
    env = go_env(proxy.as_uri(), cache, "off")
    consumer = work / "consumer"
    consumer_module(consumer, env, release)
    executable = work / (
        "consumer.exe" if target.startswith("windows-") else "consumer.bin"
    )
    run_go(consumer, env, "build", "-mod=mod", "-o", str(executable), ".")
    if downloaded_companions(cache, release) != {target}:
        raise ValueError("default build must download only the host companion zip")
    run_go(consumer, env, "mod", "tidy")
    if downloaded_companions(cache, release) != set(TARGETS):
        raise ValueError("go mod tidy must resolve all five companions")
    verify_companion_sums(identity, consumer, env)

    override = work / "override-cache"
    explicit = env | {
        "OPENDAL_C_LIB_PATH": str(library),
        "OPENDAL_CACHE_DIR": str(override),
    }
    run(executable, env=explicit)
    missing = explicit | {"OPENDAL_C_LIB_PATH": str(work / "missing-opendal-library")}
    result = subprocess.run(
        [executable], env=missing, text=True, capture_output=True, check=False
    )
    if (
        result.returncode == 0
        or "missing-opendal-library" not in result.stderr
        or override.exists()
    ):
        raise ValueError(
            f"explicit library path did not take precedence: {result.stderr}"
        )
    native_cache = work / "native-cache"
    bundled = env | {"OPENDAL_CACHE_DIR": str(native_cache)}
    concurrent_consumers(executable, bundled)
    if target.startswith("linux-"):
        run_on_glibc_228(target, executable)
    cached = native_cache / module["UncompressedSHA256"]
    if (
        list(cached.iterdir()) != [cached / library.name]
        or file_hash(cached / library.name) != module["UncompressedSHA256"]
    ):
        raise ValueError("bundled startup published an unexpected cache file")

    external_cache = work / "external-modcache"
    external_env = go_env(proxy.as_uri(), external_cache, "off")
    external = work / "external"
    consumer_module(external, external_env, release)
    for ref in [f"{MODULE}@{release.module_version}", *dependencies]:
        run_go(external, external_env, "mod", "download", ref)
    external_env["GOPROXY"] = "off"
    run_go(
        external,
        external_env,
        "build",
        "-mod=mod",
        "-tags=opendal_external_lib",
        "-o",
        str(executable),
        ".",
    )
    if (external_cache / "cache/download" / COMPANIONS).exists():
        raise ValueError("external mode fetched a companion module")
    run(
        executable,
        env=external_env
        | {"OPENDAL_C_LIB_PATH": str(library), "OPENDAL_CACHE_DIR": str(override)},
    )
    if override.exists():
        raise ValueError("external mode wrote to the bundled library cache")

    mismatch = work / "mismatch"
    mismatch.mkdir()
    fixture = mismatch / "abi.c"
    fixture.write_text(
        "#include <stdint.h>\n"
        "#ifdef _WIN32\n#define EXPORT __declspec(dllexport)\n#else\n#define EXPORT\n#endif\n"
        "EXPORT uint32_t opendal_c_abi_version(void) { return 3; }\n"
        "EXPORT uintptr_t opendal_c_capability_size(void) { return 72; }\n"
        'EXPORT const char *opendal_c_version(void) { return "abi-test"; }\n',
        encoding="utf-8",
        newline="\n",
    )
    bad_library = mismatch / library.name
    kind = "-dynamiclib" if target.startswith("darwin-") else "-shared"
    run(compiler(target, work), kind, fixture, "-o", bad_library)
    major, minor, patch = map(int, release.core.split("."))
    newer = f"v{major}.{minor}.{patch + 1}-opendal.abi"
    pack(target, release, bad_library, licenses, proxy, env, version=newer)
    run_go(consumer, env, "mod", "edit", f"-require={COMPANIONS}/{target}@{newer}")
    run_go(consumer, env, "build", "-mod=mod", "-o", str(executable), ".")
    result = subprocess.run(
        [executable], env=bundled, text=True, capture_output=True, check=False
    )
    if result.returncode == 0 or "ABI version 3, want 2" not in result.stderr:
        raise ValueError(
            f"incompatible MVS upgrade was not rejected by the ABI handshake: {result.stderr}"
        )
    print(
        f"{target}: verified bundled and external Go consumers, cache startup, tidy, sums, and ABI mismatch"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=TARGETS)
    parser.add_argument("bundle", type=Path)
    args = parser.parse_args()
    release = GoRelease.at(output("git", "rev-parse", "HEAD").strip())
    if not release:
        raise ValueError("Go package is absent from the release inventory")
    with tempfile.TemporaryDirectory(prefix="od-go-consumer-") as tmp:
        check(release, args.target, args.bundle, Path(tmp))


if __name__ == "__main__":
    main()
