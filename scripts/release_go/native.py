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

"""Build and audit one native Go companion on its target runner."""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

import zstandard

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from release_go import GoRelease, read_url

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = Path(__file__).resolve().parent
C_BINDING = ROOT / "bindings/c"
GO_BINDING = ROOT / "bindings/go"
# Runner architecture, Rust target, Cargo feature suffix and dynamic library.
PLATFORMS = {
    "darwin-arm64": ("aarch64", "aarch64-apple-darwin", "macos", "libopendal_c.dylib"),
    "linux-amd64": ("x86_64", "x86_64-unknown-linux-gnu", "linux", "libopendal_c.so"),
    "linux-arm64": ("aarch64", "aarch64-unknown-linux-gnu", "linux", "libopendal_c.so"),
    "windows-amd64": (
        "x86_64",
        "x86_64-pc-windows-gnullvm",
        "windows",
        "opendal_c.dll",
    ),
    "windows-arm64": (
        "aarch64",
        "aarch64-pc-windows-gnullvm",
        "windows",
        "opendal_c.dll",
    ),
}
MINGW_RELEASE = "20261117"
GLIBC_228_IMAGES = {
    "linux-amd64": "debian@sha256:32220ea48be72979c9f0810d69f3de9145c9584c2ee966c6ec26edbcf4640c0b",
    "linux-arm64": "debian@sha256:7c4d2a7d6cf0863888c4dbe1207211c5a7c2eaa6374a51b5d4cc02dd0dd95099",
}


def run(*args, cwd=ROOT, env=None):
    subprocess.run(args, cwd=cwd, env=env, check=True)


def output(*args, cwd=ROOT, env=None):
    return subprocess.check_output(args, cwd=cwd, env=env, text=True, encoding="utf-8")


def mingw(target, work):
    arch = PLATFORMS[target][0]
    package = f"llvm-mingw-{MINGW_RELEASE}-ucrt-{arch}"
    work.mkdir(parents=True, exist_ok=True)
    if not (work / package).exists():
        downloaded = work / f"{package}.zip"
        downloaded.write_bytes(
            read_url(
                f"https://github.com/mstorsjo/llvm-mingw/releases/download/{MINGW_RELEASE}/{package}.zip"
            )
        )
        with zipfile.ZipFile(downloaded) as archive:
            archive.extractall(work)
        downloaded.unlink()
    return work / package


def compiler(target, work):
    if target.startswith("windows-"):
        toolchain = mingw(target, work)
        return str(toolchain / "bin" / f"{PLATFORMS[target][0]}-w64-mingw32-clang.exe")
    return "cc"


def build_library(target, directory):
    arch, triple, family, name = PLATFORMS[target]
    build_env = os.environ.copy()
    cargo = ["cargo", "build"]
    build_target = triple
    if family == "linux":
        cargo = ["cargo", "zigbuild"]
        build_target += ".2.28"
        # Native AWS-LC can select host glibc headers and emit unversioned
        # imports that don't appear in the ELF GLIBC version table.
        build_env["OPENDAL_ZIG_TARGET"] = f"{arch}-linux-gnu.2.28"
        build_env["AWS_LC_SYS_HOST_CC"] = str(SCRIPTS / "zig-cc.sh")
        build_env["AWS_LC_SYS_HOST_CFLAGS"] = "-fno-sanitize=all"
        build_env["RUSTFLAGS"] = "-C link-arg=-Wl,-z,defs"
    elif family == "macos":
        build_env["MACOSX_DEPLOYMENT_TARGET"] = "11.0"
        build_env["RUSTFLAGS"] = (
            "-C link-arg=-Wl,-install_name,@rpath/libopendal_c.dylib"
        )
    else:
        toolchain = mingw(target, directory)
        tools = toolchain / "bin"
        clang = compiler(target, directory)
        # Preserve the runner's PATH so ARM64 MSVC host builds can find its clang.
        target_var = triple.replace("-", "_")
        build_env[f"CARGO_TARGET_{target_var.upper()}_LINKER"] = clang
        build_env[f"CC_{target_var}"] = clang
        build_env[f"CXX_{target_var}"] = str(tools / f"{arch}-w64-mingw32-clang++.exe")
        build_env[f"AR_{target_var}"] = str(tools / "llvm-ar.exe")
        build_env["RUSTFLAGS"] = "-C target-feature=+crt-static"
    run("rustup", "target", "add", triple)
    build = subprocess.run(
        [
            *cargo,
            "--release",
            "--locked",
            "--lib",
            "--target",
            build_target,
            "--features",
            f"services-go-{family}",
            "--message-format=json-render-diagnostics",
        ],
        cwd=C_BINDING,
        env=build_env,
        stdout=subprocess.PIPE,
        encoding="utf-8",
        check=False,
    )
    libraries = set()
    for line in build.stdout.splitlines():
        event = json.loads(line)
        if event["reason"] == "compiler-message" and event["message"]["rendered"]:
            print(event["message"]["rendered"], end="", file=sys.stderr)
        if (
            event["reason"] == "compiler-artifact"
            and event["target"]["name"] == "opendal_c"
        ):
            libraries.update(
                Path(file) for file in event["filenames"] if Path(file).name == name
            )
    build.check_returncode()
    if len(libraries) != 1:
        raise ValueError(f"expected a single {name} for {target}, found {libraries}")
    library = directory / name
    shutil.copyfile(libraries.pop(), library)
    return library


def verify_closure(target, library, work):
    arch, _, family, _ = PLATFORMS[target]
    if family == "linux":
        header = output("readelf", "-Wh", library)
        dynamic = output("readelf", "-Wd", library)
        versions = output("readelf", "-WV", library)
        machine = "Advanced Micro Devices X86-64" if arch == "x86_64" else "AArch64"
        if (
            machine not in header
            or "ELF64" not in header
            or "DYN (Shared object file)" not in header
        ):
            raise ValueError(f"unexpected ELF architecture or type for {target}")
        imports = set(re.findall(r"\(NEEDED\).*\[([^]]+)\]", dynamic))
        interpreters = (
            {"ld-linux-x86-64.so.2"} if arch == "x86_64" else {"ld-linux-aarch64.so.1"}
        )
        allowed = {
            "libc.so.6",
            "libdl.so.2",
            "libm.so.6",
            "libpthread.so.0",
            "librt.so.1",
            "libgcc_s.so.1",
        } | interpreters
        if (
            not imports
            or imports - allowed
            or re.search(r"\((?:RPATH|RUNPATH)\)", dynamic)
        ):
            raise ValueError(
                f"unexpected ELF dynamic dependencies for {target}: {sorted(imports)}"
            )
        glibc = [
            tuple(map(int, version.split(".")))
            for version in re.findall(r"Name: GLIBC_([0-9.]+)", versions)
        ]
        if not glibc or max(glibc) > (2, 28) or "GLIBC_PRIVATE" in versions:
            raise ValueError(
                f"expected glibc 2.28 portability for {target}, got {max(glibc, default=None)}"
            )
    elif family == "macos":
        otool = shutil.which("llvm-otool-18") or "otool"
        header = output(otool, "-hv", library)
        load_commands = output(otool, "-l", library)
        install_name = output(otool, "-D", library).splitlines()[1].strip()
        if (
            "ARM64" not in header
            or "DYLIB" not in header
            or install_name != "@rpath/libopendal_c.dylib"
        ):
            raise ValueError(
                f"unexpected Mach-O architecture, type or identity for {target}"
            )
        floors = re.findall(r"^\s*minos\s+(\S+)$", load_commands, re.MULTILINE)
        if floors != ["11.0"]:
            raise ValueError(f"unexpected macOS minimum version: {floors}")
        imports = {
            line.split(" (compatibility version")[0].strip()
            for line in output(otool, "-L", library).splitlines()[1:]
        } - {install_name}
        if not imports or not all(
            path.startswith(("/usr/lib/", "/System/Library/")) for path in imports
        ):
            raise ValueError(
                f"unexpected Mach-O dynamic dependencies: {sorted(imports)}"
            )
    else:
        tool = (
            mingw(target, work) / "bin/llvm-readobj.exe"
            if os.name == "nt"
            else "llvm-readobj-18"
        )
        headers = output(tool, "--file-headers", library)
        machine = "AMD64" if arch == "x86_64" else "ARM64"
        if (
            f"IMAGE_FILE_MACHINE_{machine}" not in headers
            or "IMAGE_FILE_DLL" not in headers
        ):
            raise ValueError(f"unexpected PE architecture or type for {target}")
        imports = {
            name.lower()
            for name in re.findall(
                r"^  Name: (\S+)", output(tool, "--coff-imports", library), re.MULTILINE
            )
        }
        system = {
            "advapi32.dll",
            "bcrypt.dll",
            "bcryptprimitives.dll",
            "combase.dll",
            "crypt32.dll",
            "iphlpapi.dll",
            "kernel32.dll",
            "ntdll.dll",
            "ole32.dll",
            "oleaut32.dll",
            "pdh.dll",
            "powrprof.dll",
            "psapi.dll",
            "shell32.dll",
            "userenv.dll",
            "ws2_32.dll",
        }
        if not imports or any(
            name not in system
            and not name.startswith(("api-ms-win-core-", "api-ms-win-crt-"))
            for name in imports
        ):
            raise ValueError(
                f"unexpected PE dynamic dependencies for {target}: {sorted(imports)}"
            )
    print(f"{target} dynamic imports: {', '.join(sorted(imports))}", flush=True)


def run_on_glibc_228(target, executable, *args):
    run(
        "docker",
        "run",
        "--rm",
        "--read-only",
        "--network",
        "none",
        "--platform",
        target.replace("-", "/"),
        "--tmpfs",
        "/tmp:exec",
        "--env",
        "LD_BIND_NOW=1",
        "--env",
        "OPENDAL_CACHE_DIR=/tmp/opendal",
        "--mount",
        f"type=bind,source={executable.parent},target=/probe,readonly",
        GLIBC_228_IMAGES[target],
        f"/probe/{executable.name}",
        *args,
    )


def verify_abi(target, library, release, work):
    executable = library.parent / (
        "abi.exe" if target.startswith("windows-") else "abi"
    )
    if target.startswith("linux-"):
        arch = PLATFORMS[target][0]
        run(
            "zig",
            "cc",
            "-target",
            f"{arch}-linux-gnu.2.28",
            "-I",
            C_BINDING / "include",
            SCRIPTS / "abi.c",
            "-L",
            library.parent,
            "-lopendal_c",
            "-Wl,-rpath,$ORIGIN",
            "-o",
            executable,
        )
        run_on_glibc_228(target, executable, release.core)
        return
    cc = compiler(target, work)
    flags = [] if target.startswith("windows-") else [f"-Wl,-rpath,{library.parent}"]
    run(
        cc,
        "-I",
        C_BINDING / "include",
        SCRIPTS / "abi.c",
        library,
        *flags,
        "-o",
        executable,
    )
    run(executable, release.core)


def third_party_licenses(target, work):
    arch, triple, family, _ = PLATFORMS[target]
    feature = f"services-go-{family}"
    run(
        "cargo",
        "deny",
        "--locked",
        "--exclude-dev",
        "--target",
        triple,
        "--features",
        feature,
        "check",
        "licenses",
        cwd=C_BINDING,
    )
    report = json.loads(
        output(
            "cargo",
            "about",
            "generate",
            "--locked",
            "--target",
            triple,
            "--features",
            feature,
            "--config",
            SCRIPTS / "about.toml",
            "--format",
            "json",
            cwd=C_BINDING,
        )
    )
    licenses = work / "licenses"
    licenses.mkdir()
    for name in ("NOTICE", "LICENSE-MPL-2.0.txt"):
        shutil.copyfile(C_BINDING / name, licenses / name)
    shutil.copyfile(ROOT / "LICENSE", licenses / "LICENSE")
    with (licenses / "THIRD_PARTY_LICENSES").open(
        "w", encoding="utf-8", newline="\n"
    ) as file:
        print(
            f"Runtime dependency notices for {target}, using {triple} and {feature}.",
            file=file,
        )
        print(
            "MPL-2.0 source is available in these original crate archives:", file=file
        )
        for crate in report["crates"]:
            if "MPL-2.0" in crate["license"]:
                name, version = crate["package"]["name"], crate["package"]["version"]
                print(
                    f"https://crates.io/api/v1/crates/{name}/{version}/download",
                    file=file,
                )
        for license in report["licenses"]:
            print(f"\n{license['id']}", file=file)
            for user in license["used_by"]:
                print(user["crate"]["name"], user["crate"]["version"], file=file)
            print(license["text"], file=file)
        rust = (
            Path(output("rustc", "--print", "sysroot").strip())
            / "share/doc/rust/COPYRIGHT-library.html"
        )
        print(
            "\nRust standard library notices\n" + rust.read_text(encoding="utf-8"),
            file=file,
        )
        if family == "windows":
            toolchain = mingw(target, work)
            for notice in (
                toolchain / "LICENSE.TXT",
                *sorted(
                    (toolchain / f"{arch}-w64-mingw32/share/mingw32").glob("COPYING*")
                ),
            ):
                print(
                    f"\n{notice.name}\n{notice.read_text(encoding='utf-8')}", file=file
                )
        elif family == "linux":
            zig = Path(shutil.which("zig")).resolve()
            print(
                "\nZig compiler runtime notices\n"
                + (zig.parent / "LICENSE").read_text(encoding="utf-8"),
                file=file,
            )
    return licenses


def pack(target, release, library, licenses, proxy, env=None, *, version=None):
    compressed = library.with_name(library.name + ".zst")
    with library.open("rb") as source, compressed.open("wb") as destination:
        zstandard.ZstdCompressor(level=19).copy_stream(
            source, destination, size=library.stat().st_size
        )
    stamp = output("git", "show", "-s", "--format=%cI", release.sha).strip()
    run(
        "go",
        "run",
        "-mod=readonly",
        "./cmd/pack-companion",
        "-target",
        target,
        "-version",
        version or release.core_tag,
        "-time",
        stamp,
        "-library",
        compressed,
        "-licenses",
        licenses,
        "-proxy-dir",
        proxy,
        cwd=GO_BINDING,
        env=env,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=PLATFORMS)
    parser.add_argument("proxy", type=Path)
    options = parser.parse_args()
    release = GoRelease.at(output("git", "rev-parse", "HEAD").strip())
    if not release:
        raise ValueError("Go package is absent from the release inventory")
    with tempfile.TemporaryDirectory(prefix="od-go-native-") as tmp:
        work = Path(tmp)
        library = build_library(options.target, work)
        verify_closure(options.target, library, work)
        verify_abi(options.target, library, release, work)
        licenses = third_party_licenses(options.target, work)
        pack(options.target, release, library, licenses, options.proxy.resolve())


if __name__ == "__main__":
    main()
