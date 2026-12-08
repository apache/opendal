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

"""Freeze, sign, publish, and verify Go companion modules for a voted release."""

import argparse
import base64
import dataclasses
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import urllib.request
import zipfile
from pathlib import Path

import release_lifecycle as lifecycle
from release_inventory import parse_package_versions
from sign_source_release import KEYS, verify_signature

MODULE = "github.com/apache/opendal/bindings/go"
COMPANIONS = "opendal.apache.org/go/artifacts"
ORIGIN = "https://opendal.apache.org/go/modules"
PUBLIC_PROXY = "https://proxy.golang.org"
TARGETS = (
    "darwin-arm64",
    "linux-amd64",
    "linux-arm64",
    "windows-amd64",
    "windows-arm64",
)
IDENTITY = "identity.json"
INAUGURAL = "0.2.0"
WORKFLOW = "release_go_publish.yml"
LEGACY_REPO = "apache/opendal-go-services"
EXTENSIONS = ("info", "mod", "zip")
REPO = lifecycle.REPO
VERSION = r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
SHA256 = re.compile(r"[0-9a-f]{64}")
GO_SUM = re.compile(r"h1:[A-Za-z0-9+/]{43}=")
LICENSES = ("LICENSE", "NOTICE", "LICENSE-MPL-2.0.txt", "THIRD_PARTY_LICENSES")
CONSUMER = Path(__file__).resolve().parent / "release_go" / "consumer.go"


@dataclasses.dataclass(frozen=True)
class GoRelease:
    sha: str
    core: str
    version: str

    def __post_init__(self):
        if not re.fullmatch(r"[0-9a-f]{40}", self.sha) or any(
            not re.fullmatch(VERSION, value) for value in (self.core, self.version)
        ):
            raise ValueError(
                "Go release requires a full commit SHA and final package versions"
            )

    @classmethod
    def at(cls, sha):
        inventory = lifecycle.command(
            "git", "show", f"{sha}:dev/src/release/package.rs"
        )
        packages = parse_package_versions(inventory)
        if "bindings/go" not in packages:
            return None
        return cls(sha, packages["core"], packages["bindings/go"])

    @property
    def core_tag(self):
        return f"v{self.core}"

    @property
    def module_version(self):
        return f"v{self.version}"

    @property
    def module_tag(self):
        return f"bindings/go/{self.module_version}"


def asset_name(target, tag, extension):
    if extension == "list":
        return f"opendal-go-{target}-list"
    return f"opendal-go-{target}-{tag}.{extension}"


def bundle_files(release):
    return {
        asset_name(target, release.core_tag, extension)
        for target in TARGETS
        for extension in (*EXTENSIONS, "list")
    }


def signature_files(release):
    return {
        asset_name(target, release.core_tag, extension)
        for target in TARGETS
        for extension in ("zip.asc", "zip.sha256")
    }


def proxy_path(target):
    return f"{COMPANIONS}/{target}/@v"


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read_url(url):
    with urllib.request.urlopen(url, timeout=120) as response:
        return response.read()


def version_key(tag):
    if not re.fullmatch("v" + VERSION, tag):
        raise ValueError(f"expected a final Go companion version: {tag}")
    return tuple(map(int, tag[1:].split(".")))


def read_versions(data):
    versions = data.decode("ascii").splitlines()
    if not versions or versions != sorted(set(versions), key=version_key):
        raise ValueError("invalid cumulative Go companion version list")
    return versions


def load_identity(data, release):
    identity = json.loads(data)
    if any(
        identity.get(field) != value
        for field, value in dataclasses.asdict(release).items()
    ):
        raise ValueError("Go bundle was frozen for a different release")
    modules, digests = identity["modules"], identity["sha256"]
    if set(modules) != set(TARGETS) or set(digests) != bundle_files(release):
        raise ValueError("Go bundle must contain exactly the five companion modules")
    for digest in digests.values():
        if not SHA256.fullmatch(digest):
            raise ValueError("invalid Go release asset SHA-256")
    for target, module in modules.items():
        expected = {
            "Path": f"{COMPANIONS}/{target}",
            "Version": release.core_tag,
            "Target": target,
            "ZipSHA256": digests[asset_name(target, release.core_tag, "zip")],
        }
        if any(module.get(field) != value for field, value in expected.items()):
            raise ValueError(f"invalid companion identity for {target}")
        if not all(
            GO_SUM.fullmatch(module.get(field, "")) for field in ("Sum", "GoModSum")
        ):
            raise ValueError(f"invalid Go module sums for {target}")
    return identity


def freeze(release, proxy, output, previous=()):
    output.mkdir(parents=True)
    identity = dataclasses.asdict(release) | {"modules": {}, "sha256": {}}
    versions = sorted({*previous, release.core_tag}, key=version_key)
    for target in TARGETS:
        directory = proxy / proxy_path(target)
        identity["modules"][target] = json.loads((directory / IDENTITY).read_text())
        for extension in (*EXTENSIONS, "list"):
            asset = output / asset_name(target, release.core_tag, extension)
            if extension == "list":
                asset.write_bytes(("\n".join(versions) + "\n").encode("ascii"))
            else:
                shutil.copyfile(directory / f"{release.core_tag}.{extension}", asset)
            identity["sha256"][asset.name] = file_hash(asset)
    manifest = json.dumps(identity, indent=2, sort_keys=True) + "\n"
    load_identity(manifest, release)
    (output / IDENTITY).write_text(manifest, encoding="utf-8", newline="\n")


def validate_bundle(release, bundle):
    identity = load_identity((bundle / IDENTITY).read_bytes(), release)
    expected = {IDENTITY, *identity["sha256"]}
    if {path.name for path in bundle.iterdir()} != expected:
        raise ValueError("unexpected files in frozen Go bundle")
    for name, digest in identity["sha256"].items():
        if not (bundle / name).is_file() or file_hash(bundle / name) != digest:
            raise ValueError(f"frozen Go asset changed: {name}")
    return identity


def release_assets(tag, *, include_incomplete=False):
    release = lifecycle.api(f"repos/{REPO}/releases/tags/{tag}")
    if release["draft"] or release["prerelease"] or release["tag_name"] != tag:
        raise ValueError(f"expected a final GitHub Release at {tag}")
    assets = lifecycle.pages(
        f"repos/{REPO}/releases/{release['id']}/assets?per_page=100"
    )
    by_name = {}
    for asset in assets:
        if include_incomplete or asset["state"] == "uploaded":
            name = asset["name"]
            if name in by_name:
                raise ValueError(f"ambiguous GitHub release asset name: {name}")
            by_name[name] = asset
    return by_name


def asset_digest(asset):
    digest = asset.get("digest") or ""
    if digest.startswith("sha256:") and SHA256.fullmatch(
        digest.removeprefix("sha256:")
    ):
        return digest.removeprefix("sha256:")
    return hashlib.sha256(read_url(asset["browser_download_url"])).hexdigest()


def previous_versions(release):
    prior = {}
    for published in lifecycle.pages(f"repos/{REPO}/releases?per_page=100"):
        tag = published["tag_name"]
        if (
            not published["draft"]
            and not published["prerelease"]
            and re.fullmatch("v" + VERSION, tag)
            and version_key(tag) < version_key(release.core_tag)
        ):
            prior[tag] = {asset["name"] for asset in published["assets"]}
    for previous in sorted(prior, key=version_key, reverse=True):
        if IDENTITY in prior[previous]:
            break
        # A later core Release can exist while an earlier voted Go family is
        # still waiting on uploads. Freeze its successor only after that list exists.
        if release.version != INAUGURAL:
            sha = lifecycle.ref_sha("tags", previous)
            if (
                sha
                and lifecycle.command(
                    "git", "ls-tree", "--name-only", sha, "dev/src/release/package.rs"
                )
                and GoRelease.at(sha)
            ):
                raise ValueError(f"waiting for the Go companion lists from {previous}")
    else:
        if release.version != INAUGURAL:
            raise ValueError("waiting for the inaugural Go companion lists")
        return ()
    assets = release_assets(previous)
    if any(asset_name(target, previous, "list") not in assets for target in TARGETS):
        raise ValueError(f"waiting for the Go companion lists from {previous}")
    versions = [
        read_versions(
            read_url(
                assets[asset_name(target, previous, "list")]["browser_download_url"]
            )
        )
        for target in TARGETS
    ]
    if versions[0][-1] != previous or any(
        entries != versions[0] for entries in versions
    ):
        raise ValueError(f"published Go version lists disagree on {previous}")
    return versions[0]


def signing_fingerprint():
    fingerprint = os.environ["SOURCE_SIGNING_FINGERPRINT"]
    if not re.fullmatch(r"[0-9A-F]{40}", fingerprint):
        raise ValueError("configure the full primary source signing fingerprint")
    return fingerprint


def sign(release, bundle, output):
    identity = validate_bundle(release, bundle)
    fingerprint = signing_fingerprint()
    output.mkdir(parents=True)
    with tempfile.TemporaryDirectory(prefix="od-go-sign-", dir="/tmp") as home:
        gpg = ["gpg", "--homedir", home, "--batch"]
        try:
            lifecycle.command(*gpg, "--import", data=os.environ["GPG_SECRET_KEY"])
            for target in TARGETS:
                name = asset_name(target, release.core_tag, "zip")
                archive = bundle / name
                signature = output / f"{name}.asc"
                lifecycle.command(
                    *gpg,
                    "--pinentry-mode",
                    "loopback",
                    "--passphrase",
                    "",
                    "--local-user",
                    fingerprint,
                    "--armor",
                    "--output",
                    signature,
                    "--detach-sign",
                    archive,
                )
                verify_signature(home, archive, signature, fingerprint)
                (output / f"{name}.sha256").write_text(
                    f"{identity['sha256'][name]}  {name}\n",
                    encoding="utf-8",
                    newline="\n",
                )
        finally:
            subprocess.run(
                ["gpgconf", "--homedir", home, "--kill", "gpg-agent"], check=False
            )


def asset_is_published(asset, digest):
    if asset["state"] == "uploaded":
        if asset_digest(asset) != digest:
            raise ValueError(f"immutable Go release asset differs: {asset['name']}")
        return True
    if (asset["state"], asset["size"]) != ("starter", 0):
        raise ValueError(
            f"unexpected GitHub release asset state for {asset['name']}: {asset['state']}"
        )
    return False


def upload(release, bundle, signatures):
    identity = validate_bundle(release, bundle)
    if {path.name for path in signatures.iterdir()} != signature_files(release):
        raise ValueError("incomplete frozen Go signatures")
    # Claim the release with the complete identity before uploading any payloads.
    # This also detects a rebuild that only changed files missing from a partial upload.
    assets = {IDENTITY: bundle / IDENTITY}
    for target in TARGETS:
        name = asset_name(target, release.core_tag, "zip")
        checksum = signatures / f"{name}.sha256"
        if checksum.read_text() != f"{identity['sha256'][name]}  {name}\n":
            raise ValueError(f"frozen Go checksum differs from identity: {name}")
        for extension in EXTENSIONS:
            asset = asset_name(target, release.core_tag, extension)
            assets[asset] = bundle / asset
        assets[f"{name}.asc"] = signatures / f"{name}.asc"
        assets[checksum.name] = checksum
    # The write-once origin resolves all lists through GitHub's latest release.
    for target in TARGETS:
        name = asset_name(target, release.core_tag, "list")
        assets[name] = bundle / name

    existing = release_assets(release.core_tag, include_incomplete=True)
    digests = {name: file_hash(path) for name, path in assets.items()}
    completed = {
        name
        for name in assets
        if name in existing and asset_is_published(existing[name], digests[name])
    }
    for name, path in assets.items():
        if name in completed:
            continue
        digest = digests[name]
        starter = existing.get(name)
        if starter is not None:
            # Publication runs share a concurrency group. Recheck this exact
            # placeholder before deleting it, and keep any completed upload.
            asset_id = starter["id"]
            resource = f"repos/{REPO}/releases/assets/{asset_id}"
            current = lifecycle.api(resource, optional=True)
            if current is not None:
                if (current["id"], current["name"]) != (asset_id, name):
                    raise ValueError(f"GitHub release asset identity changed: {name}")
                if asset_is_published(current, digest):
                    continue
                lifecycle.api(resource, optional=True, method="DELETE")
        try:
            lifecycle.gh(
                "release", "upload", release.core_tag, str(path), "--repo", REPO
            )
        except RuntimeError:
            # An upload can fail after GitHub has stored the asset, or another
            # writer can win the name. Only accept the frozen bytes on readback.
            current = release_assets(release.core_tag, include_incomplete=True).get(
                name
            )
            if current is None or not asset_is_published(current, digest):
                raise


def published_identity(release, assets):
    required = {IDENTITY, *bundle_files(release), *signature_files(release)}
    if required - assets.keys():
        raise ValueError(
            f"GitHub Go release assets missing: {', '.join(sorted(required - assets.keys()))}"
        )
    identity = load_identity(
        read_url(assets[IDENTITY]["browser_download_url"]), release
    )
    for name, digest in identity["sha256"].items():
        if asset_digest(assets[name]) != digest:
            raise ValueError(f"GitHub Go asset differs from frozen bundle: {name}")
    for target in TARGETS:
        name = asset_name(target, release.core_tag, "zip")
        checksum = read_url(assets[f"{name}.sha256"]["browser_download_url"])
        if checksum != f"{identity['sha256'][name]}  {name}\n".encode():
            raise ValueError(f"GitHub Go checksum differs from frozen bundle: {name}")
    return identity


def verify_origin(release, assets, identity):
    prior_assets = {}
    for target in TARGETS:
        base = f"{ORIGIN}/{proxy_path(target)}"
        name = asset_name(target, release.core_tag, "list")
        frozen = read_versions(read_url(assets[name]["browser_download_url"]))
        live = read_versions(read_url(f"{base}/list"))
        if frozen[-1] != release.core_tag or not set(frozen).issubset(live):
            raise ValueError(
                f"Go origin list is missing a published version for {target}"
            )
        for extension in EXTENSIONS:
            name = asset_name(target, release.core_tag, extension)
            if (
                hashlib.sha256(
                    read_url(f"{base}/{release.core_tag}.{extension}")
                ).hexdigest()
                != identity["sha256"][name]
            ):
                raise ValueError(f"Go origin differs from frozen bundle: {name}")
        if len(frozen) > 1:
            previous = frozen[-2]
            if previous not in prior_assets:
                prior_assets[previous] = release_assets(previous)
            for extension in EXTENSIONS:
                name = asset_name(target, previous, extension)
                if hashlib.sha256(
                    read_url(f"{base}/{previous}.{extension}")
                ).hexdigest() != asset_digest(prior_assets[previous][name]):
                    raise ValueError(
                        f"Go origin differs from prior GitHub asset: {name}"
                    )


def go_env(proxy, cache, sumdb):
    env = os.environ | {
        "CGO_ENABLED": "0",
        "GOENV": "off",
        "GOFLAGS": "",
        "GOMODCACHE": str(cache),
        "GONOPROXY": "none",
        "GONOSUMDB": "none",
        "GOPRIVATE": "",
        "GOPROXY": proxy,
        "GOSUMDB": sumdb,
        "GOTOOLCHAIN": "local",
        "GOWORK": "off",
    }
    for key in (
        "OPENDAL_C_LIB_PATH",
        "OPENDAL_CACHE_DIR",
        "GOOS",
        "GOARCH",
        "GOINSECURE",
    ):
        env.pop(key, None)
    return env


def run_go(directory, env, *args):
    result = subprocess.run(
        ["go", *args],
        cwd=directory,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(
            f"go {' '.join(args)}: {result.stdout.strip()} {result.stderr.strip()}"
        )
    return result.stdout


def verify_companion_sums(identity, directory, env):
    for module in identity["modules"].values():
        downloaded = json.loads(
            run_go(
                directory,
                env,
                "mod",
                "download",
                "-json",
                f"{module['Path']}@{module['Version']}",
            )
        )
        if any(
            downloaded.get(key) != module[key]
            for key in ("Path", "Version", "Sum", "GoModSum")
        ):
            raise ValueError(
                f"Go module sums differ from frozen bundle: {module['Path']}"
            )


def verify_public_companions(identity):
    for proxy in ("direct", PUBLIC_PROXY):
        with tempfile.TemporaryDirectory(prefix="od-go-sums-") as tmp:
            root = Path(tmp)
            verify_companion_sums(
                identity, root, go_env(proxy, root / "modcache", "sum.golang.org")
            )


def consumer_module(directory, env, release):
    directory.mkdir()
    shutil.copyfile(CONSUMER, directory / "main.go")
    run_go(directory, env, "mod", "init", "example.org/opendal-consumer")
    run_go(directory, env, "mod", "edit", f"-require={MODULE}@{release.module_version}")


def check_root_zip(path, release):
    with zipfile.ZipFile(path) as archive:
        prefix = f"{MODULE}@{release.module_version}/"
        for name in ("LICENSE", "NOTICE"):
            if (
                prefix + name not in archive.namelist()
                or not archive.read(prefix + name).strip()
            ):
                raise ValueError(f"root Go module zip is missing {name}")


def verify_public_root(release):
    with tempfile.TemporaryDirectory(prefix="od-go-consumer-") as tmp:
        root = Path(tmp)
        env = go_env(PUBLIC_PROXY, root / "modcache", "sum.golang.org")
        info = json.loads(
            run_go(
                root,
                env,
                "mod",
                "download",
                "-json",
                f"{MODULE}@{release.module_version}",
            )
        )
        check_root_zip(info["Zip"], release)
        consumer = root / "consumer"
        consumer_module(consumer, env, release)
        env["OPENDAL_CACHE_DIR"] = str(root / "native-cache")
        run_go(consumer, env, "run", "-mod=mod", ".")
        if not (root / "native-cache").is_dir():
            raise ValueError(
                "public Go consumer did not extract a bundled OpenDAL library"
            )


def verify_legacy_retirement():
    # The release workflow token is scoped to apache/opendal.
    base = f"https://api.github.com/repos/{LEGACY_REPO}"
    repo = lifecycle.request_json(base)
    workflow = f"{base}/actions/workflows/build_artifacts.yaml"
    if lifecycle.request_json(workflow)["state"] != "disabled_manually":
        raise ValueError(
            "legacy build_artifacts.yaml must be explicitly disabled before the inaugural Go tag"
        )
    for status in ("queued", "in_progress", "requested", "waiting", "pending"):
        if lifecycle.request_json(f"{workflow}/runs?status={status}&per_page=1")[
            "total_count"
        ]:
            raise ValueError(f"legacy build_artifacts.yaml still has {status} runs")
    guide = lifecycle.request_json(f"{base}/readme")
    migration = base64.b64decode(guide["content"]).decode()
    if (
        "bindings/go/v0.2.0" not in migration
        or f"https://github.com/{REPO}/tree/main/bindings/go" not in migration
    ):
        raise ValueError(
            "legacy README must point to the Go v0.2.0 migration before archival"
        )
    if not repo["archived"]:
        raise ValueError(
            "legacy repository admin must archive apache/opendal-go-services before the inaugural Go tag"
        )


def ensure_tag(release):
    tag = release.module_tag
    ref = f"refs/tags/{tag}"
    remote = lifecycle.command("git", "ls-remote", "--refs", "origin", ref)
    if not remote and (
        release.version == INAUGURAL
        or not lifecycle.command(
            "git",
            "ls-remote",
            "--refs",
            "origin",
            f"refs/tags/bindings/go/v{INAUGURAL}",
        )
    ):
        verify_legacy_retirement()
    fingerprint = signing_fingerprint()
    with tempfile.TemporaryDirectory(prefix="od-go-tag-", dir="/tmp") as home:
        gpg = ["gpg", "--homedir", home, "--batch"]
        git_env = os.environ | {"GNUPGHOME": home}
        git = ["git", "-c", "gpg.format=openpgp", "-c", "gpg.program=gpg"]
        try:
            if remote:
                object_id = remote.split()[0]
                lifecycle.command("git", "fetch", "--no-tags", "origin", ref)
                if lifecycle.command("git", "rev-parse", "FETCH_HEAD") != object_id:
                    raise ValueError(f"remote tag changed during verification: {tag}")
                lifecycle.command(*gpg, "--import", data=read_url(KEYS).decode())
            else:
                lifecycle.command(*gpg, "--import", data=os.environ["GPG_SECRET_KEY"])
                local = lifecycle.command(
                    "git", "for-each-ref", "--format=%(objectname)", ref
                )
                if not local:
                    subprocess.run(
                        [
                            *git,
                            "-c",
                            "user.name=OpenDAL Release",
                            "-c",
                            "user.email=dev@opendal.apache.org",
                            "-c",
                            f"user.signingkey={fingerprint}",
                            "tag",
                            "-s",
                            tag,
                            release.sha,
                            "-m",
                            f"Release Go bindings {release.module_version}",
                        ],
                        env=git_env,
                        check=True,
                    )
                object_id = lifecycle.command("git", "rev-parse", ref)
            if (
                lifecycle.command("git", "rev-parse", f"{object_id}^{{commit}}")
                != release.sha
            ):
                raise ValueError(
                    f"{tag} already points to a different candidate commit"
                )
            if lifecycle.command("git", "cat-file", "-t", object_id) != "tag":
                raise ValueError(f"{tag} must be a signed annotated tag")
            tag_object = lifecycle.command("git", "cat-file", "tag", object_id)
            header = tag_object.split("\n\n", 1)[0].splitlines()
            if header[:3] != [f"object {release.sha}", "type commit", f"tag {tag}"]:
                raise ValueError(
                    f"signed tag object does not bind {tag} to the candidate"
                )
            verified = subprocess.run(
                [*git, "verify-tag", "--raw", object_id],
                check=False,
                env=git_env,
                text=True,
                capture_output=True,
            )
            valid = [
                line.split()
                for line in verified.stderr.splitlines()
                if line.startswith("[GNUPG:] VALIDSIG ")
            ]
            if verified.returncode or len(valid) != 1 or valid[0][-1] != fingerprint:
                raise ValueError(
                    f"{tag} must be signed by the configured primary source signing key"
                )
            if not remote:
                lifecycle.command(
                    "git",
                    "-c",
                    "credential.helper=!gh auth git-credential",
                    "push",
                    f"--force-with-lease={ref}:",
                    "origin",
                    f"{object_id}:{ref}",
                )
                if (
                    lifecycle.command("git", "ls-remote", "--refs", "origin", ref)
                    != f"{object_id}\t{ref}"
                ):
                    raise ValueError(f"could not read back the signed tag {tag}")
        finally:
            subprocess.run(
                ["gpgconf", "--homedir", home, "--kill", "gpg-agent"], check=False
            )


def authorize(rc):
    candidate = lifecycle.Candidate.load(rc)
    release = GoRelease.at(candidate.sha)
    tag = f"v{candidate.version}"
    if (
        not release
        or release.core_tag != tag
        or os.environ.get("GITHUB_REF") != f"refs/tags/{tag}"
        or os.environ.get("GITHUB_SHA") != candidate.sha
        or lifecycle.ref_sha("tags", tag) != candidate.sha
    ):
        raise ValueError(
            "Go publication requires the final core tag at the candidate SHA"
        )
    atr = candidate.atr()
    if (
        atr is None
        or atr["version"] != candidate.version
        or atr["phase"] != "release"
        or not lifecycle.passed(atr)
    ):
        raise ValueError("ATR has not published the voted release")
    manifest = lifecycle.atr_manifest(atr["version"], lifecycle.selected_revision(atr))
    archive = f"apache-opendal-bindings-go-{release.version}-src.tar.gz"
    if not {archive, archive + ".asc", archive + ".sha512"}.issubset(manifest):
        raise ValueError(
            "voted ATR revision does not contain the signed Go source archive"
        )
    github = lifecycle.api(f"repos/{REPO}/releases/tags/{tag}")
    if github["draft"] or github["prerelease"] or github["tag_name"] != tag:
        raise ValueError("Go publication requires the final GitHub Release")
    return release


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=("plan", "authorize", "freeze", "sign", "upload")
    )
    parser.add_argument("--rc")
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--proxy", type=Path)
    parser.add_argument("--signatures", type=Path)
    args = parser.parse_args()
    sha = lifecycle.command("git", "rev-parse", "HEAD")
    release = authorize(args.rc) if args.rc else GoRelease.at(sha)
    if release is None or release.sha != sha:
        raise ValueError(
            "Go release must use the candidate checkout and package inventory"
        )
    if args.action in ("authorize", "sign", "upload") and not args.rc:
        raise ValueError("this action requires a voted candidate")
    if args.action in ("plan", "authorize"):
        for key, value in dataclasses.asdict(release).items():
            print(f"{key}={value}")
    elif args.action == "freeze":
        history = previous_versions(release) if args.rc else ()
        freeze(release, args.proxy, args.bundle, history)
    elif args.action == "sign":
        sign(release, args.bundle, args.signatures)
    elif args.action == "upload":
        upload(release, args.bundle, args.signatures)


if __name__ == "__main__":
    main()
