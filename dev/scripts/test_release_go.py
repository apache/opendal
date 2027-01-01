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

"""Go companion release fixtures exercise local bytes, Git, and signing."""

import hashlib
import json
import os
import shutil
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

import release_go as go
import release_lifecycle as lifecycle
from release_test_signing import local_signing_identity


class GoReleaseTests(unittest.TestCase):
    def setUp(self):
        self.release = go.GoRelease("a" * 40, "0.59.6", "0.2.0")
        self.candidate = lifecycle.Candidate("0.59.6-rc.4", self.release.sha)
        self.run = {
            "headSha": self.release.sha,
            "event": "workflow_dispatch",
            "conclusion": "success",
            "status": "completed",
        }

    def test_candidate_rust_package_name(self):
        for name in ("core", "rust"):
            source = f'make_package("{name}", "0.59.6")\nmake_package("bindings/go", "0.2.0")'
            with patch("subprocess.check_output", side_effect=[b"", source]):
                self.assertEqual(go.GoRelease.at(self.release.sha), self.release)
        with patch("subprocess.check_output", side_effect=[b"", source + '\nmake_package("core", "0.59.6")']):
            with self.assertRaisesRegex(ValueError, "duplicate release package"):
                go.GoRelease.at(self.release.sha)

        source = (
            '[[packages]]\npath = "rust"\nversion = "0.59.6"\n'
            '[[packages]]\npath = "bindings/go"\nversion = "0.2.0"\n'
        )
        with patch("subprocess.check_output", side_effect=[b"dev/release.toml", source]):
            self.assertEqual(go.GoRelease.at(self.release.sha), self.release)

    def test_dispatch_and_cleanup_use_voted_inventory(self):
        for inventory, expected in ((None, True), (self.release, False)):
            with (
                self.subTest(inventory=inventory),
                patch.object(go.GoRelease, "at", return_value=inventory) as at,
                patch.object(lifecycle, "FINAL_WORKFLOWS", ()),
                patch.object(lifecycle, "api", return_value={"state": "active"}),
                patch.object(lifecycle, "workflow_runs", return_value=[]) as runs,
                patch.object(lifecycle, "dispatch") as dispatch,
            ):
                self.assertIs(lifecycle.publish_builds(self.candidate), expected)
                self.assertIs(lifecycle.go_release(self.candidate), expected)
                at.assert_called_with(self.candidate.sha)
                if inventory:
                    dispatch.assert_called_once_with(
                        go.WORKFLOW, "v0.59.6", {"rc": self.candidate.rc}
                    )
                    runs.assert_called_with(go.WORKFLOW, "v0.59.6")
                else:
                    dispatch.assert_not_called()
                    runs.assert_not_called()

    def test_official_build_rejects_dry_runs_and_unpublished_votes(self):
        atr = {
            "version": self.release.core,
            "phase": "release",
            "vote_resolved": "now",
            "voted_revision_number": "00002",
        }
        name = "apache-opendal-bindings-go-0.2.0-src.tar.gz"
        with (
            patch.object(go.GoRelease, "at", return_value=self.release),
            patch.object(lifecycle.Candidate, "load", return_value=self.candidate),
            patch.object(lifecycle.Candidate, "atr", return_value=atr) as fetch_atr,
            patch.object(lifecycle, "ref_sha", return_value=self.release.sha),
            patch.object(
                lifecycle,
                "atr_manifest",
                return_value={name + ext: "digest" for ext in ("", ".asc", ".sha512")},
            ) as manifest,
            patch.object(
                lifecycle,
                "api",
                return_value={
                    "draft": False,
                    "prerelease": False,
                    "tag_name": "v0.59.6",
                },
            ),
            patch.dict(
                os.environ,
                {"GITHUB_REF": "refs/tags/v0.59.6", "GITHUB_SHA": self.release.sha},
            ),
        ):
            self.assertEqual(go.authorize(self.candidate.rc), self.release)
            manifest.assert_called_once_with("0.59.6", "00002")
            manifest.return_value = {}
            with self.assertRaisesRegex(ValueError, "signed Go source archive"):
                go.authorize(self.candidate.rc)
            fetch_atr.return_value = atr | {"phase": "release_preview"}
            with self.assertRaisesRegex(ValueError, "ATR has not published"):
                go.authorize(self.candidate.rc)
            with (
                patch.dict(os.environ, {"GITHUB_REF": "refs/tags/v0.59.6-rc.4"}),
                self.assertRaisesRegex(ValueError, "final core tag"),
            ):
                go.authorize(self.candidate.rc)

    def make_bundle(self, root, previous=()):
        proxy = root / "proxy"
        for target in go.TARGETS:
            folder = proxy / go.proxy_path(target)
            folder.mkdir(parents=True)
            prefix = folder / self.release.core_tag
            zip_bytes = f"module-zip-{target}".encode()
            prefix.with_suffix(prefix.suffix + ".zip").write_bytes(zip_bytes)
            prefix.with_suffix(prefix.suffix + ".mod").write_text(
                f"module {go.COMPANIONS}/{target}\n",
                encoding="utf-8",
                newline="\n",
            )
            prefix.with_suffix(prefix.suffix + ".info").write_text(
                '{"Version":"v0.59.6"}',
                encoding="utf-8",
                newline="\n",
            )
            (folder / go.IDENTITY).write_text(
                json.dumps(
                    {
                        "Path": f"{go.COMPANIONS}/{target}",
                        "Version": "v0.59.6",
                        "Target": target,
                        "ZipSHA256": hashlib.sha256(zip_bytes).hexdigest(),
                        "Sum": "h1:" + "x" * 43 + "=",
                        "GoModSum": "h1:" + "y" * 43 + "=",
                    }
                ),
                encoding="utf-8",
                newline="\n",
            )
        bundle = root / "bundle"
        go.freeze(self.release, proxy, bundle, previous)
        return bundle

    def test_retry_upload_uses_frozen_identity_and_recovers_only_empty_starters(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bundle = self.make_bundle(root)
            signatures = root / "signatures"
            signatures.mkdir()
            for target in go.TARGETS:
                name = go.asset_name(target, self.release.core_tag, "zip")
                (signatures / f"{name}.asc").write_text(
                    f"frozen fixture signature for {target}",
                    encoding="utf-8",
                    newline="\n",
                )
                (signatures / f"{name}.sha256").write_text(
                    f"{go.file_hash(bundle / name)}  {name}\n",
                    encoding="utf-8",
                    newline="\n",
                )
            remote = root / "github-release"
            remote.mkdir()
            asset_ids = {}
            starters = set()
            completed = []
            deleted = []
            failed_name = go.asset_name("darwin-arm64", self.release.core_tag, "zip")
            raced_name = go.asset_name("windows-arm64", self.release.core_tag, "zip")

            def start_upload(name):
                path = remote / name
                self.assertFalse(path.exists())
                asset_ids[name] = max(asset_ids.values(), default=0) + 1
                path.touch()
                starters.add(name)
                return path

            def finish_upload(path):
                shutil.copyfile(path, remote / path.name)
                starters.remove(path.name)
                completed.append(path.name)

            def asset(path):
                return {
                    "id": asset_ids[path.name],
                    "name": path.name,
                    "size": path.stat().st_size,
                    "state": "starter" if path.name in starters else "uploaded",
                    "digest": "sha256:" + go.file_hash(path),
                    "browser_download_url": path.as_uri(),
                }

            def assets(tag, *, include_incomplete=False):
                self.assertEqual(tag, self.release.core_tag)
                return {
                    path.name: asset(path)
                    for path in remote.iterdir()
                    if include_incomplete or path.name not in starters
                }

            def api(resource, *, optional, method=None):
                prefix = f"repos/{go.REPO}/releases/assets/"
                self.assertTrue(resource.startswith(prefix))
                self.assertTrue(optional)
                asset_id = int(resource.removeprefix(prefix))
                name = next(
                    name for name, number in asset_ids.items() if number == asset_id
                )
                path = remote / name
                if method == "DELETE":
                    self.assertEqual((name, path.stat().st_size), (failed_name, 0))
                    path.unlink()
                    starters.remove(name)
                    deleted.append(asset_id)
                    return None
                if name == raced_name:
                    # This placeholder becomes a complete upload after the list read.
                    finish_upload(bundle / name)
                return asset(path)

            def gh(action, subcommand, tag, path, repo_flag, repo):
                self.assertEqual(
                    (action, subcommand, tag, repo_flag, repo),
                    ("release", "upload", self.release.core_tag, "--repo", go.REPO),
                )
                file = Path(path)
                first_attempt = file.name not in asset_ids
                start_upload(file.name)
                if file.name == failed_name and first_attempt:
                    raise RuntimeError("upstream 502 left an empty starter")
                finish_upload(file)
                if file.name == failed_name:
                    raise RuntimeError("response lost after GitHub completed the retry")

            with (
                patch.object(go, "release_assets", side_effect=assets),
                patch.object(lifecycle, "gh", side_effect=gh),
                patch.object(lifecycle, "api", side_effect=api),
            ):
                with self.assertRaisesRegex(RuntimeError, "upstream 502"):
                    go.upload(self.release, bundle, signatures)
                self.assertEqual(completed[0], go.IDENTITY)
                failed_id = asset_ids[failed_name]
                preserved_ids = {name: asset_ids[name] for name in completed}
                raced = start_upload(raced_name)
                raced_id = asset_ids[raced.name]

                # A rebuild can differ only in an asset the partial upload did not reach.
                unuploaded = bundle / go.asset_name(
                    go.TARGETS[-1], self.release.core_tag, "info"
                )
                original = unuploaded.read_bytes()
                old_manifest = (bundle / go.IDENTITY).read_bytes()
                changed = json.loads(old_manifest)
                unuploaded.write_bytes(b"different bytes")
                changed["sha256"][unuploaded.name] = go.file_hash(unuploaded)
                (bundle / go.IDENTITY).write_text(json.dumps(changed))
                with self.assertRaisesRegex(
                    ValueError, "immutable Go release asset differs: identity.json"
                ):
                    go.upload(self.release, bundle, signatures)
                self.assertEqual(deleted, [])
                unuploaded.write_bytes(original)
                (bundle / go.IDENTITY).write_bytes(old_manifest)

                placeholder = remote / failed_name
                placeholder.write_bytes(b"nonempty starter")
                with self.assertRaisesRegex(
                    ValueError, "unexpected GitHub release asset state"
                ):
                    go.upload(self.release, bundle, signatures)
                self.assertEqual(deleted, [])
                placeholder.write_bytes(b"")

                go.upload(self.release, bundle, signatures)
                go.upload(self.release, bundle, signatures)
                self.assertEqual(deleted, [failed_id])
                self.assertEqual(asset_ids[raced_name], raced_id)
                self.assertEqual(
                    {name: asset_ids[name] for name in preserved_ids}, preserved_ids
                )
                self.assertEqual(len(completed), 31)
                go.published_identity(self.release, assets(self.release.core_tag))
                signature = remote / next(
                    name for name in completed if name.endswith(".asc")
                )
                signature.write_bytes(b"other signature")
                with self.assertRaisesRegex(
                    ValueError, "immutable Go release asset differs"
                ):
                    go.upload(self.release, bundle, signatures)
                self.assertEqual(deleted, [failed_id])

    def test_upload_rejects_crlf_checksum_before_touching_github(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bundle = self.make_bundle(root)
            signatures = root / "signatures"
            signatures.mkdir()
            for target in go.TARGETS:
                name = go.asset_name(target, self.release.core_tag, "zip")
                (signatures / f"{name}.asc").write_text(
                    f"frozen fixture signature for {target}",
                    encoding="utf-8",
                    newline="\n",
                )
                (signatures / f"{name}.sha256").write_text(
                    f"{go.file_hash(bundle / name)}  {name}\n",
                    encoding="utf-8",
                    newline="\n",
                )
            crlf_name = go.asset_name(go.TARGETS[0], self.release.core_tag, "zip")
            (signatures / f"{crlf_name}.sha256").write_bytes(
                f"{go.file_hash(bundle / crlf_name)}  {crlf_name}\r\n".encode()
            )
            with (
                patch.object(go, "release_assets") as assets,
                patch.object(lifecycle, "gh") as gh,
                patch.object(lifecycle, "api") as api,
            ):
                with self.assertRaisesRegex(
                    ValueError,
                    f"frozen Go checksum differs from identity: {crlf_name}",
                ):
                    go.upload(self.release, bundle, signatures)
                assets.assert_not_called()
                gh.assert_not_called()
                api.assert_not_called()

    def test_a_published_prior_family_must_finish_its_go_lists_before_the_next(self):
        later = go.GoRelease("b" * 40, "0.59.7", "0.2.1")
        published = {
            "tag_name": self.release.core_tag,
            "draft": False,
            "prerelease": False,
            "assets": [],
        }
        with (
            patch.object(lifecycle, "pages", return_value=[published]),
            patch.object(lifecycle, "ref_sha", return_value=self.release.sha),
            patch.object(
                lifecycle, "command", return_value="dev/release.toml"
            ),
            patch.object(go.GoRelease, "at", return_value=self.release),
            self.assertRaisesRegex(
                ValueError, "waiting for the Go companion lists from v0.59.6"
            ),
        ):
            go.previous_versions(later)

    def test_origin_reads_prior_version_from_cumulative_list(self):
        with tempfile.TemporaryDirectory() as directory:
            bundle = self.make_bundle(Path(directory), previous=["v0.59.5"])
            identity = go.validate_bundle(self.release, bundle)
            assets = {
                p.name: {"browser_download_url": p.as_uri()} for p in bundle.iterdir()
            }
            previous = {
                go.asset_name(target, "v0.59.5", ext): {
                    "digest": "sha256:" + hashlib.sha256(ext.encode()).hexdigest()
                }
                for target in go.TARGETS
                for ext in go.EXTENSIONS
            }

            def read(url):
                if url.startswith("file:"):
                    return (bundle / url.rsplit("/", 1)[1]).read_bytes()
                target_dir, name = url.split("/artifacts/", 1)[1].split("/@v/")
                if name == "list":
                    return b"v0.59.5\nv0.59.6\nv0.59.7\n"
                tag, ext = name.rsplit(".", 1)
                if tag == "v0.59.5":
                    return ext.encode()
                return (bundle / go.asset_name(target_dir, tag, ext)).read_bytes()

            with (
                patch.object(go, "read_url", side_effect=read) as fetch,
                patch.object(go, "release_assets", return_value=previous),
            ):
                go.verify_origin(self.release, assets, identity)
                self.assertEqual(
                    sum("v0.59.5.zip" in call.args[0] for call in fetch.call_args_list),
                    5,
                )

    def test_direct_and_public_sums_have_separate_empty_caches(self):
        with tempfile.TemporaryDirectory() as directory:
            bundle = self.make_bundle(Path(directory))
            identity = go.validate_bundle(self.release, bundle)
            observations = set()

            def download(cwd, env, mod, download, json_flag, ref):
                self.assertFalse((cwd / "go.sum").exists())
                self.assertFalse(Path(env["GOMODCACHE"]).exists())
                self.assertEqual(env["GOSUMDB"], "sum.golang.org")
                self.assertEqual(env["GONOSUMDB"], "none")
                observations.add((env["GOPROXY"], env["GOMODCACHE"]))
                return json.dumps(
                    next(
                        module
                        for module in identity["modules"].values()
                        if ref == f"{module['Path']}@{module['Version']}"
                    )
                )

            with patch.object(go, "run_go", side_effect=download) as verify:
                go.verify_public_companions(identity)
                self.assertEqual(verify.call_count, 10)
                self.assertEqual(
                    {proxy for proxy, _ in observations}, {"direct", go.PUBLIC_PROXY}
                )
                self.assertEqual(len({cache for _, cache in observations}), 2)
                verify.side_effect = lambda *args: json.dumps(
                    json.loads(download(*args)) | {"GoModSum": "different"}
                )
                with self.assertRaisesRegex(ValueError, "module sums differ"):
                    go.verify_public_companions(identity)

    def test_lifecycle_retries_the_signed_tag_until_the_root_proxy_serves_it(self):
        with tempfile.TemporaryDirectory(
            prefix="od-go-test-", dir="/tmp" if Path("/tmp").is_dir() else None
        ) as tmp:
            root = Path(tmp)
            repo, remote = root / "repo", root / "remote.git"
            command = lifecycle.command
            with local_signing_identity(root) as identity:
                command("git", "init", "--template=", "--bare", remote)
                command("git", "init", "--template=", repo)
                command("git", "remote", "add", "origin", remote, cwd=repo)
                commit = [
                    "git",
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=release@example.invalid",
                    "-c",
                    "commit.gpgsign=false",
                    "commit",
                    "--allow-empty",
                    "-m",
                ]
                command(*commit, "candidate source", cwd=repo)
                sha = command("git", "rev-parse", "HEAD", cwd=repo)
                release = go.GoRelease(sha, self.release.core, self.release.version)
                candidate = lifecycle.Candidate(self.candidate.rc, sha)
                tag_ref = f"refs/tags/{release.module_tag}"
                secret = identity.gpg(
                    "--armor", "--export-secret-keys", identity.fingerprint
                ).decode()
                public = identity.gpg("--armor", "--export", identity.fingerprint)
                proxy_missing = urllib.error.HTTPError(
                    go.PUBLIC_PROXY, 404, "not visible", None, None
                )
                with (
                    patch.object(go, "read_url", return_value=public),
                    patch.object(
                        lifecycle,
                        "request_json",
                        side_effect=AssertionError("unexpected Go release HTTP request"),
                    ),
                    patch.object(go.GoRelease, "at", return_value=release) as inventory,
                    patch.object(
                        lifecycle, "workflow_runs", return_value=[self.run]
                    ) as runs,
                    patch.object(go, "release_assets", return_value={}),
                    patch.object(go, "published_identity", return_value={}),
                    patch.object(go, "verify_origin"),
                    patch.object(go, "verify_public_companions"),
                    patch.object(
                        go, "verify_public_root", side_effect=[proxy_missing, None]
                    ),
                    patch.dict(
                        os.environ,
                        {
                            "SOURCE_SIGNING_FINGERPRINT": identity.fingerprint,
                            "GPG_SECRET_KEY": secret,
                        },
                    ),
                ):
                    previous = Path.cwd()
                    try:
                        os.chdir(repo)
                        bundle = self.make_bundle(root)
                        signatures = root / "signatures"
                        go.sign(self.release, bundle, signatures)
                        self.assertEqual(
                            {p.name for p in signatures.iterdir()},
                            go.signature_files(self.release),
                        )
                        self.assertFalse(lifecycle.go_release(candidate))
                        self.assertEqual(
                            command("git", "ls-remote", "--refs", "origin", tag_ref), ""
                        )
                        runs.return_value = [self.run | {"headSha": sha}]
                        with self.assertRaises(urllib.error.HTTPError):
                            lifecycle.go_release(candidate)
                        readback = command(
                            "git", "rev-parse", f"{tag_ref}^{{commit}}", cwd=remote
                        )
                        self.assertEqual(sha, readback)
                        command("git", "verify-tag", tag_ref, cwd=remote)

                        os.environ.pop("GPG_SECRET_KEY")
                        self.assertTrue(lifecycle.go_release(candidate))

                        command(*commit, "conflicting candidate", cwd=repo)
                        other_sha = command("git", "rev-parse", "HEAD", cwd=repo)
                        inventory.return_value = go.GoRelease(
                            other_sha, release.core, release.version
                        )
                        runs.return_value = [self.run | {"headSha": other_sha}]
                        other_candidate = lifecycle.Candidate(candidate.rc, other_sha)
                        with self.assertRaisesRegex(ValueError, "different candidate"):
                            lifecycle.go_release(other_candidate)
                    finally:
                        os.chdir(previous)


if __name__ == "__main__":
    unittest.main()
