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

import base64
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import patch

import release_go as go
import release_lifecycle as lifecycle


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
                f"module {go.COMPANIONS}/{target}\n"
            )
            prefix.with_suffix(prefix.suffix + ".info").write_text(
                '{"Version":"v0.59.6"}'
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
                )
            )
        bundle = root / "bundle"
        go.freeze(self.release, proxy, bundle, previous)
        return bundle

    def test_retry_upload_uses_frozen_identity_and_signatures(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bundle = self.make_bundle(root)
            signatures = root / "signatures"
            signatures.mkdir()
            for target in go.TARGETS:
                name = go.asset_name(target, self.release.core_tag, "zip")
                (signatures / f"{name}.asc").write_text(
                    f"frozen fixture signature for {target}"
                )
                (signatures / f"{name}.sha256").write_text(
                    f"{go.file_hash(bundle / name)}  {name}\n"
                )
            remote = root / "github-release"
            remote.mkdir()
            uploaded = []

            def assets(tag):
                self.assertEqual(tag, self.release.core_tag)
                return {
                    p.name: {
                        "digest": "sha256:" + go.file_hash(p),
                        "browser_download_url": p.as_uri(),
                    }
                    for p in remote.iterdir()
                }

            def gh(action, subcommand, tag, path, repo_flag, repo):
                self.assertEqual(
                    (action, subcommand, tag, repo_flag, repo),
                    ("release", "upload", self.release.core_tag, "--repo", go.REPO),
                )
                file = Path(path)
                self.assertFalse((remote / file.name).exists())
                shutil.copyfile(file, remote / file.name)
                uploaded.append(file.name)
                if len(uploaded) == 7:
                    raise RuntimeError(
                        "connection dropped after GitHub stored an asset"
                    )

            with (
                patch.object(go, "release_assets", side_effect=assets),
                patch.object(lifecycle, "gh", side_effect=gh),
            ):
                with self.assertRaisesRegex(RuntimeError, "connection dropped"):
                    go.upload(self.release, bundle, signatures)
                self.assertEqual(uploaded[0], go.IDENTITY)
                self.assertEqual(len(list(remote.iterdir())), 7)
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
                self.assertEqual(len(uploaded), 7)
                unuploaded.write_bytes(original)
                (bundle / go.IDENTITY).write_bytes(old_manifest)
                go.upload(self.release, bundle, signatures)
                go.upload(self.release, bundle, signatures)
                self.assertEqual(len(uploaded), 31)
                self.assertEqual(set(uploaded), {p.name for p in remote.iterdir()})
                go.published_identity(self.release, assets(self.release.core_tag))
                signature = remote / next(
                    name for name in uploaded if name.endswith(".asc")
                )
                signature.write_bytes(b"other signature")
                with self.assertRaisesRegex(
                    ValueError, "immutable Go release asset differs"
                ):
                    go.upload(self.release, bundle, signatures)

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
                lifecycle, "command", return_value="dev/src/release/package.rs"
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

    def test_lifecycle_resumes_when_root_proxy_appears_after_tag(self):
        with (
            patch.object(go.GoRelease, "at", return_value=self.release),
            patch.object(
                lifecycle,
                "workflow_runs",
                return_value=[self.run | {"headSha": "b" * 40}],
            ) as runs,
            patch.object(go, "release_assets", return_value={}),
            patch.object(go, "published_identity", return_value={}),
            patch.object(go, "verify_origin"),
            patch.object(go, "verify_public_companions"),
            patch.object(go, "ensure_tag") as tag,
            patch.object(
                go,
                "verify_public_root",
                side_effect=[
                    urllib.error.HTTPError("proxy", 404, "not visible", None, None),
                    None,
                ],
            ),
        ):
            self.assertFalse(lifecycle.go_release(self.candidate))
            tag.assert_not_called()
            runs.return_value = [self.run]
            with self.assertRaises(urllib.error.HTTPError):
                lifecycle.go_release(self.candidate)
            self.assertTrue(lifecycle.go_release(self.candidate))
            self.assertEqual(
                [call.args for call in tag.call_args_list],
                [(self.release,), (self.release,)],
            )

    def test_legacy_retirement_checks_explicit_disable_drain_and_archival(self):
        repo = {"archived": True}
        workflow = {"state": "disabled_manually"}
        queued = {"total_count": 0}
        guide = {
            "content": base64.b64encode(
                b"Upgrade to bindings/go/v0.2.0 at https://github.com/apache/opendal/tree/main/bindings/go"
            ).decode()
        }

        def get(path):
            if "/runs?" in path:
                return queued
            if "/readme" in path:
                return guide
            if "/actions/" in path:
                return workflow
            self.assertEqual(
                path, "https://api.github.com/repos/apache/opendal-go-services"
            )
            return repo

        with patch.object(lifecycle, "request_json", side_effect=get):
            go.verify_legacy_retirement()
            repo["archived"] = False
            with self.assertRaisesRegex(ValueError, "admin must archive"):
                go.verify_legacy_retirement()
            queued["total_count"] = 1
            with self.assertRaisesRegex(ValueError, "still has queued runs"):
                go.verify_legacy_retirement()
            workflow["state"] = "disabled_inactivity"
            with self.assertRaisesRegex(ValueError, "explicitly disabled"):
                go.verify_legacy_retirement()

    def test_local_signed_tag_retries_and_rejects_a_conflicting_commit(self):
        with tempfile.TemporaryDirectory(prefix="od-go-test-", dir="/tmp") as tmp:
            root = Path(tmp)
            repo, remote, home = (root / name for name in ("repo", "remote.git", "gpg"))
            home.mkdir(mode=0o700)
            gpg = ["gpg", "--homedir", str(home), "--batch"]
            command = lifecycle.command
            try:
                command(
                    *gpg,
                    "--passphrase",
                    "",
                    "--quick-generate-key",
                    "Go Release Fixture <release@example.invalid>",
                    "ed25519",
                    "sign",
                    "0",
                )
                keys = command(*gpg, "--with-colons", "--list-keys")
                fingerprint = next(
                    line.split(":")[9]
                    for line in keys.splitlines()
                    if line.startswith("fpr:")
                )
                secret = command(*gpg, "--armor", "--export-secret-keys")
                public = command(*gpg, "--armor", "--export").encode()
                command("git", "init", "--bare", remote)
                command("git", "init", repo)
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
                with (
                    patch.object(
                        lifecycle,
                        "command",
                        side_effect=lambda *args, **kwargs: command(
                            *args, cwd=repo, **kwargs
                        ),
                    ),
                    patch.object(go, "read_url", return_value=public),
                    patch.object(go, "verify_legacy_retirement") as legacy,
                    patch.dict(
                        os.environ,
                        {
                            "SOURCE_SIGNING_FINGERPRINT": fingerprint,
                            "GPG_SECRET_KEY": secret,
                        },
                    ),
                ):
                    # Keep Git's direct subprocess commands in the fixture repository too.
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
                        go.ensure_tag(release)
                        os.environ.pop("GPG_SECRET_KEY")
                        go.ensure_tag(release)
                        legacy.assert_called_once()
                        readback = command(
                            "git",
                            "rev-parse",
                            f"{release.module_tag}^{{commit}}",
                            cwd=remote,
                        )
                        self.assertEqual(sha, readback)
                        command(*commit, "conflicting candidate", cwd=repo)
                        with self.assertRaisesRegex(ValueError, "different candidate"):
                            go.ensure_tag(
                                go.GoRelease(
                                    command("git", "rev-parse", "HEAD", cwd=repo),
                                    release.core,
                                    release.version,
                                )
                            )
                    finally:
                        os.chdir(previous)
            finally:
                subprocess.run(
                    ["gpgconf", "--homedir", str(home), "--kill", "gpg-agent"],
                    check=False,
                )


if __name__ == "__main__":
    unittest.main()
