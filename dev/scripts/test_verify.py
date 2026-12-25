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

"""Authenticate downloaded source archives before reaching extraction or builds."""

import hashlib
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import verify
from release_test_signing import local_signing_identity


def signed_archive(downloads, package, identity):
    prefix = f"apache-opendal-{package}-0.2.0-src"
    source = downloads / "fixture" / prefix
    source.mkdir(parents=True)
    for name in ("LICENSE", "NOTICE"):
        (source / name).write_text(f"{package} fixture {name}")
    archive = downloads / f"{prefix}.tar.gz"
    with tarfile.open(archive, "w:gz") as compressed:
        compressed.add(source, arcname=prefix)
    signature = archive.with_name(archive.name + ".asc")
    checksum = archive.with_name(archive.name + ".sha512")
    identity.gpg(
        "--local-user", identity.fingerprint, "--armor", "--detach-sign", archive
    )
    digest = hashlib.sha512(archive.read_bytes()).hexdigest()
    checksum.write_text(f"{digest}  {archive.name}\n")
    return archive, signature, checksum


class VerifySourceTests(unittest.TestCase):
    def test_mixed_rust_archives_are_rejected_before_building(self):
        with tempfile.TemporaryDirectory() as directory:
            downloads = Path(directory)
            for name in ("core", "rust"):
                (downloads / f"apache-opendal-{name}-0.60.1-src.tar.gz").touch()
            with self.assertRaisesRegex(ValueError, "multiple Rust source archives"):
                verify.main(downloads)

    def test_verified_go_archive_is_built_from_fresh_extraction(self):
        with tempfile.TemporaryDirectory(
            prefix="od-verify-test-", dir="/tmp" if Path("/tmp").is_dir() else None
        ) as tmp:
            downloads = Path(tmp)
            with local_signing_identity(downloads) as identity:
                archive, _, _ = signed_archive(downloads, "bindings-go", identity)
                stale = downloads / archive.name.removesuffix(".tar.gz")
                stale.mkdir()
                (stale / "untracked.go").write_text("fixture")

                def build(directory):
                    self.assertNotEqual(directory, stale)
                    self.assertFalse((directory / "untracked.go").exists())
                    self.assertEqual(
                        (directory / "NOTICE").read_text(), "bindings-go fixture NOTICE"
                    )

                with patch.object(verify, "build_go_binding", side_effect=build) as go:
                    verify.main(downloads)
                    go.assert_called_once()

    def test_missing_or_invalid_sidecars_stop_before_any_extraction_or_build(self):
        with tempfile.TemporaryDirectory(
            prefix="od-verify-test-", dir="/tmp" if Path("/tmp").is_dir() else None
        ) as tmp:
            root = Path(tmp)
            with local_signing_identity(root) as identity:
                for case, error, expected in (
                    (
                        "missing signature",
                        ValueError,
                        "missing required sidecar: .*\\.asc",
                    ),
                    (
                        "missing checksum",
                        ValueError,
                        "missing required sidecar: .*\\.sha512",
                    ),
                    ("wrong signature", subprocess.CalledProcessError, "gpg"),
                    ("wrong digest", ValueError, "SHA-512 mismatch"),
                    ("different name", ValueError, "must contain a SHA-512 for"),
                ):
                    with self.subTest(case=case):
                        downloads = root / case
                        # A valid, earlier-sorting package must also stay unextracted.
                        _, other_signature, _ = signed_archive(
                            downloads, "bindings-c", identity
                        )
                        archive, signature, checksum = signed_archive(
                            downloads, "bindings-go", identity
                        )
                        if case == "missing signature":
                            signature.unlink()
                        elif case == "missing checksum":
                            checksum.unlink()
                        elif case == "wrong signature":
                            signature.write_bytes(other_signature.read_bytes())
                        elif case == "wrong digest":
                            checksum.write_text(f"{'0' * 128}  {archive.name}\n")
                        else:
                            checksum.write_text(
                                checksum.read_text().replace(
                                    archive.name, "another.tar.gz"
                                )
                            )
                        with (
                            patch.object(verify, "extract_archive") as extract,
                            patch.object(verify, "build_go_binding") as go,
                            patch.object(verify, "build_core") as core,
                            patch.object(verify, "build_java_binding") as java,
                        ):
                            with self.assertRaisesRegex(error, expected):
                                verify.main(downloads)
                            for action in (extract, go, core, java):
                                action.assert_not_called()


if __name__ == "__main__":
    unittest.main()
