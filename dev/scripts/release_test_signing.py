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

"""Disposable OpenPGP identities for local release verification tests."""

import os
import shutil
import subprocess
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import patch


@dataclass(frozen=True)
class SigningIdentity:
    home: Path
    program: str
    fingerprint: str

    def gpg(self, *args):
        return subprocess.check_output(
            [self.program, "--homedir", self.home, "--batch", *args]
        )


@contextmanager
def local_signing_identity(root):
    program = shutil.which("gpg", path=os.defpath) or shutil.which("gpg")
    if not program:
        raise FileNotFoundError("local GPG is required for release tests")
    home = root / "gnupg"
    home.mkdir(mode=0o700)
    binaries = root / "signing-bin"
    binaries.mkdir()
    (binaries / "gpg").symlink_to(program)
    (binaries / "gpgconf").symlink_to(Path(program).with_name("gpgconf"))
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("GIT_CONFIG")
        and key
        not in {
            "GIT_DIR",
            "GIT_COMMON_DIR",
            "GIT_WORK_TREE",
            "GIT_INDEX_FILE",
            "GIT_TEMPLATE_DIR",
            "GPG_AGENT_INFO",
            "GPG_TTY",
            "GPG_SECRET_KEY",
            "SOURCE_SIGNING_KEY",
            "SOURCE_SIGNING_FINGERPRINT",
            "SOURCE_SIGNING_PASSPHRASE",
        }
    }
    environment.update(
        {
            "GNUPGHOME": str(home),
            "PATH": str(binaries) + os.pathsep + environment["PATH"],
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_COUNT": "3",
            "GIT_CONFIG_KEY_0": "gpg.format",
            "GIT_CONFIG_VALUE_0": "openpgp",
            "GIT_CONFIG_KEY_1": "gpg.openpgp.program",
            "GIT_CONFIG_VALUE_1": program,
            "GIT_CONFIG_KEY_2": "gpg.program",
            "GIT_CONFIG_VALUE_2": program,
        }
    )
    with patch.dict(os.environ, environment, clear=True):
        try:
            gpg = [program, "--no-options", "--homedir", home, "--batch"]
            subprocess.run(
                [
                    *gpg,
                    "--pinentry-mode",
                    "loopback",
                    "--passphrase",
                    "",
                    "--quick-generate-key",
                    "OpenDAL Release Fixture <release@example.invalid>",
                    "ed25519",
                    "sign",
                    "0",
                ],
                check=True,
                capture_output=True,
            )
            keys = subprocess.check_output(
                [*gpg, "--with-colons", "--list-secret-keys"], text=True
            )
            fingerprint = next(
                line.split(":")[9]
                for line in keys.splitlines()
                if line.startswith("fpr:")
            )
            # The source archive command uses GPG's default key without naming it.
            (home / "gpg.conf").write_text(
                f"default-key {fingerprint}\n", encoding="ascii"
            )
            os.environ.update(
                {
                    "GIT_CONFIG_COUNT": "4",
                    "GIT_CONFIG_KEY_3": "user.signingkey",
                    "GIT_CONFIG_VALUE_3": fingerprint,
                }
            )
            yield SigningIdentity(home, program, fingerprint)
        finally:
            subprocess.run(
                ["gpgconf", "--homedir", home, "--kill", "gpg-agent"], check=False
            )
