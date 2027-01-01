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

"""Reproducible GNU tar archives of tracked working-tree files."""

import gzip
import hashlib
import os
import subprocess
import tarfile

from .inventory import read_packages


def archive_entries(index):
    entries = []
    for entry in index.decode("utf-8").split("\0"):
        if not entry:
            continue
        metadata, path = entry.split("\t", 1)
        mode, _, stage = metadata.split()
        if stage != "0":
            raise ValueError(f"unmerged Git index entry: {path}")
        mode = int(mode, 8)
        if mode not in (0o100644, 0o100755, 0o120000):
            raise ValueError(f"unsupported Git mode for {path}")
        entries.append((path, mode))
    return sorted(entries)


def write_archive(root, output, prefix, entries):
    with (
        output.open("wb") as raw,
        gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=6) as compressed,
        tarfile.open(mode="w", fileobj=compressed, format=tarfile.GNU_FORMAT) as archive,
    ):
        for path, mode in entries:
            # TarInfo starts with zero uid/gid/mtime and empty owner names.
            info = tarfile.TarInfo(f"{prefix}/{path}")
            if mode == 0o120000:
                info.type = tarfile.SYMTYPE
                info.mode = 0o777
                info.linkname = os.readlink(root / path)
                archive.addfile(info)
            else:
                info.mode = mode & 0o777
                with (root / path).open("rb") as file:
                    info.size = os.fstat(file.fileno()).st_size
                    archive.addfile(info, file)


def release(root, unsigned):
    dist = root / "dist"
    dist.mkdir(exist_ok=True)
    for package in read_packages(root):
        path = package["path"]
        # Package symlinks point at these root files.
        index = subprocess.check_output(
            [
                "git",
                "ls-files",
                "--stage",
                "-z",
                "--",
                "LICENSE",
                "NOTICE",
                "CHANGELOG.md",
                path,
                *package["dependencies"],
            ],
            cwd=root,
        )
        entries = archive_entries(index)
        prefix = f"apache-opendal-{path.replace('/', '-')}-{package['version']}-src"
        filename = f"{prefix}.tar.gz"
        print(f"Archiving package: {path}")
        write_archive(root, dist / filename, prefix, entries)
        with (dist / filename).open("rb") as file:
            digest = hashlib.file_digest(file, "sha512").hexdigest()
        (dist / f"{filename}.sha512").write_text(f"{digest}  {filename}", encoding="utf-8")

        if not unsigned:
            signature = f"{filename}.asc"
            print(f"Generate signature for package: {path}")
            subprocess.run(
                ["gpg", "--yes", "--armor", "--output", signature, "--detach-sign", filename],
                cwd=dist,
                check=True,
            )
            print(f"Check signature for package: {path}")
            subprocess.run(["gpg", "--verify", signature, filename], cwd=dist, check=True)
