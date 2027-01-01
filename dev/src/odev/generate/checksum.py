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

from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from . import rust
from .rustdoc import doc_lines

CHECKSUM_ALGORITHMS = (
    ("crc32c", "Crc32c"),
    ("crc64nvme", "Crc64Nvme"),
    ("crc64ecma", "Crc64Ecma"),
    ("md5", "Md5"),
    ("sha1", "Sha1"),
    ("sha256", "Sha256"),
)


class WriteChecksumForm(StrEnum):
    NAME = "any"
    ALGORITHM = "algorithm"
    DIGEST = "digest"
    DEFERRED = "deferred"


WRITE_CHECKSUMS = (
    ("Any", WriteChecksumForm.NAME),
    ("Fast", WriteChecksumForm.DEFERRED),
    ("Algo", WriteChecksumForm.ALGORITHM),
    ("Expected", WriteChecksumForm.DIGEST),
)


@dataclass
class CoreChecksum:
    doc: list[str]
    fields: list[tuple[str, list[str]]]


def check_checksum_variants(text: str):
    _check(rust.parse_source(text.encode(), "core checksum types"))


def _check(root):
    for enum, table, listed in [
        ("ChecksumAlgo", "CHECKSUM_ALGORITHMS", [v for _, v in CHECKSUM_ALGORITHMS]),
        ("WriteChecksum", "WRITE_CHECKSUMS", [v for v, _ in WRITE_CHECKSUMS]),
    ]:
        variants = rust.variants(root, enum)
        for variant in variants:
            if variant not in listed:
                raise ValueError(f"core {enum}::{variant} has no binding form; add it to {table}")
        for variant in listed:
            if variant not in variants:
                raise ValueError(f"{table} lists {enum}::{variant}, which core does not define")


def parse(path: Path) -> CoreChecksum:
    root = rust.parse(path)
    _check(root)
    for item in rust.items(root, "struct_item"):
        if rust.name(item) == "Checksum":
            doc = doc_lines(item)
            if "# Example" in doc:
                doc = doc[: doc.index("# Example")]
            while doc and not doc[-1]:
                doc.pop()
            return CoreChecksum(doc, [(rust.name(f), doc_lines(f)) for f in rust.fields(item)])
    raise ValueError("core has no struct Checksum")
