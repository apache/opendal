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

import re
from pathlib import Path

from . import capability, metadata
from .metadata import MetadataField, MetadataKind
from .output import TYPES, Output, templates


def ocaml_doc(doc: str) -> str:
    return re.sub(r"([{}\[\]@])", r"\\\1", doc)


def ocaml_doc_comment(doc: str) -> str:
    lines = ["(**"]
    for word in ocaml_doc(doc).split():
        if len((lines[-1] + " " + word).encode()) > 80:
            lines.append("    " + word)
        else:
            lines[-1] += " " + word
    return "\n".join(lines) + (" *)" if len(lines[-1].encode()) <= 77 else "\n*)")


def metadata_accessors(fields: list[MetadataField]):
    if not any(f.name == "mode" and f.kind == MetadataKind.MODE for f in fields):
        raise ValueError("metadata accessor mode is gone; update the derived OCaml accessors")
    for field in fields:
        yield metadata_accessor(field)
        if field.name == "mode":
            yield metadata_accessor(
                MetadataField("is_file", MetadataKind.BOOL, "Return true if this metadata is for a file.")
            )
            yield metadata_accessor(
                MetadataField("is_dir", MetadataKind.BOOL, "Return true if this metadata is for a directory.")
            )


def metadata_accessor(field: MetadataField):
    call = f"metadata.0.{field.name}()"
    ocaml, rust, suffix, note = {
        MetadataKind.MODE: ("entry_mode", "EntryMode", ".into()", ""),
        MetadataKind.BOOL: ("bool", "bool", "", ""),
        MetadataKind.U64: ("int64", "u64", "", ""),
        MetadataKind.OPTION_BOOL: ("bool option", "Option<bool>", "", ""),
        MetadataKind.OPTION_STR: ("string option", "Option<String>", ".map(String::from)", ""),
        MetadataKind.OPTION_TIMESTAMP: (
            "int64 option",
            "Option<i64>",
            ".map(|t| t.as_second())",
            "The value is in seconds since the Unix epoch.",
        ),
        MetadataKind.OPTION_USER_METADATA: (
            "(string * string) list option",
            "Option<std::collections::LinkedList<(String, String)>>",
            ".map(|m| m.into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())",
            "The pairs are copied into an association list.",
        ),
    }[field.kind]
    return {
        "name": field.name,
        "doc": field.doc,
        "ocaml_type": ocaml,
        "rs_type": rust,
        "rs_expr": call + suffix,
        "ocaml_note": note,
    }


def generate(out: Output):
    env = templates("ocaml", ocaml_doc=ocaml_doc, ocaml_doc_comment=ocaml_doc_comment)
    binding = Path("bindings/ocaml")
    manifest = capability.parse_manifest(TYPES / "capability.rs")
    for name, entries in [("capability", manifest.fields), ("hints", manifest.hints), ("metadata", None)]:
        if entries is None:
            context = {"accessors": list(metadata_accessors(metadata.parse(TYPES / "metadata.rs")))}
            template = "metadata"
        else:
            context = {
                "fields": [e.as_field() for e in entries],
                "name": name,
                "rust_type": name.capitalize(),
            }
            template = "capability"
        for ext in ("rs", "ml", "mli"):
            directory = "src/operator" if ext == "rs" else "lib"
            out.render(env, f"{template}_{ext}", binding / directory / f"{name}.{ext}", **context)
