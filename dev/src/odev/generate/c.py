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

"""C ABI, Go wrappers and Swift options generated from the same core types."""

from itertools import takewhile
from pathlib import Path

from . import capability, checksum, core_options, metadata, rustdoc
from .c_options import lower_first, pascal, render_context
from .core_options import OptionKind
from .metadata import MetadataKind
from .output import TYPES, Output, templates

SWIFT = Path("bindings/swift/OpenDAL/Sources/OpenDAL")
GO_INITIALISMS = {"md5": "MD5", "etag": "ETag"}


def go_name(name: str, *, exported: bool) -> str:
    words = name.split("_")
    return "".join(
        GO_INITIALISMS.get(word, pascal(word)) if i or exported else word for i, word in enumerate(words)
    )


def generate(out: Output):
    env = templates("c")
    manifest = capability.parse_manifest(TYPES / "capability.rs")
    flags, limits, hints = [], [], []
    for entry in sorted(manifest.fields, key=lambda e: e.index):
        method = pascal(entry.name)
        item = {"go_method": method, "property": lower_first(method), "doc": entry.doc}
        if entry.kind == capability.ManifestKind.LIMIT:
            limits.append(dict(item, name=entry.name, slot=entry.index))
        else:
            flags.append(dict(item, c_name="OPENDAL_CAP_" + entry.name.upper(), index=entry.index))
    for entry in manifest.hints:
        if entry.kind != capability.ManifestKind.BIT:
            raise ValueError(f"hint {entry.name} must be a bit")
        method = pascal(entry.name)
        hints.append(
            {
                "c_name": "OPENDAL_HINT_" + entry.name.upper(),
                "property": lower_first(method),
                "go_method": method,
                "index": entry.index,
                "doc": entry.doc,
            }
        )
    caps = {
        "flags": flags,
        "limits": limits,
        "hints": hints,
        "go_width": max((len(item["property"]) for item in limits), default=0),
    }
    out.render(env, "capability_swift", SWIFT / "Capability.swift", **caps)

    meta = metadata_context(metadata.parse_accessors(TYPES / "metadata.rs"))
    checksum.check_checksum_variants((TYPES / "checksum.rs").read_text(encoding="utf-8"))
    parsed = {s.name: s for s in core_options.parse(TYPES / "options.rs")}
    for name in (
        "ListOptions",
        "StatOptions",
        "ReadOptions",
        "PresignReadOptions",
        "ReaderOptions",
        "DeleteOptions",
    ):
        source = name.removeprefix("Presign")
        if source not in parsed:
            raise ValueError(f"missing core {source}")
        out.render(env, "options_swift", SWIFT / f"{name}.swift", **swift_options(name, parsed[source]))
    options = render_context(parsed, manifest.fields)
    for name, context in [("capability", caps), ("metadata", meta), ("options", options)]:
        out.render(env, f"{name}_rs", Path("bindings/c/src") / f"{name}.rs", **context)
        out.render(env, f"{name}_go", Path("bindings/go") / f"{name}.go", **context)


def metadata_context(parsed):
    digest = next((a for a in parsed if a.name == "checksum"), None)
    if not digest:
        raise ValueError("core Metadata has no checksum accessor")
    if digest.output != "Option<Checksum>":
        raise ValueError("core Metadata::checksum changed its return type; update the C and Go mapping")
    fields = [a.into_field() for a in parsed if a is not digest]
    width = max((len(go_name(f.name, exported=False)) for f in fields), default=0)
    accessors = []
    ffi_width = len("cMetaUserMetadataPairs")
    for f in fields:
        field = go_name(f.name, exported=False)
        method = go_name(f.name, exported=True)
        ffi_width = max(ffi_width, len("cMeta" + method))
        function = "opendal_metadata_" + f.name
        if f.kind == MetadataKind.OPTION_TIMESTAMP:
            function += "_ms"
        elif f.kind == MetadataKind.OPTION_USER_METADATA:
            function = "opendal_metadata_get_" + f.name
        doc = method + (" returns " + f.doc[7:] if f.doc.startswith("Return ") else " reports: " + f.doc)
        accessors.append(
            {
                "name": f.name,
                "kind": f.kind,
                "doc": f.doc,
                "c_function": function,
                "go_method": method,
                "go_doc": doc,
                "go_field": field,
                "go_field_padded": f"{field:<{width}} ",
                "go_key_padded": f"{field + ':':<{width + 1}} ",
            }
        )
    return {
        "accessors": accessors,
        "go_ffi_width": ffi_width,
        "checksum_doc": digest.doc,
        "algorithms": checksum.CHECKSUM_ALGORITHMS,
    }


SWIFT_TYPES = {
    OptionKind.BYTES_RANGE: ("BytesRange", ".from(0)"),
    OptionKind.OPTION_U64: ("UInt64?", "nil"),
    OptionKind.OPTION_TIMESTAMP: ("Date?", "nil"),
    OptionKind.BOOL: ("Bool", "false"),
    OptionKind.USIZE: ("UInt", "0"),
    OptionKind.OPTION_USIZE: ("UInt?", "nil"),
    OptionKind.OPTION_STRING: ("String?", "nil"),
    OptionKind.OPTION_METADATA: ("Metadata?", "nil"),
}

LIMIT_SUFFIX = [
    "Setting a limit with a positive `chunk`, with `concurrent` greater",
    "than one, or when presigning a read returns [`crate::ErrorKind::ConfigInvalid`].",
    "",
    "[`crate::Writer::copy_from_options`] copies at most the same number of",
    "bytes from the start of the selected range.",
]


def swift_options(name, options):
    if options.has_unmirrored_fields:
        raise ValueError(f"unhandled field in {options.name}")
    fields = []
    for field in options.fields:
        key = field.name
        if name in ("ReadOptions", "PresignReadOptions", "ReaderOptions") and key == "checksum":
            continue
        if name == "PresignReadOptions" and key in ("limit", "concurrent", "chunk", "content_length_hint"):
            continue
        if field.kind not in SWIFT_TYPES:
            raise ValueError(f"unsupported Swift option {options.name}.{key}: {field.kind}")
        ty, default = SWIFT_TYPES[field.kind]
        if name in ("ReadOptions", "PresignReadOptions") and key == "range":
            doc = [
                "Select the bytes to read. The default `.from(0)` reads the whole file.",
                "Use `.bounded(offset: 0, length: 1024)` for the first 1024 bytes,",
                "`.from(1024)` for the rest, or `.suffix(1024)` for up to the last 1024 bytes.",
            ]
        elif name == "ReadOptions" and key == "limit":
            if field.doc[-len(LIMIT_SUFFIX) :] != LIMIT_SUFFIX:
                raise ValueError("review the Swift ReadOptions.limit documentation")
            doc = swift_docs(field.doc[: -len(LIMIT_SUFFIX)])
            doc.append(
                "A limit with a positive `chunk` or `concurrent` greater than one returns `OPENDAL_CONFIG_INVALID`."
            )
        elif name == "ReaderOptions" and key == "concurrent":
            doc = swift_reader_doc(
                field.doc,
                "Without `chunk`, only [`crate::Reader::fetch`]\n"
                "reads concurrently, with one request per merged range.",
                "Without `chunk`, the reader does not read concurrently.",
            )
        elif name == "ReaderOptions" and key == "chunk":
            doc = swift_reader_doc(
                field.doc,
                "Open-ended and suffix ranges have the same length lookup rules as\n"
                "[`ReadOptions::chunk`]. OpenDAL can also plan these ranges from the\n"
                "complete length observed by an earlier read from this reader.",
                "A positive `chunk` makes `blockingReader` stat the file to learn its length\n"
                "unless you supply `contentLengthHint`. The stat includes the version and\n"
                "conditions and requires their corresponding stat capabilities.",
            )
        elif name == "PresignReadOptions":
            doc = swift_docs(takewhile(bool, field.doc))
        else:
            doc = swift_docs(field.doc)
        if field.kind == OptionKind.OPTION_TIMESTAMP:
            doc.extend(
                [
                    "",
                    "Dates round to the nearest millisecond. Invalid dates fail with `OPENDAL_CONFIG_INVALID`.",
                ]
            )
        fields.append({"name": lower_first(pascal(key)), "ty": ty, "default": default, "doc": doc})
    doc = swift_docs(options.doc)
    if name == "PresignReadOptions":
        doc = [
            "Options for signing a read request. The service evaluates conditions when the request is used."
        ]
    elif name == "ReaderOptions":
        doc = swift_reader_doc(
            options.doc,
            "Creating the reader checks the options and capabilities\nwithout accessing storage.",
            "Opening the reader checks the options and capabilities.\n"
            "With a positive `chunk` and no `contentLengthHint`, opening also checks\n"
            "the file length and can fail before the first read. Seeking from `.end`\n"
            "can also require a stat if the length is unknown.",
        )
    return {"name": name, "doc": doc, "fields": fields}


def swift_reader_doc(lines, source, replacement):
    text = "\n".join(lines)
    if source not in text:
        raise ValueError(f"review the Swift ReaderOptions documentation for {source!r}")
    return swift_docs(text.replace(source, replacement).splitlines())


def swift_docs(lines):
    def rewrite(span):
        path = span.removeprefix("crate::")
        if path.startswith("Capability::"):
            return "Capability." + lower_first(pascal(path.removeprefix("Capability::")))
        return {
            "Self::recursive": "recursive",
            "if_match": "ifMatch",
            "if_version_match": "ifVersionMatch",
            "Unsupported": "OPENDAL_UNSUPPORTED",
            "start_after": "startAfter",
            "content_length_hint": "contentLengthHint",
            "Some(0)": "0",
            "None": "nil",
            "ErrorKind::RangeNotSatisfied": "OPENDAL_RANGE_NOT_SATISFIED",
            "Fallbacks::glob_list": "fallbacks.glob_list",
            "ErrorKind::NotFound": "OPENDAL_NOT_FOUND",
            "ErrorKind::ConditionNotMatch": "OPENDAL_CONDITION_NOT_MATCH",
            "ErrorKind::Unsupported": "OPENDAL_UNSUPPORTED",
            "ErrorKind::ConfigInvalid": "OPENDAL_CONFIG_INVALID",
            "ErrorKind::Conflict": "OPENDAL_CONFLICT",
        }.get(path)

    return [rustdoc.rewrite_code_spans(line, rewrite) for line in lines]
