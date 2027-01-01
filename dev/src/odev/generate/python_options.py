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

"""One option table drives PyO3 extraction, core conversions and typed keyword arguments."""

import re
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from textwrap import indent

from . import checksum, core_options, rustdoc
from .checksum import WriteChecksumForm
from .core_options import OptionKind


@dataclass(frozen=True)
class OptionType:
    kind: OptionKind | None
    rust_type: str


OPTION_STRING = OptionType(OptionKind.OPTION_STRING, "Option<String>")
OPTION_USIZE = OptionType(OptionKind.OPTION_USIZE, "Option<usize>")
OPTION_U64 = OptionType(OptionKind.OPTION_U64, "Option<u64>")
USIZE = OptionType(OptionKind.USIZE, "Option<usize>")
BYTES_RANGE = OptionType(OptionKind.BYTES_RANGE, "Option<u64>")
OPTION_TIMESTAMP = OptionType(OptionKind.OPTION_TIMESTAMP, "Option<jiff::Timestamp>")
OPTION_STRING_MAP = OptionType(
    OptionKind.OPTION_STRING_MAP, "Option<std::collections::HashMap<String, String>>"
)
OPTION_DURATION = OptionType(OptionKind.OPTION_DURATION, "Option<std::time::Duration>")
OPTION_METADATA = OptionType(OptionKind.OPTION_METADATA, "Option<ocore::Metadata>")
BOOL = OptionType(OptionKind.BOOL, "Option<bool>")
PLAIN_BOOL = OptionType(OptionKind.BOOL, "bool")
WRITE_CHECKSUM = OptionType(None, "Option<ocore::WriteChecksum>")


@dataclass(frozen=True)
class Lowering:
    py_type: str
    extract: str = ""
    convert: str = ""


# The PyO3 field type alone cannot distinguish a range bound from an optional u64,
# or a defaulted count from an optional usize.
LOWERINGS = {
    OPTION_STRING: Lowering("str"),
    OPTION_USIZE: Lowering("int"),
    OPTION_U64: Lowering("int"),
    USIZE: Lowering("int", convert=".unwrap_or_default()"),
    BYTES_RANGE: Lowering("int"),
    OPTION_TIMESTAMP: Lowering("datetime", convert=".map(crate::utils::timestamp_from_jiff)"),
    OPTION_STRING_MAP: Lowering("dict[str, str]"),
    OPTION_DURATION: Lowering("timedelta"),
    OPTION_METADATA: Lowering(
        "Metadata", extract=".map(|meta: pyo3::PyRef<'_, crate::Metadata>| meta.to_core())"
    ),
    BOOL: Lowering("bool", convert=".unwrap_or(false)"),
    PLAIN_BOOL: Lowering("bool", extract=".unwrap_or_default()"),
    WRITE_CHECKSUM: Lowering(
        "WriteChecksum | None",
        extract=".map(|value: pyo3::Bound<'_, pyo3::PyAny>| super::parse_write_checksum(&value)).transpose()?",
    ),
}


@dataclass(frozen=True)
class Option:
    name: str
    form: OptionType
    source: str | None = None

    @property
    def core(self):
        return self.source or self.name


@dataclass
class Options:
    name: str
    options: tuple[Option, ...]
    dict_keys_const: str | None = None
    docs: dict[str, list[str]] = dataclass_field(default_factory=dict)
    rewrites: tuple[tuple[str, str], ...] = ()


OPTIONS = (
    Options(
        "ListOptions",
        (
            Option("limit", OPTION_USIZE),
            Option("start_after", OPTION_STRING),
            Option("recursive", BOOL),
            Option("versions", BOOL),
            Option("deleted", BOOL),
            Option("glob", OPTION_STRING),
        ),
        rewrites=(
            (
                "otherwise OpenDAL evaluates patterns\nclient-side when `Fallbacks::glob_list` is enabled.",
                "otherwise OpenDAL evaluates patterns\nclient-side.",
            ),
        ),
    ),
    Options(
        "StatOptions",
        (
            Option("version", OPTION_STRING),
            Option("if_match", OPTION_STRING),
            Option("if_none_match", OPTION_STRING),
            Option("if_version_match", OPTION_STRING),
            Option("if_version_not_match", OPTION_STRING),
            Option("if_modified_since", OPTION_TIMESTAMP),
            Option("if_unmodified_since", OPTION_TIMESTAMP),
            Option("content_type", OPTION_STRING, "override_content_type"),
            Option("cache_control", OPTION_STRING, "override_cache_control"),
            Option("content_disposition", OPTION_STRING, "override_content_disposition"),
            Option("checksum", PLAIN_BOOL),
        ),
    ),
    Options(
        "DeleteOptions",
        (
            Option("version", OPTION_STRING),
            Option("recursive", BOOL),
            Option("if_match", OPTION_STRING),
            Option("if_none_match", OPTION_STRING),
            Option("if_version_match", OPTION_STRING),
            Option("if_version_not_match", OPTION_STRING),
            Option("if_not_changed", OPTION_METADATA),
        ),
        dict_keys_const="DELETE_OPTION_KEYS",
    ),
    Options(
        "DeleterOptions",
        (Option("concurrent", USIZE),),
        rewrites=(
            (
                "Options for creating a `crate::Deleter`.",
                "Options for `delete_many()`.",
            ),
        ),
    ),
    Options(
        "ReadOptions",
        (
            Option("version", OPTION_STRING),
            Option("concurrent", USIZE),
            Option("chunk", OPTION_USIZE),
            Option("offset", BYTES_RANGE, "range"),
            Option("prefetch", USIZE, "ReaderOptions::prefetch"),
            Option("size", BYTES_RANGE, "range"),
            Option("limit", OPTION_U64),
            Option("if_match", OPTION_STRING),
            Option("if_none_match", OPTION_STRING),
            Option("if_version_match", OPTION_STRING),
            Option("if_version_not_match", OPTION_STRING),
            Option("if_modified_since", OPTION_TIMESTAMP),
            Option("if_unmodified_since", OPTION_TIMESTAMP),
            Option("content_length_hint", OPTION_U64),
            Option("content_type", OPTION_STRING, "override_content_type"),
            Option("cache_control", OPTION_STRING, "override_cache_control"),
            Option("content_disposition", OPTION_STRING, "override_content_disposition"),
        ),
        dict_keys_const="READ_OPTION_KEYS",
        docs={
            "chunk": [
                "Set the chunk size in bytes. An omitted value or `0` reads the range in a single request.",
                "",
                "A read with a positive `chunk` and no `size` first stats the file to",
                "learn its length, unless `content_length_hint` is set. That stat",
                "carries the read's version and conditions, so it also needs their",
                "stat capabilities, such as `op.capability().stat_with_if_modified_since`",
                "for `if_modified_since`. Missing stat support raises",
                "`opendal.exceptions.Unsupported`.",
            ],
            "offset": [
                "Read from this byte offset instead of from the start of the file.",
                "",
                "An offset at or beyond the end of the file can return empty bytes or",
                "raise `opendal.exceptions.RangeNotSatisfied`, depending on the service",
                "and on `chunk`.",
            ],
            "prefetch": [
                "The number of completed chunks that stop counting against `concurrent`",
                "while they wait to be consumed, in a read with `chunk` and a `concurrent`",
                "above one.",
                "",
                "With the default `prefetch` of `0`, such a read keeps at most `concurrent`",
                "chunks in flight or waiting. Completed chunks keep their slots until",
                "consumed. Once all slots are occupied, a new request starts only after",
                "a chunk is consumed. A positive `prefetch` lets up to that many waiting",
                "chunks free their slots, so up to `concurrent` plus `prefetch` chunks can",
                "be in flight or waiting, at the cost of memory.",
                "",
                "A positive `prefetch` cannot be combined with `limit`, `content_type`,",
                "`cache_control`, or `content_disposition` in `read()`. Combining them",
                "raises `ValueError`.",
            ],
            "size": [
                "Read this many bytes from `offset`. Without `size`, the read continues to",
                "the end of the file.",
                "",
                "A `size` of `0` validates the other options, then returns empty bytes",
                "without accessing storage. When `size` is positive, a file that ends",
                "before `offset` plus `size` fails the read.",
            ],
        },
        rewrites=(
            (
                "A read with a zero limit or an empty range validates",
                "A read with `limit=0` or `size=0` validates",
            ),
            (
                "then returns an empty buffer without accessing",
                "then returns empty bytes without accessing",
            ),
            (
                "A zero limit returns\nan empty buffer after",
                "A zero limit returns\nempty bytes after",
            ),
            (
                (
                    "Setting a limit with a positive `chunk`, with `concurrent` greater\n"
                    "than one, or when presigning a read raises `opendal.exceptions.ConfigInvalid`."
                ),
                (
                    "Setting a limit with a positive `chunk` or with `concurrent` greater\n"
                    "than one raises `opendal.exceptions.ConfigInvalid`. `open()` raises\n"
                    "`TypeError` for a `limit` other than `None`."
                ),
            ),
            (
                (
                    "\n"
                    "\n"
                    "`crate::Writer::copy_from_options` copies at most the same number of\n"
                    "bytes from the start of the selected range."
                ),
                "",
            ),
        ),
    ),
    Options(
        "WriteOptions",
        (
            Option("append", BOOL),
            Option("chunk", OPTION_USIZE),
            Option("concurrent", USIZE),
            Option("cache_control", OPTION_STRING),
            Option("content_type", OPTION_STRING),
            Option("content_disposition", OPTION_STRING),
            Option("content_encoding", OPTION_STRING),
            Option("content_language", OPTION_STRING),
            Option("if_match", OPTION_STRING),
            Option("if_none_match", OPTION_STRING),
            Option("if_version_match", OPTION_STRING),
            Option("if_version_not_match", OPTION_STRING),
            Option("if_not_exists", BOOL),
            Option("if_not_changed", OPTION_METADATA),
            Option("user_metadata", OPTION_STRING_MAP),
            Option("expires", OPTION_DURATION),
            Option("checksum", WRITE_CHECKSUM),
        ),
        dict_keys_const="WRITE_OPTION_KEYS",
        docs={
            "checksum": [
                "Request checksum verification for this write. See `WriteChecksum` for",
                "each form and its errors. `None` preserves the service default.",
            ],
        },
        rewrites=(
            (
                (
                    "Creating a writer does not access storage, so\n"
                    "depending on the service, a check against the stored file fails while\n"
                    "writing or when closing the writer. Combining `if_not_changed` with a\n"
                    "conflicting `if_match` or `if_version_match` fails before the writer\n"
                    "exists, without accessing storage."
                ),
                (
                    "In a write mode, `open()` does not access storage,\n"
                    "so depending on the service, a check against the stored file fails\n"
                    "while writing to the file or when closing it. Combining `if_not_changed`\n"
                    "with a conflicting `if_match` or `if_version_match` fails before\n"
                    "`write()` or `open()` accesses storage."
                ),
            ),
            (
                "surfaces as\n`opendal.exceptions.Conflict`.",
                (
                    "surfaces as\n"
                    "`opendal.exceptions.Conflict`, or as `OSError` from the `write()` or\n"
                    "`flush()` of a file from `open()`."
                ),
            ),
            (
                "- If not supported, will return an error",
                "- If not supported, raises `opendal.exceptions.Unsupported`",
            ),
            (
                "buffered at once; a service without that minimum receives each write\nas it arrives",
                (
                    "buffered at once. Without that minimum, `write()` passes its bytes to\n"
                    "the service writer as one write, and `open()` sets `chunk` to 256 KiB"
                ),
            ),
            (
                "Sets concurrent write operations for this writer.",
                "Sets concurrent write operations for `write()` or a file from `open()`.",
            ),
            (
                (
                    "`crate::Operator::write_with` and `crate::Operator::write_options`\n"
                    "without `chunk` pass the whole buffer to the service writer as one\n"
                    "write."
                ),
                "`write()` without `chunk` passes its bytes to the service writer as one\nwrite.",
            ),
            (
                (
                    "a zero duration raises `opendal.exceptions.ConfigInvalid` before the\n"
                    "writer opens. Durations outside the service's supported range return\n"
                    "the same error during the write."
                ),
                (
                    "`write()` and `open()` raise `opendal.exceptions.ConfigInvalid` for a\n"
                    "zero duration before accessing storage. A duration that the service cannot\n"
                    "represent raises the same exception during `write()` or when closing a file\n"
                    "returned by `open()`."
                ),
            ),
        ),
    ),
    Options(
        "CopyOptions",
        (
            Option("if_not_exists", BOOL),
            Option("if_match", OPTION_STRING),
            Option("if_none_match", OPTION_STRING),
            Option("if_version_match", OPTION_STRING),
            Option("if_version_not_match", OPTION_STRING),
            Option("if_not_changed", OPTION_METADATA),
            Option("source_version", OPTION_STRING),
            Option("replace_metadata", BOOL),
            Option("user_metadata", OPTION_STRING_MAP),
            Option("content_type", OPTION_STRING),
            Option("content_language", OPTION_STRING),
            Option("content_disposition", OPTION_STRING),
            Option("content_encoding", OPTION_STRING),
            Option("cache_control", OPTION_STRING),
            Option("source_content_length_hint", OPTION_U64),
            Option("concurrent", USIZE),
            Option("chunk", OPTION_USIZE),
        ),
        rewrites=(
            (
                "which error the copy\nreturns is unspecified",
                "which exception the copy\nraises is unspecified",
            ),
            (
                "Sets concurrent copy operations for this copier.",
                "Sets concurrent copy operations for `copy()`.",
            ),
            (
                (
                    "the value to plan copied ranges and to construct the returned metadata.\n"
                    "An incorrect value can therefore cause incomplete copy planning, failed\n"
                    "requests, or incorrect result metadata."
                ),
                (
                    "the value to plan copied ranges. An incorrect value can therefore cause\n"
                    "incomplete copy planning or failed requests."
                ),
            ),
        ),
    ),
    Options(
        "RenameOptions",
        (Option("if_not_exists", BOOL),),
        rewrites=(
            (
                "which error the rename returns\nis unspecified",
                "which exception the rename raises\nis unspecified",
            ),
        ),
    ),
    Options(
        "RestoreOptions",
        (
            Option("version", OPTION_STRING),
            Option("if_not_exists", BOOL),
        ),
    ),
    Options(
        "ComposeOptions",
        (
            Option("cache_control", OPTION_STRING),
            Option("content_type", OPTION_STRING),
            Option("content_disposition", OPTION_STRING),
            Option("content_encoding", OPTION_STRING),
            Option("user_metadata", OPTION_STRING_MAP),
            Option("if_match", OPTION_STRING),
            Option("if_none_match", OPTION_STRING),
            Option("if_version_match", OPTION_STRING),
            Option("if_version_not_match", OPTION_STRING),
            Option("if_not_exists", BOOL),
            Option("if_not_changed", OPTION_METADATA),
            Option("concurrent", USIZE),
        ),
        rewrites=(
            (
                "follow the matching `WriteOptions` contracts.",
                "follow the contracts of the matching `write()` keyword arguments.",
            ),
        ),
    ),
    Options(
        "ComposeSourceOptions",
        (
            Option("version", OPTION_STRING),
            Option("if_match", OPTION_STRING),
            Option("if_not_changed", OPTION_METADATA),
        ),
        dict_keys_const="COMPOSE_SOURCE_KEYS",
    ),
)

KWARGS_ACCEPT_NONE = {
    ("WriteOptions", "content_language"),
    ("WriteOptions", "expires"),
    ("StatOptions", "if_version_match"),
    ("StatOptions", "if_version_not_match"),
    ("ReadOptions", "limit"),
    ("ReadOptions", "if_version_match"),
    ("ReadOptions", "if_version_not_match"),
    ("ReadOptions", "content_length_hint"),
    ("DeleteOptions", "if_none_match"),
    ("DeleteOptions", "if_version_match"),
    ("DeleteOptions", "if_version_not_match"),
    ("DeleteOptions", "if_not_changed"),
    ("WriteOptions", "if_version_match"),
    ("WriteOptions", "if_version_not_match"),
    ("WriteOptions", "if_not_changed"),
    ("CopyOptions", "if_match"),
    ("CopyOptions", "if_none_match"),
    ("CopyOptions", "if_version_match"),
    ("CopyOptions", "if_version_not_match"),
    ("CopyOptions", "if_not_changed"),
    ("CopyOptions", "source_version"),
    ("CopyOptions", "replace_metadata"),
    ("CopyOptions", "user_metadata"),
    ("CopyOptions", "content_type"),
    ("CopyOptions", "content_language"),
    ("CopyOptions", "content_disposition"),
    ("CopyOptions", "content_encoding"),
    ("CopyOptions", "cache_control"),
    ("CopyOptions", "source_content_length_hint"),
    ("CopyOptions", "concurrent"),
    ("CopyOptions", "chunk"),
    ("DeleterOptions", "concurrent"),
    ("RestoreOptions", "version"),
    ("RestoreOptions", "if_not_exists"),
    ("ComposeOptions", "cache_control"),
    ("ComposeOptions", "content_type"),
    ("ComposeOptions", "content_disposition"),
    ("ComposeOptions", "content_encoding"),
    ("ComposeOptions", "user_metadata"),
    ("ComposeOptions", "if_match"),
    ("ComposeOptions", "if_none_match"),
    ("ComposeOptions", "if_version_match"),
    ("ComposeOptions", "if_version_not_match"),
    ("ComposeOptions", "if_not_exists"),
    ("ComposeOptions", "if_not_changed"),
    ("ComposeOptions", "concurrent"),
    ("ComposeSourceOptions", "version"),
    ("ComposeSourceOptions", "if_match"),
    ("ComposeSourceOptions", "if_not_changed"),
}


OPTIONS_PY_ORDER = (
    "ReadOptions",
    "WriteOptions",
    "ListOptions",
    "StatOptions",
    "CopyOptions",
    "RenameOptions",
    "DeleteOptions",
    "DeleterOptions",
    "RestoreOptions",
    "ComposeOptions",
    "ComposeSourceOptions",
)
OPEN_NONE_ONLY = {("ReadOptions", "limit")}


@dataclass
class Names:
    capabilities: set[str]
    metadata: set[str]
    exceptions: dict[str, str]


def raises(text: str):
    return re.sub(r"(?<![a-zA-Z])([Rr])eturn(s?)(?=\s+`opendal\.exceptions\.)", r"\1aise\2", text)


def py_doc(lines: list[str], item: str, names: Names, renames: dict[str, str]):
    def code_span(code):
        if code in renames:
            return renames[code]
        if code.startswith("Some(") and code.endswith(")"):
            return code[5:-1]
        path = code.removeprefix("crate::")
        if path.startswith("Capability::"):
            key = path.removeprefix("Capability::")
            if key in names.capabilities:
                return f"op.capability().{key}"
        if path.startswith("Metadata::"):
            key = path.removeprefix("Metadata::")
            if key in names.metadata:
                return f"Metadata.{key}"
        kind = path.removeprefix("ErrorKind::") if path.startswith("ErrorKind::") else code
        if kind in names.exceptions:
            return f"opendal.exceptions.{names.exceptions[kind]}"

    if not any(lines):
        raise ValueError(f"core {item} has no doc comment")
    translated = "\n".join(rustdoc.rewrite_code_spans(line, code_span) for line in lines)
    paragraphs = []
    for paragraph in re.split(r"\n{2,}", translated.strip("\n")):
        text = raises(paragraph)
        if "](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)" in text:
            continue
        if item == "WriteOptions::user_metadata" and "`crate::Reader::metadata`" in text:
            text = "A later `stat()` returns the stored `user_metadata` when the service exposes it."
        elif "`crate::layers::" in text:
            sentences = re.split(r"(?<=\.) (?=[A-Z`])", text.replace("\n", " "))
            text = " ".join(s for s in sentences if "`crate::layers::" not in s)
        if text:
            paragraphs.append(text)
    if not paragraphs:
        raise ValueError(f"core {item} has no doc comment that applies to Python")
    doc = "\n\n".join(paragraphs)
    if match := re.search(r"`Self::([^`]*)", doc):
        raise ValueError(f"core {item} docs name Self::{match[1]}, which has no Python name")
    return doc


@dataclass
class PyField:
    name: str
    doc: list[str]
    rust_type: str
    py_type: str
    extract: str


@dataclass
class PyClass:
    name: str
    dict_keys_const: str | None
    open_read_keys: list[str] | None
    doc: list[str]
    fields: list[PyField]
    conversion: list[dict[str, str]]


def options_class(spec: Options, structs: dict[str, core_options.OptionsStruct], names: Names):
    if spec.name not in structs:
        raise ValueError(f"core options struct {spec.name} not found")
    core = structs[spec.name]
    if len({f.name for f in core.fields}) != len(core.fields):
        raise ValueError(f"core {spec.name} contains duplicate fields")
    skipped = {f.name for f in core.unmirrored}
    special = {o.name for o in spec.options if o.form.kind is None}
    if skipped != special:
        raise ValueError(
            f"Python {spec.name} must map exactly the unmirrored fields {sorted(skipped)}, got {sorted(special)}"
        )
    if extra := spec.docs.keys() - {o.name for o in spec.options}:
        raise ValueError(f"Python {spec.name} has docs for unlisted options {sorted(extra)}")

    renames = {}
    for option in spec.options:
        if option.form.kind in (None, OptionKind.BYTES_RANGE) or "::" in option.core:
            continue
        for prefix in ("Self", spec.name):
            renames[f"{prefix}::{option.core}"] = option.name
        if option.name != option.core:
            renames[option.core] = option.name
    unused = dict(spec.rewrites)

    def rewrite(lines, item):
        doc = py_doc(lines, item, names, renames)
        for old, new in spec.rewrites:
            if old in doc:
                doc = doc.replace(old, new)
                unused.pop(old, None)
        return doc.split("\n")

    doc = rewrite(core.doc, spec.name)
    fields = {}
    setters = {}
    for option in spec.options:
        key, source, form = option.name, option.core, option.form
        label = f"Python {spec.name}.{key}"
        if key in fields:
            raise ValueError(f"Python {spec.name} lists {key} twice")
        if form.kind == OptionKind.BYTES_RANGE:
            if key not in ("offset", "size"):
                raise ValueError(f"{label} sets a range that only offset and size set")
        elif source in setters:
            raise ValueError(f"Python {spec.name} sets core {source} twice")

        if "::" in source:
            owner, member = source.split("::", 1)
            if owner == spec.name:
                raise ValueError(f"{label} must name core {member} without {owner}::")
        else:
            owner, member = spec.name, source
        if owner not in structs:
            raise ValueError(f"core options struct {owner} not found for {label}")
        field = next((f for f in structs[owner].fields if f.name == member), None)
        if form.kind is None:
            if field or source != key:
                raise ValueError(f"{label} must name an unmirrored core field")
        elif not field:
            raise ValueError(f"core {owner} has no field {member} for {label}")
        elif field.kind != form.kind:
            raise ValueError(f"core {owner}::{member} has kind {field.kind}, {label} requires {form.kind}")

        if form not in LOWERINGS:
            raise ValueError(f"{label} has unsupported Rust type {form.rust_type} for core {form.kind}")
        lowering = LOWERINGS[form]
        if key in spec.docs:
            lines = spec.docs[key]
        elif form.kind in (None, OptionKind.BYTES_RANGE):
            raise ValueError(f"{label} needs a Python doc")
        else:
            lines = rewrite(field.doc, f"{owner}::{member}")
        fields[key] = PyField(key, lines, form.rust_type, lowering.py_type, lowering.extract)
        setters.setdefault(source, []).append(option)
    if unused:
        raise ValueError(
            f"core {spec.name} docs no longer contain {next(iter(unused))!r}; update its Python rewrite"
        )

    conversion = []
    defaults = {OptionKind.BOOL: "false", OptionKind.USIZE: "0", OptionKind.BYTES_RANGE: "Default::default()"}
    for field in core.fields:
        options = setters.get(field.name, [])
        if not options:
            expr = defaults.get(field.kind, "None")
        elif field.kind == OptionKind.BYTES_RANGE:
            if len(options) != 2:
                raise ValueError(
                    f"Python {spec.name} sets core {field.name} with only one of offset and size"
                )
            expr = "opts.make_range()"
        else:
            option = options[0]
            expr = f"opts.{option.name}{LOWERINGS[option.form].convert}"
        conversion.append({"name": field.name, "expr": expr})
    for option in spec.options:
        if option.form.kind is None:
            conversion.append(
                {"name": option.name, "expr": f"opts.{option.name}{LOWERINGS[option.form].convert}"}
            )

    open_keys = None
    if spec.name == "ReadOptions":
        if "ReaderOptions" not in structs:
            raise ValueError("core ReaderOptions not found for Python open")
        reader_fields = {f.name for f in structs["ReaderOptions"].fields}
        open_keys = [
            o.name
            for o in spec.options
            if o.form.kind == OptionKind.BYTES_RANGE
            or o.core.removeprefix("ReaderOptions::") in reader_fields
        ]
    return PyClass(spec.name, spec.dict_keys_const, open_keys, doc, list(fields.values()), conversion)


OPTIONS_HEADER = '''\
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

# DO NOT EDIT IT MANUALLY. This file is generated by opendal/dev/generate/python.rs.

"""Typed options for operator methods.

Each `*Kwargs` is a `TypedDict` describing the keyword arguments accepted by
the corresponding `Operator` / `AsyncOperator` method, e.g. `ReadKwargs` for
`read`. Every key is optional; an unset key is equivalent to the method's
default.

Build an options dict, then unpack it into the call:

```python
import opendal

opts: opendal.options.ReadKwargs = {
    "offset": 1024,
    "size": 2048,
}
op.read("path/to/file", **opts)
```

A static type checker validates the keys and their value types against the
method's keyword arguments.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from os import PathLike
from typing import Literal, Required, TypeAlias, TypedDict

from opendal.types import Metadata
'''

WRITE_CHECKSUM_DOC = '''"""The checksum verification that `write()` and `open()` request for one write.

Pass one of:

- `"any"`. OpenDAL selects an algorithm that the service supports. The
  service can verify each part or block instead of the full object.
- A `ChecksumAlgorithm` name. The service computes a full-object checksum
  with that algorithm and verifies it before commit.
- An `(algorithm, digest)` tuple with the raw digest bytes, the form of
  `Metadata.checksum`. The service verifies the full object against the
  digest before commit.

When the service lacks `op.capability().write_with_checksum` or cannot
verify the requested checksum, for example `"sha256"` on `s3`, the write
raises `opendal.exceptions.Unsupported` before it sends a request. A digest
of the wrong length raises `opendal.exceptions.ConfigInvalid`. An append
write raises `opendal.exceptions.Unsupported` for an algorithm name or a
tuple.

When OpenDAL recognizes that the service rejected the checksum before
commit, the write raises `opendal.exceptions.ChecksumMismatch` and the
stored file stays as it was. Another service error propagates, for example
as `opendal.exceptions.Unexpected`, and leaves the commit status unknown.
"""
'''

OPEN_KWARGS = '''

class OpenKwargs(TypedDict, total=False):
    """Keyword arguments for `Operator.open` and `AsyncOperator.open`.

    Accepted keys depend on `mode`: read modes (`"r"`, `"rb"`, `"br"`) accept
    reader options, while write, append, and create modes (`"w"`, `"wb"`,
    `"ab"`, `"xb"`, etc.) accept writer options. `Operator.open()` and
    `AsyncOperator.open()` ignore an option of the other mode when its value
    is `None`, and raise `TypeError` for any other value, such as `offset=0`
    in write mode.

    The `content_type`, `cache_control`, and `content_disposition` options
    apply only when writing, appending, or creating. In read mode, `open()`
    ignores each of them when its value is `None` and raises `TypeError` for
    any other value. Use the operator's `read()` method to supply response
    header overrides. `limit` applies only to `read()`, so `OpenKwargs` types
    it as `None`, and `open()` raises `TypeError` for any other value.

    In read mode, `open()` raises `opendal.exceptions.Unsupported` for an
    option that the service does not support. With a positive `chunk`, no
    `size`, and no `content_length_hint`, `open()` first stats the file, so
    it also raises the
    `opendal.exceptions` class that the read options name for a missing file
    or a failed condition. Otherwise those errors occur later and raise
    `OSError` from the file's read methods, or from `seek()` when seeking
    from the end needs the file's size.

    In write, append, and create modes, `open()` sets `chunk` to 256 KiB when
    `chunk` is unset or `0` and the service has no
    `op.capability().write_multi_min_size`. `open()` raises
    `opendal.exceptions.Unsupported` for appending, a condition, `expires`,
    or a `checksum` that the service does not support. Errors while writing
    surface from the file: its `write()`, and the `flush()` of a file from
    `Operator.open`, raise `opendal.exceptions.ConditionNotMatch` for a failed
    condition and `OSError` for any other error, while `close()` raises each
    error as its `opendal.exceptions` class.
    """

'''


def checksum_aliases():
    algorithms = ", ".join(f'"{name}"' for name, _ in checksum.CHECKSUM_ALGORITHMS)
    forms = {
        WriteChecksumForm.NAME: f'Literal["{WriteChecksumForm.NAME.value}"]',
        WriteChecksumForm.ALGORITHM: "ChecksumAlgorithm",
        WriteChecksumForm.DIGEST: "tuple[ChecksumAlgorithm, bytes]",
    }
    values = " | ".join(forms[f] for _, f in checksum.WRITE_CHECKSUMS if f != WriteChecksumForm.DEFERRED)
    return (
        f"\nChecksumAlgorithm: TypeAlias = Literal[\n    {algorithms}\n]\n"
        '"""Full-object checksum algorithms. Each service defines the algorithms it supports."""\n'
        f"\nWriteChecksum: TypeAlias = (\n    {values}\n)\n" + WRITE_CHECKSUM_DOC
    )


def docstring(lines: list[str]):
    # Unicode escapes survive Ruff formatting and preserve literal quotes and backslashes.
    if not lines:
        return ""
    doc = "\n".join(lines).replace("\\", r"\u005c")
    if doc.startswith('"'):
        doc = r"\u0022" + doc[1:]
    if len(lines) == 1:
        body = doc.rstrip('"')
        doc = body + r"\u0022" * (len(doc) - len(body))
    else:
        doc += "\n"
    doc = doc.replace('"""', r'""\u0022')
    return indent('"""' + doc + '"""\n', "    ")


def render_options(generated: list[PyClass]):
    classes = {c.name: c for c in generated}
    if missing := set(OPTIONS_PY_ORDER) - classes.keys():
        raise ValueError(f"options classes {sorted(missing)} not generated")
    if extra := classes.keys() - set(OPTIONS_PY_ORDER):
        raise ValueError(f"add {sorted(extra)} to OPTIONS_PY_ORDER")
    keys = {(c.name, f.name) for c in generated for f in c.fields}
    for table, entries in [("KWARGS_ACCEPT_NONE", KWARGS_ACCEPT_NONE), ("OPEN_NONE_ONLY", OPEN_NONE_ONLY)]:
        if unknown := entries - keys:
            raise ValueError(f"{table} lists keys that are not generated: {sorted(unknown)}")

    parts = [OPTIONS_HEADER, checksum_aliases()]
    exports = ["ChecksumAlgorithm", "WriteChecksum"]
    # A TypedDict cannot narrow inherited keys. Build OpenKwargs from the two modes.
    open_keys = {}
    for name in OPTIONS_PY_ORDER:
        cls = classes[name]
        kwargs = (
            "ComposeSource" if name == "ComposeSourceOptions" else name.removesuffix("Options") + "Kwargs"
        )
        exports.append(kwargs)
        parts.extend([f"\n\nclass {kwargs}(TypedDict, total=False):\n", docstring(cls.doc), "\n"])
        if kwargs == "ComposeSource":
            parts.append(
                '    path: Required[str | PathLike[str]]\n    """The path of the source object."""\n'
            )
        for field in cls.fields:
            key = (name, field.name)
            ty = field.py_type + (" | None" if key in KWARGS_ACCEPT_NONE else "")
            parts.extend([f"    {field.name}: {ty}\n", docstring(field.doc)])
            if name in ("ReadOptions", "WriteOptions"):
                if key in OPEN_NONE_ONLY:
                    ty = "None"
                existing = open_keys.setdefault(field.name, ty)
                if existing != ty:
                    raise ValueError(
                        f"OpenKwargs.{field.name} is {existing} for reading and {ty} for writing"
                    )
    for name, key in OPEN_NONE_ONLY:
        if open_keys.get(key) != "None":
            raise ValueError(f"OPEN_NONE_ONLY lists {name}.{key}, which is not generated")

    exports.extend(["DeleteEntry", "OpenKwargs"])
    parts.append(
        "\n\nDeleteEntry: TypeAlias = str | PathLike[str] | tuple[str | PathLike[str], DeleteKwargs]\n"
        '"""A path to delete with default options, or a `(path, options)` pair."""\n'
    )
    parts.append(OPEN_KWARGS)
    parts.extend(f"    {key}: {ty}\n" for key, ty in open_keys.items())
    parts.append("\n\n__all__ = [\n")
    parts.extend(f'    "{name}",\n' for name in exports)
    parts.append("]\n")
    return "".join(parts)
