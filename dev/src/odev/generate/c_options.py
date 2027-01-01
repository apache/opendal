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

"""Released C setters and their Go options."""

import re
from dataclasses import dataclass, field
from pathlib import Path

from . import checksum, rustdoc
from .core_options import OptionKind


@dataclass
class OptionsSpec:
    core: str
    fields: list[tuple[str, str, str]]
    binding_note: str = ""
    docs: dict[str, list[str]] = field(default_factory=dict)
    rewrites: list[tuple[str, str, str]] = field(default_factory=list)


# Go operations that take a public options struct instead of functional options.
GO_STRUCT_OPTIONS = {
    "CopyOptions": "[Operator.CopyWith] and [Operator.CopierWith]",
    "DeleterOptions": "[Operator.DeleterWith]",
    "RenameOptions": "[Operator.RenameWith]",
    "RestoreOptions": "[Operator.RestoreWith]",
    "WriteOptions": "[Operator.WriteWith], [Operator.WriterWith] and [Operator.PresignWriteWith]",
}


# Keep the released setter representation and Go parameter independent of core declaration order.
RELEASED_OPTIONS = [
    OptionsSpec(
        core="ListOptions",
        fields=[
            ("recursive", "bool", "recursive"),
            ("limit", "usize_zero_unset", "limit"),
            ("start_after", "string", "startAfter"),
            ("versions", "bool", "versions"),
            ("deleted", "bool", "deleted"),
            ("glob", "string", "glob"),
        ],
        rewrites=[
            (
                (
                    "otherwise OpenDAL evaluates patterns\n"
                    "client-side when [`Fallbacks::glob_list`](crate::Fallbacks::glob_list) is enabled."
                ),
                ("otherwise OpenDAL evaluates patterns\nclient-side."),
                ("otherwise OpenDAL evaluates patterns\nclient-side."),
            )
        ],
    ),
    OptionsSpec(
        core="StatOptions",
        fields=[
            ("version", "string", "version"),
            ("if_match", "string", "ifMatch"),
            ("if_none_match", "string", "ifNoneMatch"),
            ("if_version_match", "string", "ifVersionMatch"),
            ("if_version_not_match", "string", "ifVersionNotMatch"),
            ("if_modified_since", "millis", "t"),
            ("if_unmodified_since", "millis", "t"),
            ("override_content_type", "string", "contentType"),
            ("override_cache_control", "string", "cacheControl"),
            (
                "override_content_disposition",
                "string",
                "contentDisposition",
            ),
            ("checksum", "bool", "checksum"),
        ],
    ),
    OptionsSpec(
        core="DeleteOptions",
        fields=[
            ("version", "string", "version"),
            ("recursive", "bool", "recursive"),
            ("if_match", "string", "ifMatch"),
            ("if_none_match", "string", "ifNoneMatch"),
            ("if_version_match", "string", "ifVersionMatch"),
            ("if_version_not_match", "string", "ifVersionNotMatch"),
            ("if_not_changed", "metadata", "metadata"),
        ],
        binding_note=(
            "{binding} supports the ETag conditions `if_match` and `if_none_match` "
            "and the version conditions `if_version_match` and `if_version_not_match`. "
            "`if_not_changed` derives a condition from metadata. "
            "`recursive` controls traversal. Selecting a version with `version` fails with "
            "[`crate::ErrorKind::Unsupported`] if the operator lacks "
            "[`crate::Capability::delete_with_version`], even if the path is missing."
        ),
    ),
    OptionsSpec(
        core="DeleterOptions",
        fields=[("concurrent", "usize", "concurrent")],
        rewrites=[
            (
                "[`crate::Deleter`]",
                "`opendal_deleter`",
                "`Deleter`",
            )
        ],
    ),
    OptionsSpec(
        core="ReadOptions",
        fields=[
            ("range", "range", "offset"),
            ("limit", "optional_u64", "limit"),
            ("version", "string", "version"),
            ("if_match", "string", "ifMatch"),
            ("if_none_match", "string", "ifNoneMatch"),
            ("if_version_match", "string", "ifVersionMatch"),
            ("if_version_not_match", "string", "ifVersionNotMatch"),
            ("if_modified_since", "millis", "t"),
            ("if_unmodified_since", "millis", "t"),
            ("concurrent", "usize", "concurrent"),
            ("chunk", "optional_usize", "chunk"),
            ("content_length_hint", "optional_u64", "length"),
            ("override_content_type", "string", "contentType"),
            ("override_cache_control", "string", "cacheControl"),
            (
                "override_content_disposition",
                "string",
                "contentDisposition",
            ),
        ],
        docs={
            "offset": [
                "Read from this byte offset instead of from the start of the file.",
                "",
                "For a nonempty range with a positive read limit, starting at or beyond EOF returns",
                "`ErrorKind::RangeNotSatisfied`. Without a limit, the result also depends",
                "on the service and on `chunk`.",
            ],
            "length": [
                "Read this many bytes from `offset`.",
                "",
                "A `length` of `0` validates the other options, then returns an empty",
                "buffer without accessing storage. Without a read limit, a positive",
                "`length` requires the full requested range.",
            ],
        },
        rewrites=[
            (
                (
                    "\n"
                    "\n"
                    "[`crate::Writer::copy_from_options`] copies at most the same number of\n"
                    "bytes from the start of the selected range."
                ),
                "",
                "",
            )
        ],
    ),
    OptionsSpec(
        core="ReaderOptions",
        fields=[
            ("version", "string", "version"),
            ("if_match", "string", "ifMatch"),
            ("if_none_match", "string", "ifNoneMatch"),
            ("if_version_match", "string", "ifVersionMatch"),
            ("if_version_not_match", "string", "ifVersionNotMatch"),
            ("if_modified_since", "millis", "t"),
            ("if_unmodified_since", "millis", "t"),
            ("content_length_hint", "optional_u64", "length"),
            ("concurrent", "usize", "concurrent"),
            ("chunk", "optional_usize", "chunk"),
            ("prefetch", "usize", "prefetch"),
        ],
        rewrites=[
            (
                ("Creating the reader checks the options and capabilities\nwithout accessing storage."),
                (
                    "Without a positive `chunk`, or with `content_length_hint` set,\n"
                    "`opendal_operator_reader_with()` checks the options and capabilities without\n"
                    "accessing storage, so a missing file or a failed condition surfaces when a\n"
                    "read from the returned reader reaches storage. With a positive `chunk` and no\n"
                    "`content_length_hint`, it first stats the file, so either can fail\n"
                    "`opendal_operator_reader_with()` instead. `opendal_reader_seek()` with\n"
                    "`OPENDAL_SEEK_END` also stats the file unless the reader knows the file's\n"
                    "length, from `content_length_hint`, the stat for `chunk`, an earlier\n"
                    "successful `OPENDAL_SEEK_END` seek, or an earlier read on a service that\n"
                    "reports it. Each such stat carries the reader's version and conditions, as\n"
                    "`chunk` describes."
                ),
                (
                    "Without a positive `chunk`, or with `content_length_hint` set,\n"
                    "`Operator.Reader` checks the options and capabilities without accessing\n"
                    "storage, so a missing file or a failed condition surfaces when a read from\n"
                    "the returned `Reader` reaches storage. With a positive `chunk` and no\n"
                    "`content_length_hint`, it first stats the file, so either can fail\n"
                    "`Operator.Reader` instead. `Reader.Seek` with `io.SeekEnd` also stats the\n"
                    "file unless the `Reader` knows the file's length, from\n"
                    "`content_length_hint`, the stat for `chunk`, an earlier successful\n"
                    "`io.SeekEnd` seek, or an earlier read on a service that reports it. Each\n"
                    "such stat carries the reader's version and conditions, as `chunk`\n"
                    "describes."
                ),
            ),
            (
                (
                    "Without `chunk`, only [`crate::Reader::fetch`]\n"
                    "reads concurrently, with one request per merged range."
                ),
                (
                    "Without `chunk`, a reader from\n"
                    "`opendal_operator_reader_with()` does not read concurrently."
                ),
                ("Without `chunk`, a `Reader` from\n`Operator.Reader` does not read concurrently."),
            ),
            (
                (
                    "Open-ended and suffix ranges have the same length lookup rules as\n"
                    "[`ReadOptions::chunk`]. OpenDAL can also plan these ranges from the\n"
                    "complete length observed by an earlier read from this reader."
                ),
                (
                    "`opendal_operator_reader_with()` with a positive `chunk` first stats the file\n"
                    "to learn its length, unless `content_length_hint` is set. The stat carries the\n"
                    "reader's version and conditions and requires their corresponding stat capabilities."
                ),
                (
                    "`Operator.Reader` with a positive `chunk` first stats the file to learn its\n"
                    "length, unless `content_length_hint` is set. The stat carries the\n"
                    "reader's version and conditions and requires their corresponding stat capabilities."
                ),
            ),
        ],
    ),
    OptionsSpec(
        core="WriteOptions",
        fields=[
            ("append", "bool", "append"),
            ("cache_control", "string", "cacheControl"),
            ("content_type", "string", "contentType"),
            ("content_disposition", "string", "contentDisposition"),
            ("content_encoding", "string", "contentEncoding"),
            ("if_match", "string", "ifMatch"),
            ("if_none_match", "string", "ifNoneMatch"),
            ("if_not_exists", "bool", "ifNotExists"),
            ("concurrent", "usize", "concurrent"),
            ("chunk", "optional_usize", "chunk"),
            ("user_metadata", "metadata_pairs", "userMetadata"),
            ("content_language", "string", "contentLanguage"),
            ("if_version_match", "string", "ifVersionMatch"),
            ("if_version_not_match", "string", "ifVersionNotMatch"),
            ("expires", "duration_nanos", "expires"),
            ("if_not_changed", "metadata", "metadata"),
        ],
        rewrites=[
            (
                (
                    " Creating a writer does not access storage, so\n"
                    "depending on the service, a check against the stored file fails while\n"
                    "writing or when closing the writer."
                ),
                (
                    "\n"
                    "`opendal_operator_writer_with()` does not access storage, so depending on the\n"
                    "service, a check against the stored file fails `opendal_writer_write()` or\n"
                    "`opendal_writer_close()` on the returned writer."
                ),
                (
                    "\n"
                    "`Operator.WriterWith` does not access storage, so depending on the service, a\n"
                    "check against the stored file fails `Writer.Write` or `Writer.Close` on the\n"
                    "returned `Writer`."
                ),
            ),
            (
                (
                    "Supplying a map, including an empty one, requires\n"
                    "[`crate::Capability::write_with_user_metadata`]. The write returns\n"
                    "[`crate::ErrorKind::Unsupported`] when the operator lacks this capability."
                ),
                (
                    "A non-NULL array with a positive `len` requires\n"
                    "[`crate::Capability::write_with_user_metadata`], even if all pairs are skipped.\n"
                    "The write returns [`crate::ErrorKind::Unsupported`] when the operator lacks\n"
                    "this capability."
                ),
                (
                    "A nonempty map requires [`crate::Capability::write_with_user_metadata`].\n"
                    "The write returns [`crate::ErrorKind::Unsupported`] when the operator lacks\n"
                    "this capability."
                ),
            ),
            (
                (
                    "A later stat returns this metadata when the service exposes user metadata.\n"
                    "[`crate::Reader::metadata`] may omit it, for example on `fs`."
                ),
                (
                    "When the service exposes user metadata, `opendal_metadata_get_user_metadata()`\n"
                    "on the result of a later `opendal_operator_stat()` returns it."
                ),
                (
                    "When the service exposes user metadata, `Metadata.UserMetadata` on the\n"
                    "result of a later `Operator.Stat` returns it."
                ),
            ),
            (
                "A subsequent stat can retrieve the stored value with [`Metadata::content_language`].",
                (
                    "Use `opendal_metadata_content_language()` on the result of a later\n"
                    "`opendal_operator_stat()` to retrieve the stored value."
                ),
                (
                    "Use `Metadata.ContentLanguage` on the result of a later `Operator.Stat`\n"
                    "to retrieve the stored value."
                ),
            ),
            (
                (
                    "[`crate::Operator::write_with`] and [`crate::Operator::write_options`]\n"
                    "without `chunk` pass the whole buffer to the service writer as one\n"
                    "write. A service that splits the buffer internally, such as `fs` with\n"
                    "`direct_io` on Linux, can write the parts concurrently."
                ),
                (
                    "`opendal_operator_write_with()` without `chunk` passes the whole buffer to the\n"
                    "service writer as one write. A service that splits the buffer internally, such\n"
                    "as `fs` with `direct_io` on Linux, can write the parts concurrently."
                ),
                (
                    "`Operator.WriteWith` without `chunk` passes the whole buffer to the service\n"
                    "writer as one write. A service that splits the buffer internally, such as\n"
                    "`fs` with `direct_io` on Linux, can write the parts concurrently."
                ),
            ),
        ],
    ),
    OptionsSpec(
        core="CopyOptions",
        fields=[
            ("if_not_exists", "bool", "ifNotExists"),
            ("if_match", "string", "ifMatch"),
            ("if_none_match", "string", "ifNoneMatch"),
            ("if_version_match", "string", "ifVersionMatch"),
            ("if_version_not_match", "string", "ifVersionNotMatch"),
            ("if_not_changed", "metadata", "metadata"),
            ("source_version", "string", "sourceVersion"),
            ("source_content_length_hint", "optional_u64", "length"),
            ("content_type", "string", "contentType"),
            ("content_language", "string", "contentLanguage"),
            ("content_disposition", "string", "contentDisposition"),
            ("content_encoding", "string", "contentEncoding"),
            ("cache_control", "string", "cacheControl"),
            ("user_metadata", "metadata_pairs", "userMetadata"),
            ("concurrent", "usize", "concurrent"),
            ("chunk", "optional_usize", "chunk"),
            ("replace_metadata", "bool", "replaceMetadata"),
        ],
        rewrites=[
            (
                (
                    "the value to plan copied ranges and to construct the returned metadata.\n"
                    "An incorrect value can therefore cause incomplete copy planning, failed\n"
                    "requests, or incorrect result metadata.\n"
                    "\n"
                    "A service can ignore this value when its copy operation already reports\n"
                    "an authoritative copied size."
                ),
                (
                    "the value to plan copied ranges. An incorrect value can therefore cause\n"
                    "incomplete copy planning or failed requests. For example, on `s3` with `chunk`\n"
                    "set, OpenDAL clamps `chunk` to `Capability::copy_multi_min_size` and\n"
                    "`Capability::copy_multi_max_size` to determine the effective part size.\n"
                    "OpenDAL plans multipart ranges from the hint when it is at least that size.\n"
                    "With a hint below the source length, the multipart copy can succeed with\n"
                    "only that many bytes at the destination. A hint above the source length\n"
                    "fails the multipart copy. With a hint below the effective part size, `s3`\n"
                    "attempts a whole-object copy in one request. The `fs` service ignores the hint."
                ),
                (
                    "the value to plan copied ranges. An incorrect value can therefore cause\n"
                    "incomplete copy planning or failed requests. For example, on `s3` with `chunk`\n"
                    "set, OpenDAL clamps `chunk` to `Capability::copy_multi_min_size` and\n"
                    "`Capability::copy_multi_max_size` to determine the effective part size.\n"
                    "OpenDAL plans multipart ranges from the hint when it is at least that size.\n"
                    "With a hint below the source length, the multipart copy can succeed with\n"
                    "only that many bytes at the destination. A hint above the source length\n"
                    "fails the multipart copy. With a hint below the effective part size, `s3`\n"
                    "attempts a whole-object copy in one request. The `fs` service ignores the hint."
                ),
            ),
            (
                "Sets concurrent copy operations for this copier.",
                (
                    "Sets concurrent copy operations for `opendal_operator_copy_with()` and for\n"
                    "the copier from `opendal_operator_copier_with()`."
                ),
                (
                    "Sets concurrent copy operations for `Operator.CopyWith` and for the `Copier`\n"
                    "from `Operator.CopierWith`."
                ),
            ),
        ],
    ),
    OptionsSpec(
        core="RenameOptions",
        fields=[("if_not_exists", "bool", "ifNotExists")],
    ),
    OptionsSpec(
        core="RestoreOptions",
        fields=[
            ("version", "string", "version"),
            ("if_not_exists", "bool", "ifNotExists"),
        ],
    ),
]


def pascal(name: str) -> str:
    return "".join(word[:1].upper() + word[1:] for word in name.split("_"))


def lower_first(name: str) -> str:
    return name[:1].lower() + name[1:]


PERFORMANCE_GUIDE = "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance) for more details."


def error_codes(error_rs, error_go):
    def block(source, start, end):
        body, sep, _ = source.partition(start)[2].partition(end)
        return [s for line in body.splitlines() if sep and (s := line.strip()) and not s.startswith("//")]

    variants = [line.rstrip(",") for line in block(error_rs, "pub enum opendal_code {", "}")]
    constants = [line.split()[0] for line in block(error_go, "const (", ")")]
    if not variants or len(variants) != len(constants):
        raise ValueError(
            f"opendal_code has {len(variants)} variants but Go ErrorCode has {len(constants)} constants"
        )
    by_code = dict(zip(variants, constants, strict=True))
    codes = {}
    for line in error_rs.splitlines():
        kind, sep, code = line.strip().partition(" => opendal_code::")
        if not sep or not kind.startswith("core::ErrorKind::"):
            continue
        kind = kind.removeprefix("core::ErrorKind::")
        code = code.rstrip(",")
        if code not in by_code:
            raise ValueError(f"opendal_code has no variant {code}")
        codes[kind] = (code, by_code[code])
    if "Unsupported" not in codes:
        raise ValueError("bindings/c/src/error.rs maps no core ErrorKind to opendal_code")
    return codes


def wrap(value):
    words = []
    for word in value.split(" "):
        if words and words[-1].count("`") % 2:
            words[-1] += " " + word
        else:
            words.append(word)
    lines = [""]
    for word in words:
        if lines[-1] and len((lines[-1] + " " + word).encode()) > 80:
            lines.append("")
        lines[-1] += (" " if lines[-1] else "") + word
    return lines


@dataclass
class Docs:
    capabilities: dict[str, bool]
    codes: dict[str, tuple[str, str]]

    def binding_doc(self, lines, spec, lang):
        if not lines:
            return []
        go = lang == "Go"
        prefix = spec.core.removesuffix("Options")
        fields = {name for name, _, _ in spec.fields}

        def rewrite(code):
            name = code.removeprefix(spec.core + "::").removeprefix("Self::")
            if name in fields:
                if go and spec.core in GO_STRUCT_OPTIONS:
                    return spec.core + "." + pascal(name)
                return prefix + "With" + pascal(name) if go else name
            path = code.removeprefix("crate::")
            kind = path.removeprefix("ErrorKind::")
            if kind in self.codes and not go:
                return self.codes[kind][0]
            name = path.removeprefix("Capability::")
            if name != path and name in self.capabilities:
                if go:
                    return "Capability." + pascal(name)
                return (
                    "OPENDAL_CAP_" + name.upper() if self.capabilities[name] else "opendal_capability." + name
                )

        value = "\n\n".join(
            p for p in "\n".join(lines).split("\n\n") if p.replace("\n", " ") != PERFORMANCE_GUIDE
        )
        for source, c_text, go_text in spec.rewrites:
            value = value.replace(source, go_text if go else c_text)
        value = value.replace(
            "`Some(0)` has the same behavior as `None`", "`0` has the same behavior as leaving it unset"
        )
        result = []
        indent = 0
        for raw in value.split("\n"):
            line = rustdoc.rewrite_code_spans(raw, rewrite)
            if go:
                if line.startswith("##"):
                    line = "# " + line.lstrip("#").lstrip()
                for kind, (_, code) in self.codes.items():
                    for span in (f"crate::ErrorKind::{kind}", f"ErrorKind::{kind}", kind):
                        line = line.replace(f"`{span}`", f"an `*Error` whose `Code()` is `{code}`")
            parts = [line]
            if not go and len(line.encode()) > 97:
                parts = wrap(line.lstrip())
                parts[0] = line[: len(line) - len(line.lstrip())] + parts[0]
            for part in parts:
                body = part.lstrip()
                padding = len(part) - len(body)
                if not part:
                    indent = 0
                elif body.startswith("- ") or (padding and body.startswith("* ")):
                    indent = 4 if go else padding + 2
                    if go:
                        part = "  - " + body[2:]
                elif indent:
                    part = " " * indent + part
                result.append(part)
        return result

    def struct_doc(self, lines, spec, lang):
        doc = self.binding_doc(lines, spec, lang)
        if spec.binding_note:
            note = self.binding_doc([spec.binding_note.replace("{binding}", lang)], spec, lang)
            end = doc.index("") if "" in doc else len(doc)
            doc[end:end] = ["", *wrap(" ".join(note))]
        return doc


# Core type, C setter argument, Go argument, stored Go value, FFI argument.
TYPES = {
    "bool": (OptionKind.BOOL, "bool", "bool", "bool", "bool"),
    "usize_zero_unset": (OptionKind.OPTION_USIZE, "usize", "uint", "uint", "uint"),
    "usize": (OptionKind.USIZE, "usize", "uint", "uint", "uint"),
    "optional_usize": (OptionKind.OPTION_USIZE, "usize", "uint", "uint", "uint"),
    "string": (OptionKind.OPTION_STRING, "*const c_char", "string", "*string", ""),
    "millis": (OptionKind.OPTION_TIMESTAMP, "i64", "time.Time", "*time.Time", "int64"),
    "duration_nanos": (OptionKind.OPTION_DURATION, "u64", "time.Duration", "*time.Duration", "uint64"),
    "optional_u64": (OptionKind.OPTION_U64, "u64", "uint64", "*uint64", "uint64"),
    "metadata_pairs": (OptionKind.OPTION_STRING_MAP, "", "map[string]string", "map[string]string", ""),
    "metadata": (
        OptionKind.OPTION_METADATA,
        "*const opendal_metadata",
        "*Metadata",
        "*Metadata",
        "*opendalMetadata",
    ),
    "range": (OptionKind.BYTES_RANGE, "", "", "", ""),
}


def notes(representation, core, param):
    c_note = go_note = ""
    c_param = "The value to set."
    match representation:
        case "usize_zero_unset" | "usize" | "optional_usize":
            if representation == "usize_zero_unset":
                c_param += " A value of 0 clears the option."
            elif representation == "usize":
                c_param += " The default is 0."
            go_note = "A value of 0 leaves it unset."
        case "string":
            c_note = "The setter copies the string before returning. An empty string is an explicit value."
            c_param = "A readable NUL-terminated UTF-8 string, or NULL to clear."
            if core not in GO_STRUCT_OPTIONS:
                go_note = "An empty string is an explicit value. Omit this option to leave it unset."
        case "optional_u64" if core == "CopyOptions":
            go_note = "A nil pointer omits the hint. A pointer to zero asserts an empty source."
        case "millis":
            c_note = "An out-of-range value fails the operation with `OPENDAL_CONFIG_INVALID`."
            c_param = "Milliseconds since the Unix epoch."
            go_note = f"Go passes `{param}.UnixMilli()`. A time out of range fails the operation with an `*Error` whose `Code()` is `CodeConfigInvalid`."
        case "duration_nanos":
            c_param = "Lifetime in nanoseconds. Zero is an explicit value."
            go_note = "Go passes the duration in nanoseconds, including zero. A negative duration fails the operation with an `*Error` whose `Code()` is `CodeConfigInvalid`."
        case "metadata":
            c_note = "The setter copies the metadata before returning. The caller retains ownership."
            c_param = "A valid `opendal_metadata` for the duration of the call, or NULL to clear."
            if core in GO_STRUCT_OPTIONS:
                go_note = "A nil value leaves the condition unset."
            else:
                go_note = "Pass nil to clear an earlier condition set by this option."
        case "metadata_pairs":
            c_note = "The setter copies the array and its strings before returning. It skips pairs with a NULL key or value and keeps the last value for a duplicate key."
            if core == "CopyOptions":
                go_note = (
                    "A nil map leaves the option unset. Pass `map[string]string{}` for an explicit empty set."
                )
            else:
                go_note = "A nil or empty map leaves metadata unset for this operation."
    return c_param, c_note, go_note


def range_docs(spec, docs, opts, option):
    if not {"offset", "length"} <= spec.docs.keys():
        raise ValueError(f"core {spec.core} range needs docs for offset and length")
    offset = "@param offset The byte offset to read from."
    length = "@param length The number of bytes to read."
    c_offset = docs.binding_doc(spec.docs["offset"], spec, "C")
    go_offset = docs.binding_doc(spec.docs["offset"], spec, "Go")
    suffix = [
        "If the file is shorter, the read returns the whole file. A length of zero",
        "returns an empty buffer after option and capability validation without",
        "accessing storage. The last range setting wins. A read limit applies from",
        "the start of the selected suffix.",
    ]
    return {
        "setter_doc": [
            "\\brief Set the range to `length` bytes from `offset`.",
            "",
            *c_offset,
            "",
            *docs.binding_doc(spec.docs["length"], spec, "C"),
            "",
            opts,
            offset,
            length,
        ],
        "range_from_setter_doc": [
            "\\brief Set the range to start at `offset` and continue to the end of the file.",
            "",
            *c_offset,
            "",
            opts,
            offset,
        ],
        "range_suffix_setter_doc": [
            "\\brief Read the last `length` bytes of the file.",
            "",
            *suffix,
            "",
            opts,
            length,
        ],
        "go_doc": [
            f"{option} sets the range option to length bytes from offset.",
            "",
            *go_offset,
            "",
            *docs.binding_doc(spec.docs["length"], spec, "Go"),
        ],
        "range_from_go_doc": [
            f"{option}From sets the range option to start at offset and",
            "continue to the end of the file.",
            "",
            *go_offset,
        ],
        "range_suffix_go_doc": [f"{option}Suffix reads the last length bytes of the file.", "", *suffix],
    }


def write_checksum(core, spec, docs, opts):
    if [f.name for f in core.unmirrored] != ["checksum"]:
        raise ValueError("review unmirrored WriteOptions fields for C and Go")
    if dict(checksum.WRITE_CHECKSUMS) != {
        "Any": checksum.WriteChecksumForm.NAME,
        "Fast": checksum.WriteChecksumForm.DEFERRED,
        "Algo": checksum.WriteChecksumForm.ALGORITHM,
        "Expected": checksum.WriteChecksumForm.DIGEST,
    }:
        raise ValueError("review write checksum intents for C and Go")
    lines = "\n".join(core.unmirrored[0].doc)
    lines = (
        lines.replace(
            "[`WriteChecksum::Any`] and [`WriteChecksum::Fast`] allow verification",
            'The name `"any"` allows verification',
        )
        .replace("[`WriteChecksum::Algo`]", "An algorithm name")
        .replace("[`WriteChecksum::Expected`]", "an expected digest")
        .replace("[`Metadata::checksum`]", "checksum")
        .replace("`Algo` and `Expected`", "named algorithms and expected digests")
    )
    lines = lines.replace(
        "A writer with a checksum reads every copied range from the source and\n"
        "uploads it again when using [`crate::Writer::copy_from`]. Each copied\n"
        "byte costs download and upload bandwidth.\n\n",
        "",
    ).replace("a non-temporary [`crate::ErrorKind::Unexpected`]", "[`crate::ErrorKind::Unexpected`]")
    lines = (
        lines.replace(
            "returns a\nnon-temporary [`crate::ErrorKind::Unexpected`]",
            "returns\n[`crate::ErrorKind::Unexpected`]",
        )
        .replace("`Unexpected` alone", "The error alone")
        .splitlines()
    )
    algorithms = ", ".join(name for name, _ in checksum.CHECKSUM_ALGORITHMS)
    return {
        "name": "checksum",
        "repr": "checksum",
        "go_field": "Checksum",
        "go_field_type": "*WriteChecksum",
        "go_ffi": "cWriteOptionsSetChecksum",
        "go_doc": docs.binding_doc(lines, spec, "Go"),
        "setter_doc": [
            "\\brief Set the checksum intent.",
            "",
            *docs.binding_doc(lines, spec, "C"),
            "",
            *wrap("The setter copies its inputs. Invalid arguments leave the previous intent unchanged."),
            "",
            opts,
            *wrap(f"@param algorithm A NUL-terminated name (any, {algorithms}), or NULL to clear."),
            *wrap(
                "@param digest Raw expected bytes, or NULL to request verification without a known digest. "
                "Use NULL with any or when clearing."
            ),
            "@param len Digest length in bytes, zero for NULL.",
            *wrap(
                "@return NULL on success, otherwise an OPENDAL_CONFIG_INVALID error to release "
                "with opendal_error_free()."
            ),
        ],
    }


def options_model(core, spec, docs):
    prefix = spec.core.removesuffix("Options")
    base = re.sub(r"(?<!^)([A-Z])", r"_\1", prefix).lower()
    c_name = f"opendal_{base}_options"
    opts = f"@param opts The {c_name} to modify, or NULL for a no-op."
    released = {name for name, _, _ in spec.fields}
    if any(rep == "range" for _, rep, _ in spec.fields):
        released.update(("offset", "length"))
    for key in spec.docs:
        if key not in released:
            raise ValueError(f"{spec.core} has a doc for {key}, which it does not release")
    parsed = {f.name: f for f in core.fields}
    rendered = ["\n".join(core.doc)]
    fields = []
    public_fields = spec.core in GO_STRUCT_OPTIONS
    go_struct = []
    for name, rep, param in spec.fields:
        if spec.binding_note and f"`{name}`" not in spec.binding_note:
            raise ValueError(f"the binding note of {spec.core} does not name its field {name}")
        if name not in parsed:
            raise ValueError(f"core {spec.core} is missing released C field {name}")
        kind, c_type, go_type, stored, ffi = TYPES[rep]
        if parsed[name].kind != kind:
            raise ValueError(
                f"core {spec.core} field {name} has kind {parsed[name].kind}; its released C setter needs {kind}"
            )
        method = pascal(name)
        option = f"{prefix}With{method}"
        item = {"name": name, "repr": rep, "go_option": option, "go_ffi": f"c{prefix}OptionsSet{method}"}
        fields.append(item)
        if rep == "range":
            if name != "range":
                raise ValueError(f"core {spec.core} field {name} cannot be a C range")
            item.update(range_docs(spec, docs, opts, option))
            go_struct.extend(
                [
                    ("hasRangeOffset", "bool"),
                    ("hasRangeLength", "bool"),
                    ("rangeOffset", "uint64"),
                    ("rangeLength", "uint64"),
                ]
            )
            continue
        if name not in spec.docs:
            rendered.append("\n".join(parsed[name].doc))
        lines = spec.docs.get(name, parsed[name].doc)
        c_param, c_note, go_note = notes(rep, spec.core, param)
        setter = [f"\\brief Set `{name}`.", "", *docs.binding_doc(lines, spec, "C")]
        go_doc = docs.binding_doc(lines, spec, "Go")
        if public_fields:
            go_field = method
        else:
            go_doc[:0] = [f"{option} sets the {name} option.", ""]
            go_field = lower_first(method)
            go_struct.append((go_field, stored))
        if c_note:
            setter.extend(["", *wrap(c_note)])
        if go_note:
            go_doc.extend(["", *wrap(go_note)])
        setter.extend(["", opts])
        if rep == "metadata_pairs":
            setter.append("@param pairs Pairs with nul-terminated UTF-8 strings. NULL clears the option.")
            setter.append(
                "@param len The number of pairs. With non-NULL pairs, 0 sets an empty map."
                if spec.core == "CopyOptions"
                else "@param len The number of pairs. A value of 0 clears the option."
            )
        else:
            setter.append(f"@param {name} {c_param}")
        item.update(
            c_param_type=c_type,
            setter_doc=setter,
            go_doc=go_doc,
            go_param=param,
            go_param_type=go_type,
            go_field=go_field,
            go_field_type=stored,
            go_ffi_type=ffi,
        )

    if spec.core == "WriteOptions":
        fields.append(write_checksum(core, spec, docs, opts))
    for source, _, _ in spec.rewrites:
        if not any(source in doc for doc in rendered):
            raise ValueError(
                f"core {spec.core} docs no longer contain {source!r}; review its C and Go rewrite"
            )
    c_doc = docs.struct_doc(core.doc, spec, "C")
    if c_doc:
        c_doc[0] = "\\brief " + c_doc[0]
    c_doc.extend(
        [
            "",
            *wrap(
                f"Allocate with `{c_name}_new()` and release with `{c_name}_free()`. "
                "Pass NULL to an operation to use its default options. The handle can be reused "
                "across operations. Keep it valid and unchanged until each call using it returns."
            ),
            "",
            f"@see opendal_operator_{base}_with",
            f"@see {c_name}_new",
            f"@see {c_name}_free",
        ]
    )
    new_doc = [
        f"\\brief Allocate an opaque {c_name} handle with default options.",
        "",
        f"@return A handle to release with {c_name}_free().",
    ]
    free_doc = [
        f"\\brief Release a {c_name} handle.",
        "",
        f"@param opts A handle returned by {c_name}_new(), or NULL.",
    ]
    comments = [c_doc, new_doc, free_doc]
    for item in fields:
        setter = f"@see {c_name}_set_{item['name']}"
        c_doc.append(setter)
        comments.append(item["setter_doc"])
        if item["repr"] == "range":
            c_doc.extend([setter + "_from", setter + "_suffix"])
            comments.extend([item["range_from_setter_doc"], item["range_suffix_setter_doc"]])
    for comment in comments:
        for line in comment:
            if "*/" in line or "/*" in line:
                raise ValueError(f"{c_name} doc line would break a C comment: {line}")
    go_doc = docs.struct_doc(core.doc, spec, "Go")
    if not go_doc:
        raise ValueError(f"missing Go options summary for {spec.core}")
    if public_fields:
        go_doc[0] = f"{spec.core} configures {GO_STRUCT_OPTIONS[spec.core]}."
        if any(f["repr"] == "string" for f in fields):
            go_doc[1:1] = ["", "A nil string pointer omits the option. An empty string is an explicit value."]
    else:
        go_doc[0] = f"With{prefix}Fn is a functional option for " + go_doc[0].removeprefix("Options for ")
    width = max((len(key) for key, _ in go_struct), default=0)
    return {
        "core": spec.core,
        "c_name": c_name,
        "c_doc": c_doc,
        "new_doc": new_doc,
        "free_doc": free_doc,
        "fallible": any(f["repr"] == "millis" for f in fields),
        "go_prefix": prefix,
        "go_public_fields": public_fields,
        "go_doc": go_doc,
        "go_type": spec.core if public_fields else lower_first(prefix) + "Options",
        "go_struct": [f"{key:<{width}} {ty}" for key, ty in go_struct],
        "fields": fields,
    }


def render_context(parsed, capabilities):
    docs = Docs(
        {e.name: e.as_field().is_bool for e in capabilities},
        error_codes(
            Path("bindings/c/src/error.rs").read_text(encoding="utf-8"),
            Path("bindings/go/error.go").read_text(encoding="utf-8"),
        ),
    )
    models = []
    for spec in RELEASED_OPTIONS:
        if spec.core not in parsed:
            raise ValueError(f"core options are missing {spec.core}, which C releases")
        models.append(options_model(parsed[spec.core], spec, docs))
    fields = [f for model in models for f in model["fields"]]
    reps = {f["repr"] for f in fields}
    imports = []
    if reps & {"string", "metadata_pairs"}:
        imports.append("runtime")
    if reps & {"millis", "duration_nanos"}:
        imports.append("time")
    width = max(
        (len(f["go_ffi"]) + (len("Suffix") if f["repr"] == "range" else 0) for f in fields), default=0
    )
    return {
        "options": models,
        "algorithms": checksum.CHECKSUM_ALGORITHMS,
        "go_ffi_width": width,
        "uses_metadata_pairs": "metadata_pairs" in reps,
        "uses_optional_timestamp": "millis" in reps,
        "uses_bytes_range": "range" in reps,
        "uses_metadata": "metadata" in reps,
        "go_imports": imports,
    }
