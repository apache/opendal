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

"""Generate the C++ headers, cxx bridge and converters."""

import re
from dataclasses import dataclass, field
from itertools import chain, dropwhile
from pathlib import Path

from . import capability, checksum, core_options, metadata, rustdoc
from .checksum import WriteChecksumForm
from .core_options import OptionKind
from .metadata import MetadataKind
from .output import TYPES, Output, templates

# C++ aggregate initialization depends on member order, even if core reorders its fields.
FROZEN_PUBLIC_ORDER = (
    "stat",
    "stat_with_if_match",
    "stat_with_if_none_match",
    "read",
    "read_with_if_match",
    "read_with_if_none_match",
    "write",
    "write_can_multi",
    "write_can_empty",
    "write_can_append",
    "write_multi_max_size",
    "write_multi_min_size",
    "write_total_max_size",
    "create_dir",
    "delete",
    "copy",
    "rename",
    "list",
    "list_with_start_after",
    "list_with_recursive",
    "presign",
    "presign_read",
    "presign_stat",
    "presign_write",
    "stat_with_if_version_match",
    "stat_with_if_version_not_match",
    "stat_with_if_modified_since",
    "stat_with_if_unmodified_since",
    "stat_with_version",
    "read_with_if_version_match",
    "read_with_if_version_not_match",
    "read_with_if_modified_since",
    "read_with_if_unmodified_since",
    "read_with_version",
    "read_with_suffix",
    "write_can_copy_from",
    "write_with_if_match",
    "write_with_if_none_match",
    "write_with_if_version_match",
    "write_with_if_version_not_match",
    "write_with_if_not_exists",
    "write_with_user_metadata",
    "write_with_expires",
    "write_with_checksum",
    "delete_with_version",
    "delete_with_recursive",
    "delete_with_if_match",
    "delete_with_if_none_match",
    "delete_with_if_version_match",
    "delete_with_if_version_not_match",
    "delete_max_size",
    "copy_with_if_not_exists",
    "copy_with_if_match",
    "copy_with_if_none_match",
    "copy_with_if_version_match",
    "copy_with_if_version_not_match",
    "copy_with_source_version",
    "copy_with_user_metadata",
    "copy_with_replace_metadata",
    "copy_can_multi",
    "copy_multi_max_size",
    "copy_multi_min_size",
    "compose",
    "compose_with_user_metadata",
    "compose_with_if_match",
    "compose_with_if_none_match",
    "compose_with_if_version_match",
    "compose_with_if_version_not_match",
    "compose_with_if_not_exists",
    "compose_with_source_version",
    "compose_with_source_if_match",
    "restore",
    "restore_with_version",
    "restore_with_if_not_exists",
    "rename_with_if_not_exists",
    "list_with_versions",
    "list_with_deleted",
    "list_with_glob",
    "presign_delete",
)
METADATA_FROZEN_PUBLIC_ORDER = (
    "mode",
    "content_length",
    "cache_control",
    "content_disposition",
    "content_md5",
    "content_type",
    "content_encoding",
    "etag",
    "last_modified",
    "version",
    "is_current",
    "is_deleted",
    "content_language",
    "user_metadata",
    "checksum",
)
METADATA_HAND_WRITTEN_MEMBERS = 12


@dataclass
class OptionsSpec:
    name: str
    brief: str
    fields: list[tuple[str, OptionKind]]
    cpp_doc: list[str] = field(default_factory=list)
    cpp_member_docs: dict[str, list[str]] = field(default_factory=dict)
    cpp_rewrites: list[tuple[str, str]] = field(default_factory=list)


OPTIONS = [
    OptionsSpec(
        name="ListOptions",
        brief="Options for list and lister operations.",
        fields=[
            ("limit", OptionKind.OPTION_USIZE),
            ("start_after", OptionKind.OPTION_STRING),
            ("recursive", OptionKind.BOOL),
            ("versions", OptionKind.BOOL),
            ("deleted", OptionKind.BOOL),
            ("glob", OptionKind.OPTION_STRING),
        ],
        cpp_rewrites=[
            (
                (
                    "otherwise OpenDAL evaluates patterns client-side when "
                    "[`Fallbacks::glob_list`](crate::Fallbacks::glob_list) is enabled."
                ),
                "otherwise OpenDAL evaluates patterns client-side.",
            )
        ],
    ),
    OptionsSpec(
        name="StatOptions",
        brief="Options for stat operations.",
        fields=[
            ("version", OptionKind.OPTION_STRING),
            ("if_match", OptionKind.OPTION_STRING),
            ("if_none_match", OptionKind.OPTION_STRING),
            ("if_modified_since", OptionKind.OPTION_TIMESTAMP),
            ("if_unmodified_since", OptionKind.OPTION_TIMESTAMP),
            ("override_content_type", OptionKind.OPTION_STRING),
            ("override_cache_control", OptionKind.OPTION_STRING),
            ("override_content_disposition", OptionKind.OPTION_STRING),
        ],
    ),
    OptionsSpec(
        name="DeleteOptions",
        brief="Options for delete operations.",
        fields=[
            ("version", OptionKind.OPTION_STRING),
            ("recursive", OptionKind.BOOL),
            ("if_match", OptionKind.OPTION_STRING),
            ("if_none_match", OptionKind.OPTION_STRING),
            ("if_version_match", OptionKind.OPTION_STRING),
            ("if_version_not_match", OptionKind.OPTION_STRING),
            ("if_not_changed", OptionKind.OPTION_METADATA),
        ],
    ),
    OptionsSpec(
        name="ReadOptions",
        brief="Options for read operations.",
        fields=[
            ("range", OptionKind.BYTES_RANGE),
            ("version", OptionKind.OPTION_STRING),
            ("if_match", OptionKind.OPTION_STRING),
            ("if_none_match", OptionKind.OPTION_STRING),
            ("if_modified_since", OptionKind.OPTION_TIMESTAMP),
            ("if_unmodified_since", OptionKind.OPTION_TIMESTAMP),
            ("content_length_hint", OptionKind.OPTION_U64),
            ("concurrent", OptionKind.USIZE),
            ("chunk", OptionKind.OPTION_USIZE),
            ("override_content_type", OptionKind.OPTION_STRING),
            ("override_cache_control", OptionKind.OPTION_STRING),
            ("override_content_disposition", OptionKind.OPTION_STRING),
            ("limit", OptionKind.OPTION_U64),
            ("if_version_match", OptionKind.OPTION_STRING),
            ("if_version_not_match", OptionKind.OPTION_STRING),
        ],
        cpp_member_docs={
            "range": [
                "Read only this byte range of the file. For a file of `n` bytes:",
                "",
                "- `ReadRange::Full()`, the default, reads bytes `[0, n)`.",
                "- `ReadRange::Offset(1024)` reads bytes `[1024, n)`.",
                "- `ReadRange::Range(0, 1024)` reads bytes `[0, 1024)`.",
                "- `ReadRange::Suffix(1024)` reads the last `min(1024, n)` bytes.",
                "",
                "A `ReadRange::Range` whose `end` is not after `start` reads nothing. Otherwise,",
                "an `end` past the end of the file fails the read unless `limit` is set.",
            ]
        },
        cpp_rewrites=[
            (", including for presigned read requests.", "."),
            (
                "with a positive `chunk`, with `concurrent` greater than one, or when presigning a read",
                "with a positive `chunk` or with `concurrent` greater than one",
            ),
            (
                (
                    "[`crate::Writer::copy_from_options`] copies at most the same number of "
                    "bytes from the start of the selected range."
                ),
                "",
            ),
        ],
    ),
    OptionsSpec(
        name="ReaderOptions",
        brief="Options for creating readers.",
        fields=[
            ("version", OptionKind.OPTION_STRING),
            ("if_match", OptionKind.OPTION_STRING),
            ("if_none_match", OptionKind.OPTION_STRING),
            ("if_modified_since", OptionKind.OPTION_TIMESTAMP),
            ("if_unmodified_since", OptionKind.OPTION_TIMESTAMP),
            ("content_length_hint", OptionKind.OPTION_U64),
            ("concurrent", OptionKind.USIZE),
            ("chunk", OptionKind.OPTION_USIZE),
            ("prefetch", OptionKind.USIZE),
            ("if_version_match", OptionKind.OPTION_STRING),
            ("if_version_not_match", OptionKind.OPTION_STRING),
        ],
        cpp_member_docs={
            "chunk": [
                "Set the chunk size in bytes. An omitted value or `0` reads the selected range in a single request.",
                "",
                "`opendal::Reader::Read` and `opendal::Reader::ReadAt` read a range with an end, so a positive `chunk` does not make them stat the file.",
            ]
        },
        cpp_rewrites=[
            (
                "Creating the reader checks the options and capabilities without accessing storage.",
                (
                    "Unless `content_length_hint` is set, `opendal::Operator::GetReader` "
                    "first stats the file to learn its length. That stat carries `version` "
                    "and the conditions, so a missing file or a failed condition fails "
                    "`GetReader`, and each of them also needs its stat capability, such as "
                    "[`crate::Capability::stat_with_if_modified_since`] for "
                    "`if_modified_since`; otherwise `GetReader` fails with "
                    "[`crate::ErrorKind::Unsupported`]. With `content_length_hint` set, "
                    "`GetReader` checks the options and capabilities without accessing "
                    "storage, so a missing file or a failed condition surfaces when a read "
                    "from the reader reaches storage."
                ),
            ),
            (
                "Check [`crate::Capability::read_with_version`] before using this option.",
                (
                    "Check [`crate::Capability::read_with_version`] before using this option, "
                    "and also [`crate::Capability::stat_with_version`] unless "
                    "`content_length_hint` is set."
                ),
            ),
            (
                "[`crate::Capability::read_with_if_match`].",
                (
                    "[`crate::Capability::read_with_if_match`], or, unless "
                    "`content_length_hint` is set, [`crate::Capability::stat_with_if_match`]."
                ),
            ),
            (
                "[`crate::Capability::read_with_if_none_match`].",
                (
                    "[`crate::Capability::read_with_if_none_match`], or, unless "
                    "`content_length_hint` is set, "
                    "[`crate::Capability::stat_with_if_none_match`]."
                ),
            ),
            (
                "[`crate::Capability::read_with_if_version_match`].",
                (
                    "[`crate::Capability::read_with_if_version_match`], or, unless "
                    "`content_length_hint` is set, "
                    "[`crate::Capability::stat_with_if_version_match`]."
                ),
            ),
            (
                "[`crate::Capability::read_with_if_version_not_match`].",
                (
                    "[`crate::Capability::read_with_if_version_not_match`], or, unless "
                    "`content_length_hint` is set, "
                    "[`crate::Capability::stat_with_if_version_not_match`]."
                ),
            ),
            (
                "[`crate::Capability::read_with_if_modified_since`].",
                (
                    "[`crate::Capability::read_with_if_modified_since`], or, unless "
                    "`content_length_hint` is set, "
                    "[`crate::Capability::stat_with_if_modified_since`]."
                ),
            ),
            (
                "[`crate::Capability::read_with_if_unmodified_since`].",
                (
                    "[`crate::Capability::read_with_if_unmodified_since`], or, unless "
                    "`content_length_hint` is set, "
                    "[`crate::Capability::stat_with_if_unmodified_since`]."
                ),
            ),
            (
                "It must not be used as an object identity or consistency condition.",
                (
                    "It must not be used as an object identity or consistency condition. "
                    "When it is set, `opendal::Operator::GetReader` does not stat the file, "
                    "and `opendal::Reader::Read` and `opendal::Reader::Seek` take this value "
                    "as the file length: `Read` returns 0 once the position reaches it, "
                    "without accessing storage, and seeking relative to the end starts "
                    "there. With a value larger than the file, a `Read` that reaches past "
                    "the end of the file fails. `opendal::Reader::ReadAt` ignores this value "
                    "and reads the range it is given."
                ),
            ),
            (
                (
                    "Without `chunk`, only [`crate::Reader::fetch`] reads concurrently, with "
                    "one request per merged range."
                ),
                "Without `chunk`, OpenDAL does not read concurrently.",
            ),
        ],
    ),
    OptionsSpec(
        name="WriteOptions",
        brief="Options for write and writer operations.",
        fields=[
            ("append", OptionKind.BOOL),
            ("cache_control", OptionKind.OPTION_STRING),
            ("content_type", OptionKind.OPTION_STRING),
            ("content_disposition", OptionKind.OPTION_STRING),
            ("content_encoding", OptionKind.OPTION_STRING),
            ("user_metadata", OptionKind.OPTION_STRING_MAP),
            ("if_match", OptionKind.OPTION_STRING),
            ("if_none_match", OptionKind.OPTION_STRING),
            ("if_not_exists", OptionKind.BOOL),
            ("concurrent", OptionKind.USIZE),
            ("chunk", OptionKind.OPTION_USIZE),
            ("content_language", OptionKind.OPTION_STRING),
        ],
        cpp_rewrites=[
            (
                (
                    "Creating a writer does not access storage, so depending on the service, "
                    "a check against the stored file fails while writing or when closing the "
                    "writer. Combining `if_not_changed` with a conflicting `if_match` or "
                    "`if_version_match` fails before the writer exists, without accessing "
                    "storage."
                ),
                (
                    "`opendal::Operator::GetWriter` does not access storage, so depending on "
                    "the service, a check against the stored file fails the returned "
                    "writer's `opendal::Writer::Write` or `opendal::Writer::Close`."
                ),
            ),
            (
                (
                    "[`crate::Operator::write_with`] and [`crate::Operator::write_options`] "
                    "without `chunk` pass the whole buffer to the service writer as one write."
                ),
                (
                    "`opendal::Operator::Write` without `chunk` passes the whole buffer to the "
                    "service writer as one write."
                ),
            ),
            (
                (
                    "[`WriteChecksum::Any`] and [`WriteChecksum::Fast`] allow verification "
                    "at the part or block level. [`WriteChecksum::Algo`] and "
                    "[`WriteChecksum::Expected`] require full-file verification before "
                    "commit. The write result's [`Metadata::checksum`] carries a verified "
                    "full-file checksum when the service produces one."
                ),
                (
                    "`opendal::WriteChecksum::Any()` allows verification at the part or block "
                    "level. `opendal::WriteChecksum::Algorithm()` and "
                    "`opendal::WriteChecksum::Expected()` require full-file verification "
                    "before commit."
                ),
            ),
            (
                (
                    "A writer with a checksum reads every copied range from the source and "
                    "uploads it again when using [`crate::Writer::copy_from`]. Each copied "
                    "byte costs download and upload bandwidth."
                ),
                "",
            ),
            (
                "Append always rejects `Algo` and `Expected`. An expected digest of the wrong length returns",
                (
                    "Append always rejects `opendal::WriteChecksum::Algorithm()` and "
                    "`opendal::WriteChecksum::Expected()`. An unknown algorithm name or "
                    "an expected digest of the wrong length returns"
                ),
            ),
            (
                "A subsequent stat can retrieve the stored value with [`Metadata::content_language`].",
                (
                    "Call `opendal::Operator::Stat` and read `opendal::Metadata::ContentLanguage()` "
                    "to retrieve the stored value."
                ),
            ),
        ],
    ),
    OptionsSpec(
        name="CopyOptions",
        brief="Options for copy operations.",
        fields=[
            ("if_not_exists", OptionKind.BOOL),
            ("if_match", OptionKind.OPTION_STRING),
            ("source_version", OptionKind.OPTION_STRING),
            ("source_content_length_hint", OptionKind.OPTION_U64),
            ("concurrent", OptionKind.USIZE),
            ("chunk", OptionKind.OPTION_USIZE),
            ("replace_metadata", OptionKind.BOOL),
            ("user_metadata", OptionKind.OPTION_STRING_MAP),
            ("content_type", OptionKind.OPTION_STRING),
            ("content_language", OptionKind.OPTION_STRING),
            ("content_disposition", OptionKind.OPTION_STRING),
            ("content_encoding", OptionKind.OPTION_STRING),
            ("cache_control", OptionKind.OPTION_STRING),
            ("if_none_match", OptionKind.OPTION_STRING),
            ("if_version_match", OptionKind.OPTION_STRING),
            ("if_version_not_match", OptionKind.OPTION_STRING),
            ("if_not_changed", OptionKind.OPTION_METADATA),
        ],
        cpp_rewrites=[
            (
                (
                    "It can use the value to plan copied ranges and to construct the returned "
                    "metadata. An incorrect value can therefore cause incomplete copy planning, "
                    "failed requests, or incorrect result metadata."
                ),
                (
                    "It can use the value to plan copied ranges. An incorrect value can "
                    "therefore cause incomplete copy planning or failed requests."
                ),
            ),
            (
                (
                    "A service can ignore this value when its copy operation already reports an "
                    "authoritative copied size."
                ),
                "",
            ),
            (
                "Sets concurrent copy operations for this copier.",
                "Sets concurrent copy operations for `opendal::Operator::Copy`.",
            ),
        ],
    ),
    OptionsSpec(
        name="RenameOptions",
        brief="Options for rename operations.",
        fields=[("if_not_exists", OptionKind.BOOL)],
    ),
    OptionsSpec(
        name="DeleterOptions",
        brief="Options for creating deleters.",
        fields=[("concurrent", OptionKind.USIZE)],
    ),
    OptionsSpec(
        name="RestoreOptions",
        brief="Options for restore operations.",
        fields=[("version", OptionKind.OPTION_STRING), ("if_not_exists", OptionKind.BOOL)],
    ),
    OptionsSpec(
        name="ComposeSourceOptions",
        brief="Options for one complete source object in a composition.",
        fields=[
            ("version", OptionKind.OPTION_STRING),
            ("if_match", OptionKind.OPTION_STRING),
            ("if_not_changed", OptionKind.OPTION_METADATA),
        ],
    ),
    OptionsSpec(
        name="ComposeOptions",
        brief="Options for compose operations.",
        fields=[
            ("cache_control", OptionKind.OPTION_STRING),
            ("content_type", OptionKind.OPTION_STRING),
            ("content_disposition", OptionKind.OPTION_STRING),
            ("content_encoding", OptionKind.OPTION_STRING),
            ("user_metadata", OptionKind.OPTION_STRING_MAP),
            ("if_match", OptionKind.OPTION_STRING),
            ("if_none_match", OptionKind.OPTION_STRING),
            ("if_version_match", OptionKind.OPTION_STRING),
            ("if_version_not_match", OptionKind.OPTION_STRING),
            ("if_not_exists", OptionKind.BOOL),
            ("if_not_changed", OptionKind.OPTION_METADATA),
            ("concurrent", OptionKind.USIZE),
        ],
    ),
]

# Preserve aggregate initialization of optionals added to existing structs.
APPENDED_OPTIONALS = {
    ("ListOptions", "glob"),
    ("DeleteOptions", "if_match"),
    ("DeleteOptions", "if_none_match"),
    ("DeleteOptions", "if_version_match"),
    ("DeleteOptions", "if_version_not_match"),
    ("DeleteOptions", "if_not_changed"),
    ("ReadOptions", "limit"),
    ("ReadOptions", "if_version_match"),
    ("ReadOptions", "if_version_not_match"),
    ("ReaderOptions", "if_version_match"),
    ("ReaderOptions", "if_version_not_match"),
    ("WriteOptions", "content_language"),
    ("CopyOptions", "user_metadata"),
    ("CopyOptions", "content_type"),
    ("CopyOptions", "content_language"),
    ("CopyOptions", "content_disposition"),
    ("CopyOptions", "content_encoding"),
    ("CopyOptions", "cache_control"),
    ("CopyOptions", "if_none_match"),
    ("CopyOptions", "if_version_match"),
    ("CopyOptions", "if_version_not_match"),
    ("CopyOptions", "if_not_changed"),
}


def public_order(fields, order, label):
    by_name = {}
    for item in fields:
        name = item["name"]
        if name not in order:
            raise ValueError(f"new core member {name} must be appended to {label} in cpp.py")
        if name in by_name:
            raise ValueError(f"duplicate core member {name} in {label}")
        by_name[name] = item
    for name in order:
        if name not in by_name:
            raise ValueError(f"{label} member {name} is missing from core")
    return [by_name[name] for name in order]


def wrap_doc(value, prefix="  /// ", limit=80):
    # A trailing backslash would splice the next source line into this comment.
    units = []
    for word in value.split():
        if units and units[-1].endswith("\\"):
            units[-1] += " " + word
        else:
            units.append(word)
    lines = []
    for unit in units:
        if lines and len((prefix + lines[-1] + " " + unit).encode()) <= limit:
            lines[-1] += " " + unit
        else:
            lines.append(unit)
    return lines


def cpp_name(name):
    return "delete_feature" if name == "delete" else name


def capability_field(entry):
    return {
        "name": entry.name,
        "cpp_name": cpp_name(entry.name),
        "is_bool": entry.kind != capability.ManifestKind.LIMIT,
        "doc": entry.doc,
        "hpp_doc_lines": wrap_doc(entry.doc),
    }


def accessor_lines(ty, method, member):
    signature = f"  {ty} {method}()"
    opening = signature + " const {"
    single = opening + f" return {member}; }}"
    if len(single) <= 80:
        return [single]
    if len(opening) <= 80:
        lines = [opening]
    elif len(signature) <= 80:
        lines = [signature, "      const {"]
    else:
        lines = [f"  {ty}", f"  {method}() const {{"]
    return [*lines, f"    return {member};", "  }"]


def metadata_field(accessor):
    name, doc = accessor.name, accessor.doc
    member = "type" if name == "mode" else name
    value = f"meta.{name}()"
    copy = f"meta.{name}"
    if name == "checksum":
        if accessor.output != "Option<Checksum>":
            raise ValueError("core Metadata::checksum changed its return type; update the C++ mapping")
        kind = None
    else:
        kind = accessor.into_field().kind
    match kind:
        case MetadataKind.MODE:
            bridge, ty, init = "EntryMode", "EntryMode", "{EntryMode::UNKNOWN}"
            value += ".into()"
            copy = f"static_cast<EntryMode>({copy})"
            result = ty
        case MetadataKind.BOOL:
            bridge, ty, init = "bool", "bool", "{false}"
            result = ty
        case MetadataKind.U64:
            bridge, ty, init = "u64", "std::uint64_t", "{0}"
            result = ty
        case _:
            bridge, inner = {
                None: ("OptionalChecksum", "opendal::Checksum"),
                MetadataKind.OPTION_BOOL: ("OptionalBool", "bool"),
                MetadataKind.OPTION_STR: ("OptionalString", "std::string"),
                MetadataKind.OPTION_TIMESTAMP: ("OptionalTimestamp", "std::chrono::system_clock::time_point"),
                MetadataKind.OPTION_USER_METADATA: (
                    "OptionalUserMetadata",
                    "std::unordered_map<std::string, std::string>",
                ),
            }[kind]
            if kind == MetadataKind.OPTION_USER_METADATA:
                doc = f"Return this entry's {name.replace('_', ' ')}."
            ty = f"std::optional<{inner}>"
            init = "" if name in METADATA_FROZEN_PUBLIC_ORDER[:METADATA_HAND_WRITTEN_MEMBERS] else "{}"
            result = f"const {ty}&"
            value += ".into()"
            copy = f"parse_optional({copy})"
    lines = wrap_doc(doc)
    method = "".join(word.capitalize() for word in name.split("_"))
    accessor = ["  /// " + line for line in lines] + accessor_lines(result, method, member)
    return {
        "name": name,
        "doc": doc,
        "hpp_doc_lines": lines,
        "bridge_type": bridge,
        "rust_value": value,
        "hpp_member": f"{ty} {member}{init};",
        "hpp_accessor": "\n".join(accessor),
        "cpp_copy": f"metadata.{member} = {copy};",
    }


PERFORMANCE_GUIDE = "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance) for more details."


def doc_blocks(doc):
    blocks = []
    blank = continues = False
    for raw in doc:
        line = raw.strip()
        if not line:
            blank = bool(blocks)
            continues = False
            continue
        heading = line.startswith("#")
        item = line.startswith("- ")
        if continues and not heading and not item:
            previous, body = blocks[-1]
            blocks[-1] = (previous, body + " " + line)
        else:
            blocks.append((blank, raw.rstrip() if item else line))
        blank = False
        continues = not heading
    return blocks


def rewrite_doc(doc, rewrites, matched):
    if not rewrites:
        return doc
    lines = []
    for blank, body in doc_blocks(doc):
        for index, (source, target) in enumerate(rewrites):
            if source in body:
                matched.add(index)
                body = body.replace(source, target)
        if blank:
            lines.append("")
        lines.append(body)
    return lines


@dataclass
class CppNames:
    capabilities: set[str]
    errors: dict[str, str]

    @classmethod
    def parse(cls, entries):
        source = (TYPES / "error.rs").read_text(encoding="utf-8")
        errors = dict(re.findall(r'^\s*ErrorKind::(\w+) => "([^"]+)",\s*$', source, re.MULTILINE))
        if errors.get("Unsupported") != "Unsupported":
            raise ValueError("no ErrorKind names parsed from error.rs")
        return cls({e.name for e in entries}, errors)

    def code_span(self, code):
        path = code.removeprefix("crate::")
        if path.startswith("ErrorKind::"):
            return self.errors.get(path.removeprefix("ErrorKind::"))
        if code.startswith("Self::"):
            return code.removeprefix("Self::")
        name = path.removeprefix("Capability::")
        if name != path and name in self.capabilities:
            return "opendal::Capability::" + cpp_name(name)

    def option_doc_lines(self, doc, prefix="  /// "):
        lines = []
        for blank, body in doc_blocks(doc):
            if body == PERFORMANCE_GUIDE:
                continue
            if blank and lines:
                lines.append("")
            if "`crate::Reader::metadata`" in body:
                body = "A later `opendal::Operator::Stat` returns this metadata when the service exposes it."
            body = body.replace(
                "`Some(0)` has the same behavior as `None`", "`0` has the same behavior as `std::nullopt`"
            )
            body = rustdoc.rewrite_code_spans(body, self.code_span)
            body = re.sub(r"`[^`]*`|[@\\]", lambda m: m[0] if m[0].startswith("`") else "\\" + m[0], body)
            if body.endswith("\\"):
                body += "<!---->"
            indent = body[: len(body) - len(body.lstrip())]
            lines.extend(indent + line for line in wrap_doc(body, prefix + indent))
        return lines

    def struct_doc_lines(self, spec, core_doc, member_docs):
        details = [*spec.cpp_doc, *dropwhile(str.strip, core_doc)]
        lines = self.option_doc_lines(details, "/// ")
        for line in chain(details, *member_docs):
            for key in re.findall(r"`(?:crate::)?ErrorKind::([^`]+)`", line):
                if key in self.errors:
                    if lines:
                        lines.append("")
                    lines.extend(
                        wrap_doc(
                            "When the operation fails with an error kind that these docs name, such as "
                            f"`{self.errors[key]}`, it throws a `std::exception` whose `what()` starts with that kind.",
                            "/// ",
                        )
                    )
                    return lines
        return lines


OPTION_TYPES = {
    OptionKind.BOOL: ("bool", "{false}", "bool", ""),
    OptionKind.USIZE: ("std::size_t", "{0}", "usize", ""),
    OptionKind.OPTION_U64: ("std::optional<std::uint64_t>", "", "OptionalU64", "optional_u64"),
    OptionKind.BYTES_RANGE: ("ReadRange", "", "FfiBytesRange", "bytes_range"),
    OptionKind.OPTION_USIZE: ("std::optional<std::size_t>", "", "OptionalUsize", "optional_usize"),
    OptionKind.OPTION_STRING: ("std::optional<std::string>", "", "OptionalString", "optional_string"),
    OptionKind.OPTION_TIMESTAMP: (
        "std::optional<std::chrono::system_clock::time_point>",
        "",
        "OptionalTimestamp",
        "optional_timestamp",
    ),
    OptionKind.OPTION_STRING_MAP: (
        "std::optional<std::unordered_map<std::string, std::string>>",
        "",
        "OptionalStringMap",
        "optional_string_map",
    ),
    OptionKind.OPTION_METADATA: (
        "std::optional<Metadata>",
        "",
        "OptionalMetadataCondition",
        "optional_metadata_condition",
    ),
}


def option_member(options, name, kind, doc, names):
    if kind not in OPTION_TYPES:
        raise ValueError(f"the C++ bridge cannot carry {options}::{name} of kind {kind} yet")
    ty, init, bridge, convert = OPTION_TYPES[kind]
    if not init and (options, name) in APPENDED_OPTIONALS:
        init = "{}"
    cpp = f"options.{name}"
    rust = f"opts.{name}"
    if convert:
        cpp = f"ToFfi{bridge.removeprefix('Ffi')}({cpp})"
        rust = f"{convert}({rust})"
        if kind == OptionKind.OPTION_TIMESTAMP:
            rust += "?"
    return {
        "name": name,
        "hpp_doc_lines": names.option_doc_lines(doc),
        "hpp_member": f"{ty} {name}{init};",
        "bridge_type": bridge,
        "cpp_value": cpp,
        "rust_value": rust,
        "fallible": rust.endswith("?"),
    }


def converter_signature(name, suffix):
    start = f"ffi::options::Ffi{name} ToFfiOptions("
    end = f"const {name} &options){suffix}"
    return start + end if len(start + end) <= 80 else start + "\n    " + end


def options_model(core, spec, names):
    name = spec.name
    parsed = {f.name: f for f in core.fields}
    listed = {key for key, _ in spec.fields}
    for key in spec.cpp_member_docs:
        if key not in listed:
            raise ValueError(f"the C++ doc of {name}::{key} documents no listed member")

    matched = set()
    members = []
    member_docs = []
    seen = set()
    for key, kind in spec.fields:
        if key in seen:
            raise ValueError(f"OPTIONS lists {name}::{key} twice")
        seen.add(key)
        if key not in parsed:
            raise ValueError(f"OPTIONS member {name}::{key} is missing from core")
        if parsed[key].kind != kind:
            raise ValueError(f"core {name}::{key} has kind {parsed[key].kind}, but OPTIONS lists {kind}")
        if key in spec.cpp_member_docs:
            doc = spec.cpp_member_docs[key]
        elif kind == OptionKind.BYTES_RANGE:
            raise ValueError(f"{name}::{key} needs a C++ doc, because core documents it in Rust range syntax")
        else:
            doc = rewrite_doc(parsed[key].doc, spec.cpp_rewrites, matched)
        members.append(option_member(name, key, kind, doc, names))
        member_docs.append(doc)

    if name == "WriteOptions":
        digest = next((f for f in core.unmirrored if f.name == "checksum"), None)
        if not digest:
            raise ValueError("missing core WriteOptions::checksum for the C++ binding")
        doc = rewrite_doc(digest.doc, spec.cpp_rewrites, matched)
        # Preserve the released aggregate order when appending new fields.
        if "chunk" not in seen:
            raise ValueError("WriteOptions::checksum must follow WriteOptions::chunk")
        position = [m["name"] for m in members].index("chunk") + 1
        member_docs.insert(position, doc)
        seen.add("checksum")
        members.insert(
            position,
            {
                "name": "checksum",
                "hpp_doc_lines": names.option_doc_lines(doc),
                "hpp_member": "std::optional<WriteChecksum> checksum{};",
                "bridge_type": "OptionalWriteChecksum",
                "cpp_value": "ToFfiOptionalWriteChecksum(options.checksum)",
                "rust_value": "optional_write_checksum(opts.checksum)?",
                "fallible": True,
            },
        )

    core_doc = rewrite_doc(core.doc, spec.cpp_rewrites, matched)
    for index, (source, _) in enumerate(spec.cpp_rewrites):
        if index not in matched:
            raise ValueError(f"core {name} docs no longer contain {source!r}; review its C++ rewrite")
    for line in chain(core_doc, *member_docs):
        for key in re.findall(r"`Self::([^`]*)", line):
            if key not in seen:
                raise ValueError(f"{name} docs name Self::{key}, which C++ does not expose")
    if spec.cpp_doc:
        summary = " ".join(spec.cpp_doc)
        for key, _ in spec.fields:
            if f"`{key}`" not in summary:
                raise ValueError(f"the C++ doc of {name} does not name its member {key}")
    return {
        "name": name,
        "bridge_name": "Ffi" + name,
        "brief": spec.brief,
        "members": members,
        "unexposed": [f.name for f in chain(core.fields, core.unmirrored) if f.name not in seen],
        "fallible": any(m["fallible"] for m in members),
        "hpp_doc_lines": names.struct_doc_lines(spec, core_doc, member_docs),
        "converter_decl": converter_signature(name, ";"),
        "converter_def": converter_signature(name, " {"),
    }


def checksum_intents():
    intents = {}
    for variant, form in checksum.WRITE_CHECKSUMS:
        match form:
            case WriteChecksumForm.DEFERRED:
                continue
            case WriteChecksumForm.NAME:
                name, tag = "any", 0
            case WriteChecksumForm.ALGORITHM:
                name, tag = "algorithm", 1
            case WriteChecksumForm.DIGEST:
                name, tag = "expected", 2
            case _:
                raise ValueError(f"unmapped C++ write checksum intent: {form}")
        if name in intents:
            raise ValueError(f"duplicate C++ write checksum intent: {name}")
        intents[name] = {"tag": tag, "variant": variant}
    return intents


def generate(out: Output):
    env = templates("cpp")
    binding = Path("bindings/cpp")
    manifest = capability.parse_manifest(TYPES / "capability.rs")
    fields = [capability_field(e) for e in manifest.fields]
    caps = {
        "fields": fields,
        "hints": [capability_field(e) for e in manifest.hints],
        "public_fields": public_order(fields, FROZEN_PUBLIC_ORDER, "FROZEN_PUBLIC_ORDER"),
    }

    checksum.check_checksum_variants((TYPES / "checksum.rs").read_text(encoding="utf-8"))
    fields = [metadata_field(a) for a in metadata.parse_accessors(TYPES / "metadata.rs")]
    meta = {
        "fields": fields,
        "algorithms": checksum.CHECKSUM_ALGORITHMS,
        "public_fields": public_order(fields, METADATA_FROZEN_PUBLIC_ORDER, "METADATA_FROZEN_PUBLIC_ORDER"),
    }

    names = CppNames.parse(manifest.fields)
    parsed = {s.name: s for s in core_options.parse(TYPES / "options.rs")}
    models = []
    for spec in OPTIONS:
        if spec.name not in parsed:
            raise ValueError(f"OPTIONS struct {spec.name} is missing from core")
        models.append(options_model(parsed[spec.name], spec, names))
    options = {"options": models, "algorithms": checksum.CHECKSUM_ALGORITHMS, "intents": checksum_intents()}
    for name, context in [("capability", caps), ("metadata", meta), ("options", options)]:
        out.render(env, name + "_hpp", binding / f"include/{name}.hpp", **context)
        out.render(env, name + "_rs", binding / f"src/{name}.rs", **context)
        converter = "options_converter" if name == "options" else name
        out.render(env, converter + "_cpp", binding / f"src/utils/{name}_converter.cpp", **context)
    out.render(env, "options_converter_hpp", binding / "src/utils/options_converter.hpp", **options)
