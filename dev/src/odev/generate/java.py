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

"""Java service configuration, binding classes and JNI converters."""

import re
from html import escape
from itertools import takewhile
from pathlib import Path

from . import capability, checksum, core_options, metadata, parser, rustdoc
from .checksum import WriteChecksumForm
from .core_options import OptionKind
from .metadata import MetadataKind
from .output import TYPES, Output, templates
from .parser import ConfigType

LEGACY_46_CAPABILITY_FIELDS = {
    "stat",
    "stat_with_if_match",
    "stat_with_if_none_match",
    "stat_with_if_version_match",
    "stat_with_if_version_not_match",
    "stat_with_if_modified_since",
    "stat_with_if_unmodified_since",
    "stat_with_version",
    "read",
    "read_with_if_match",
    "read_with_if_none_match",
    "read_with_override_cache_control",
    "read_with_override_content_disposition",
    "read_with_override_content_type",
    "write",
    "write_can_multi",
    "write_can_append",
    "write_with_content_type",
    "write_with_content_disposition",
    "write_with_cache_control",
    "write_with_if_match",
    "write_with_if_none_match",
    "write_with_if_not_exists",
    "write_with_user_metadata",
    "write_multi_max_size",
    "write_multi_min_size",
    "create_dir",
    "delete",
    "copy",
    "rename",
    "list",
    "list_with_limit",
    "list_with_start_after",
    "list_with_recursive",
    "list_with_versions",
    "list_with_deleted",
    "presign",
    "presign_read",
    "presign_stat",
    "presign_write",
    "shared",
    "read_with_version",
    "read_with_if_version_match",
    "read_with_if_version_not_match",
    "read_with_if_modified_since",
    "read_with_if_unmodified_since",
}
LEGACY_10_METADATA_FIELDS = {
    "mode": MetadataKind.MODE,
    "content_length": MetadataKind.U64,
    "content_disposition": MetadataKind.OPTION_STR,
    "content_md5": MetadataKind.OPTION_STR,
    "content_type": MetadataKind.OPTION_STR,
    "cache_control": MetadataKind.OPTION_STR,
    "etag": MetadataKind.OPTION_STR,
    "last_modified": MetadataKind.OPTION_TIMESTAMP,
    "version": MetadataKind.OPTION_STR,
    "user_metadata": MetadataKind.OPTION_USER_METADATA,
}

WRITE_CHECKSUM = "WriteChecksum"
JAVA_OPTIONS_FIELDS = {
    "ComposeOptions": {
        "cache_control": OptionKind.OPTION_STRING,
        "content_type": OptionKind.OPTION_STRING,
        "content_disposition": OptionKind.OPTION_STRING,
        "content_encoding": OptionKind.OPTION_STRING,
        "user_metadata": OptionKind.OPTION_STRING_MAP,
        "if_match": OptionKind.OPTION_STRING,
        "if_none_match": OptionKind.OPTION_STRING,
        "if_version_match": OptionKind.OPTION_STRING,
        "if_version_not_match": OptionKind.OPTION_STRING,
        "if_not_exists": OptionKind.BOOL,
        "if_not_changed": OptionKind.OPTION_METADATA,
        "concurrent": OptionKind.USIZE,
    },
    "ComposeSourceOptions": {
        "version": OptionKind.OPTION_STRING,
        "if_match": OptionKind.OPTION_STRING,
        "if_not_changed": OptionKind.OPTION_METADATA,
    },
    "CopyOptions": {
        "if_not_exists": OptionKind.BOOL,
        "if_match": OptionKind.OPTION_STRING,
        "if_none_match": OptionKind.OPTION_STRING,
        "if_version_match": OptionKind.OPTION_STRING,
        "if_version_not_match": OptionKind.OPTION_STRING,
        "if_not_changed": OptionKind.OPTION_METADATA,
        "source_version": OptionKind.OPTION_STRING,
        "replace_metadata": OptionKind.BOOL,
        "user_metadata": OptionKind.OPTION_STRING_MAP,
        "content_type": OptionKind.OPTION_STRING,
        "content_language": OptionKind.OPTION_STRING,
        "content_disposition": OptionKind.OPTION_STRING,
        "content_encoding": OptionKind.OPTION_STRING,
        "cache_control": OptionKind.OPTION_STRING,
        "source_content_length_hint": OptionKind.OPTION_U64,
        "concurrent": OptionKind.USIZE,
        "chunk": OptionKind.OPTION_USIZE,
    },
    "DeleteOptions": {
        "version": OptionKind.OPTION_STRING,
        "recursive": OptionKind.BOOL,
        "if_match": OptionKind.OPTION_STRING,
        "if_none_match": OptionKind.OPTION_STRING,
        "if_version_match": OptionKind.OPTION_STRING,
        "if_version_not_match": OptionKind.OPTION_STRING,
        "if_not_changed": OptionKind.OPTION_METADATA,
    },
    "ListOptions": {
        "recursive": OptionKind.BOOL,
        "limit": OptionKind.OPTION_USIZE,
        "start_after": OptionKind.OPTION_STRING,
        "versions": OptionKind.BOOL,
        "deleted": OptionKind.BOOL,
        "glob": OptionKind.OPTION_STRING,
    },
    "ReadOptions": {
        "range": OptionKind.BYTES_RANGE,
        "version": OptionKind.OPTION_STRING,
        "if_match": OptionKind.OPTION_STRING,
        "if_none_match": OptionKind.OPTION_STRING,
        "if_version_match": OptionKind.OPTION_STRING,
        "if_version_not_match": OptionKind.OPTION_STRING,
        "if_modified_since": OptionKind.OPTION_TIMESTAMP,
        "if_unmodified_since": OptionKind.OPTION_TIMESTAMP,
        "concurrent": OptionKind.USIZE,
        "chunk": OptionKind.OPTION_USIZE,
        "content_length_hint": OptionKind.OPTION_U64,
        "override_content_type": OptionKind.OPTION_STRING,
        "override_cache_control": OptionKind.OPTION_STRING,
        "override_content_disposition": OptionKind.OPTION_STRING,
        "limit": OptionKind.OPTION_U64,
    },
    "ReaderOptions": {
        "version": OptionKind.OPTION_STRING,
        "if_match": OptionKind.OPTION_STRING,
        "if_none_match": OptionKind.OPTION_STRING,
        "if_version_match": OptionKind.OPTION_STRING,
        "if_version_not_match": OptionKind.OPTION_STRING,
        "if_modified_since": OptionKind.OPTION_TIMESTAMP,
        "if_unmodified_since": OptionKind.OPTION_TIMESTAMP,
        "concurrent": OptionKind.USIZE,
        "chunk": OptionKind.OPTION_USIZE,
        "prefetch": OptionKind.USIZE,
        "content_length_hint": OptionKind.OPTION_U64,
    },
    "RenameOptions": {"if_not_exists": OptionKind.BOOL},
    "StatOptions": {
        "if_match": OptionKind.OPTION_STRING,
        "if_none_match": OptionKind.OPTION_STRING,
        "if_version_match": OptionKind.OPTION_STRING,
        "if_version_not_match": OptionKind.OPTION_STRING,
        "if_modified_since": OptionKind.OPTION_TIMESTAMP,
        "if_unmodified_since": OptionKind.OPTION_TIMESTAMP,
        "version": OptionKind.OPTION_STRING,
        "override_content_type": OptionKind.OPTION_STRING,
        "override_cache_control": OptionKind.OPTION_STRING,
        "override_content_disposition": OptionKind.OPTION_STRING,
        "checksum": OptionKind.BOOL,
    },
    "RestoreOptions": {"version": OptionKind.OPTION_STRING, "if_not_exists": OptionKind.BOOL},
    "WriteOptions": {
        "content_type": OptionKind.OPTION_STRING,
        "content_disposition": OptionKind.OPTION_STRING,
        "cache_control": OptionKind.OPTION_STRING,
        "content_encoding": OptionKind.OPTION_STRING,
        "if_match": OptionKind.OPTION_STRING,
        "if_none_match": OptionKind.OPTION_STRING,
        "user_metadata": OptionKind.OPTION_STRING_MAP,
        "append": OptionKind.BOOL,
        "if_not_exists": OptionKind.BOOL,
        "concurrent": OptionKind.USIZE,
        "chunk": OptionKind.OPTION_USIZE,
        "content_language": OptionKind.OPTION_STRING,
        "expires": OptionKind.OPTION_DURATION,
        "if_version_match": OptionKind.OPTION_STRING,
        "if_version_not_match": OptionKind.OPTION_STRING,
        "if_not_changed": OptionKind.OPTION_METADATA,
        "checksum": WRITE_CHECKSUM,
    },
}

INSTANT_RANGE_JAVADOC = "An {@link Instant} outside the Rust core timestamp range fails with {@link OpenDALException.Code#Unexpected}."
CLASS_DETAILS = {
    "ComposeOptions": [
        "Metadata fields apply only to the destination. Conditions check the destination object and follow the matching {@link WriteOptions} contracts.",
        (
            "All supplied conditions must hold for the composition to proceed. "
            "Unsupported conditions or {@link #userMetadata} fail with {@link OpenDALException.Code#Unsupported}. "
            "Services can ignore presentation headers ({@link #cacheControl}, {@link #contentType}, "
            "{@link #contentDisposition}, and {@link #contentEncoding}) on a best-effort basis. "
            "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. "
            "Invalid execution values or {@link #ifNotChanged} without identity fail with "
            "{@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    "ComposeSourceOptions": [
        "These options select or constrain the source object. They do not apply to the destination object.",
        (
            "All supplied conditions must hold for the source object to be composed. "
            "Unsupported source options fail with {@link OpenDALException.Code#Unsupported}. "
            "Failed source conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. "
            "{@link #ifNotChanged} without identity fails with {@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    "CopyOptions": [
        (
            "All supplied conditions must hold for the copy to proceed, and each checks the destination file, never the source. "
            "Unsupported options fail with {@link OpenDALException.Code#Unsupported}. "
            "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. "
            "A missing source fails with {@link OpenDALException.Code#NotFound}. "
            "Invalid execution values, {@link #ifNotChanged} without identity, or metadata fields supplied without "
            "{@link #replaceMetadata} fail with {@link OpenDALException.Code#ConfigInvalid}."
        ),
        'See the <a href="https://opendal.apache.org/docs/specifications/conditional-operations/">conditional operation specification</a> for the complete cross-operation contract.',
    ],
    "DeleteOptions": [
        (
            "All supplied conditions must hold for deletion to proceed. "
            "Unsupported options fail with {@link OpenDALException.Code#Unsupported}. "
            "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}."
        )
    ],
    "ListOptions": [
        (
            "Options that require an unsupported service capability fail with "
            "{@link OpenDALException.Code#Unsupported}. "
            "When globbing is supported, invalid {@link #glob} patterns fail with "
            "{@link OpenDALException.Code#ConfigInvalid}. "
            "{@link #limit} is a pagination hint that services may ignore."
        )
    ],
    "ReadOptions": [
        "Version selection and conditions require service support and apply to every chunk.",
        (
            "All supplied conditions must hold for data to be returned. "
            "When a direct read or {@link OperatorInputStream} issues a backend read, missing files fail with "
            "{@link OpenDALException.Code#NotFound} and failed conditions on an existing file fail with "
            "{@link OpenDALException.Code#ConditionNotMatch}. Unsupported version selection or conditions fail with "
            "{@link OpenDALException.Code#Unsupported}. "
            "Presigned read requests validate options and capabilities without executing against storage."
        ),
        (
            "Invalid execution values fail with {@link OpenDALException.Code#ConfigInvalid}. "
            "Invalid ranges fail with {@link OpenDALException.Code#RangeNotSatisfied}."
        ),
        INSTANT_RANGE_JAVADOC,
    ],
    "ReaderOptions": [
        (
            "All supplied conditions must hold for data to be returned. "
            "When OpenDAL issues a backend read, missing files fail with "
            "{@link OpenDALException.Code#NotFound} and failed conditions on an existing file fail with "
            "{@link OpenDALException.Code#ConditionNotMatch}. Unsupported version selection or conditions fail with "
            "{@link OpenDALException.Code#Unsupported}."
        ),
        (
            "Depending on the service, errors can surface when creating the reader or while reading. "
            "Conditions apply to every request, including streams."
        ),
        (
            "Execution options apply independently of each logical range. "
            "OpenDAL uses {@link #concurrent} and {@link #prefetch} only for chunked reads enabled by "
            "{@link #chunk}. Invalid execution values fail with "
            "{@link OpenDALException.Code#ConfigInvalid} when OpenDAL creates the reader."
        ),
        INSTANT_RANGE_JAVADOC,
    ],
    "StatOptions": [
        (
            "All supplied conditions must hold for metadata to be returned. "
            "For direct stat operations, missing files fail with "
            "{@link OpenDALException.Code#NotFound} and failed conditions on an existing file fail with "
            "{@link OpenDALException.Code#ConditionNotMatch}. Unsupported version selection or conditions fail with "
            "{@link OpenDALException.Code#Unsupported}. "
            "Presigned stat requests validate options and capabilities without executing against storage."
        ),
        INSTANT_RANGE_JAVADOC,
    ],
    "WriteOptions": [
        (
            "All supplied conditions must hold for the write to commit. "
            "Unsupported conditions, {@link #append}, {@link #expires}, {@link #checksum}, or {@link #userMetadata} fail with {@link OpenDALException.Code#Unsupported}. "
            "Services can ignore presentation headers. "
            "Failed conditions fail with {@link OpenDALException.Code#ConditionNotMatch}. "
            "Invalid {@link #expires}, {@link #checksum}, or {@link #ifNotChanged} values fail with "
            "{@link OpenDALException.Code#ConfigInvalid}. "
            "Presigned write requests validate options and capabilities without executing against storage."
        )
    ],
}

RANGE_PROPERTIES = [
    {
        "camel": "offset",
        "java_type": "long",
        "default_value": None,
        "summary": "Byte offset to start reading from.",
        "details": [
            (
                "Defaults to {@code 0L}. Negative values fail with "
                "{@link OpenDALException.Code#RangeNotSatisfied}."
            )
        ],
        "see_also": [],
    },
    {
        "camel": "length",
        "java_type": "long",
        "default_value": "-1L",
        "summary": "Number of bytes to read from {@link #offset}.",
        "details": [
            (
                "The default of {@code -1L} reads to the end, and {@code 0L} selects an empty range. "
                "For direct reads and {@link OperatorInputStream} with {@code length == 0L}, "
                "OpenDAL validates options and capabilities, then returns an empty result "
                "without accessing storage or evaluating conditions against the file. "
                "Presigning a read with this value still goes through request generation."
            ),
            (
                "Values below {@code -1L} or an invalid {@code offset + length} range fail with "
                "{@link OpenDALException.Code#RangeNotSatisfied}."
            ),
        ],
        "see_also": [],
    },
]

FIELD_DETAILS = {
    ("ComposeOptions", "user_metadata"): [
        (
            "Supplying a map, including an empty one, requires {@link Capability#composeWithUserMetadata}. "
            "Otherwise the composition fails with {@link OpenDALException.Code#Unsupported}."
        ),
    ],
    ("ComposeOptions", "concurrent"): [
        (
            "Defaults to {@code 1}. Services that use one atomic request may ignore values greater than {@code 1}. "
            "Values less than or equal to {@code 0}, or too large for the native platform's unsigned "
            "pointer-sized integer, fail with {@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("CopyOptions", "source_content_length_hint"): [
        (
            "The default of {@code -1L} leaves the hint unset. Use {@code 0L} for an empty source object. "
            "Values below {@code -1L} fail with {@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("CopyOptions", "concurrent"): [
        (
            "This is a best-effort execution option. Services that cannot split copy into concurrent "
            "server-side tasks can ignore it."
        ),
        (
            "Defaults to {@code 1}. Values less than or equal to {@code 0}, or too large for the "
            "native platform's unsigned pointer-sized integer, fail with "
            "{@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("CopyOptions", "chunk"): [
        (
            "This is a best-effort execution option. Services that support server-side segmented copy "
            "can use it as the target size for each copy step. Services that cannot split copy "
            "operations can ignore it."
        ),
        (
            "The default of {@code -1L} uses the service's default chunk size. "
            "Positive values set the chunk size in bytes and must fit the native platform's "
            "unsigned pointer-sized integer. {@code 0L}, other negative values, and values that "
            "do not fit fail with {@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("ListOptions", "glob"): [
        (
            "Requires {@link Capability#listWithGlob}. OpenDAL simulates glob matching client-side "
            "when the service lacks native support. A simulated pattern spanning multiple directories "
            "also requires {@link Capability#listWithRecursive} when combined with "
            "{@link #startAfter}, {@link #versions}, or {@link #deleted}. "
            "Missing required capabilities fail with {@link OpenDALException.Code#Unsupported}. "
            "When globbing is supported, empty or malformed patterns fail with "
            "{@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("ReadOptions", "limit"): [
        (
            "The default of {@code -1L} leaves the limit unset. Without a limit, bounded forward "
            "ranges require the full requested length. Values below {@code -1L} fail with "
            "{@link OpenDALException.Code#ConfigInvalid}."
        ),
        (
            "On direct whole-buffer reads, {@code 0L} validates options and capabilities, then "
            "returns an empty result without accessing storage or evaluating conditions against the file. "
            "With a positive limit, a nonempty forward selection starting at or beyond EOF fails with "
            "{@link OpenDALException.Code#RangeNotSatisfied}."
        ),
        (
            "Setting a limit ({@code limit != -1L}) with a positive {@link #chunk}, with "
            "{@link #concurrent} greater than {@code 1}, with {@link OperatorInputStream}, or with "
            "presigned read requests fails with {@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("WriteOptions", "user_metadata"): [
        (
            "Supplying a map, including an empty one, requires {@link Capability#writeWithUserMetadata}. "
            "Otherwise the write fails with {@link OpenDALException.Code#Unsupported}."
        ),
    ],
    ("WriteOptions", "expires"): [
        (
            "Supply a positive {@link Duration}. Zero, negative, or unrepresentable durations fail "
            "with {@link OpenDALException.Code#ConfigInvalid}. The write fails with "
            "{@link OpenDALException.Code#Unsupported} when the service does not advertise "
            "{@link Capability#writeWithExpires}."
        ),
    ],
    ("WriteOptions", "checksum"): [
        (
            "{@link WriteChecksum#any()} allows verification at the part or block level. "
            "{@link WriteChecksum#algorithm(String)} and {@link WriteChecksum#expected(String, byte[])} "
            "require full-file verification before commit."
        ),
        (
            "Returns {@link OpenDALException.Code#Unsupported} before I/O if the service lacks "
            "{@link Capability#writeWithChecksum} or cannot fulfill the requested intent, algorithm, "
            "or write mode. Append always rejects {@link WriteChecksum#algorithm(String)} and "
            "{@link WriteChecksum#expected(String, byte[])}. An unrecognized algorithm name or an "
            "expected digest of the wrong length fails with {@link OpenDALException.Code#ConfigInvalid}."
        ),
        (
            "A checksum rejection before commit leaves previously committed data intact, including "
            "earlier successful append blocks. A rejected whole-file creation leaves the key absent. "
            "OpenDAL returns {@link OpenDALException.Code#ChecksumMismatch} for a recognized "
            "pre-commit checksum rejection. If OpenDAL cannot identify the rejection in the service "
            "response, it propagates the service error, which may be a non-temporary "
            "{@link OpenDALException.Code#Unexpected}."
        ),
        (
            "Failure to confirm a required checksum after commit returns a non-temporary "
            "{@link OpenDALException.Code#Unexpected} and new data may already be visible. "
            "{@link OpenDALException.Code#Unexpected} alone leaves the commit status unknown."
        ),
        'See the <a href="https://opendal.apache.org/docs/specifications/checksum/">checksum specification</a>.',
    ],
    ("ReadOptions", "chunk"): [
        (
            "The default of {@code -1L} keeps unchunked streaming. Positive values enable chunked reads "
            "and must fit the native platform's unsigned pointer-sized integer. "
            "{@code 0L}, other negative values, and values that do not fit fail with "
            "{@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("ReadOptions", "concurrent"): [
        (
            "Defaults to {@code 1}. Values less than or equal to {@code 0}, or too large for the "
            "native platform's unsigned pointer-sized integer, fail with "
            "{@link OpenDALException.Code#ConfigInvalid}."
        ),
        (
            "This setting applies only to chunked reads enabled by {@link #chunk}. "
            "Application transfer and Java thread counts are independent of this setting."
        ),
    ],
    ("ReaderOptions", "prefetch"): [
        (
            "This setting applies only to chunked reads enabled by {@link #chunk}. "
            "Negative values fail with {@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("ReadOptions", "content_length_hint"): [
        (
            "Supply the full object length in bytes, regardless of the requested range. "
            "The default of {@code -1L} means the length is unknown. "
            "Use {@code 0L} for an empty object. Values below {@code -1L} fail with "
            "{@link OpenDALException.Code#ConfigInvalid}."
        ),
        (
            "OpenDAL uses this hint only to plan reads and can use it to avoid a metadata request. "
            "For chunked reads ({@link #chunk} set), a {@code contentLengthHint} no greater than the "
            "starting offset can result in no backend read requests. When the hint equals the starting offset, "
            "including {@code 0L} at the start of a file, OpenDAL may return empty data without checking file "
            "existence or evaluating conditions. "
            "An incorrect hint can truncate reads or cause errors."
        ),
    ],
    ("ListOptions", "limit"): [
        (
            "Services may ignore this pagination hint. "
            "The default of {@code -1L} leaves the limit unset. Positive values must fit the "
            "native platform's unsigned pointer-sized integer. {@code 0L}, other negative values, "
            "and values that do not fit fail with {@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("WriteOptions", "concurrent"): [
        (
            "Defaults to {@code 1}. Values less than or equal to {@code 0}, or too large for the "
            "native platform's unsigned pointer-sized integer, fail with "
            "{@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
    ("WriteOptions", "chunk"): [
        (
            "The default of {@code -1L} uses the service's default chunk size. "
            "Positive values set the chunk size in bytes and must fit the native platform's "
            "unsigned pointer-sized integer. {@code 0L}, other negative values, and values that "
            "do not fit fail with {@link OpenDALException.Code#ConfigInvalid}."
        ),
    ],
}


SPEC_LINKS = {
    "docs::specs::checksum": '<a href="https://opendal.apache.org/docs/specifications/checksum/">checksum specification</a>',
    "docs::specs::conditional_operations": '<a href="https://opendal.apache.org/docs/specifications/conditional-operations/">conditional operation specification</a>',
}


def class_name(name):
    return "".join(word.capitalize() for word in re.split("[-_]", name))


def camel(name):
    upper = class_name(name)
    return upper[:1].lower() + upper[1:]


def inline_html(value):
    """Render the inline Markdown used in service and metadata Rustdoc."""

    def escaped(part):
        return escape(part, quote=False).replace('"', "&quot;")

    parts = []
    pos = 0
    for m in re.finditer(
        r"`([^`]+)`|\[([^\]]+)\]\((https?://[^)]+)\)|<(https?://[^>]+)>|\*\*(.+?)\*\*", value
    ):
        parts.append(escaped(value[pos : m.start()]))
        code, label, url, auto, strong = m.groups()
        if code is not None:
            parts.append("<code>" + escaped(code.replace("\n", " ")) + "</code>")
        elif strong is not None:
            parts.append("<strong>" + inline_html(strong) + "</strong>")
        else:
            title = escaped(auto) if auto else inline_html(label)
            parts.append(f'<a href="{escaped(auto or url)}">{title}</a>')
        pos = m.end()
    return "".join(parts) + escaped(value[pos:])


def markdown(value):
    """Config docs use paragraphs and tight lists, with soft breaks preserved."""
    blocks = []
    for paragraph in re.split(r"\n\s*\n", value.strip()):
        if not paragraph:
            continue
        items = re.split(r"^(?:[-*+] |\d+\. )", paragraph, flags=re.MULTILINE)
        if items[0]:
            blocks.append("<p>" + inline_html(items[0].rstrip()) + "</p>")
        if len(items) > 1:
            tag = "ol" if re.match(r"\d+\. ", paragraph[len(items[0]) :]) else "ul"
            blocks.append(f"<{tag}>")
            blocks.extend("<li>" + inline_html(item.rstrip()) + "</li>" for item in items[1:])
            blocks.append(f"</{tag}>")
    return "\n".join(blocks)


def make_field(field, errors):
    def rewrite(code):
        target = rustdoc.resolve_service_code_span(code, errors)
        if target == "Operator":
            return "{@link Operator}"
        if target:
            return "{@link OpenDALException.Code#" + target + "}"

    value = field.comments.replace("Builder::build", "Building the operator")
    translated = rustdoc.rewrite_service_doc(value, str, rewrite)
    lines = ["/**", *(" * " + line for line in markdown(translated).splitlines())]
    if field.deprecated:
        lines.extend([" *", " * @deprecated " + field.deprecated.note])
    match field.value:
        case ConfigType.BOOL:
            ty = "Boolean" if field.optional else "boolean"
        case ConfigType.USIZE | ConfigType.U64 | ConfigType.I64:
            ty = "Long" if field.optional else "long"
        case ConfigType.U32 | ConfigType.U16:
            ty = "Integer" if field.optional else "int"
        case _:
            ty = {
                ConfigType.STRING: "String",
                ConfigType.DURATION: "Duration",
                ConfigType.VEC: "List<String>",
                ConfigType.HASH_MAP: "Map<String, String>",
            }[field.value]
            if not field.optional:
                ty = "@NonNull " + ty
    return "\n".join([*lines, " */", f"public final {ty} {camel(field.name)};"])


def make_populate_map(field):
    name = camel(field.name)
    match field.value:
        case ConfigType.STRING:
            value = name
        case ConfigType.DURATION:
            value = name + ".toString()"
        case ConfigType.VEC:
            value = f'String.join(",", {name})'
        case ConfigType.HASH_MAP:
            value = f'ConfigJson.encodeObject("{field.name}", {name})'
        case _:
            value = f"String.valueOf({name})"
    indent = "    " if field.optional else ""
    line = f'{indent}map.put("{field.name}", {value});'
    if 12 + len(line.rstrip().encode()) > 120:
        line = f'{indent}map.put(\n{indent}        "{field.name}",\n{indent}        {value});'
    if field.optional:
        return f"if ({name} != null) {{\n" + line + "\n}"
    return line


def capability_field(entry):
    return {
        "name": entry.name,
        "camel": camel(entry.name),
        "doc": entry.doc,
        "is_bool": entry.kind != capability.ManifestKind.LIMIT,
        "in_legacy_46": entry.name in LEGACY_46_CAPABILITY_FIELDS,
    }


def metadata_fields(parsed):
    seen = set()
    for accessor in parsed:
        if accessor.name in seen:
            raise ValueError(f"core Metadata contains duplicate Java field {accessor.name}")
        seen.add(accessor.name)
    for name in LEGACY_10_METADATA_FIELDS:
        if name not in seen:
            raise ValueError(f"core Metadata is missing Java field {name}")
    return [metadata_field(a) for a in parsed]


def metadata_field(accessor):
    name = accessor.name
    if name == "checksum":
        if accessor.output != "Option<Checksum>":
            raise ValueError("Java requires Metadata::checksum to return Option<Checksum>")
        return {
            "rust_name": name,
            "camel": name,
            "doc": "Full-file checksum reported by the service, or {@code null} if unavailable.",
            "java_type": "Checksum",
            "constructor_type": "Checksum",
            "constructor_value": name,
            "legacy_expr": "null",
            "jni_type": "Lorg/apache/opendal/Metadata$Checksum;",
            "rust_binding": "let checksum = make_checksum(env, metadata.checksum())?;",
            "jni_argument": "JValue::Object(&checksum)",
        }

    kind = accessor.into_field().kind
    if name in LEGACY_10_METADATA_FIELDS and kind != LEGACY_10_METADATA_FIELDS[name]:
        raise ValueError(
            f"core Metadata field {name} has kind {kind}; Java requires {LEGACY_10_METADATA_FIELDS[name]}"
        )
    key = {"is_current": "current", "is_deleted": "deleted"}.get(name, camel(name))
    call = f"metadata.{name}()"
    argument = f"JValue::Object(&{name})"
    default = "null"
    match kind:
        case MetadataKind.MODE:
            ty, jni, default = "@NonNull EntryMode", "I", "EntryMode.UNKNOWN"
            binding = f"let {name} = convert::entry_mode_to_jint({call});"
            argument = f"JValue::Int({name})"
        case MetadataKind.BOOL:
            ty, jni, default = "boolean", "Z", "false"
            binding = f"let {name} = {call};"
            argument = f"JValue::Bool({name})"
        case MetadataKind.U64:
            ty, jni, default = "long", "J", "0L"
            binding = f"let {name} = {call} as jlong;"
            argument = f"JValue::Long({name})"
        case MetadataKind.OPTION_USER_METADATA:
            ty, jni, default = "Map<String, String>", "Ljava/util/Map;", "Collections.emptyMap()"
            binding = f"let {name} =\n        convert::hashmap_to_jmap(env, {call}.into_iter().flatten())?;"
        case _:
            ty, jni, convert = {
                MetadataKind.OPTION_BOOL: (
                    "Boolean",
                    "Ljava/lang/Boolean;",
                    "option_bool_to_jboolean_object",
                ),
                MetadataKind.OPTION_STR: ("String", "Ljava/lang/String;", "string_to_jstring"),
                MetadataKind.OPTION_TIMESTAMP: ("Instant", "Ljava/time/Instant;", "timestamp_to_jinstant"),
            }[kind]
            binding = f"let {name} = convert::{convert}(env, {call})?;"
    constructor_type, constructor_value = (
        ("int", f"EntryMode.of({key})") if kind == MetadataKind.MODE else (ty, key)
    )
    if name == "is_current":
        doc = "Return whether this metadata describes the current object version. Returns {@code null} when the service did not report whether the version is current."
    elif name == "user_metadata":
        doc = "User-defined metadata of this entry. Empty when the service returns no user metadata."
    else:
        doc = inline_html(accessor.doc)
    return {
        "rust_name": name,
        "camel": key,
        "doc": doc,
        "java_type": ty,
        "constructor_type": constructor_type,
        "constructor_value": constructor_value,
        "legacy_expr": constructor_value if name in LEGACY_10_METADATA_FIELDS else default,
        "jni_type": jni,
        "rust_binding": binding,
        "jni_argument": argument,
    }


def write_checksum_spec():
    def variant_for(wanted):
        variants = [v for v, form in checksum.WRITE_CHECKSUMS if form == wanted]
        if len(variants) != 1:
            raise ValueError(f"Java needs one WriteChecksum variant of form {wanted}, not {variants}")
        return variants[0]

    names = []
    for variant, form in checksum.WRITE_CHECKSUMS:
        if form == WriteChecksumForm.NAME:
            names.append((form.value, variant, len(names)))
    return {
        "algorithms": checksum.CHECKSUM_ALGORITHMS,
        "write_names": names,
        "algorithm_variant": variant_for(WriteChecksumForm.ALGORITHM),
        "algorithm_tag": len(names),
        "digest_variant": variant_for(WriteChecksumForm.DIGEST),
        "digest_tag": len(names) + 1,
        "algorithm_list": ", ".join(n for n, _ in checksum.CHECKSUM_ALGORITHMS),
    }


def select_options_fields(options):
    fields = {}
    unmirrored = {}
    for source, index, label in [
        (options.fields, fields, "field"),
        (options.unmirrored, unmirrored, "unmirrored field"),
    ]:
        for f in source:
            if f.name in index:
                raise ValueError(f"core {options.name} contains duplicate {label} {f.name}")
            index[f.name] = f
    selected = []
    for key, expected in JAVA_OPTIONS_FIELDS[options.name].items():
        if expected == WRITE_CHECKSUM:
            if key not in unmirrored:
                raise ValueError(f"core {options.name} is missing Java unmirrored field {key}")
            selected.append(unmirrored[key])
        else:
            if key not in fields:
                raise ValueError(f"core {options.name} is missing Java field {key}")
            if fields[key].kind != expected:
                raise ValueError(
                    f"core {options.name} field {key} has kind {fields[key].kind}; Java requires {expected}"
                )
            selected.append(fields[key])
    return selected


def option_rs_expr(options, name, kind):
    key = camel(name)
    match kind:
        case OptionKind.OPTION_USIZE if options in ("ListOptions", "WriteOptions"):
            return f'convert::read_jlong_field_to_usize(env, options, "{key}", ErrorKind::ConfigInvalid)?'
        case OptionKind.OPTION_METADATA if options == "WriteOptions":
            converter = "read_metadata_condition_field"
        case OptionKind.USIZE | OptionKind.OPTION_USIZE | OptionKind.OPTION_U64 | OptionKind.OPTION_METADATA:
            return name
        case OptionKind.BYTES_RANGE:
            return "convert::read_range_fields(env, options)?"
        case _ if kind == WRITE_CHECKSUM:
            return f'read_write_checksum(env, options, "{key}")?'
        case _:
            converter = {
                OptionKind.BOOL: "read_bool_field",
                OptionKind.OPTION_STRING: "read_string_field",
                OptionKind.OPTION_TIMESTAMP: "read_instant_field_to_timestamp",
                OptionKind.OPTION_DURATION: "read_duration_field",
                OptionKind.OPTION_STRING_MAP: "read_map_field",
            }[kind]
    return f'convert::{converter}(env, options, "{key}")?'


def option_javadoc(lines, options, current, metadata_names):
    def token(match):
        label, url, reference, path, code = match.groups()
        if url and url.startswith(("https://", "http://")):
            href = escape(url, quote=False).replace('"', "&quot;")
            return f'<a href="{href}">{escape(label.strip("`"), quote=False)}</a>'
        path = (url or reference or path or code).strip("`").removeprefix("crate::")
        sibling = path.removeprefix("Self::")
        fields = JAVA_OPTIONS_FIELDS[options]
        if current != sibling and sibling in fields and fields[sibling] != OptionKind.BYTES_RANGE:
            return "{@link #" + camel(sibling) + "}"
        ty, _, member = path.partition("::")
        if path in SPEC_LINKS:
            return SPEC_LINKS[path]
        if ty == "ErrorKind":
            return "{@link OpenDALException.Code" + ("#" + member if member else "") + "}"
        if not member and (ty in ("Capability", "Metadata") or ty in JAVA_OPTIONS_FIELDS):
            return "{@link " + ty + "}"
        if ty == "Metadata" and member in metadata_names:
            return "{@link Metadata#" + metadata_names[member] + "}"
        if ty == "Capability" or (
            member in JAVA_OPTIONS_FIELDS.get(ty, {})
            and JAVA_OPTIONS_FIELDS[ty][member] != OptionKind.BYTES_RANGE
        ):
            return "{@link " + ty + "#" + camel(member) + "}"
        return "{@code " + path + "}"

    paragraph = " ".join(takewhile(bool, lines))
    parts = []
    pos = 0
    for m in re.finditer(r"\[([^\]]+)\](?:\(([^)]+)\)|\[([^\]]+)\])|\[`([^`]+)`\]|`([^`]+)`", paragraph):
        parts.append(escape(paragraph[pos : m.start()], quote=False))
        parts.append(token(m))
        pos = m.end()
    return "".join(parts) + escape(paragraph[pos:], quote=False)


def option_details(lines, options, current, metadata_names):
    return [
        option_javadoc(p.splitlines(), options, current, metadata_names)
        for p in "\n".join(lines).split("\n\n")[1:]
        if p
    ]


def option_field_javadoc(options, field, metadata_names):
    name = field.name
    key = (options, name)
    summary = option_javadoc(field.doc, options, name, metadata_names)
    paragraphs = option_details(field.doc, options, name, metadata_names)
    details = []
    match key:
        case (
            ("RenameOptions", "if_not_exists")
            | ("RestoreOptions", _)
            | (
                "CopyOptions",
                "replace_metadata"
                | "user_metadata"
                | "content_type"
                | "content_language"
                | "content_disposition"
                | "content_encoding"
                | "cache_control",
            )
            | (
                "ComposeOptions" | "ComposeSourceOptions" | "CopyOptions" | "DeleteOptions" | "WriteOptions",
                "if_not_changed",
            )
            | ("ReaderOptions", "prefetch")
        ):
            details = paragraphs
        case (
            ("CopyOptions", "source_version")
            | ("StatOptions", "checksum")
            | ("DeleteOptions", "recursive")
            | ("WriteOptions", "content_language" | "expires")
            | ("ListOptions", "glob")
            | (
                _,
                "version"
                | "if_match"
                | "if_none_match"
                | "if_version_match"
                | "if_version_not_match"
                | "if_modified_since"
                | "if_unmodified_since"
                | "if_not_exists"
                | "override_content_type"
                | "override_cache_control"
                | "override_content_disposition",
            )
        ):
            details = paragraphs[:1]
        case ("ReadOptions" | "ReaderOptions", "chunk" | "concurrent" | "content_length_hint"):
            key = ("ReadOptions", name)
            if name == "chunk":
                summary = "Target size of each internal range request in bytes."
            elif name == "concurrent":
                summary = "Maximum number of internal chunk requests executed concurrently."
    details.extend(FIELD_DETAILS.get(key, []))
    if key == ("CopyOptions", "source_content_length_hint"):
        details.extend(paragraphs)
    if JAVA_OPTIONS_FIELDS[options][name] == OptionKind.OPTION_TIMESTAMP:
        details.append(INSTANT_RANGE_JAVADOC)
    if name == "if_version_match" and options in ("ReadOptions", "ReaderOptions", "StatOptions"):
        version = "{@code version}" if options == "StatOptions" else "{@link #version}"
        details.append(f"This condition checks the identity of the file selected by {version}.")
    return summary, details


def options_class(options, metadata_names):
    name = options.name
    spec = JAVA_OPTIONS_FIELDS[name]
    imports = set()
    properties = []
    for field in select_options_fields(options):
        key = field.name
        kind = spec[key]
        default = None
        match kind:
            case OptionKind.BYTES_RANGE:
                properties.extend(RANGE_PROPERTIES)
                continue
            case OptionKind.BOOL:
                ty = "boolean"
            case OptionKind.USIZE:
                ty, default = "int", "0" if key == "prefetch" else "1"
            case OptionKind.OPTION_U64 | OptionKind.OPTION_USIZE:
                ty, default = "long", "-1L"
            case OptionKind.OPTION_TIMESTAMP:
                imports.add("java.time.Instant")
                ty = "Instant"
            case OptionKind.OPTION_DURATION:
                imports.add("java.time.Duration")
                ty = "Duration"
            case OptionKind.OPTION_STRING_MAP:
                imports.add("java.util.Map")
                ty = "Map<String, String>"
            case _:
                ty = {
                    OptionKind.OPTION_STRING: "String",
                    OptionKind.OPTION_METADATA: "Metadata",
                    WRITE_CHECKSUM: "WriteChecksum",
                }[kind]
        summary, details = option_field_javadoc(name, field, metadata_names)
        refs = re.findall(r"\bCapability::([a-z][a-z0-9_]*)", "\n".join(field.doc))
        properties.append(
            {
                "camel": camel(key),
                "java_type": ty,
                "default_value": default,
                "summary": summary,
                "details": details,
                "see_also": list(dict.fromkeys("Capability#" + camel(r) for r in refs)),
            }
        )

    # Keep JNI assignments in core order, including defaults for fields Java does not expose.
    rs_fields = []
    for f in options.fields:
        if f.name in spec:
            expr = option_rs_expr(name, f.name, spec[f.name])
        else:
            expr = {
                OptionKind.BOOL: "false",
                OptionKind.USIZE: "0",
                OptionKind.BYTES_RANGE: "Default::default()",
            }.get(f.kind, "None")
        rs_fields.append({"name": f.name, "expr": expr})
    for f in options.unmirrored:
        if f.name in spec:
            rs_fields.append({"name": f.name, "expr": option_rs_expr(name, f.name, spec[f.name])})
    if name == "ReadOptions":
        summary = "Options for a single read or a compatibility {@link OperatorInputStream}."
    elif name == "ReaderOptions":
        summary = "Configures version selection, read conditions, and execution options for an {@link OperatorReader}."
    else:
        summary = option_javadoc(options.doc, name, None, metadata_names)
    if name in ("RenameOptions", "RestoreOptions"):
        details = option_details(options.doc, name, None, metadata_names)
    else:
        details = [*CLASS_DETAILS.get(name, []), "Optional reference fields default to {@code null}."]
    return {
        "name": name,
        "summary": summary,
        "details": details,
        "imports": sorted(imports),
        "properties": properties,
        "rs_name": re.sub(r"(?<!^)([A-Z])", r"_\1", name).lower(),
        "rs_fields": rs_fields,
    }


def generate(out: Output, services: dict[str, parser.Service]):
    env = templates("java", case_java_class_name=class_name)
    src = Path("bindings/java/src")
    managed = src / "main/java/org/apache/opendal"
    errors = rustdoc.error_kind_variants(TYPES / "error.rs")
    out.render(
        env,
        "java",
        managed / "ServiceConfig.java",
        srvs=parser.sorted_services(services, lambda name: name not in ("ftp", "hdfs")),
        make_field=lambda f: make_field(f, errors),
        make_populate_map=make_populate_map,
    )

    manifest = capability.parse_manifest(TYPES / "capability.rs")
    fields = [capability_field(e) for e in manifest.fields]
    hints = [capability_field(e) for e in manifest.hints]
    caps = {
        "fields": fields,
        "hints": hints,
        "jni_sig": "".join("Z" if f["is_bool"] else "J" for f in fields),
        "hints_jni_sig": "Z" * len(hints),
    }
    out.render(env, "capability_java", managed / "Capability.java", **caps)
    out.render(env, "capability_rs", src / "capability.rs", **caps)
    out.render(env, "hints_java", managed / "Hints.java", **caps)

    checksum.check_checksum_variants((TYPES / "checksum.rs").read_text(encoding="utf-8"))
    fields = metadata_fields(metadata.parse_accessors(TYPES / "metadata.rs"))
    for template, path in [
        ("metadata_java", managed / "Metadata.java"),
        ("metadata_rs", src / "metadata.rs"),
    ]:
        out.render(env, template, path, fields=fields, algorithms=checksum.CHECKSUM_ALGORITHMS)
    spec = write_checksum_spec()
    out.render(env, "write_checksum_java", managed / "WriteChecksum.java", **spec)

    parsed = {s.name: s for s in core_options.parse(TYPES / "options.rs")}
    metadata_names = {f["rust_name"]: f["camel"] for f in fields}
    classes = []
    for name in JAVA_OPTIONS_FIELDS:
        if name not in parsed:
            raise ValueError(f"core options are missing Java struct {name}")
        cls = options_class(parsed[name], metadata_names)
        classes.append(cls)
        out.render(env, "options_java", managed / f"{name}.java", **{"class": cls})
    out.render(env, "options_rs", src / "options.rs", classes=classes, **spec)
