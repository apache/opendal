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

"""Generate N-API wrappers and TypeScript service configurations."""

import re
from dataclasses import dataclass, field
from pathlib import Path

from . import capability, checksum, core_options, layer_parser, metadata, parser, rustdoc
from .checksum import WriteChecksumForm
from .core_options import OptionKind
from .metadata import MetadataKind
from .output import TYPES, Output, templates
from .parser import ConfigType

LAYER_CONFIGS = ("concurrent_limit", "retry", "throttle", "timeout")


def generate(out: Output, services: dict[str, parser.Service]):
    binding = Path("bindings/nodejs")
    src = binding / "src"
    env = templates("nodejs")
    features = out.facade_features(binding, "services-all")
    if not any(f.startswith("services-") for f in features):
        raise ValueError("no services-* feature enabled for bindings/nodejs")
    errors = rustdoc.error_kind_variants(TYPES / "error.rs")
    configs, maps, durations = service_configs(services, features, errors)
    layers, layer_durations = layer_configs(features)
    out.render(
        env,
        "config_d_ts",
        binding / "config.d.ts",
        services=configs,
        layers=layers,
    )
    out.render(
        env,
        "config_schema_rs",
        src / "config_schema.rs",
        map_fields=maps,
        duration_fields=durations,
        layer_duration_fields=layer_durations,
    )
    out.render(env, "error_kind_rs", src / "error_kind.rs", kinds=errors)

    manifest = capability.parse_manifest(TYPES / "capability.rs")
    fields = [entry.as_field() for entry in manifest.fields]
    out.render(env, "capability_rs", src / "capability.rs", fields=fields, hints=manifest.hints)
    accessors = metadata.parse_accessors(TYPES / "metadata.rs")
    out.render(env, "metadata_rs", src / "metadata.rs", fields=[metadata_field(a) for a in accessors])
    out.render(
        env, "checksum_rs", src / "checksum.rs", **checksum_context(checksum.parse(TYPES / "checksum.rs"))
    )

    structs = {s.name: s for s in core_options.parse(TYPES / "options.rs")}
    names = {f.name for f in fields}
    for spec in OPTIONS:
        context = options_context(spec, structs, names)
        # The template's `path` flag shares its name with Output.render's destination.
        content = env.get_template("options_rs.j2").render(context)
        out.write(src / "options" / f"{spec.module}.rs", content + "\n")


def pascal(name):
    return "".join(w[:1].upper() + w[1:] for w in re.split("[-_]", name))


def camel(name):
    value = pascal(name)
    return value[:1].lower() + value[1:]


def layer_configs(features):
    types = {"bool": "boolean", "integer": "number", "float": "number", "duration": "number"}
    layers = []
    durations = []
    for name, configs in layer_parser.binding_layers(LAYER_CONFIGS, features):
        fields = []
        keys = []
        for config in configs:
            doc = config.summary.replace("*/", r"*\/")
            if config.value_type == "duration":
                keys.append(config.registry_key)
                if "millisecond" not in doc.lower():
                    doc = f"{doc} In milliseconds." if doc else "Duration in milliseconds."
            fields.append(
                {
                    "js_name": camel(config.registry_key),
                    "ts_type": types.get(config.value_type, "string"),
                    "required": config.required,
                    "doc": doc,
                }
            )
        if keys:
            durations.append({"name": name, "fields": keys})
        layers.append({"name": name, "interface_name": pascal(name) + "LayerConfig", "fields": fields})
    return layers, durations


def config_field(config, names, errors):
    def rewrite(code):
        target = rustdoc.resolve_service_code_span(code, errors)
        if target == "Operator":
            return "`Operator`"
        if target:
            return f"`ErrorKind.{target}`"
        if code in names:
            return f"`{names[code]}`"

    def jsdoc(value):
        doc = rustdoc.rewrite_service_doc(value, str, rewrite)
        return " ".join(doc.replace("*/", "*\\/").split())

    doc = jsdoc(config.comments.strip())
    match config.value:
        case ConfigType.BOOL:
            ty = "boolean"
        case ConfigType.STRING:
            ty = "string"
        case ConfigType.DURATION:
            ty = "number"
            doc += " Duration in milliseconds."
        case ConfigType.VEC:
            ty = "string[]"
            doc += " A list of strings; serialized as a comma-separated value."
        case ConfigType.HASH_MAP:
            ty = "Record<string, string>"
        case ConfigType.USIZE | ConfigType.U64 | ConfigType.I64 | ConfigType.U32 | ConfigType.U16:
            ty = "number"
        case _:
            raise ValueError(f"unsupported Node.js config type {config.value}")
    deprecated = None
    if config.deprecated:
        since = config.deprecated.since.strip()
        note = jsdoc(config.deprecated.note)
        if since:
            deprecated = f"Since {since}: {note}" if note else f"Since {since}."
        else:
            deprecated = note or "Deprecated."
    return {
        "js_name": names[config.name],
        "ts_type": ty,
        "required": not config.optional and config.value == ConfigType.STRING,
        "doc": doc.strip(),
        "deprecated": deprecated,
    }


def service_configs(services, features, errors):
    supported = {None, *features}
    enabled = parser.sorted_services(services, lambda name: parser.service_feature(name) in supported)
    configs, maps, durations = [], [], []
    for name in sorted(enabled, key=lambda n: n.replace("_", "-")):
        scheme = name.replace("_", "-")
        config = enabled[name].config
        names = {c.name: camel(c.name) for c in config}
        seen = set()
        for c in config:
            js = names[c.name]
            if js == "scheme":
                raise ValueError(f"service {scheme} has a config field that collides with scheme")
            if js in seen:
                raise ValueError(f"service {scheme} has duplicate camelCase config field {js}")
            seen.add(js)
            if re.sub(r"(?<!^)([A-Z])", r"_\1", js).lower() != c.name:
                raise ValueError(f"service {scheme} config field {c.name} ({js}) does not round-trip")
        for kind, output in [(ConfigType.HASH_MAP, maps), (ConfigType.DURATION, durations)]:
            if keys := [c.name for c in config if c.value == kind]:
                output.append({"scheme": scheme, "feature": parser.service_feature(name), "fields": keys})
        configs.append(
            {
                "scheme": scheme,
                "interface_name": pascal(name) + "Config",
                "fields": [config_field(c, names, errors) for c in config],
            }
        )
    return configs, maps, durations


def metadata_field(accessor: metadata.MetadataAccessor):
    name, doc = accessor.name, accessor.doc
    call = f"self.0.{name}()"
    napi, note = "getter", ""
    copy_note = "Each read returns a new object, so mutating it does not update this `Metadata`."
    kind = None if name == "checksum" else accessor.into_field().kind
    match kind:
        case None:
            if accessor.output != "Option<Checksum>":
                raise ValueError(
                    "core Metadata::checksum changed its return type; update the Node.js mapping"
                )
            ty = "napi::Result<Option<crate::checksum::Checksum>>"
            call += ".map(crate::checksum::Checksum::try_from).transpose()"
            note = copy_note
        case MetadataKind.MODE:
            ty = "crate::EntryMode"
            call += ".into()"
        case MetadataKind.BOOL:
            ty, napi = "bool", ""
        case MetadataKind.U64:
            ty = "u64"
        case MetadataKind.OPTION_BOOL:
            ty, napi = "Option<bool>", ""
            note = "Returns `null` when the service does not report it."
        case MetadataKind.OPTION_STR | MetadataKind.OPTION_TIMESTAMP:
            ty = "Option<String>"
            call += ".map(|v| v.to_string())"
            if kind == MetadataKind.OPTION_TIMESTAMP:
                note = "The time is formatted as RFC 3339, like `1996-12-19T16:39:57Z`."
        case MetadataKind.OPTION_USER_METADATA:
            ty = "Option<std::collections::HashMap<String, String>>"
            call += ".map(|m| m.into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())"
            doc = f"Return a copy of this entry's {name.replace('_', ' ')} as a plain object, or `null` when absent."
            note = copy_note
    return {
        "name": name,
        "kind": kind,
        "doc": doc,
        "note": note,
        "napi": napi,
        "rs_type": ty,
        "rs_expr": call,
    }


def checksum_context(core: checksum.CoreChecksum):
    if [name for name, _ in core.fields] != ["algo", "value"]:
        raise ValueError("map each core Checksum field to a Node.js property")

    def variant(form):
        variants = [v for v, f in checksum.WRITE_CHECKSUMS if f == form]
        if len(variants) != 1:
            raise ValueError(f"Node.js needs one WriteChecksum variant of form {form}, got {variants}")
        return variants[0]

    algorithms = [f"'{name}'" for name, _ in checksum.CHECKSUM_ALGORITHMS]
    names = [(f.value, v) for v, f in checksum.WRITE_CHECKSUMS if f == WriteChecksumForm.NAME]
    return {
        "doc": core.doc,
        "fields": [("algorithm", core.fields[0][1]), ("value", core.fields[1][1])],
        "algorithm_ts": " | ".join(algorithms),
        "algorithms": checksum.CHECKSUM_ALGORITHMS,
        "write_names": names,
        "algorithm_variant": variant(WriteChecksumForm.ALGORITHM),
        "digest_variant": variant(WriteChecksumForm.DIGEST),
        "algorithm_list": ", ".join(algorithms),
        "write_list": ", ".join([f"'{name}'" for name, _ in names] + algorithms),
    }


def write_checksum_type():
    forms = {
        WriteChecksumForm.NAME: f"'{WriteChecksumForm.NAME.value}'",
        WriteChecksumForm.ALGORITHM: "Checksum['algorithm']",
        WriteChecksumForm.DIGEST: "(Omit<Checksum, 'value'> & { value: Uint8Array })",
    }
    return " | ".join(forms[f] for _, f in checksum.WRITE_CHECKSUMS if f != WriteChecksumForm.DEFERRED)


@dataclass(frozen=True)
class JsType:
    kind: OptionKind | None
    rs_type: str
    expr: str
    ts_type: str = ""
    note: tuple[str, ...] = ()


STRING = JsType(OptionKind.OPTION_STRING, "Option<String>", "value.{name}")
BOOL = JsType(OptionKind.BOOL, "Option<bool>", "value.{name}.unwrap_or_default()")
U32 = JsType(OptionKind.OPTION_USIZE, "Option<u32>", "value.{name}.map(|v| v as usize)")
COUNT = JsType(
    OptionKind.USIZE,
    "Option<f64>",
    'value.{name}.map(|v| crate::validate::parse_count(v, "{js}", 0)).transpose()?.unwrap_or_default()',
    note=("The value must be an integer between 0 and 4294967295.",),
)
U32_OR_ZERO = JsType(OptionKind.USIZE, "Option<u32>", "value.{name}.unwrap_or_default() as usize")
TIMESTAMP = JsType(
    OptionKind.OPTION_TIMESTAMP,
    "Option<String>",
    'value.{name}.map(|v| super::parse_timestamp(&v, "{js}")).transpose()?',
    note=(
        "Pass an ISO 8601 string, such as `2024-01-01T00:00:00Z` or the result",
        "of `Date.prototype.toISOString()`. A string that does not parse fails",
        "the operation.",
    ),
)
STRING_MAP = JsType(
    OptionKind.OPTION_STRING_MAP, "Option<std::collections::HashMap<String, String>>", "value.{name}"
)
SECONDS = JsType(
    OptionKind.OPTION_DURATION,
    "Option<f64>",
    "value.{name}.map(crate::validate::parse_expires_secs).transpose()?",
    note=("The unit is seconds. The value must be an integer between 1 and 4294967295.",),
)
BIG_INT = "Option<napi::bindgen_prelude::BigInt>"
BIG_INT_NOTE = ("A negative value, or one above `2^64 - 1`, fails the operation.",)
OFFSET_SIZE = JsType(OptionKind.BYTES_RANGE, BIG_INT, "super::bytes_range(value.offset, value.size)?")
U64_BIG_INT = JsType(
    OptionKind.OPTION_U64,
    BIG_INT,
    'value.{name}.map(|v| super::bigint_to_u64(&v, "{js}")).transpose()?',
    note=BIG_INT_NOTE,
)
USIZE_BIG_INT = JsType(
    OptionKind.OPTION_USIZE,
    BIG_INT,
    'value.{name}.map(|v| super::bigint_to_usize(&v, "{js}")).transpose()?',
    note=BIG_INT_NOTE,
)
METADATA = JsType(
    OptionKind.OPTION_METADATA,
    "Option<super::MetadataArg>",
    "value.{name}.map(super::MetadataArg::into_inner)",
    ts_type="Metadata",
    note=(
        "Pass a `Metadata` that this binding returned, such as the result of",
        "`stat()` or `statSync()`. Another value fails the operation.",
    ),
)
WRITE_CHECKSUM = JsType(
    None,
    "Option<napi::bindgen_prelude::Either<String, crate::checksum::Checksum>>",
    "value.{name}.map(crate::checksum::write_checksum).transpose()?",
    ts_type=write_checksum_type(),
)


@dataclass
class Options:
    name: str
    module: str
    fields: dict[str, JsType]
    renamed: dict[str, str] = field(default_factory=dict)
    docs: dict[str, list[str]] = field(default_factory=dict)
    rewrites: tuple[tuple[str, str], ...] = ()
    path_type: str | None = None


OPTIONS = (
    Options(
        "ListOptions",
        "list",
        {
            "limit": U32,
            "start_after": STRING,
            "recursive": BOOL,
            "versions": BOOL,
            "deleted": BOOL,
            "glob": STRING,
        },
        rewrites=(
            (
                "otherwise OpenDAL evaluates patterns\nclient-side when `Fallbacks::glob_list` is enabled.",
                "otherwise OpenDAL evaluates\npatterns client-side.",
            ),
        ),
    ),
    Options(
        "StatOptions",
        "stat",
        {
            "version": STRING,
            "if_match": STRING,
            "if_none_match": STRING,
            "if_modified_since": TIMESTAMP,
            "if_unmodified_since": TIMESTAMP,
            "override_content_type": STRING,
            "override_cache_control": STRING,
            "override_content_disposition": STRING,
            "if_version_match": STRING,
            "if_version_not_match": STRING,
            "checksum": BOOL,
        },
    ),
    Options(
        "DeleteOptions",
        "delete",
        {
            "version": STRING,
            "recursive": BOOL,
            "if_match": STRING,
            "if_none_match": STRING,
            "if_version_match": STRING,
            "if_version_not_match": STRING,
            "if_not_changed": METADATA,
        },
    ),
    Options(
        "ReadOptions",
        "read",
        {
            "version": STRING,
            "concurrent": COUNT,
            "chunk": U32,
            "range": OFFSET_SIZE,
            "if_match": STRING,
            "if_none_match": STRING,
            "if_modified_since": TIMESTAMP,
            "if_unmodified_since": TIMESTAMP,
            "override_content_type": STRING,
            "override_cache_control": STRING,
            "override_content_disposition": STRING,
            "limit": U64_BIG_INT,
            "if_version_match": STRING,
            "if_version_not_match": STRING,
            "content_length_hint": U64_BIG_INT,
        },
        renamed={
            "override_content_type": "content_type",
            "override_cache_control": "cache_control",
            "override_content_disposition": "content_disposition",
        },
        docs={
            "chunk": [
                "Set the chunk size in bytes. An omitted value or `0` reads the range in a single request.",
                "",
                "A read with a positive `chunk` and no `size` first stats the file to learn its",
                "length, unless `contentLengthHint` is set. That stat carries the read's version",
                "and conditions, and needs their stat capabilities, such as",
                "`Capability.statWithIfModifiedSince` for `ifModifiedSince`. Missing stat support",
                "fails the read with an error of kind `Unsupported`.",
            ],
            "offset": [
                "Read from this byte offset instead of from the start of the file.",
                "",
                "An offset at or beyond the end of the file can return an empty buffer or",
                "fail the read, depending on the service and on `chunk`. A negative value,",
                "or one above `2^64 - 1`, fails the operation.",
            ],
            "size": [
                "Read this many bytes from `offset`. Without `size`, the read continues to",
                "the end of the file.",
                "",
                "A `size` of `0n` validates the other options, then returns an empty buffer",
                "without accessing storage. A file that ends before `offset` plus `size`",
                "fails the read. A negative value, or one above `2^64 - 1`, fails the",
                "operation.",
            ],
        },
        rewrites=(
            (
                "A read with a zero limit or an empty range validates",
                "A read with `{ limit: 0n }` or `{ size: 0n }` validates",
            ),
            (
                "A non-zero limit on a forward selection starting at or beyond EOF\n",
                "A non-zero `limit` with an `offset` at or beyond the end of the file\n",
            ),
            (
                "Without a limit, bounded forward ranges require the\nfull requested length.",
                "Without a `limit`, a read with a `size` requires the\nfull requested length.",
            ),
            (
                "Setting a limit",
                "Setting a `limit`",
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
        "ReaderOptions",
        "reader",
        {
            "version": STRING,
            "concurrent": COUNT,
            "chunk": U32,
            "prefetch": U32_OR_ZERO,
            "if_match": STRING,
            "if_none_match": STRING,
            "if_modified_since": TIMESTAMP,
            "if_unmodified_since": TIMESTAMP,
            "if_version_match": STRING,
            "if_version_not_match": STRING,
            "content_length_hint": U64_BIG_INT,
        },
        docs={
            "chunk": [
                "Set the chunk size in bytes. An omitted value or `0` reads the file in a single request.",
                "",
                "`reader()` and `readerSync()` with a positive `chunk` first stat the file to learn",
                "its length, unless `contentLengthHint` is set. That stat carries the version and",
                "conditions. Missing stat support for any of them fails reader creation with an",
                "error of kind `Unsupported`. For example, `ifModifiedSince`",
                "requires `Capability.statWithIfModifiedSince`.",
            ],
        },
        rewrites=(
            (
                (
                    "Without `chunk`, only `crate::Reader::fetch`\n"
                    "reads concurrently, with one request per merged range."
                ),
                "Without `chunk`, `reader()` and `readerSync()` do not read concurrently.",
            ),
            (
                "Creating the reader checks the options and capabilities\nwithout accessing storage.",
                (
                    "Without a positive `chunk`, `reader()` and `readerSync()` check the\n"
                    "options and capabilities without accessing storage, so a missing file or a\n"
                    "failed condition surfaces when reading from the returned reader. With a\n"
                    "positive `chunk` and no `contentLengthHint`, they first stat the file, so\n"
                    "either can fail `reader()` and `readerSync()` instead."
                ),
            ),
        ),
    ),
    Options(
        "WriteOptions",
        "write",
        {
            "append": BOOL,
            "chunk": USIZE_BIG_INT,
            "content_type": STRING,
            "content_disposition": STRING,
            "cache_control": STRING,
            "content_encoding": STRING,
            "user_metadata": STRING_MAP,
            "if_match": STRING,
            "if_none_match": STRING,
            "if_not_exists": BOOL,
            "concurrent": COUNT,
            "content_language": STRING,
            "expires": SECONDS,
            "if_version_match": STRING,
            "if_version_not_match": STRING,
            "if_not_changed": METADATA,
            "checksum": WRITE_CHECKSUM,
        },
        rewrites=(
            (
                (
                    "Creating a writer does not access storage, so\n"
                    "depending on the service, a check against the stored file fails while\n"
                    "writing or when closing the writer. Combining `ifNotChanged` with a\n"
                    "conflicting `ifMatch` or `ifVersionMatch` fails before the writer\n"
                    "exists, without accessing storage."
                ),
                (
                    "`writer()` and `writerSync()` do not access storage, so depending on\n"
                    "the service, a check against the stored file fails the returned\n"
                    "writer's `write()` or `close()`. Combining `ifNotChanged` with a\n"
                    "conflicting `ifMatch` or `ifVersionMatch` fails `writer()` and\n"
                    "`writerSync()` before a writer exists, without accessing storage."
                ),
            ),
            (
                (
                    "`crate::Operator::write_with` and `crate::Operator::write_options`\n"
                    "without `chunk` pass the whole buffer to the service writer as one\n"
                    "write. A service that splits the buffer internally, such as `fs` with\n"
                    "`direct_io` on Linux, can write the parts concurrently."
                ),
                (
                    "`write()` and `writeSync()` without `chunk` pass their content to the\n"
                    "service writer as one write. A service that splits the buffer\n"
                    "internally, such as `fs` with `direct_io` on Linux, can write the\n"
                    "parts concurrently."
                ),
            ),
            (
                "`0` has the same behavior as omitting it\n- When chunk size is set:",
                "`0n` has the same behavior as omitting it\n- When chunk size is set:",
            ),
            (
                (
                    ". With that capability,\n"
                    "a zero duration produces an error of kind `ConfigInvalid` before the\n"
                    "writer opens. Durations outside the service's supported range return\n"
                    "the same error during the write."
                ),
                (
                    ".\n"
                    "A duration that the service cannot represent produces an error of kind\n"
                    "`ConfigInvalid` during the write or when closing a writer.\n"
                    "\n"
                    "Invalid values such as `0` fail with `InvalidArg` during argument validation,\n"
                    "before OpenDAL checks service capabilities."
                ),
            ),
            (
                (
                    "`WriteChecksum::Any` and `WriteChecksum::Fast` allow verification\n"
                    "at the part or block level. `WriteChecksum::Algo` and\n"
                    "`WriteChecksum::Expected` require full-file verification before\n"
                    "commit. The write result's `Metadata::checksum` carries a verified\n"
                    "full-file checksum when the service produces one."
                ),
                (
                    "`'any'` allows verification at the part or block level. An algorithm\n"
                    "name and a `Checksum` require full-file verification before commit.\n"
                    "`write()` and `writeSync()` return a `Metadata` whose `checksum`\n"
                    "carries a verified full-file checksum when the service produces one."
                ),
            ),
            (
                (
                    "\n"
                    "\n"
                    "A writer with a checksum reads every copied range from the source and\n"
                    "uploads it again when using `crate::Writer::copy_from`. Each copied\n"
                    "byte costs download and upload bandwidth."
                ),
                "",
            ),
            (
                "Append always rejects\n`Algo` and `Expected`.",
                "Append always rejects\nan algorithm name and a `Checksum`.",
            ),
            (
                "which may be\na non-temporary an error of kind `Unexpected`.",
                "which may be\na non-temporary error of kind `Unexpected`.",
            ),
            (
                "returns a\nnon-temporary an error of kind `Unexpected` and",
                "produces a\nnon-temporary error of kind `Unexpected`, and",
            ),
        ),
    ),
    Options(
        "CopyOptions",
        "copy",
        {
            "if_not_exists": BOOL,
            "if_match": STRING,
            "if_none_match": STRING,
            "if_version_match": STRING,
            "if_version_not_match": STRING,
            "if_not_changed": METADATA,
            "source_version": STRING,
            "replace_metadata": BOOL,
            "user_metadata": STRING_MAP,
            "content_type": STRING,
            "content_language": STRING,
            "content_disposition": STRING,
            "content_encoding": STRING,
            "cache_control": STRING,
            "source_content_length_hint": U64_BIG_INT,
            "concurrent": COUNT,
            "chunk": USIZE_BIG_INT,
        },
        rewrites=(
            (
                (
                    "It can use\n"
                    "the value to plan copied ranges and to construct the returned metadata.\n"
                    "An incorrect value can therefore cause incomplete copy planning, failed\n"
                    "requests, or incorrect result metadata."
                ),
                (
                    "It can use\n"
                    "the value to plan copied ranges. An incorrect value can therefore cause\n"
                    "incomplete copy planning or failed requests."
                ),
            ),
            (
                "Sets concurrent copy operations for this copier.",
                "Sets concurrent copy operations for this copy.",
            ),
            (
                "`0` has the same behavior as omitting it.",
                "`0n` has the same behavior as omitting it.",
            ),
        ),
    ),
    Options(
        "RenameOptions",
        "rename",
        {
            "if_not_exists": BOOL,
        },
    ),
    Options(
        "RestoreOptions",
        "restore",
        {
            "version": STRING,
            "if_not_exists": BOOL,
        },
    ),
    Options(
        "DeleterOptions",
        "deleter",
        {
            "concurrent": COUNT,
        },
        rewrites=(
            (
                "Options for creating a `crate::Deleter`.",
                "Options for `deleter()`, `deleterSync()`, `remove()` and `removeSync()`.",
            ),
        ),
    ),
    Options(
        "ComposeOptions",
        "compose",
        {
            "cache_control": STRING,
            "content_type": STRING,
            "content_disposition": STRING,
            "content_encoding": STRING,
            "user_metadata": STRING_MAP,
            "if_match": STRING,
            "if_none_match": STRING,
            "if_version_match": STRING,
            "if_version_not_match": STRING,
            "if_not_exists": BOOL,
            "if_not_changed": METADATA,
            "concurrent": COUNT,
        },
    ),
    Options(
        "ComposeSourceOptions",
        "compose_source",
        {
            "version": STRING,
            "if_match": STRING,
            "if_not_changed": METADATA,
        },
        rewrites=(
            (
                "Options for one complete source object in a composition.",
                "One complete source object of `compose()` and `composeSync()`, with its\noptions.",
            ),
        ),
        path_type="ComposeSource",
    ),
)


PERFORMANCE_GUIDE = (
    "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance) "
    "for more details."
)


def js_doc(lines: list[str], spec: Options, capabilities: set[str]):
    def code_span(code):
        key = code.removeprefix(spec.name + "::").removeprefix("Self::")
        if key in spec.fields and spec.fields[key] != OFFSET_SIZE:
            return camel(spec.renamed.get(key, key))
        if code == "Metadata::content_language":
            return "Metadata.contentLanguage"
        path = code.removeprefix("crate::")
        if path.startswith("Capability::"):
            key = path.removeprefix("Capability::")
            if key in capabilities:
                return "Capability." + camel(key)

    def link(match):
        label, page = match.groups()
        if page in ("conditional_operations", "checksum"):
            return f"[{label}](https://opendal.apache.org/docs/specifications/{page.replace('_', '-')}/)"
        return label

    paragraphs = []
    for paragraph in "\n".join(lines).split("\n\n"):
        if paragraph.replace("\n", " ") == PERFORMANCE_GUIDE:
            continue
        if spec.name == "WriteOptions" and "`crate::Reader::metadata`" in paragraph:
            paragraphs.append(
                "A later `stat()` or `statSync()` returns the stored `userMetadata`\nwhen the service exposes it."
            )
            continue
        paragraph = re.sub(r"\[([^\[\]]*)\]\[crate::docs::specs::([^\]]*)\]", link, paragraph)
        paragraphs.append(
            "\n".join(rustdoc.rewrite_code_spans(line, code_span) for line in paragraph.split("\n"))
        )
    doc = "\n\n".join(paragraphs)
    doc = doc.replace("`crate::ErrorKind::Unsupported`", "an error of kind `Unsupported`")
    doc = doc.replace("`Some(0)` has the same behavior as `None`", "`0` has the same behavior as omitting it")
    for kind in (
        "NotFound",
        "ConditionNotMatch",
        "Conflict",
        "ConfigInvalid",
        "RangeNotSatisfied",
        "ChecksumMismatch",
        "Unexpected",
    ):
        reference = f"`crate::ErrorKind::{kind}`"
        error = f"an error of kind `{kind}`"
        doc = (
            doc.replace("returns " + reference, "produces " + error)
            .replace("returns\n" + reference, "produces\n" + error)
            .replace(reference, error)
        )
    return doc


def options_context(spec: Options, structs: dict[str, core_options.OptionsStruct], capabilities: set[str]):
    if spec.name not in structs:
        raise ValueError(f"core has no options struct {spec.name}")
    core = structs[spec.name]
    unused = dict(spec.rewrites)

    def rewrite(lines):
        doc = js_doc(lines, spec, capabilities)
        for old, new in spec.rewrites:
            if old in doc:
                doc = doc.replace(old, new)
                unused.pop(old, None)
        return doc.split("\n") if doc else []

    doc = rewrite(core.doc)
    fields = []
    if spec.path_type:
        fields.append(
            {
                "name": "path",
                "rs_type": "String",
                "ts_type": "",
                "doc": [
                    "The path of the source object.",
                    "",
                    "A string in the sources array is the same as an object with only this",
                    "`path`.",
                ],
            }
        )
    expressions = {}
    for key, form in spec.fields.items():
        source = core.fields if form.kind is not None else core.unmirrored
        field = next((f for f in source if f.name == key), None)
        if not field:
            label = "field" if form.kind is not None else "unmirrored field"
            raise ValueError(f"core {spec.name} has no {label} {key}")
        if form.kind is not None and field.kind != form.kind:
            raise ValueError(f"core {spec.name}::{key} is {field.kind}, but its JS type requires {form.kind}")
        name = spec.renamed.get(key, key)
        expressions[key] = form.expr.format(name=name, js=camel(name))
        for member in ("offset", "size") if form == OFFSET_SIZE else (name,):
            if member in spec.docs:
                lines = spec.docs[member].copy()
            elif form == OFFSET_SIZE:
                raise ValueError(f"{spec.name}::{member} needs a JS doc for the range")
            else:
                lines = rewrite(field.doc)
            if form.note:
                lines.extend(["", *form.note])
            fields.append({"name": member, "rs_type": form.rs_type, "ts_type": form.ts_type, "doc": lines})
    fallible = any("?" in expr for expr in expressions.values())
    if fallible and spec.path_type:
        raise ValueError(f"{spec.name} with a path member needs an infallible conversion")
    if unused:
        raise ValueError(
            f"core {spec.name} docs no longer contain {next(iter(unused))!r}; review its Node.js rewrite"
        )
    conversions = [
        {"name": f.name, "expr": expressions.get(f.name, "Default::default()")} for f in core.fields
    ]
    conversions.extend(
        {"name": f.name, "expr": expressions[f.name]} for f in core.unmirrored if f.name in expressions
    )
    return {
        "name": spec.name,
        "js_name": spec.path_type or spec.name,
        "path": bool(spec.path_type),
        "doc": doc,
        "fields": fields,
        "conversions": conversions,
        "fallible": fallible,
    }
