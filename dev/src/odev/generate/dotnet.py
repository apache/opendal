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
from html import escape
from itertools import takewhile
from pathlib import Path

from . import capability, checksum, core_options, metadata, parser, rustdoc
from .checksum import WriteChecksumForm
from .core_options import OptionKind
from .metadata import MetadataKind
from .output import TYPES, Output, templates
from .parser import ConfigType

OPERATIONS = (
    "read",
    "write",
    "stat",
    "list",
    "delete",
    "copy",
    "rename",
    "restore",
    "compose",
    "compose_source",
)


def pascal_case(name: str) -> str:
    return "".join(word.capitalize() for word in re.split("[-_]", name))


EXPOSED_OPTIONS = {pascal_case(op) + "Options": op for op in OPERATIONS}


def xml(value: str) -> str:
    return escape(value, quote=False)


def generate(out: Output, services: dict[str, parser.Service]):
    env = templates("dotnet")
    src = Path("bindings/dotnet/src")
    managed = Path("bindings/dotnet/OpenDAL")
    interop = managed / "Interop/NativeObject"

    manifest = capability.parse_manifest(TYPES / "capability.rs")
    fields = [capability_field(e) for e in manifest.fields]
    hints = [capability_field(e) for e in manifest.hints]
    out.render(env, "capability_rs", src / "capability.rs", fields=fields, hints=hints)
    for name, entries in [("Capability", fields), ("Hints", hints)]:
        out.render(env, "capability_public_cs", managed / f"{name}.cs", name=name, fields=entries)
        out.render(env, "capability_interop_cs", interop / f"OpenDAL{name}.cs", name=name, fields=entries)

    checksum.check_checksum_variants((TYPES / "checksum.rs").read_text(encoding="utf-8"))
    intents = {}
    for variant, form in checksum.WRITE_CHECKSUMS:
        if form == WriteChecksumForm.DEFERRED:
            continue
        match form:
            case WriteChecksumForm.NAME:
                name, tag = "any", 1
            case WriteChecksumForm.ALGORITHM:
                name, tag = "algorithm", 2
            case WriteChecksumForm.DIGEST:
                name, tag = "expected", 3
            case _:
                raise ValueError(f"unmapped .NET write checksum intent: {form}")
        if name in intents:
            raise ValueError(f"duplicate .NET write checksum intent: {name}")
        intents[name] = {"tag": tag, "variant": variant}
    for template, path in [
        ("checksum_rs", src / "checksum.rs"),
        ("write_checksum_cs", managed / "Options/WriteChecksum.cs"),
    ]:
        out.render(env, template, path, algorithms=checksum.CHECKSUM_ALGORITHMS, intents=intents)

    source = TYPES / "metadata.rs"
    fields = [metadata_accessor(a) for a in metadata.parse_accessors(source)]
    validate_metadata_rebuild(fields, metadata.parse_builder_setters(source))
    out.render(env, "metadata_rs", src / "metadata.rs", fields=fields)
    out.render(env, "metadata_interop_cs", interop / "OpenDALMetadata.cs", fields=fields)
    out.render(env, "metadata_public_cs", managed / "Metadata.cs", fields=fields)

    structs = {s.name: s for s in core_options.parse(TYPES / "options.rs")}
    classes = []
    for name, operation in EXPOSED_OPTIONS.items():
        if name not in structs:
            raise ValueError(f"options struct {name} not found in options.rs")
        classes.append(options_class(structs[name], operation))
    out.render(env, "options_rs", src / "options.rs", classes=classes)
    for cls in classes:
        out.render(env, "options_cs", managed / "Options" / (cls["name"] + ".cs"), **{"class": cls})

    errors = rustdoc.error_kind_variants(TYPES / "error.rs")
    enabled = parser.sorted_services(services, lambda name: name not in ("foyer", "ftp", "hdfs"))
    for name, service in enabled.items():
        scheme = "huggingface" if name == "hf" else name.replace("_", "-")
        cls = pascal_case(scheme)
        out.render(
            env,
            "service_config",
            managed / "ServiceConfig" / f"{cls}ServiceConfig.cs",
            service=name,
            class_name=cls,
            scheme=scheme,
            fields=[config_field(c, errors) for c in service.config],
        )


def capability_field(entry):
    pascal = pascal_case(entry.name)
    return {
        "name": entry.name,
        "pascal": pascal,
        "camel": pascal[0].lower() + pascal[1:],
        "is_bool": entry.kind != capability.ManifestKind.LIMIT,
        "doc": xml(entry.doc),
    }


def metadata_accessor(accessor: metadata.MetadataAccessor):
    name = accessor.name
    pascal = "ETag" if name == "etag" else pascal_case(name)
    camel = "etag" if name == "etag" else pascal[0].lower() + pascal[1:]

    def part(suffix, rs_type, interop_type):
        return {
            "name": name + suffix,
            "pascal": pascal + pascal_case(suffix),
            "rs_type": rs_type,
            "interop_type": interop_type,
        }

    doc_xml = xml(accessor.doc)
    rs_release = rs_rebuild = ""
    kind = accessor.into_field().kind if name != "checksum" else None
    match kind:
        case None:
            if accessor.output != "Option<Checksum>":
                raise ValueError("core Metadata::checksum changed its return type; update the .NET mapping")
            algorithms = ", ".join(n for n, _ in checksum.CHECKSUM_ALGORITHMS)
            doc_xml = f'Gets the full-file checksum algorithm and raw digest bytes, or <see langword="null"/> when the service did not report one. Algorithm names are {algorithms}. Each read returns a copy of the digest. The digest is not a hex or base64 string; CRC bytes are big-endian.'
            parts = [
                part("_has_value", "u8", "byte"),
                part("_algorithm", "*mut c_char", "IntPtr"),
                part("_value", "*mut u8", "IntPtr"),
                part("_len", "usize", "nuint"),
            ]
            rs_from = "crate::checksum::into_parts(metadata.checksum())"
            rs_release = "crate::checksum::release_parts(&mut metadata.checksum_algorithm, &mut metadata.checksum_value, &mut metadata.checksum_len);"
            cs_type = "(string Algorithm, byte[] Value)?"
            cs_read = "ChecksumHasValue != 0 ? (Utilities.ReadUtf8(ChecksumAlgorithm), Utilities.ReadBytes(ChecksumValue, ChecksumLen)) : null"
            rs_rebuild = (
                "if let Some(value) = unsafe { crate::checksum::borrowed_parts(\n"
                "            self.checksum_has_value,\n"
                "            self.checksum_algorithm,\n"
                "            self.checksum_value,\n"
                "            self.checksum_len,\n"
                "        ) }? {\n"
                "            builder.checksum(value);\n"
                "        }"
            )
            cs_write = (
                "if (metadata.Checksum is { } checksum)\n"
                "        {\n"
                "            native.ChecksumHasValue = 1;\n"
                "            native.ChecksumAlgorithm = writer.String(checksum.Algorithm);\n"
                "            (native.ChecksumValue, native.ChecksumLen) = writer.Bytes(checksum.Value);\n"
                "        }"
            )
        case MetadataKind.MODE:
            parts = [part("", "i32", "int")]
            rs_from = f"crate::utils::entry_mode_code(metadata.{name}())"
            cs_type = "EntryMode"
            cs_read = f"Utilities.ToEntryMode({pascal})"
            cs_write = f"native.{pascal} = (int)metadata.{pascal};"
        case MetadataKind.U64:
            parts = [part("", "u64", "ulong")]
            rs_from = f"metadata.{name}()"
            cs_type = "ulong"
            cs_read = pascal
            cs_write = f"native.{pascal} = metadata.{pascal};"
        case MetadataKind.BOOL:
            parts = [part("", "u8", "byte")]
            rs_from = f"u8::from(metadata.{name}())"
            cs_type = "bool"
            cs_read = f"{pascal} != 0"
            rs_rebuild = f"builder.{name}(self.{name} != 0);"
            cs_write = f"native.{pascal} = metadata.{pascal} ? (byte)1 : (byte)0;"
        case MetadataKind.OPTION_BOOL:
            parts = [part("_has_value", "u8", "byte"), part("", "u8", "byte")]
            rs_from = f"crate::utils::optional_bool(metadata.{name}())"
            cs_type = "bool?"
            cs_read = f"{pascal}HasValue != 0 ? {pascal} != 0 : null"
            rs_rebuild = f"builder.{name}((self.{name}_has_value != 0).then_some(self.{name} != 0));"
            cs_write = (
                f"if (metadata.{pascal} is {{ }} {camel})\n"
                "        {\n"
                f"            native.{pascal}HasValue = 1;\n"
                f"            native.{pascal} = {camel} ? (byte)1 : (byte)0;\n"
                "        }"
            )
        case MetadataKind.OPTION_STR:
            parts = [part("", "*mut c_char", "IntPtr")]
            rs_from = f"crate::utils::optional_c_string(metadata.{name}())"
            rs_release = f"crate::utils::release_c_string(&mut metadata.{name});"
            cs_type = "string?"
            cs_read = f"Utilities.ReadNullableUtf8({pascal})"
            rs_rebuild = (
                f'if let Some(value) = crate::utils::borrowed_string(self.{name}, "{name}")? {{\n'
                f"            builder.{name}(value);\n"
                "        }"
            )
            cs_write = f"native.{pascal} = writer.String(metadata.{pascal});"
        case MetadataKind.OPTION_TIMESTAMP:
            parts = [
                part("_has_value", "u8", "byte"),
                part("_second", "i64", "long"),
                part("_nanosecond", "i32", "int"),
            ]
            rs_from = f"crate::utils::optional_timestamp(metadata.{name}())"
            cs_type = "DateTimeOffset?"
            cs_read = f"{pascal}HasValue != 0 ? Utilities.ToDateTimeOffset({pascal}Second, {pascal}Nanosecond) : null"
            rs_rebuild = (
                "if let Some(value) = crate::utils::borrowed_timestamp(\n"
                f"            self.{name}_has_value,\n"
                f"            self.{name}_second,\n"
                f"            self.{name}_nanosecond,\n"
                "        )? {\n"
                f"            builder.{name}(value);\n"
                "        }"
            )
            cs_write = (
                f"if (metadata.{pascal} is {{ }} {camel})\n"
                "        {\n"
                f"            native.{pascal}HasValue = 1;\n"
                f"            (native.{pascal}Second, native.{pascal}Nanosecond) = Utilities.ToUnixSecondAndNanosecond({camel});\n"
                "        }"
            )
        case MetadataKind.OPTION_USER_METADATA:
            parts = [
                part("_has_value", "u8", "byte"),
                part("_keys", "*mut *mut c_char", "IntPtr"),
                part("_values", "*mut *mut c_char", "IntPtr"),
                part("_len", "usize", "nuint"),
            ]
            rs_from = f"crate::utils::string_pairs(metadata.{name}())"
            rs_release = f"crate::utils::release_string_pairs(&mut metadata.{name}_keys, &mut metadata.{name}_values, &mut metadata.{name}_len);"
            cs_type = "IReadOnlyDictionary<string, string>?"
            cs_read = f"{pascal}HasValue != 0 ? Utilities.ReadStringPairs({pascal}Keys, {pascal}Values, {pascal}Len, StringComparer.Ordinal) : null"
            rs_rebuild = (
                "if let Some(values) = crate::utils::borrowed_string_pairs(\n"
                f"            self.{name}_has_value,\n"
                f"            self.{name}_keys as *const *const c_char,\n"
                f"            self.{name}_values as *const *const c_char,\n"
                f"            self.{name}_len,\n"
                f'            "{name}",\n'
                "        )? {\n"
                f"            builder.{name}(values);\n"
                "        }"
            )
            cs_write = f"(native.{pascal}HasValue, native.{pascal}Keys, native.{pascal}Values, native.{pascal}Len) = writer.Pairs(metadata.{pascal});"
    names = [p["name"] for p in parts]
    return {
        "name": name,
        "pascal": pascal,
        "camel": camel,
        "is_mode": kind == MetadataKind.MODE,
        "is_checksum": name == "checksum",
        "doc": accessor.doc,
        "doc_xml": doc_xml,
        "parts": parts,
        "rs_bind": names[0] if len(names) == 1 else "(" + ", ".join(names) + ")",
        "rs_from": rs_from,
        "rs_release": rs_release,
        "cs_type": cs_type,
        "cs_read": cs_read,
        "rs_rebuild": rs_rebuild,
        "cs_write": cs_write,
    }


def validate_metadata_rebuild(fields, setters):
    required = {"mode", "content_length"}
    if missing := required.difference(f["name"] for f in fields):
        raise ValueError(f"missing metadata accessors: {sorted(missing)}")
    for field in fields:
        name = field["name"]
        if not field["rs_rebuild"]:
            if name not in required:
                raise ValueError(f"metadata accessor {name} is not rebuilt")
        elif name not in setters:
            raise ValueError(f"metadata accessor {name} has no MetadataBuilder setter of the same name")


def option_part(name, rs_type, cs_type, default=None):
    return {
        "name": name,
        "pascal": pascal_case(name),
        "rs_type": rs_type,
        "cs_type": cs_type,
        "rs_default": default or ("std::ptr::null()" if rs_type.startswith("*") else "0"),
    }


def options_class(options: core_options.OptionsStruct, operation: str):
    ctx = DocContext(options.fields)
    properties, validations, parts, cs_writes, rs_convert = [], [], [], [], []

    def add_property(field, cs_type, initializer="", remarks=None):
        properties.append(
            {
                "pascal": pascal_case(field.name),
                "cs_type": cs_type,
                "initializer": initializer,
                "summary": ctx.summary(field.doc),
                "remarks": remarks,
                "see_also": capability_refs(field.doc),
            }
        )

    for field in options.fields:
        key = field.name
        pascal = pascal_case(key)
        camel = pascal[0].lower() + pascal[1:]
        has_value = key + "_has_value"
        match field.kind:
            case OptionKind.BOOL:
                add_property(field, "bool")
                parts.append(option_part(key, "u8", "byte"))
                cs_writes.append(f"native.{pascal} = {pascal} ? (byte)1 : (byte)0;")
                rs_convert.append(f"options.{key} = self.{key} != 0;")
            case OptionKind.USIZE:
                add_property(field, "int", " = 1;")
                validations.append(f"OptionValidators.RequireGreaterThanZero({pascal}, nameof({pascal}));")
                parts.append(option_part(key, "usize", "nuint", "1"))
                cs_writes.append(f"native.{pascal} = (nuint){pascal};")
                rs_convert.append(
                    f'validate_positive_integer(self.{key}, "{operation} {key}")?;\n'
                    f"        options.{key} = self.{key};"
                )
            case OptionKind.OPTION_USIZE:
                add_property(field, "long?")
                validations.append(
                    f"OptionValidators.RequireNullableGreaterThanZero({pascal}, nameof({pascal}));"
                )
                parts.extend([option_part(has_value, "u8", "byte"), option_part(key, "usize", "nuint")])
                cs_writes.append(
                    f"if ({pascal} is {{ }} {camel})\n"
                    "        {\n"
                    f"            native.{pascal}HasValue = 1;\n"
                    f"            native.{pascal} = (nuint){camel};\n"
                    "        }"
                )
                rs_convert.append(
                    f"if self.{has_value} != 0 {{\n"
                    f'            validate_positive_integer(self.{key}, "{operation} {key}")?;\n'
                    f"            options.{key} = Some(self.{key});\n"
                    "        }"
                )
            case OptionKind.OPTION_U64:
                add_property(field, "long?")
                validations.append(
                    f"OptionValidators.RequireNullableGreaterThanOrEqualZero({pascal}, nameof({pascal}));"
                )
                parts.extend([option_part(has_value, "u8", "byte"), option_part(key, "u64", "ulong")])
                cs_writes.append(
                    f"if ({pascal} is {{ }} {camel})\n"
                    "        {\n"
                    f"            native.{pascal}HasValue = 1;\n"
                    f"            native.{pascal} = (ulong){camel};\n"
                    "        }"
                )
                rs_convert.append(f"options.{key} = (self.{has_value} != 0).then_some(self.{key});")
            case OptionKind.OPTION_STRING:
                add_property(
                    field,
                    "string?",
                    remarks='Use <see langword="null"/> to leave this option unset. An empty string is passed to OpenDAL as an explicit value.',
                )
                parts.append(option_part(key, "*const c_char", "IntPtr"))
                cs_writes.append(f"native.{pascal} = writer.String({pascal});")
                rs_convert.append(f'options.{key} = borrowed_string(self.{key}, "{key}")?;')
            case OptionKind.OPTION_TIMESTAMP:
                add_property(field, "DateTimeOffset?")
                parts.extend(
                    [
                        option_part(has_value, "u8", "byte"),
                        option_part(key + "_second", "i64", "long"),
                        option_part(key + "_nanosecond", "i32", "int"),
                    ]
                )
                cs_writes.append(
                    f"if ({pascal} is {{ }} {camel})\n"
                    "        {\n"
                    f"            native.{pascal}HasValue = 1;\n"
                    f"            (native.{pascal}Second, native.{pascal}Nanosecond) = Utilities.ToUnixSecondAndNanosecond({camel});\n"
                    "        }"
                )
                rs_convert.append(
                    f"options.{key} =\n"
                    f"            borrowed_timestamp(self.{has_value}, self.{key}_second, self.{key}_nanosecond)?;"
                )
            case OptionKind.OPTION_DURATION:
                add_property(field, "TimeSpan?")
                validations.append(
                    f"OptionValidators.RequireNullableGreaterThanZero({pascal}?.Ticks, nameof({pascal}));"
                )
                parts.extend(
                    [option_part(has_value, "u8", "byte"), option_part(key + "_ticks", "i64", "long")]
                )
                cs_writes.append(
                    f"if ({pascal} is {{ }} {camel})\n"
                    "        {\n"
                    f"            native.{pascal}HasValue = 1;\n"
                    f"            native.{pascal}Ticks = {camel}.Ticks;\n"
                    "        }"
                )
                rs_convert.append(
                    f"if self.{has_value} != 0 {{\n"
                    f"            let ticks = u64::try_from(self.{key}_ticks)\n"
                    "                .ok()\n"
                    "                .filter(|ticks| *ticks > 0)\n"
                    f'                .ok_or_else(|| config_invalid_error("{key} must be positive"))?;\n'
                    f"            options.{key} = Some(Duration::new(\n"
                    "                ticks / 10_000_000,\n"
                    "                (ticks % 10_000_000) as u32 * 100,\n"
                    "            ));\n"
                    "        }"
                )
            case OptionKind.OPTION_STRING_MAP:
                remarks = None
                if options.name == "WriteOptions" and key == "user_metadata":
                    remarks = (
                        'Even an empty dictionary requires <see cref="Capability.WriteWithUserMetadata"/>. '
                        'Without it, the write fails with <see cref="ErrorCode.Unsupported"/>.'
                    )
                add_property(field, "IReadOnlyDictionary<string, string>?", remarks=remarks)
                parts.extend(
                    [
                        option_part(has_value, "u8", "byte"),
                        option_part(key + "_keys", "*const *const c_char", "IntPtr"),
                        option_part(key + "_values", "*const *const c_char", "IntPtr"),
                        option_part(key + "_len", "usize", "nuint"),
                    ]
                )
                cs_writes.append(
                    f"(native.{pascal}HasValue, native.{pascal}Keys, native.{pascal}Values, native.{pascal}Len) = writer.Pairs({pascal});"
                )
                rs_convert.append(
                    f"options.{key} = borrowed_string_pairs(\n"
                    f"            self.{has_value},\n"
                    f"            self.{key}_keys,\n"
                    f"            self.{key}_values,\n"
                    f"            self.{key}_len,\n"
                    f'            "{key}",\n'
                    "        )?;"
                )
            case OptionKind.OPTION_METADATA:
                add_property(field, "Metadata?")
                parts.append(option_part(key, "*const OpendalMetadata", "IntPtr"))
                cs_writes.append(f"native.{pascal} = writer.MetadataPointer({pascal});")
                rs_convert.append(f"options.{key} = borrowed_metadata(self.{key})?;")
            case OptionKind.BYTES_RANGE:
                for prop, ty, summary, refs in [
                    ("Offset", "long", "The byte offset to start reading from.", []),
                    (
                        "Length",
                        "long?",
                        'The number of bytes to read from <see cref="Offset"/>, or <see langword="null"/> to read to the end.',
                        [],
                    ),
                    (
                        "SuffixLength",
                        "long?",
                        'Read the last <see cref="SuffixLength"/> bytes instead of a range from <see cref="Offset"/>. It cannot be combined with <see cref="Offset"/> or <see cref="Length"/>.',
                        ["Capability.ReadWithSuffix"],
                    ),
                ]:
                    properties.append(
                        {
                            "pascal": prop,
                            "cs_type": ty,
                            "initializer": "",
                            "summary": summary,
                            "remarks": None,
                            "see_also": refs,
                        }
                    )
                validations.extend(
                    [
                        "OptionValidators.RequireGreaterThanOrEqualZero(Offset, nameof(Offset));",
                        "OptionValidators.RequireNullableGreaterThanOrEqualZero(Length, nameof(Length));",
                        "OptionValidators.RequireNullableGreaterThanOrEqualZero(SuffixLength, nameof(SuffixLength));",
                        "OptionValidators.RequireSuffixExclusive(Offset, Length, SuffixLength);",
                    ]
                )
                parts.extend(
                    [
                        option_part("offset", "u64", "ulong"),
                        option_part("length_has_value", "u8", "byte"),
                        option_part("length", "u64", "ulong"),
                        option_part("suffix_length_has_value", "u8", "byte"),
                        option_part("suffix_length", "u64", "ulong"),
                    ]
                )
                cs_writes.extend(
                    [
                        "native.Offset = (ulong)Offset;",
                        (
                            "if (Length is { } length)\n"
                            "        {\n"
                            "            native.LengthHasValue = 1;\n"
                            "            native.Length = (ulong)length;\n"
                            "        }"
                        ),
                        (
                            "if (SuffixLength is { } suffixLength)\n"
                            "        {\n"
                            "            native.SuffixLengthHasValue = 1;\n"
                            "            native.SuffixLength = (ulong)suffixLength;\n"
                            "        }"
                        ),
                    ]
                )
                rs_convert.append(
                    f"options.{key} = range(\n"
                    "            self.offset,\n"
                    "            (self.length_has_value != 0).then_some(self.length),\n"
                    "            (self.suffix_length_has_value != 0).then_some(self.suffix_length),\n"
                    "        )?;"
                )
            case _:
                raise ValueError(f"unsupported .NET option {options.name}::{key}")

    if options.name == "WriteOptions":
        checksum_field = next((f for f in options.unmirrored if f.name == "checksum"), None)
        if not checksum_field:
            raise ValueError("missing core WriteOptions::checksum for the .NET binding")
        add_property(
            checksum_field,
            "WriteChecksum?",
            remarks='The default is <see langword="null"/>. Unsupported requests fail before I/O with <see cref="ErrorCode.Unsupported"/>. The write result includes <see cref="Metadata.Checksum"/> when the service verifies a full-file digest.',
        )
        parts.extend(
            [
                option_part("checksum_kind", "u8", "byte"),
                option_part("checksum_algorithm", "*const c_char", "IntPtr"),
                option_part("checksum_value", "*const u8", "IntPtr"),
                option_part("checksum_len", "usize", "nuint"),
            ]
        )
        cs_writes.append("Checksum?.WriteTo(ref native, ref writer);")
        rs_convert.append("options.checksum = crate::checksum::write_checksum(self)?;")
    return {
        "name": options.name,
        "summary": ctx.summary(options.doc) or f"Options for {operation} operations.",
        "properties": properties,
        "validations": validations,
        "parts": parts,
        "cs_writes": cs_writes,
        "rs_convert": rs_convert,
    }


class DocContext:
    def __init__(self, fields):
        self.fields = {f.name for f in fields if f.kind != OptionKind.BYTES_RANGE}

    def summary(self, lines):
        return self.inline(" ".join(takewhile(bool, map(str.strip, lines))))

    def inline(self, value):
        parts = []
        start = 0
        for match in re.finditer(r"`([^`]*)`|\[([^\]]*)\](?:\(([^)]*)\)|\[([^\]]*)\])?", value):
            parts.append(xml(value[start : match.start()]))
            code, label, url, reference = match.groups()
            if code is not None:
                parts.append(self.code(code))
            elif url is not None:
                parts.append(f'<see href="{xml(url)}">{self.inline(label)}</see>')
            elif reference is None and label.startswith("`") and label.endswith("`"):
                parts.append(self.path(label[1:-1]))
            else:
                parts.append(self.inline(label))
            start = match.end()
        return "".join(parts) + xml(value[start:])

    def path(self, path):
        path = path.removeprefix("crate::")
        match path.split("::"):
            case ["Capability", field]:
                return f'<see cref="Capability.{pascal_case(field)}"/>'
            case ["ErrorKind", variant]:
                return f'<see cref="ErrorCode.{variant}"/>'
            case ["Self", field]:
                return self.code(field)
            case [ty] if ty in EXPOSED_OPTIONS:
                return f'<see cref="{ty}"/>'
            case [ty, field] if ty in EXPOSED_OPTIONS:
                return f'<see cref="{ty}.{pascal_case(field)}"/>'
            case _:
                return f"<c>{xml(path)}</c>"

    def code(self, code):
        if code in self.fields:
            return f'<see cref="{pascal_case(code)}"/>'
        if code in ("true", "false"):
            return f'<see langword="{code}"/>'
        return f"<c>{xml(code)}</c>"


def capability_refs(lines):
    fields = re.findall(r"crate::Capability::([A-Za-z0-9_]+)", "\n".join(lines))
    return list(dict.fromkeys("Capability." + pascal_case(f) for f in fields))


def config_field(config: parser.Config, error_kinds: list[str]):
    pascal = pascal_case(config.name)
    expr = f"Utilities.ToOptionString({pascal})"
    match config.value:
        case ConfigType.BOOL:
            ty = "bool?"
        case ConfigType.STRING | ConfigType.DURATION:
            ty = "string?"
        case ConfigType.USIZE | ConfigType.U64 | ConfigType.I64:
            ty = "long?" if config.optional else "long"
        case ConfigType.U32 | ConfigType.U16:
            ty = "int?" if config.optional else "int"
        case ConfigType.VEC:
            ty = "IReadOnlyList<string>?"
            expr = f'string.Join(",", {pascal})'
        case ConfigType.HASH_MAP:
            ty = "IReadOnlyDictionary<string, string>?"
            expr = f"Utilities.ToOptionJson({pascal})"
    deprecated = ""
    if config.deprecated:
        note = re.sub(r"`([a-z0-9_]+)`", lambda m: pascal_case(m[1]), config.deprecated.note)
        deprecated = note.replace("\\", "\\\\").replace('"', '\\"')
    return {
        "pascal": pascal,
        "key": config.name,
        "cs_type": ty,
        "check_null": ty.endswith("?"),
        "value_expr": expr,
        "deprecated": deprecated,
        "doc": service_config_doc(config.comments, error_kinds),
    }


def service_config_doc(comments, error_kinds):
    def rewrite(code):
        target = rustdoc.resolve_service_code_span(code, error_kinds)
        if target == "Operator":
            return '<see cref="Operator"/>'
        if target:
            return f'<see cref="ErrorCode.{target}"/>'

    value = " ".join(comments.split()).replace("Builder::build", "Building the operator")
    return rustdoc.rewrite_service_doc(value, xml, rewrite)
