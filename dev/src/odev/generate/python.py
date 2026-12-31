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

"""Generate PyO3 wrappers and Python service configurations."""

import re
import tomllib
from pathlib import Path

from . import capability, checksum, core_options, layer_parser, metadata, parser, python_options, rustdoc
from .checksum import WriteChecksumForm
from .metadata import MetadataKind
from .output import TYPES, Output, templates
from .parser import ConfigType

LAYER_CONFIGS = ("concurrent_limit", "logging", "mime_guess", "retry", "timeout")


def platform_features(path: Path):
    manifest = tomllib.loads(path.read_text(encoding="utf-8"))
    if "features" not in manifest or not isinstance(manifest["features"], dict):
        raise ValueError(f"no [features] table in {path}")
    platforms = sorted(k for k in manifest["features"] if k.startswith("services-platform-"))
    if not platforms:
        raise ValueError(f"no services-platform-* feature declared in {path}")
    return ",".join(platforms)


def exception_names(path: Path):
    exceptions = dict(
        re.findall(
            r"^\s*ocore::ErrorKind::(\w+)\s*=>\s*(\w+)::new_err\(e\),\s*$",
            path.read_text(encoding="utf-8"),
            re.MULTILINE,
        )
    )
    if "Unsupported" not in exceptions:
        raise ValueError(f"no ErrorKind to exception mapping parsed from {path}")
    return exceptions


def generate(out: Output, services: dict[str, parser.Service]):
    binding = Path("bindings/python")
    src = binding / "src"
    package = binding / "python/opendal"
    features = out.facade_features(binding, platform_features(binding / "Cargo.toml"))
    if not any(f.startswith("services-") for f in features):
        raise ValueError("no services-* feature enabled by the services-platform-* features")
    supported = {None, *features}
    enabled = parser.sorted_services(services, lambda name: parser.service_feature(name) in supported)
    layers = layer_configs(features)
    exceptions = exception_names(src / "errors.rs")
    env = templates("python")
    env.globals.update(
        snake_to_kebab_case=lambda name: name.replace("_", "-"),
        service_to_feature=parser.service_feature,
        service_to_pascal=pascal,
        make_config_field_type=config_field_type,
        make_config_field_doc=lambda c: config_field_doc(c, exceptions),
        config_field_is_required=lambda c: not c.optional and c.value != ConfigType.BOOL,
    )
    maps = []
    for name, service in enabled.items():
        if keys := [c.name for c in service.config if c.value == ConfigType.HASH_MAP]:
            maps.append((name, keys))
    out.render(env, "python", src / "services.rs", srvs=enabled, map_fields=maps)
    out.render(env, "python_config", package / "config.py", srvs=enabled, layers=layers)

    manifest = capability.parse_manifest(TYPES / "capability.rs")
    fields = [entry.as_field() for entry in manifest.fields]
    out.render(env, "capability_rs", src / "capability.rs", fields=fields, hints=manifest.hints)
    accessors = metadata.parse_accessors(TYPES / "metadata.rs")
    out.render(env, "metadata_rs", src / "metadata.rs", fields=[metadata_field(a) for a in accessors])

    names = python_options.Names({f.name for f in fields}, {a.name for a in accessors}, exceptions)
    structs = {s.name: s for s in core_options.parse(TYPES / "options.rs")}
    classes = [python_options.options_class(spec, structs, names) for spec in python_options.OPTIONS]
    checksum.check_checksum_variants((TYPES / "checksum.rs").read_text(encoding="utf-8"))
    out.render(
        env,
        "options_rs",
        src / "options/generated.rs",
        classes=classes,
        checksum_algorithms=checksum.CHECKSUM_ALGORITHMS,
        write_checksum_names=[
            (form.value, v) for v, form in checksum.WRITE_CHECKSUMS if form == WriteChecksumForm.NAME
        ],
    )
    out.write(package / "options.py", python_options.render_options(classes))


def pascal(name):
    return "".join(w[:1].upper() + w[1:] for w in re.split("[-_]", name))


def layer_configs(features):
    types = {"bool": "bool", "integer": "int", "float": "float", "duration": "timedelta"}
    layers = []
    for name, configs in layer_parser.binding_layers(LAYER_CONFIGS, features):
        fields = [
            {
                "name": config.registry_key,
                "py_type": types.get(config.value_type, "str"),
                "required": config.required,
                "doc": config.summary.replace('"""', r"\"\"\""),
            }
            for config in configs
        ]
        layers.append({"name": name, "class_name": pascal(name) + "LayerConfig", "fields": fields})
    return layers


def config_field_type(field: parser.Config):
    match field.value:
        case ConfigType.BOOL:
            return "bool"
        case ConfigType.STRING:
            return "str | os.PathLike[str]" if field.name in ("root", "atomic_write_dir") else "str"
        case ConfigType.DURATION:
            return "str | timedelta"
        case ConfigType.VEC:
            return "list[str]"
        case ConfigType.HASH_MAP:
            return "dict[str, str]"
        case ConfigType.USIZE | ConfigType.U64 | ConfigType.I64 | ConfigType.U32 | ConfigType.U16:
            return "int"
        case _:
            raise ValueError(f"unsupported Python config type {field.value}")


def config_field_doc(field: parser.Config, exceptions: dict[str, str]):
    error_kinds = list(exceptions)

    def rewrite(code):
        target = rustdoc.resolve_service_code_span(code, error_kinds)
        if target == "Operator":
            return "`Operator`"
        if target:
            return f"`opendal.exceptions.{exceptions[target]}`"

    doc = rustdoc.rewrite_service_doc(field.comments.strip(), str, rewrite)
    parts = []
    if doc:
        parts.append(python_options.raises(doc.replace("\n", " ")))
    if field.value == ConfigType.DURATION:
        parts.append(
            'A datetime.timedelta or human readable duration string, e.g. "5s" '
            "(see https://docs.rs/humantime/latest/humantime/fn.parse_duration.html)."
        )
    elif field.value == ConfigType.VEC:
        parts.append('A list of strings; serialized as a "," separated value.')
    if field.deprecated:
        parts.append(f"[Deprecated since {field.deprecated.since}] {field.deprecated.note.strip()}")
    result = " ".join(parts).replace("\\", "\\\\").replace('"""', r"\"\"\"")
    return result[:-1] + r"\"" if result.endswith('"') else result


def metadata_field(accessor: metadata.MetadataAccessor):
    name, doc = accessor.name, accessor.doc
    value = f"self.0.{name}()"
    kind = None if name == "checksum" else accessor.into_field().kind
    fmt = "{:?}"
    match kind:
        case None:
            if accessor.output != "Option<Checksum>":
                raise ValueError("core Metadata::checksum changed its return type; update the Python mapping")
            doc = "Return the full-object checksum as (algorithm, raw digest bytes), or None."
            ty = "Option<(&'static str, Vec<u8>)>"
            value += ".and_then(options::checksum_into_python)"
            fmt = None
        case MetadataKind.MODE:
            ty, fmt = "EntryMode", "{}"
            value = f"EntryMode::new({value})"
        case MetadataKind.BOOL | MetadataKind.U64:
            ty, fmt = kind.value, "{}"
        case MetadataKind.OPTION_BOOL:
            ty = "Option<bool>"
        case MetadataKind.OPTION_STR:
            ty = "Option<&str>"
        case MetadataKind.OPTION_TIMESTAMP:
            ty = "Option<jiff::Timestamp>"
            value += ".map(utils::timestamp_to_jiff)"
        case MetadataKind.OPTION_USER_METADATA:
            ty = "Option<std::collections::HashMap<String, String>>"
            value += ".map(|metadata| { metadata.into_iter().map(|(key, value)| (key.to_string(), value.to_string())).collect() })"
            doc = f"Return a copy of this entry's {name.replace('_', ' ')} as a dict."
    return {"name": name, "doc": doc, "py_type": ty, "py_value": value, "repr_fmt": fmt}
